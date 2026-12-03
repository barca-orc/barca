"""Artifact transfer helper — moves artifact files between local disk and the store.

Spawned once per run by the Rust coordinator (crates/barca-store/src/transfer.rs)
when the artifact store is not the local artifact directory. Workers only ever
read and write local files; this process uploads finished artifacts in the
background and fetches cached artifacts from other machines, so object-store
latency never sits on a step's critical path.

Protocol: the coordinator's Unix socket (BARCA_SOCKET), length-prefixed JSON
frames as in barca._runtime. Requests may be in flight concurrently; each
reply carries the request id.

  → {"type": "put", "id", "local", "remote"}    upload local → remote
  → {"type": "get", "id", "remote", "local"}    download remote → local (atomic)
       optional "sha256": the hash recorded for the artifact. A local copy with that hash
       is kept as it is; any other is replaced by the store's copy.
  → {"type": "probe", "id", "root"}             is the store holding `root` there and listable?
       Replies "done" only when its bucket, container or root directory positively answers a
       listing; anything else is an "error". Nothing is ever created by a probe.
  → {"type": "stat", "id", "remote"}            is the object at `remote` in the store?
       Replies "done" with its "size_bytes" (and, for a store that is a plain directory, its
       "sha256"); an "error" with "missing" when it is not there. Moves no bytes.
  → {"type": "shutdown"}                        finish in-flight work, exit
  ← {"type": "done", "id", "size_bytes", "sha256", "fetched", "mismatch"}
       "sha256" identifies the exact uploaded snapshot for a put and the local copy for a get;
       "fetched" is false when a get left the local file as it
       was; "mismatch" is true when the store's copy does not have the recorded hash. That
       is not an error: an artifact path is `{asset}/{hh}/{run_hash}`, so a refresh or a second
       machine computing the same step overwrites it, and the store's copy is still used.
  ← {"type": "error", "id", "message", "attempts", "missing"}
                                                final — transient errors are retried here;
                                                a stalled attempt fails after
                                                BARCA_TRANSFER_TIMEOUT seconds.
       "missing" is true when the source does not exist (for a get: the object is not in the
       store). That alone does not say the store is there: a deleted bucket answers the same
       way. The coordinator recomputes such a cached result only after a "probe" succeeded.

Transfers go through barca._storage, so credentials and BARCA_STORAGE_OPTIONS
behave exactly as they do for workers and the state helper. The native coordinator may pass
`--inspection-cache <path>` to invalidate already-inspected remote objects after confirmed
puts/fetches. This private configuration does not change request/reply frames.
"""

import json
import os
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from barca import _lifeline, _runtime, _storage
from barca._artifacts import _pin_file

_DEFAULT_CONCURRENCY = 4
# Uploads of up to `_SMALL_BYTES` go beside the larger transfers (#1158): a small upload is
# one request that mostly waits for the store, so thousands of small artifacts are bound by
# the store, not by `concurrency` large files at a time. Up to `_SMALL_CONCURRENCY` of them
# are in flight at once, and no more than `_SMALL_BUDGET` bytes of them (a file is read whole
# for its one request): 64 files of up to 2 MiB, or 16 of 8 MiB. It was 16 at once whatever
# their size, and the S3 client's 10 connections made that 10 (#1192): 100 uploads a second
# against a store that answers in 100 ms.
_SMALL_CONCURRENCY = 64
_SMALL_BYTES = 8 * 1024 * 1024
_SMALL_BUDGET = 16 * _SMALL_BYTES
# One Python process signs and sends about a thousand requests a second, on fsspec's one
# event loop, however many are in flight. When more uploads of up to `_LANE_BYTES` than
# `_LANE_BACKLOG` are waiting in every process, the helper starts another process of itself (a
# lane, `--lane`) and shares them out, up to `BARCA_TRANSFER_PROCESSES` processes in all
# (`_default_processes`). A lane holds at most `_SMALL_CONCURRENCY * _LANE_BYTES` bytes in
# flight (16 MiB), so the bound on memory grows by that much per lane.
_LANE_BYTES = 256 * 1024
_LANE_BACKLOG = 512
_MAX_PROCESSES = 4
_DEFAULT_RETRIES = 3
_DEFAULT_BACKOFF = 0.5
# Per-attempt limit, from when the attempt starts. Generous: it exists to
# turn a stalled connection into an error, not to bound large transfers.
_DEFAULT_TIMEOUT = 600.0

# Failures no retry can fix: missing objects/files, auth, bad config.
_PERMANENT = (
    FileNotFoundError,
    PermissionError,
    IsADirectoryError,
    NotADirectoryError,
    ValueError,
    TypeError,
    ImportError,
    # A local directory in the way that cannot be moved: retrying changes nothing.
    _storage.ArtifactPathError,
)


_http_status = _storage.http_status


def _is_permanent(exc: BaseException) -> bool:
    """True for failures no retry can fix.

    Builtin OSError subclasses cover what s3fs and adlfs translate (missing
    object, permission denied). SDK errors that stay untranslated — e.g.
    Azure's HttpResponseError for a bad account key — are judged by HTTP
    status: 4xx is the client's fault and permanent, except 408 (request
    timeout) and 429 (throttled).
    """
    if isinstance(exc, _PERMANENT):
        return True
    status = _http_status(exc)
    return status is not None and 400 <= status < 500 and status not in (408, 429)


def _local_sha256(path: "str | Path") -> str | None:
    """The hash of a local copy, or None when there is no readable file to hash.

    An unreadable copy is then replaced like any other that does not match.
    """
    try:
        return _storage.sha256_file(path)
    except OSError:
        return None


def _staged_get(remote: str, local: str, expected: str | None) -> dict:
    """Make `local` the store's copy of `remote`, through a temp file renamed into place.

    Returns the reply fields. The store's copy is used even when it does not have the
    `expected` hash; the caller is told so it can warn. A local file that already holds the
    store's bytes is left untouched. A directory at `local` is not an artifact: it is moved
    out of the way, never deleted (`_storage.make_way`).
    """
    dest = Path(local)
    # Before anything is staged beside it: if the directory cannot be moved, that is the
    # error to report, not a temp file that could not be created next to it.
    _storage.make_way(dest)
    with _storage.staged_beside(dest) as tmp:
        _storage.get_file(remote, tmp)
        digest = _storage.sha256_file(tmp)
        mismatch = expected is not None and digest != expected
        fetched = not (mismatch and _local_sha256(dest) == digest)
        if fetched:
            _storage.make_way(dest)
            os.replace(tmp, dest)
        return {"sha256": digest, "fetched": fetched, "mismatch": mismatch}


def _transfer(msg: dict, observer=None) -> dict:
    """Perform one request; for a put/get return the reply fields describing the local file."""
    if msg["type"] == "probe":
        _storage.check_store(msg["root"])
        return {"size_bytes": 0, "fetched": False, "mismatch": False}
    if msg["type"] == "stat":
        from barca import _state

        (found,) = _state.stat([msg["remote"]])["objects"]
        if not found["exists"]:
            raise FileNotFoundError(msg["remote"])
        return {
            "size_bytes": found["size_bytes"],
            "sha256": found["sha256"],
            "fetched": False,
            "mismatch": False,
        }
    local = msg["local"]
    if msg["type"] == "put":
        # SDKs reopen filenames. Give both the SDK and receipt calculation the
        # same immutable inode, rather than reopening a producer's replacement.
        with _storage.staged_beside(Path(local)) as snapshot:
            _pin_file(local, snapshot)
            _storage.put_file(str(snapshot), msg["remote"])
            if observer is not None:
                observer.changed(msg["remote"])
            return {
                "size_bytes": snapshot.stat().st_size,
                "sha256": _storage.sha256_file(snapshot),
                "fetched": True,
                "mismatch": False,
            }
    else:
        expected = msg.get("sha256")
        if expected is not None and _local_sha256(local) == expected:
            result = {"sha256": expected, "fetched": False, "mismatch": False}
        else:
            result = _staged_get(msg["remote"], local, expected)
    if observer is not None and result["fetched"]:
        observer.changed(msg["remote"])
    return {"size_bytes": os.stat(local).st_size, **result}


class _Requests:
    """Tracks every accepted request until exactly one reply has been sent.

    A request is resolved either by its worker thread (done/error) or by the
    watchdog when an attempt exceeds the timeout. Python threads cannot be
    killed, so a timed-out attempt is abandoned: it may keep running, but its
    result is discarded and it is never retried. Whoever resolves first
    replies; the other side finds the request gone and stays silent.
    """

    def __init__(self, timeout: float | None):
        self.timeout = timeout
        self._lock = threading.Lock()
        self._idle = threading.Condition(self._lock)
        # id -> (attempt number, attempt start time); absent until it starts.
        self._running: dict[int, tuple[int, float]] = {}
        self._open: set[int] = set()
        # Replies being sent: resolved, and not idle until the bytes are written.
        self._sending = 0

    def accept(self, req_id: int) -> None:
        with self._lock:
            self._open.add(req_id)

    def start_attempt(self, req_id: int, attempt: int) -> bool:
        """Mark an attempt as started; False if the request was already resolved."""
        with self._lock:
            if req_id not in self._open:
                return False
            self._running[req_id] = (attempt, time.monotonic())
            return True

    def resolve(self, reply: dict) -> None:
        """Send `reply` unless the request was already resolved.

        The send happens outside the lock: it can block until the coordinator reads, and
        the request reader takes this lock in `accept`, so holding it would stop requests
        being read while a reply waits (#1001).
        """
        with self._lock:
            req_id = reply["id"]
            if req_id not in self._open:
                return
            self._open.discard(req_id)
            self._running.pop(req_id, None)
            self._sending += 1
        try:
            _send(reply)
        finally:
            with self._lock:
                self._sending -= 1
                self._idle.notify_all()

    def expire(self) -> None:
        """Fail every attempt that has run past the timeout."""
        if self.timeout is None:
            return
        now = time.monotonic()
        with self._lock:
            stalled = [
                (rid, attempt)
                for rid, (attempt, started) in self._running.items()
                if now - started > self.timeout
            ]
        for rid, attempt in stalled:
            self.resolve(
                {
                    "type": "error",
                    "id": rid,
                    "message": f"TimeoutError: transfer attempt made no progress "
                    f"within {self.timeout:g}s",
                    "attempts": attempt,
                }
            )

    def wait_idle(self) -> None:
        """Block until every accepted request has been replied to."""
        with self._lock:
            while self._open or self._sending:
                self._idle.wait(0.1)

    def abandon_all(self) -> None:
        with self._lock:
            self._open.clear()
            self._running.clear()
            self._idle.notify_all()


def _send(reply: dict) -> None:
    try:
        _runtime.send_message(reply)
    except OSError:
        pass  # coordinator is gone; nothing to report to


def _handle(msg: dict, requests: _Requests, retries: int, backoff: float, observer=None) -> None:
    req_id = msg["id"]
    attempt = 0
    while True:
        attempt += 1
        if not requests.start_attempt(req_id, attempt):
            return  # timed out (or abandoned) meanwhile: never retried
        try:
            requests.resolve(
                {
                    "type": "done",
                    "id": req_id,
                    **(_transfer(msg, observer) if observer is not None else _transfer(msg)),
                }
            )
            return
        except Exception as exc:
            if _is_permanent(exc) or attempt > retries:
                requests.resolve(_error(msg, exc, attempt))
                return
            time.sleep(backoff * 2 ** (attempt - 1))


def _is_missing(exc: BaseException) -> bool:
    """True when the transfer failed because its source does not exist.

    s3fs, adlfs and gcsfs raise FileNotFoundError for an object that is not there; an SDK
    error that stays untranslated is judged by its HTTP status. Everything else (permissions,
    authentication, a store that cannot be reached) is not "missing": the object may well be
    there.
    """
    return isinstance(exc, FileNotFoundError) or _http_status(exc) == 404


def _error(msg: dict, exc: BaseException, attempts: int) -> dict:
    return {
        "type": "error",
        "id": msg["id"],
        "message": _storage.describe_error(msg.get("remote") or msg.get("root") or "", exc),
        "attempts": attempts,
        "missing": _is_missing(exc),
    }


class _Budget:
    """The bytes of small uploads in flight at once (`_SMALL_BUDGET`).

    An upload waits while it would take them past the limit, unless nothing else is in flight.
    """

    def __init__(self, limit: int):
        self._limit = limit
        self._held = 0
        self._free = threading.Condition()

    @contextmanager
    def hold(self, size: int):
        with self._free:
            while self._held and self._held + size > self._limit:
                self._free.wait()
            self._held += size
        try:
            yield
        finally:
            with self._free:
                self._held -= size
                self._free.notify_all()


def _handle_small(budget: _Budget, size: int, *args) -> None:
    with budget.hold(size):
        _handle(*args)


def _send_frame(sock: socket.socket, msg: dict) -> None:
    payload = json.dumps(msg).encode("utf-8")
    sock.sendall(struct.pack(">I", len(payload)) + payload)


def _recv_frame(sock: socket.socket) -> "dict | None":
    """The next frame of `sock`, or None at its end."""

    def exactly(n: int) -> "bytes | None":
        data = bytearray()
        while len(data) < n:
            chunk = sock.recv(n - len(data))
            if not chunk:
                return None
            data += chunk
        return bytes(data)

    header = exactly(4)
    if header is None:
        return None
    payload = exactly(struct.unpack(">I", header)[0])
    return None if payload is None else json.loads(payload)


class _Lane:
    """Another process of this helper (`--lane`), given small uploads over a socket pair.

    It serves them as the helper itself does (`serve`: retries, the attempt timeout, the bytes
    in flight) and its replies are passed on as they are. If it exits, the uploads it had
    not answered fail, as they do when the helper itself exits: the coordinator keeps them
    pending. It lives as long as this process: its lifeline is its stdin, held here.
    """

    def __init__(self, requests: _Requests, inspection_cache: "str | None"):
        ours, theirs = socket.socketpair()
        cmd = [sys.executable, "-m", "barca._transfer", "--lane", str(theirs.fileno())]
        if inspection_cache:
            cmd += ["--inspection-cache", inspection_cache]
        env = {**os.environ, "BARCA_LIFELINE": "stdin"}
        # The upload snapshots are the first process's to remove when the run's helper leaves.
        env.pop("BARCA_UPLOAD_SNAPSHOT_PREFIX", None)
        try:
            self.proc = subprocess.Popen(
                cmd, stdin=subprocess.PIPE, pass_fds=[theirs.fileno()], env=env
            )
        except BaseException:
            ours.close()
            raise
        finally:
            theirs.close()
        self._sock = ours
        self._requests = requests
        self._lock = threading.Lock()
        self._open: set[int] = set()
        self._send = threading.Lock()
        self.alive = True
        threading.Thread(target=self._relay, name="barca-xfer-lane", daemon=True).start()

    def waiting(self) -> int:
        with self._lock:
            return len(self._open)

    def offer(self, msg: dict) -> bool:
        """Hand `msg` to the lane; False when it is gone (the caller serves it itself)."""
        with self._lock:
            if not self.alive:
                return False
            self._open.add(msg["id"])
        try:
            with self._send:
                _send_frame(self._sock, msg)
        except OSError:
            with self._lock:
                self._open.discard(msg["id"])
            return False
        return True

    def _relay(self) -> None:
        while True:
            try:
                reply = _recv_frame(self._sock)
            except (OSError, ValueError):
                reply = None
            if reply is None:
                break
            with self._lock:
                self._open.discard(reply.get("id"))
            self._requests.resolve(reply)
        with self._lock:
            self.alive = False
            lost, self._open = self._open, set()
        for req_id in sorted(lost):
            self._requests.resolve(
                {
                    "type": "error",
                    "id": req_id,
                    "message": "a transfer helper process exited before it answered",
                    "attempts": 1,
                    "missing": False,
                }
            )

    def close(self) -> None:
        """Tell the lane there is no more: it abandons what it had and leaves."""
        try:
            # Not `close` alone: the relay thread is reading this socket, and while it is
            # the lane would not see the end of it.
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


class _Lanes:
    """The helper's other processes, started as uploads of up to `_LANE_BYTES` pile up."""

    def __init__(self, processes: int, requests: _Requests, inspection_cache: "str | None"):
        self._most = max(0, processes - 1)
        self._requests = requests
        self._inspection_cache = inspection_cache
        self._lanes: list[_Lane] = []
        # Small uploads this process has taken and not answered.
        self._here = 0
        self._lock = threading.Lock()

    def done_here(self) -> None:
        with self._lock:
            self._here -= 1

    def take(self, msg: dict, size: int) -> bool:
        """Give `msg` to another process when that is where it is answered soonest. False
        when this process is to serve it (and has counted it: `done_here` when it is done)."""
        with self._lock:
            here = self._here
            if self._most == 0 or size > _LANE_BYTES or here < _LANE_BACKLOG:
                self._here += 1
                return False
        self._lanes = [lane for lane in self._lanes if lane.alive]
        least = min(self._lanes, key=_Lane.waiting, default=None)
        if (least is None or least.waiting() >= _LANE_BACKLOG) and len(self._lanes) < self._most:
            try:
                least = _Lane(self._requests, self._inspection_cache)
                self._lanes.append(least)
            except OSError:
                self._most = len(self._lanes)  # no more processes to be had
        if least is not None and least.waiting() <= here and least.offer(msg):
            return True
        with self._lock:
            self._here += 1
        return False

    def close(self) -> None:
        for lane in self._lanes:
            lane.close()


def _served_here(lanes: _Lanes, *args) -> None:
    try:
        _handle_small(*args)
    finally:
        lanes.done_here()


def _default_processes() -> int:
    """Up to `_MAX_PROCESSES`, and no more than a quarter of the machine's cores."""
    return max(1, min(_MAX_PROCESSES, (os.cpu_count() or 1) // 4))


def _watchdog(requests: _Requests, stop: threading.Event) -> None:
    assert requests.timeout is not None
    tick = min(1.0, max(requests.timeout / 4, 0.02))
    while not stop.wait(tick):
        requests.expire()


def serve(
    sock: socket.socket,
    *,
    concurrency: int = _DEFAULT_CONCURRENCY,
    retries: int = _DEFAULT_RETRIES,
    backoff: float = _DEFAULT_BACKOFF,
    timeout: float | None = _DEFAULT_TIMEOUT,
    inspection_cache: str | None = None,
    processes: int = 1,
) -> None:
    """Serve transfer requests on `sock` until shutdown or disconnect.

    `timeout` bounds each attempt, measured from when it starts (not from
    when the request was queued behind others). `processes` is how many processes may
    share the small uploads, this one included (`_Lanes`).
    """
    from barca._inspection_cache import TransferObserver

    observer = TransferObserver(inspection_cache) if inspection_cache else None
    _runtime.adopt(sock)
    # A connection for every request that may be in flight: the small uploads, and the parts
    # of the large ones.
    _storage.want_connections(_SMALL_CONCURRENCY + max(1, concurrency) * _storage.S3_CONCURRENCY)
    requests = _Requests(timeout)
    stop = threading.Event()
    if timeout is not None:
        threading.Thread(
            target=_watchdog, args=(requests, stop), name="barca-xfer-watchdog", daemon=True
        ).start()
    pool = ThreadPoolExecutor(max_workers=max(1, concurrency), thread_name_prefix="barca-xfer")
    small = ThreadPoolExecutor(
        max_workers=_SMALL_CONCURRENCY, thread_name_prefix="barca-xfer-small"
    )
    budget = _Budget(_SMALL_BUDGET)
    lanes = _Lanes(processes, requests, inspection_cache)
    try:
        while True:
            try:
                msg = _runtime.recv_message()
            except (RuntimeError, OSError):
                # Coordinator exited: abandon queued work.
                requests.abandon_all()
                return
            kind = msg.get("type")
            if kind == "shutdown":
                # Wait for replies, not threads: an abandoned (timed-out)
                # attempt may still be stuck, and must not hold up exit.
                requests.wait_idle()
                return
            if kind in ("put", "get", "probe", "stat"):
                requests.accept(msg["id"])
                size = _small_size(msg.get("local")) if kind == "put" else None
                if size is None:
                    pool.submit(_handle, msg, requests, retries, backoff, observer)
                elif not lanes.take(msg, size):
                    small.submit(
                        _served_here, lanes, budget, size, msg, requests, retries, backoff, observer
                    )
    finally:
        stop.set()
        lanes.close()
        pool.shutdown(wait=False, cancel_futures=True)
        small.shutdown(wait=False, cancel_futures=True)


def _small_size(local: "str | None") -> "int | None":
    """The size of an upload small enough to go beside the others, else None (a file that
    cannot be measured is not small: it fails in its turn, with the error that says why)."""
    try:
        size = os.path.getsize(local) if local is not None else None
    except OSError:
        return None
    return size if size is not None and size <= _SMALL_BYTES else None


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return int(raw) if raw else default


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return float(raw) if raw else default


def _cleanup_upload_snapshots() -> None:
    prefix = os.environ.get("BARCA_UPLOAD_SNAPSHOT_PREFIX")
    if not prefix:
        return
    owned = Path(prefix)
    try:
        for entry in owned.parent.iterdir():
            if entry.name.lstrip(".").startswith(owned.name):
                entry.unlink(missing_ok=True)
    except OSError:
        # Dead-PID cleanup on the next worker startup remains the crash backstop.
        pass


def _leave() -> None:
    _storage.discard_staged()
    _cleanup_upload_snapshots()
    os._exit(0)


def _stop(signum, frame) -> None:
    """Asked to stop mid-transfer: leave no half-written temp file behind, then exit."""
    _storage.discard_staged()
    _cleanup_upload_snapshots()
    os._exit(128 + signum)


def main() -> int:
    # A lane talks to the helper that started it over an inherited socket, not to the
    # coordinator's.
    if _runtime.socket_path() is None and "--lane" not in sys.argv[1:]:
        print("BARCA_SOCKET not set", file=sys.stderr)
        return 1
    import argparse

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--inspection-cache")
    # A lane (`_Lane`): the number of the socket it inherits from the helper that started it.
    parser.add_argument("--lane", type=int)
    args = parser.parse_args()
    # What Ctrl-C means for the run is the coordinator's decision alone: it cancels the run
    # and stops this helper (SIGTERM). Acting on an interrupt here as well would end the
    # helper under a coordinator that is still waiting on it, and print a KeyboardInterrupt
    # traceback. The coordinator starts this process in a group of its own, which the
    # terminal's Ctrl-C does not reach; a SIGINT sent to it directly is ignored too.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    # Outside the terminal's foreground group, a write to the terminal (a warning on stderr)
    # would stop the process if the terminal is set to `tostop`. Ignored, the write goes
    # through.
    signal.signal(signal.SIGTTOU, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, _stop)
    # Deaf to Ctrl-C, so this process must notice by itself when the coordinator is gone.
    _lifeline.watch(on_gone=_leave)
    if args.lane is not None:
        sock = socket.socket(fileno=args.lane)
        processes = 1
    else:
        sock = _connect()
        if sock is None:
            return 0 if _lifeline.coordinator_gone() else 1
        processes = _env_int("BARCA_TRANSFER_PROCESSES", _default_processes())
    serve(
        sock,
        concurrency=_env_int("BARCA_TRANSFER_CONCURRENCY", _DEFAULT_CONCURRENCY),
        retries=_env_int("BARCA_TRANSFER_RETRIES", _DEFAULT_RETRIES),
        timeout=_env_float("BARCA_TRANSFER_TIMEOUT", _DEFAULT_TIMEOUT),
        inspection_cache=args.inspection_cache,
        processes=processes,
    )
    _runtime.disconnect()
    # Whatever was still in flight is abandoned (the coordinator disconnected, or an attempt
    # timed out): leave no temp file of it.
    _storage.discard_staged()
    _cleanup_upload_snapshots()
    # Exit without joining pool threads: a timed-out attempt may be stuck in
    # a network call that would otherwise keep the process alive.
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(0)


def _connect() -> "socket.socket | None":
    """The connection to the coordinator, or None when it cannot be made (said on stderr,
    unless the coordinator is gone)."""
    try:
        sock = _runtime.connect(role="transfer")
    except OSError as exc:
        # No socket to connect to. If the coordinator has gone (it failed, or was cancelled,
        # before it ever used this helper) there is nobody to tell: exit without a word.
        if _lifeline.coordinator_gone(wait=1.0):
            return None
        print(
            f"[barca] transfer helper: cannot reach the coordinator at "
            f"{_runtime.socket_path()}: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
        return None
    assert sock is not None
    return sock


if __name__ == "__main__":
    sys.exit(main())
