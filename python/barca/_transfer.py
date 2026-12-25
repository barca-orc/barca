"""Artifact transfer helper — moves artifact files between local disk and the store.

Spawned once per run by the Rust coordinator (crates/barca-store/src/transfer/)
when the artifact store is not the local artifact directory. Workers only ever
read and write local files; this process uploads finished artifacts in the
background and fetches cached artifacts from other machines, so object-store
latency never sits on a step's critical path.

Protocol: the coordinator's Unix socket (BARCA_SOCKET), length-prefixed JSON
frames as in barca._runtime. Requests may be in flight concurrently; each
reply carries the request id.

  → {"type": "put", "id", "local", "remote"}    upload local → remote
       optional "earlier": true for a result an earlier run left pending (#1323). A large one
       waits in a queue of its own (`_earlier_concurrency`), so it is never in front of a
       fetch or an upload of the run that started this helper; a small one goes with the
       other small uploads, in the order it arrived.
  → {"type": "first", "ids": [id, ...]}         send these "earlier" puts next (#1364)
       A command on this machine waits for them: each one no thread has started is sent
       now, ahead of the puts queued before it, by threads of their own (`_FIRST_CONCURRENCY`
       at a time). One that has started, has its reply or is not known is left as it is.
       No reply of its own: each put still gets exactly one.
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

import os
import signal
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from barca import _lifeline, _runtime, _storage
from barca._artifacts import _pin_file

# Patch `_LANE_BACKLOG` and `_send` in the module that reads them, not here.
from barca._transfer_lanes import _LANE_BACKLOG, _LANE_BYTES, _Lane, _Lanes  # noqa: F401
from barca._transfer_requests import _Requests, _send, _watchdog  # noqa: F401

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
# Uploads sent ahead of their turn (`first`) at once. They wait for neither the small
# uploads' budget of bytes nor the queue of large earlier uploads.
_FIRST_CONCURRENCY = 4
# How many processes may share the small uploads (`_Lanes`), this one included.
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


def _handle(msg: dict, requests: _Requests, retries: int, backoff: float, observer=None) -> None:
    req_id = msg["id"]
    if not requests.take(req_id):
        return  # served ahead of its turn (`first`), or resolved already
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


def _served_here(lanes: _Lanes, *args) -> None:
    try:
        _handle_small(*args)
    finally:
        lanes.done_here()


def _default_processes() -> int:
    """Up to `_MAX_PROCESSES`, and no more than a quarter of the machine's cores."""
    return max(1, min(_MAX_PROCESSES, (os.cpu_count() or 1) // 4))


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
    large = max(1, concurrency) + _earlier_concurrency(concurrency) + _FIRST_CONCURRENCY
    _storage.want_connections(_SMALL_CONCURRENCY + large * _storage.S3_CONCURRENCY)
    requests = _Requests(timeout)
    stop = threading.Event()
    if timeout is not None:
        threading.Thread(
            target=_watchdog, args=(requests, stop), name="barca-xfer-watchdog", daemon=True
        ).start()
    pool = ThreadPoolExecutor(max_workers=max(1, concurrency), thread_name_prefix="barca-xfer")
    # Large uploads an earlier run left pending (#1323): beside the run's transfers, not in
    # their queue, where a backlog of them would stand in front of a fetch a step waits for.
    earlier = ThreadPoolExecutor(
        max_workers=_earlier_concurrency(concurrency), thread_name_prefix="barca-xfer-earlier"
    )
    small = ThreadPoolExecutor(
        max_workers=_SMALL_CONCURRENCY, thread_name_prefix="barca-xfer-small"
    )
    # Earlier uploads a command waits for (`first`): ahead of the others, whatever their size.
    first = ThreadPoolExecutor(
        max_workers=_FIRST_CONCURRENCY, thread_name_prefix="barca-xfer-first"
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
            if kind == "first":
                # The thread whose turn it is finds the request taken and leaves it. A put
                # another process has (`_Lanes`) is that process's to move.
                for req_id in msg.get("ids", ()):
                    queued = requests.ahead(req_id)
                    if queued is not None:
                        first.submit(_handle, queued, requests, retries, backoff, observer)
                lanes.tell(msg)
                continue
            if kind in ("put", "get", "probe", "stat"):
                requests.accept(msg["id"])
                size = _small_size(msg.get("local")) if kind == "put" else None
                left_earlier = kind == "put" and msg.get("earlier")
                if size is None:
                    if left_earlier:
                        requests.movable(msg)
                    queue = earlier if left_earlier else pool
                    queue.submit(_handle, msg, requests, retries, backoff, observer)
                elif not lanes.take(msg, size):
                    if left_earlier:
                        requests.movable(msg)
                    small.submit(
                        _served_here, lanes, budget, size, msg, requests, retries, backoff, observer
                    )
    finally:
        stop.set()
        lanes.close()
        pool.shutdown(wait=False, cancel_futures=True)
        earlier.shutdown(wait=False, cancel_futures=True)
        small.shutdown(wait=False, cancel_futures=True)
        first.shutdown(wait=False, cancel_futures=True)


def _earlier_concurrency(concurrency: int) -> int:
    """How many large uploads left by earlier runs go at once: half of `concurrency`, at
    least one. They share the connection to the store with the run's own transfers."""
    return max(1, concurrency // 2)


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
