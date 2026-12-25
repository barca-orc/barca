"""The transfer helper's other processes (`--lane`), which share its small uploads, and the
frames they exchange with it over a socket pair (see barca._transfer)."""

import json
import os
import socket
import struct
import subprocess
import sys
import threading

from barca._transfer_requests import _Requests

# One Python process signs and sends about a thousand requests a second, on fsspec's one
# event loop, however many are in flight. When more uploads of up to `_LANE_BYTES` than
# `_LANE_BACKLOG` are waiting in every process, the helper starts another process of itself (a
# lane, `--lane`) and shares them out, up to `BARCA_TRANSFER_PROCESSES` processes in all
# (`_default_processes`). A lane holds at most `_SMALL_CONCURRENCY * _LANE_BYTES` bytes in
# flight (16 MiB), so the bound on memory grows by that much per lane; uploads another
# command waits for (`first`) go on up to 4 threads beside these, 1 MiB more.
_LANE_BYTES = 256 * 1024
_LANE_BACKLOG = 512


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

    def tell(self, msg: dict) -> None:
        """Pass on a request that has no reply (`first`)."""
        try:
            with self._send:
                _send_frame(self._sock, msg)
        except OSError:
            pass  # the lane is gone: what it had is answered as failed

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

    def tell(self, msg: dict) -> None:
        """Pass a request that has no reply (`first`) on to every other process: the one
        that has a put it names serves it ahead of its turn, the others know none of them."""
        for lane in self._lanes:
            if lane.alive:
                lane.tell(msg)

    def close(self) -> None:
        for lane in self._lanes:
            lane.close()
