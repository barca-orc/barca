"""The transfer helper's open requests: each gets exactly one reply, from its worker thread or
from the watchdog when an attempt runs past the timeout (see barca._transfer)."""

import threading
import time

from barca import _runtime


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
        # id -> the request, for the ones that can be sent ahead of their turn (`ahead`),
        # until a thread takes them (`take`).
        self._queued: dict[int, dict] = {}
        # Taken by a thread and not yet resolved.
        self._taken: set[int] = set()

    def accept(self, req_id: int) -> None:
        with self._lock:
            self._open.add(req_id)

    def movable(self, msg: dict) -> None:
        """`msg`, accepted and about to be queued in this process, may be served ahead of
        its turn (`ahead`): it is kept until a thread takes it."""
        with self._lock:
            if msg["id"] in self._open and msg["id"] not in self._taken:
                self._queued[msg["id"]] = msg

    def take(self, req_id: int) -> bool:
        """Whether the calling thread is the one that serves the request: the first to ask,
        of the thread whose turn it is in its queue and the one that serves it ahead of its
        turn. False when it is resolved already too."""
        with self._lock:
            if req_id not in self._open or req_id in self._taken:
                return False
            self._taken.add(req_id)
            self._queued.pop(req_id, None)
            return True

    def ahead(self, req_id: int) -> "dict | None":
        """The request to serve ahead of its turn, if no thread has taken it yet (and it was
        queued as movable in this process)."""
        with self._lock:
            return self._queued.get(req_id)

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
            self._queued.pop(req_id, None)
            self._taken.discard(req_id)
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
            self._queued.clear()
            self._taken.clear()
            self._idle.notify_all()


def _send(reply: dict) -> None:
    try:
        _runtime.send_message(reply)
    except OSError:
        pass  # coordinator is gone; nothing to report to


def _watchdog(requests: _Requests, stop: threading.Event) -> None:
    assert requests.timeout is not None
    tick = min(1.0, max(requests.timeout / 4, 0.02))
    while not stop.wait(tick):
        requests.expire()
