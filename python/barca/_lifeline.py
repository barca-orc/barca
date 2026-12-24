"""A helper process must not outlive the coordinator that started it.

The coordinator starts its helpers (`barca._transfer`, `barca._state`) deaf to Ctrl-C: what an
interrupt means for a run is the coordinator's decision, and it stops the helpers itself
(crates/barca-proc/src/helper_proc.rs). If the coordinator is killed outright, nobody is left
to stop them. So it hands each helper the read end of a pipe as stdin and keeps the write end.
When the coordinator is gone, however it went, the pipe reaches end-of-file: the helper removes
the temp files it was writing and exits, without a word.

Opt-in (`BARCA_LIFELINE=stdin`, set by the coordinator), so a helper run by hand or by a test
with a closed stdin is not affected.

A worker (`barca._worker`) has the same pipe and cannot watch it from a thread (`guard_worker`):
it is frozen with SIGSTOP while its `parallel()` branches run, threads and all, and the code of
a step is the user's, which a thread cannot stop. So a worker forks a guard, a second process
that only waits for the pipe to end and then stops the worker's process group.
"""

import os
import threading

# Set once the coordinator is known to be gone.
gone = threading.Event()

_PARENT = os.getppid()


def coordinator_gone(wait: float = 0.0) -> bool:
    """Whether the coordinator has exited: the lifeline closed, or this process was handed to
    another parent. `wait` gives the lifeline that long to say so."""
    return gone.wait(wait) or os.getppid() != _PARENT


def leave() -> None:
    """Exit now, quietly, leaving no half-written file behind."""
    from barca import _storage

    _storage.discard_staged()
    os._exit(0)


def watch(on_gone=leave) -> None:
    """Call `on_gone` (from a daemon thread) when the coordinator's end of stdin closes."""
    if os.environ.get("BARCA_LIFELINE") != "stdin":
        return

    def wait() -> None:
        try:
            while os.read(0, 4096):
                pass  # nothing is ever sent; only the end of the pipe matters
        except OSError:
            pass
        gone.set()
        on_gone()

    threading.Thread(target=wait, name="barca-lifeline", daemon=True).start()


# How long a worker's process group gets between SIGTERM and SIGKILL, as at a normal shutdown
# (`stop_workers` in crates/barca-engine/src/runtime/python.rs).
_GROUP_GRACE = 0.2


def guard_worker() -> None:
    """Fork the guard of this worker, and give the worker's stdin back to `/dev/null`.

    The guard holds the lifeline and nothing else. When the coordinator is gone, however it
    went, the guard stops the worker's process group the way the coordinator would have:
    SIGCONT (a worker frozen in `parallel()` cannot act on anything else), SIGTERM, and SIGKILL
    after `_GROUP_GRACE`. That reaches the step's code and the processes it started, unless
    they left the group (a session or a process group of their own).

    The guard is a member of the group it stops, and has no other way out: the coordinator
    signals the group when it stops a worker, at shutdown and when a worker has left by itself
    (`stop_workers`), which ends the guard before the lifeline closes. A group that still has
    a member cannot have its id reused for something else.

    Called before the worker has a thread, a socket or a module of the user's.
    """
    if os.environ.pop("BARCA_LIFELINE", None) != "stdin":
        return  # started by hand, by a test, or by a coordinator from before the lifeline
    worker = os.getpid()
    try:
        guard = os.fork()
    except OSError:
        guard = -1  # no process to spare: the worker runs unguarded, as it did before
    if guard == 0:
        try:
            _guard(worker)
        finally:
            os._exit(0)
    # A step that reads stdin gets end-of-file at once, as it did when stdin was `/dev/null`.
    null = os.open(os.devnull, os.O_RDONLY)
    os.dup2(null, 0)
    os.close(null)


def _guard(worker: int) -> None:
    """The guard process: wait for the coordinator to be gone, then stop the worker's group."""
    import signal
    import time

    # A process group that loses its last parent in the session while a member is stopped (a
    # worker frozen in `parallel()`, when the coordinator dies) is sent SIGHUP by the kernel.
    # The guard has work to do at that very moment.
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
    # Hold nothing of the worker's but the lifeline: its output would otherwise stay open for
    # as long as the guard lives.
    null = os.open(os.devnull, os.O_RDWR)
    os.dup2(null, 1)
    os.dup2(null, 2)
    try:
        open_fds = [int(name) for name in os.listdir("/dev/fd")]
    except (OSError, ValueError):
        open_fds = list(range(3, 256))
    for fd in open_fds:
        if fd > 2:
            try:
                os.close(fd)
            except OSError:
                pass
    try:
        while os.read(0, 4096):
            pass  # nothing is ever sent; only the end of the pipe matters
    except OSError:
        pass

    # The group is signalled only when it is the worker's own, which the guard, a member,
    # keeps from being anyone else's: a worker started in somebody's group (by hand, by a
    # test) is signalled alone, and only while it is still this process's parent.
    own_group = os.getpgrp() == worker

    def send(sig: int) -> None:
        for target, signal_it in ((own_group, os.killpg), (os.getppid() == worker, os.kill)):
            if target:
                try:
                    signal_it(worker, sig)
                except OSError:
                    pass

    # The guard is in the group it signals: it must outlast the SIGTERM to send the SIGKILL.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    send(signal.SIGCONT)
    send(signal.SIGTERM)
    time.sleep(_GROUP_GRACE)
    send(signal.SIGKILL)
