"""A worker does not outlive its coordinator (#1352), with real processes.

A coordinator that is killed outright (`kill -9`, the OOM killer, a supervisor's grace period
running out) stops nobody. Each worker therefore has a lifeline, a pipe that ends with the
coordinator, and a guard process that stops the worker's process group when it does
(`barca._lifeline.guard_worker`): the step's code, the processes it started in that group, and
a worker frozen with SIGSTOP while its `parallel()` branches run.

Before the fix a worker went on with its step until the step returned (the sleeps below), and
a process the step had started went on after that.
"""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from barca.api import _find_binary

from .helpers import RUN, barca, clean_env, wait_until

# How long after the coordinator's death everything must be gone. Measured: under 0.1 s for a
# worker that acts on SIGTERM, 0.2 s more for one that ignores it. Generous for a loaded
# machine, and far below the steps' own length.
PROMPT = 5
STEP_SECONDS = 120

PIPELINE = f"""
import os
import subprocess
import sys
import time
from functools import partial
from pathlib import Path

from barca import parallel, task

SLEEP = [sys.executable, "-c", "import time; time.sleep({STEP_SECONDS})"]
DEAF = [
    sys.executable,
    "-c",
    "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
    "print('deaf', flush=True); time.sleep({STEP_SECONDS})",
]
HUP_DEAF = [
    sys.executable,
    "-c",
    "import signal, time; signal.signal(signal.SIGHUP, signal.SIG_IGN); "
    "print('deaf', flush=True); time.sleep({STEP_SECONDS})",
]


def mark(name, pid=None):
    Path(name + ".tmp").write_text(str(pid or os.getpid()))
    os.replace(name + ".tmp", name)


@task()
def slow():
    mark("child.pid", subprocess.Popen(SLEEP).pid)
    mark("worker.pid")
    time.sleep({STEP_SECONDS})
    mark("finished")


@task()
def stubborn():
    child = subprocess.Popen(DEAF, stdout=subprocess.PIPE)
    child.stdout.readline()  # it ignores SIGTERM from here on
    mark("child.pid", child.pid)
    mark("worker.pid")
    time.sleep({STEP_SECONDS})
    mark("finished")


@task()
def detached():
    mark("child.pid", subprocess.Popen(SLEEP, start_new_session=True).pid)
    mark("worker.pid")
    time.sleep({STEP_SECONDS})


@task()
def branch(i: int) -> int:
    mark(f"branch-{{i}}.pid")
    time.sleep({STEP_SECONDS})
    mark("finished")
    return i


@task()
def fan():
    # In the caller's group, and deaf to the SIGHUP the kernel sends a group that is orphaned
    # with a stopped member: only the guard ends it.
    child = subprocess.Popen(HUP_DEAF, stdout=subprocess.PIPE)
    child.stdout.readline()
    mark("child.pid", child.pid)
    mark("worker.pid")
    return parallel(partial(branch, 1), partial(branch, 2))


@task()
def quick():
    return {{
        "stdin": sys.stdin.read(),
        "lifeline": os.environ.get("BARCA_LIFELINE"),
        "group": os.getpgrp(),
        "pid": os.getpid(),
    }}


@task()
def dies():
    mark("worker.pid")
    os._exit(3)
"""


def running(pid: int) -> bool:
    """Whether `pid` is a process that still runs. A zombie does not: an orphan may wait a
    moment for init to reap it, and holds nothing by then."""
    out = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False
    ).stdout.strip()
    return bool(out) and not out.startswith("Z")


def stopped(pid: int) -> bool:
    out = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False
    ).stdout.strip()
    return out.startswith("T")


def group_members(pgid: int) -> list[int]:
    """The running processes of process group `pgid`."""
    out = subprocess.run(
        ["ps", "-A", "-o", "pid=,pgid=,stat="], capture_output=True, text=True, check=False
    ).stdout
    members = []
    for line in out.splitlines():
        pid, group, stat = line.split()[:3]
        if int(group) == pgid and not stat.startswith("Z"):
            members.append(int(pid))
    return members


def read_pid(project: Path, name: str, proc: subprocess.Popen | None = None) -> int:
    path = project / name
    wait_until(path.exists, f"the step to write {name}", proc=proc)
    return int(path.read_text())


@pytest.fixture()
def reap(project):
    """Whatever a test leaves behind is killed, also when it fails: every pid a step wrote
    and every process the test started."""
    started: list[subprocess.Popen] = []
    yield started
    for proc in started:
        if proc.poll() is None:
            proc.kill()
        proc.wait()
    for path in project.glob("*.pid"):
        pid = int(path.read_text())
        for sig in (signal.SIGCONT, signal.SIGKILL):
            try:
                os.kill(pid, sig)
            except OSError:
                pass


def start_run(project: Path, task: str, reap: list) -> subprocess.Popen:
    """`barca run <task>` as a job of its own, as a shell starts one."""
    proc = subprocess.Popen(
        [_find_binary(), "run", task, "pipeline.py"],
        cwd=project,
        env=clean_env(),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    reap.append(proc)
    return proc


def kill_and_wait(proc: subprocess.Popen, workers: list[int], others: tuple[int, ...] = ()):
    """SIGKILL the coordinator, then wait until the process groups of `workers` (a worker, its
    guard, what its step started) are empty and none of `others` runs."""
    proc.kill()
    proc.wait()

    def left() -> list[int]:
        groups = [pid for worker in workers for pid in group_members(worker)]
        return groups + [pid for pid in others if running(pid)]

    wait_until(
        lambda: not left(),
        "the killed coordinator's processes to be gone",
        timeout=PROMPT,
        interval=0.01,
    )


def test_a_killed_run_takes_its_worker_and_the_steps_child_with_it(project, reap):
    proc = start_run(project, "slow", reap)
    worker = read_pid(project, "worker.pid", proc)
    child = read_pid(project, "child.pid", proc)
    group = group_members(worker)
    assert worker in group and child in group

    kill_and_wait(proc, [worker], (child,))

    assert not (project / "finished").exists()


def test_a_steps_child_that_ignores_sigterm_is_killed(project, reap):
    proc = start_run(project, "stubborn", reap)
    worker = read_pid(project, "worker.pid", proc)
    child = read_pid(project, "child.pid", proc)

    kill_and_wait(proc, [worker], (child,))


def test_a_worker_frozen_in_parallel_goes_with_its_branches(project, reap):
    proc = start_run(project, "fan", reap)
    caller = read_pid(project, "worker.pid", proc)
    child = read_pid(project, "child.pid", proc)
    branches = [read_pid(project, f"branch-{i}.pid", proc) for i in (1, 2)]
    wait_until(lambda: stopped(caller), "the caller to be frozen for its branches", proc=proc)

    kill_and_wait(proc, [caller, *branches], (child,))

    assert not (project / "finished").exists()


def test_a_process_the_step_started_in_its_own_session_is_not_reached(project, reap):
    """The stated limit: the guard signals the worker's process group, and a process that
    left it (`start_new_session=True`, a daemon) is not in it."""
    proc = start_run(project, "detached", reap)
    worker = read_pid(project, "worker.pid", proc)
    child = read_pid(project, "child.pid", proc)

    kill_and_wait(proc, [worker])

    assert running(child)


def test_a_killed_server_takes_its_workers_with_it(project, serve, reap):
    server = serve("--no-schedule")
    server.submit("pipeline.py:slow")
    worker = read_pid(project, "worker.pid", server.proc)
    child = read_pid(project, "child.pid", server.proc)

    kill_and_wait(server.proc, [worker], (child,))

    assert not (project / "finished").exists()


def test_a_normal_run_leaves_no_guard_and_a_step_reads_an_empty_stdin(project):
    result = barca(project, "run", "quick", "pipeline.py")
    assert result.returncode == 0, result.stderr
    seen = json.loads(result.stdout)["final_output"]
    # The lifeline is the worker's stdin when it starts; a step sees `/dev/null`, as before,
    # and the variable is not handed on to what the step starts.
    assert seen["stdin"] == ""
    assert seen["lifeline"] is None
    assert seen["group"] == seen["pid"]
    assert group_members(seen["group"]) == []


def test_a_worker_that_exits_by_itself_leaves_no_guard(project):
    result = barca(project, "run", "dies", "pipeline.py")
    assert result.returncode == 1, result.stderr
    worker = int((project / "worker.pid").read_text())
    assert group_members(worker) == []


def test_sigterm_and_ctrl_c_stop_a_run_as_before(project, reap):
    """The coordinator's own stop is unchanged: 130, and nothing left."""
    for sig in (signal.SIGINT, signal.SIGTERM):
        for name in ("worker.pid", "child.pid"):
            (project / name).unlink(missing_ok=True)
        proc = start_run(project, "slow", reap)
        worker = read_pid(project, "worker.pid", proc)
        child = read_pid(project, "child.pid", proc)
        proc.send_signal(sig)
        assert proc.wait(timeout=RUN) == 130
        wait_until(lambda: not running(child), "the step's child to be gone", timeout=PROMPT)
        assert group_members(worker) == []


# ─── The guard by itself ──────────────────────────────────────────────────────

GUARDED = """
import os, subprocess, sys, time
from barca import _lifeline

_lifeline.guard_worker()
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
print(os.getpid(), child.pid, flush=True)
while not (sys.argv[1:] and os.path.exists(sys.argv[1])):
    time.sleep(0.01)
assert sys.stdin.read() == ""  # /dev/null by now
"""


def start_guarded(reap: list, *args: str, own_group: bool) -> tuple[subprocess.Popen, int, int]:
    proc = subprocess.Popen(
        [sys.executable, "-c", GUARDED, *args],
        env=clean_env(BARCA_LIFELINE="stdin"),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        process_group=0 if own_group else None,
    )
    reap.append(proc)
    assert proc.stdout is not None
    pid, child = map(int, proc.stdout.readline().split())
    return proc, pid, child


@pytest.fixture()
def started():
    procs: list[subprocess.Popen] = []
    pids: list[int] = []
    yield procs, pids
    for proc in procs:
        if proc.poll() is None:
            proc.kill()
        proc.wait()
    for pid in pids:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


def test_the_guard_stops_the_group_when_the_lifeline_closes(started):
    procs, pids = started
    proc, pid, child = start_guarded(procs, own_group=True)
    pids.append(child)
    assert proc.stdin is not None
    proc.stdin.close()
    # SIGTERM is not handled in this script; a worker exits 0 on it (`exit_on_sigterm`).
    assert proc.wait(timeout=PROMPT) == -signal.SIGTERM
    wait_until(lambda: group_members(pid) == [], "the group to be empty", timeout=PROMPT)


def test_the_guard_stops_only_the_worker_when_the_worker_leads_no_group(started):
    """A worker somebody starts with a lifeline and without a group of its own: the guard
    must not signal a group that holds whoever started it (here, pytest)."""
    procs, pids = started
    proc, _pid, child = start_guarded(procs, own_group=False)
    pids.append(child)
    assert proc.stdin is not None
    proc.stdin.close()
    proc.wait(timeout=PROMPT)
    time.sleep(0.5)  # past the guard's SIGKILL
    assert running(child)


def test_a_guard_whose_worker_left_still_stops_what_the_step_started(started, tmp_path):
    """A worker that exits by itself leaves its guard to the coordinator, which signals the
    group when it sees the worker gone. If the coordinator is killed before it does, the guard
    is still there for the rest of the group."""
    procs, pids = started
    leave = tmp_path / "leave"
    proc, pid, child = start_guarded(procs, str(leave), own_group=True)
    pids.append(child)
    leave.touch()
    assert proc.wait(timeout=PROMPT) == 0
    assert running(child)
    assert proc.stdin is not None
    proc.stdin.close()
    wait_until(lambda: group_members(pid) == [], "the group to be empty", timeout=PROMPT)
