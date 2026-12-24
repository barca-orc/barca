"""A worker does not outlive its coordinator (#1352), with real processes.

A coordinator that is killed outright (`kill -9`, the OOM killer, a supervisor's grace period
running out) stops nobody. It therefore has a guard, one child process (`barca
__worker-guard`, `crates/barca-proc/src/worker_guard.rs`) that holds a pipe which ends with
the coordinator and is told the process group of every worker. When the pipe ends the guard
stops those groups: the step's code, the processes it started in that group, and a worker
frozen with SIGSTOP while its `parallel()` branches run.

Before the fix a worker went on with its step until the step returned (the sleeps below), and
a process the step had started went on after that.

The guard is the coordinator's child, and the coordinator reaps it. A guard that was a child
of its worker became a zombie nobody reaped where process 1 does not reap (a container whose
entrypoint is barca): `ZOMBIE` below is what makes one visible here.
"""

import json
import os
import shutil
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
GUARD_ARG = "__worker-guard"
ZOMBIE = "Z"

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
        "parent": os.getppid(),
        "group": os.getpgrp(),
        "pid": os.getpid(),
    }}


@task()
def nap():
    # Longer than the coordinator waits before it starts its guard.
    mark("worker.pid")
    time.sleep(3)
    return os.getpid()


@task()
def dies():
    mark("worker.pid")
    os._exit(3)
"""


def processes() -> list[tuple[int, int, int, str, str]]:
    """Every process: pid, parent, process group, state, command."""
    out = subprocess.run(
        ["ps", "-A", "-o", "pid=,ppid=,pgid=,stat=,command="],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    found = []
    for line in out.splitlines():
        fields = line.split(None, 4)
        if len(fields) >= 4:
            pid, parent, group, stat = fields[:4]
            found.append((int(pid), int(parent), int(group), stat, (fields[4:] or [""])[0]))
    return found


def state(pid: int) -> str:
    """The `ps` state of `pid`: empty when there is no such process, `Z...` for a zombie."""
    return subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False
    ).stdout.strip()


def running(pid: int) -> bool:
    """Whether `pid` is a process that still runs. A zombie does not: the orphan of a killed
    coordinator waits for process 1 to reap it (for ever, where process 1 does not), and
    holds nothing by then."""
    found = state(pid)
    return bool(found) and not found.startswith(ZOMBIE)


def stopped(pid: int) -> bool:
    return state(pid).startswith("T")


def group_members(pgid: int, *, zombies: bool = False) -> list[int]:
    """The running processes of process group `pgid`; with `zombies`, those in any state."""
    return [
        pid
        for pid, _parent, group, stat, _command in processes()
        if group == pgid and (zombies or not stat.startswith(ZOMBIE))
    ]


def children(parent: int) -> list[tuple[int, str, str]]:
    """The children of `parent` in any state: pid, state, command."""
    return [(pid, stat, command) for pid, of, _group, stat, command in processes() if of == parent]


def zombies_of(parent: int) -> list[tuple[int, str, str]]:
    """The children of `parent` that have exited and that it has not reaped."""
    return [child for child in children(parent) if child[1].startswith(ZOMBIE)]


def guards_of(parent: int) -> list[int]:
    """The guards `parent` has, in any state."""
    return [pid for pid, _stat, command in children(parent) if GUARD_ARG in command]


def the_guard_of(coordinator: int) -> int:
    """The one guard of a coordinator, which it starts half a second after its first worker
    (`START_DELAY` in `crates/barca-proc/src/worker_guard.rs`). It is running, and the
    coordinator has no child it has not reaped."""
    wait_until(lambda: guards_of(coordinator), "the coordinator to start its guard", timeout=PROMPT)
    guards = guards_of(coordinator)
    assert len(guards) == 1, children(coordinator)
    assert running(guards[0]), children(coordinator)
    assert zombies_of(coordinator) == []
    return guards[0]


def open_files(pid: int) -> dict[int, str] | None:
    """The descriptors `pid` holds, by number; `None` where this cannot be read."""
    proc = Path(f"/proc/{pid}/fd")
    if proc.is_dir():
        return {int(fd.name): os.readlink(fd) for fd in proc.iterdir()}
    if shutil.which("lsof") is None:
        return None
    out = subprocess.run(
        ["lsof", "-a", "-p", str(pid), "-d", "0-65535", "-F", "fn"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    files: dict[int, str] = {}
    fd = None
    for line in out.splitlines():
        if line.startswith("f") and line[1:].isdigit():
            fd = int(line[1:])
            files[fd] = ""
        elif line.startswith("n") and fd is not None:
            files[fd] = line[1:]
    return files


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
    """SIGKILL the coordinator, then wait until nothing runs in the process groups of
    `workers` (a worker, what its step started), none of `others` runs and the coordinator's
    guard is gone.

    Zombies are not counted here: what a killed coordinator leaves is an orphan, reaped by
    process 1 when process 1 reaps. That is the guard itself too, once: it has exited."""
    guard = the_guard_of(proc.pid)
    files = open_files(guard)
    if files is not None:
        # The pipe and nothing else: not the coordinator's output, its socket or its database.
        assert sorted(files) == [0, 1, 2], files
        assert files[1] == files[2] == "/dev/null", files
    proc.kill()
    proc.wait()

    def left() -> list[int]:
        groups = [pid for worker in workers for pid in group_members(worker)]
        return groups + [pid for pid in (*others, guard) if running(pid)]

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
    # The guard is the coordinator's, in a group of its own: not a member of the worker's.
    assert the_guard_of(proc.pid) not in group

    kill_and_wait(proc, [worker], (child,))

    assert not (project / "finished").exists()


def test_a_steps_child_that_ignores_sigterm_is_killed(project, reap):
    proc = start_run(project, "stubborn", reap)
    worker = read_pid(project, "worker.pid", proc)
    child = read_pid(project, "child.pid", proc)

    kill_and_wait(proc, [worker], (child,))


def test_a_worker_frozen_in_parallel_goes_with_its_branches(project, reap):
    """The branches run in workers started after the first one, one of them in place of the
    frozen caller: the one guard is told of each."""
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
    # A worker's stdin is `/dev/null`, and nothing tells it of a lifeline: it has none.
    assert seen["stdin"] == ""
    assert seen["lifeline"] is None
    assert seen["group"] == seen["pid"]
    # Nothing of the run is left, in any state: the coordinator reaped its worker and its
    # guard before it exited.
    assert group_members(seen["group"], zombies=True) == []
    assert guards_of(seen["parent"]) == []


def test_a_run_reaps_the_guard_it_started(project, reap):
    """A run that lasts longer than the guard's start delay has a guard, and has reaped it by
    the time it exits: where process 1 does not reap, a guard left to it stays a zombie."""
    proc = start_run(project, "nap", reap)
    worker = read_pid(project, "worker.pid", proc)
    guard = the_guard_of(proc.pid)
    assert proc.wait(timeout=RUN) == 0
    assert state(guard) == "", state(guard)
    assert group_members(worker, zombies=True) == []


def test_a_worker_that_exits_by_itself_leaves_nothing(project):
    result = barca(project, "run", "dies", "pipeline.py")
    assert result.returncode == 1, result.stderr
    worker = int((project / "worker.pid").read_text())
    assert group_members(worker, zombies=True) == []


def test_sigterm_and_ctrl_c_stop_a_run_as_before(project, reap):
    """The coordinator's own stop is unchanged: 130, and nothing left, the guard included."""
    for sig in (signal.SIGINT, signal.SIGTERM):
        for name in ("worker.pid", "child.pid"):
            (project / name).unlink(missing_ok=True)
        proc = start_run(project, "slow", reap)
        worker = read_pid(project, "worker.pid", proc)
        child = read_pid(project, "child.pid", proc)
        guard = the_guard_of(proc.pid)
        proc.send_signal(sig)
        assert proc.wait(timeout=RUN) == 130
        wait_until(lambda: not running(child), "the step's child to be gone", timeout=PROMPT)
        assert group_members(worker) == []
        # Reaped by the coordinator before it exited: where process 1 does not reap, a guard
        # the coordinator left behind would be a zombie from here on.
        assert state(guard) == "", (sig, state(guard))


def test_a_server_has_one_guard_for_all_its_runs_and_reaps_what_it_starts(project, serve):
    server = serve("--no-schedule")
    assert guards_of(server.proc.pid) == [], "a server that has run nothing has a guard"
    # The first run that starts later than the delay after the server's first worker brings
    # the guard, and it stays for the runs after it.
    server.finished(server.submit("pipeline.py:nap")["run_id"])
    guard = the_guard_of(server.proc.pid)
    before = sorted(children(server.proc.pid))
    for _ in range(5):
        run_id = server.submit("pipeline.py:quick")["run_id"]
        assert server.finished(run_id)["run"]["status"] == "success"
        assert zombies_of(server.proc.pid) == []
    # A worker that exits in the middle of its step, too.
    run_id = server.submit("pipeline.py:dies")["run_id"]
    assert server.finished(run_id)["run"]["status"] == "failed"
    wait_until(
        lambda: sorted(children(server.proc.pid)) == before,
        "the server to have the children it had after its first run",
        timeout=PROMPT,
    )
    assert the_guard_of(server.proc.pid) == guard

    assert server.stop() == 0
    assert state(guard) == "", state(guard)


def test_a_server_whose_guard_was_killed_starts_another_with_its_next_run(project, serve, reap):
    """Stated limit: with its guard gone, the workers of a coordinator that is killed go on,
    as they did before there was a guard. The next worker the coordinator starts brings a new
    guard, which is told of every worker that is still there."""
    server = serve("--no-schedule")
    server.finished(server.submit("pipeline.py:nap")["run_id"])
    first = the_guard_of(server.proc.pid)
    (project / "worker.pid").unlink()
    os.kill(first, signal.SIGKILL)

    server.submit("pipeline.py:slow")
    worker = read_pid(project, "worker.pid", server.proc)
    child = read_pid(project, "child.pid", server.proc)
    second = the_guard_of(server.proc.pid)
    assert second != first

    kill_and_wait(server.proc, [worker], (child,))


@pytest.mark.skipif(sys.platform != "linux", reason="PR_SET_CHILD_SUBREAPER is Linux's")
def test_a_run_hands_no_process_to_whoever_adopts_its_orphans(project):
    """A process barca started and did not reap is handed to the nearest subreaper when barca
    exits. With this test's helper as that subreaper, nothing may arrive: not a worker, and
    not the guard (the last run is long enough to start one), which exits at the same moment
    as its coordinator."""
    adopter = """
import ctypes, os, subprocess, sys, time
PR_SET_CHILD_SUBREAPER = 36
assert ctypes.CDLL(None, use_errno=True).prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) == 0
for task in ("quick", "dies", "nap"):
    subprocess.run([sys.argv[1], "run", task, "pipeline.py"], stdin=subprocess.DEVNULL,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
time.sleep(1)
try:
    pid, status = os.waitpid(-1, os.WNOHANG)
except ChildProcessError:
    pid = 0
print(pid)
"""
    result = subprocess.run(
        [sys.executable, "-c", adopter, _find_binary()],
        cwd=project,
        env=clean_env(),
        capture_output=True,
        text=True,
        check=False,
        timeout=RUN,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "0", "barca left a process it had started to its parent"


# ─── The guard by itself ──────────────────────────────────────────────────────

LEADER = """
import os, subprocess, sys, time
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
print(os.getpid(), child.pid, flush=True)
while not (sys.argv[1:] and os.path.exists(sys.argv[1])):
    time.sleep(0.01)
"""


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


def start_group(started, *args: str) -> tuple[subprocess.Popen, int]:
    """A process that leads a group of its own, as a worker does, and a child in that group:
    the leader (its pid is the group's id) and the child's pid."""
    procs, pids = started
    proc = subprocess.Popen(
        [sys.executable, "-c", LEADER, *args],
        env=clean_env(),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        text=True,
        process_group=0,
    )
    procs.append(proc)
    assert proc.stdout is not None
    pid, child = map(int, proc.stdout.readline().split())
    assert pid == proc.pid
    pids.append(child)
    return proc, child


def start_guard(started) -> subprocess.Popen:
    """The guard, with this test as its coordinator."""
    procs, _pids = started
    guard = subprocess.Popen(
        [_find_binary(), GUARD_ARG],
        env=clean_env(),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    procs.append(guard)
    return guard


def tell(guard: subprocess.Popen, *lines: str) -> None:
    assert guard.stdin is not None
    guard.stdin.write("".join(f"{line}\n" for line in lines).encode())
    guard.stdin.flush()


def test_the_guard_stops_the_groups_it_was_told_when_its_pipe_ends(started):
    kept, kept_child = start_group(started)
    forgotten, forgotten_child = start_group(started)
    guard = start_guard(started)
    tell(guard, f"+{kept.pid}", f"+{forgotten.pid}", f"-{forgotten.pid}")
    time.sleep(0.5)
    assert guard.poll() is None and kept.poll() is None, "the guard acted before its pipe ended"

    assert guard.stdin is not None
    guard.stdin.close()
    assert kept.wait(timeout=PROMPT) == -signal.SIGTERM
    wait_until(lambda: group_members(kept.pid) == [], "the group to be empty", timeout=PROMPT)
    # It says nothing, and exits by itself once the groups are gone.
    assert guard.wait(timeout=PROMPT) == 0
    assert guard.stdout is not None and guard.stderr is not None
    assert guard.stdout.read() == b"" and guard.stderr.read() == b""
    # A group it was told to forget is not its to stop.
    assert forgotten.poll() is None and running(forgotten_child)
    assert not running(kept_child)


def test_the_guard_is_ended_by_its_pipe_alone_and_signals_no_group_it_was_not_told(started):
    """Nothing but the end of the pipe makes the guard act or leave: not a signal sent to it,
    not being stopped and continued, not a line that names no worker (a group id of 0 or 1,
    or below, would reach this test and every process of the user)."""
    proc, child = start_group(started)
    guard = start_guard(started)
    tell(guard, "+0", "+1", "+-1", f"+-{proc.pid}", "nonsense", f"{proc.pid}", f"-{proc.pid}")
    time.sleep(0.5)  # it says nothing when it is ready: let it start
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGQUIT):
        guard.send_signal(sig)
    guard.send_signal(signal.SIGSTOP)
    wait_until(lambda: stopped(guard.pid), "the guard to be stopped", timeout=PROMPT)
    guard.send_signal(signal.SIGCONT)
    time.sleep(0.5)
    assert guard.poll() is None, "a signal ended the guard"
    assert proc.poll() is None and running(child)

    assert guard.stdin is not None
    guard.stdin.close()
    assert guard.wait(timeout=PROMPT) == 0
    time.sleep(0.5)  # past the guard's SIGKILL, had it had anything to stop
    assert proc.poll() is None and running(child)


def test_the_guard_stops_what_is_left_of_a_group_whose_leader_has_exited(started, tmp_path):
    """A worker that exits by itself is forgotten when the coordinator finds it gone and stops
    its group. If the coordinator is killed before it does, the guard still stops what the
    step left in that group."""
    leave = tmp_path / "leave"
    proc, child = start_group(started, str(leave))
    guard = start_guard(started)
    tell(guard, f"+{proc.pid}")
    leave.touch()
    # Exited and not reaped, as a worker the coordinator has not looked at yet: its pid, the
    # group's id, is not free to be anybody else's.
    wait_until(lambda: state(proc.pid).startswith(ZOMBIE), "the leader to exit", timeout=PROMPT)
    assert running(child)

    assert guard.stdin is not None
    guard.stdin.close()
    wait_until(lambda: not running(child), "the group to be empty", timeout=PROMPT)
    assert guard.wait(timeout=PROMPT) == 0
    assert proc.wait(timeout=PROMPT) == 0
