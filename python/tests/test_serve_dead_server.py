"""What a `barca serve` makes of the run queue it finds at startup (#1324).

A server that was killed (SIGKILL, a host that stopped it and then lost it) leaves its queue in
the metadata DB. The next server on the project ends the run that was executing `interrupted`
and starts the queued ones, so a schedule is held back by one of them only until it has run.
A server that is still alive is not a predecessor: a second server started beside it leaves
its queue alone.

Every test runs real servers with one run slot (`--max-runs 1`), as in the report.
"""

import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from barca.api import _find_binary

from .helpers import RUN, barca, clean_env, free_port, wait_until
from .served import Serve

# Every step waits for its `release-<name>` file, so a test decides what is executing when
# the server dies. `<name>.starts` counts the executions that began, whoever ran them, and
# `<name>.pids` names the workers that ran them.
PIPELINE = """
import os
import time
from pathlib import Path

from barca import task, Schedule


def hold(name):
    with open(f"{name}.pids", "a") as f:
        f.write(f"{os.getpid()}\\n")
    with open(f"{name}.starts", "a") as f:
        f.write("start\\n")
    deadline = time.time() + 120
    while not Path(f"release-{name}").exists() and time.time() < deadline:
        time.sleep(0.05)


@task(freshness=Schedule("* * * * * *"))
def a() -> None:
    hold("a")


@task(freshness=Schedule("* * * * * *"))
def b() -> None:
    hold("b")


@task()
def long() -> None:
    hold("long")


@task()
def one() -> None:
    hold("one")
"""

NODES = ("a", "b")
STEPS = (*NODES, "long", "one")


def _env() -> dict[str, str]:
    return clean_env(BARCA_POOL_SIZE="2")


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


@pytest.fixture()
def project(tmp_path):
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    (tmp_path / "barca.toml").write_text("")
    yield tmp_path
    # A killed server's workers are stopped by its guard (#1352). End every step anyway,
    # and leave none of those workers behind.
    workers = set()
    for name in STEPS:
        (tmp_path / f"release-{name}").touch()
        pids = tmp_path / f"{name}.pids"
        if pids.exists():
            workers.update(int(pid) for pid in pids.read_text().split())
    wait_until(lambda: not any(_alive(pid) for pid in workers), "the workers to exit")


@pytest.fixture()
def serve(project, serve):
    """Start a server with one run slot; the same port each time, as a restarted service has."""
    port = free_port()

    def start(*args: str, same_port: bool = True) -> Serve:
        return serve("--max-runs", "1", *args, port=port if same_port else None, env=_env())

    return start


def started(project: Path, name: str) -> int:
    path = project / f"{name}.starts"
    return len(path.read_text().splitlines()) if path.exists() else 0


def queue(server: Serve) -> dict:
    return server.request("GET", "/queue")[1]


def status(server: Serve, run_id: str) -> str:
    return server.request("GET", f"/runs/{run_id}")[1]["run"]["status"]


def node_of(entry: dict) -> str:
    return entry["schedule_id"].rsplit(":", 1)[1]


def one_running_one_queued(server: Serve, project: Path):
    """Wait until one scheduled node's run is executing its step and the other's waits behind
    it; `(node, run id)` of each."""

    def settled():
        view = queue(server)
        if len(view["running"]) != 1 or len(view["queued"]) != 1:
            return None
        running, waiting = view["running"][0], view["queued"][0]
        if started(project, node_of(running)) != 1:
            return None
        return (node_of(running), running["run_id"]), (node_of(waiting), waiting["run_id"])

    return wait_until(settled, "one scheduled run executing and one queued")


def stopped(pid: int) -> bool:
    state = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True
    ).stdout
    return "T" in state


def fired(server: Serve, node: str) -> bool:
    """Whether this server started a run of `node` on its own: at catch-up or on a tick."""
    return bool(re.search(rf"(catch-up|scheduled) run pipeline\.py:{node} → ", server.stderr))


@pytest.mark.parametrize("how", ["killed", "stopped_then_killed"])
def test_a_dead_servers_runs_do_not_hold_its_schedules_back(project, serve, how):
    first = serve()
    (running, running_id), (waiting, waiting_id) = one_running_one_queued(first, project)
    if how == "stopped_then_killed":
        # A server that stops answering before it is lost (a host that suspends it).
        first.send(signal.SIGSTOP)
        wait_until(lambda: stopped(first.proc.pid), "the server to stop")
    first.kill()

    second = serve()
    log = second.stderr
    assert f"run {running_id} was interrupted when the server last stopped" in log, log
    assert "[barca] resuming 1 queued run" in log, log
    # The run that was executing ended with its server; the queued one is this server's now
    # and is the one executing.
    assert status(second, running_id) == "interrupted"
    wait_until(lambda: started(project, waiting) == 1, "the resumed run to start")
    view = queue(second)
    assert [r["run_id"] for r in view["running"]] == [waiting_id], view
    assert running_id not in [r["run_id"] for r in view["queued"]], view

    for name in NODES:
        (project / f"release-{name}").touch()
    assert second.finished(waiting_id)["run"]["status"] == "success"
    # Neither node stays held back: the interrupted run's node runs again (its dead run
    # started it once), and both schedules go on firing here.
    wait_until(lambda: started(project, running) >= 2, "the interrupted node to run again")
    wait_until(lambda: all(fired(second, n) for n in NODES), "both schedules to fire again")
    assert status(second, running_id) == "interrupted"


def test_a_resumed_run_holds_back_only_scheduled_runs_and_can_be_cancelled(project, serve):
    """The neighbours of a resumed run that has not ended: a run someone asks for of the same
    node starts beside it, and cancelling it lets the scheduled run queued behind it start."""
    first = serve()
    (running, _), (waiting, waiting_id) = one_running_one_queued(first, project)
    first.kill()

    second = serve()
    wait_until(lambda: started(project, waiting) == 1, "the resumed run to start")
    # The interrupted run's node is not in flight: its schedule queues a run behind the
    # resumed one, which holds the only slot.
    behind = wait_until(
        lambda: [r for r in queue(second)["queued"] if node_of(r) == running],
        "a scheduled run of the interrupted node to queue",
    )[0]["run_id"]
    assert started(project, running) == 1, "only the dead server started it so far"

    asked = second.submit(waiting)
    wait_until(lambda: started(project, waiting) == 2, "the requested run to start")
    assert status(second, asked["run_id"]) == "running"

    cancelled = subprocess.run(
        [_find_binary(), "cancel", waiting_id, "--server", second.url, "--json"],
        cwd=project,
        env=_env(),
        capture_output=True,
        text=True,
        timeout=RUN,
    )
    assert cancelled.returncode == 0, cancelled.stderr
    assert second.finished(waiting_id)["run"]["status"] == "cancelled"
    wait_until(lambda: started(project, running) == 2, "the run queued behind it to start")
    assert status(second, behind) == "running"

    for name in NODES:
        (project / f"release-{name}").touch()
    assert second.finished(asked["run_id"])["run"]["status"] == "success"
    assert second.finished(behind)["run"]["status"] == "success"


def test_a_dead_servers_queued_runs_wait_for_a_pause_and_run_when_it_ends(project, serve):
    """Killed with runs queued and none executing: the queue was paused. The pause is the
    operator's and outlasts the server, so the runs wait for `barca queue resume`, and their
    nodes' ticks are skipped until then."""
    first = serve("--no-schedule")
    assert first.request("POST", "/queue/pause")[0] == 200
    waiting = [first.submit(name)["run_id"] for name in NODES]
    view = queue(first)
    assert view["running"] == [] and [r["run_id"] for r in view["queued"]] == waiting, view
    first.kill()

    second = serve()
    log = second.stderr
    assert "[barca] resuming 2 queued runs" in log, log
    assert "[barca] the run queue is paused (since" in log, log
    assert "was interrupted when the server last stopped" not in log, log
    view = queue(second)
    assert view["paused"] is True and view["running"] == [], view
    assert [r["run_id"] for r in view["queued"]] == waiting, view
    for name, run_id in zip(NODES, waiting):
        skip = f"scheduled run pipeline.py:{name} skipped — run {run_id} of the same node"
        wait_until(lambda skip=skip: skip in second.stderr, f"a tick of {name} to be skipped")
    assert all(started(project, n) == 0 for n in NODES)

    for name in NODES:
        (project / f"release-{name}").touch()
    assert second.request("POST", "/queue/resume")[0] == 200
    for run_id in waiting:
        assert second.finished(run_id)["run"]["status"] == "success"
    wait_until(lambda: all(fired(second, n) for n in NODES), "both schedules to fire")


def test_a_second_server_leaves_a_live_servers_queue_alone(project, serve):
    """A server beside a live one is not its successor: the live server's run stays `running`
    and its queued run starts once, there."""
    first = serve("--no-schedule")
    long_id = first.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    one_id = first.submit("one")["run_id"]
    assert [r["run_id"] for r in queue(first)["queued"]] == [one_id]

    second = serve("--no-schedule", same_port=False)
    log = second.stderr
    assert "[barca] warning: another server holds this environment" in log, log
    assert "resuming" not in log and "was interrupted" not in log, log
    view = queue(second)
    assert view["running"] == [] and view["queued"] == [], view
    # Still the first server's: executing and waiting there, and nothing of `one` started.
    assert status(first, long_id) == "running"
    assert [r["run_id"] for r in queue(first)["running"]] == [long_id]
    assert [r["run_id"] for r in queue(first)["queued"]] == [one_id]
    assert started(project, "one") == 0

    (project / "release-long").touch()
    (project / "release-one").touch()
    assert first.finished(long_id)["run"]["status"] == "success"
    assert first.finished(one_id)["run"]["status"] == "success"
    assert (started(project, "long"), started(project, "one")) == (1, 1)
    assert queue(second)["running"] == [] and queue(second)["queued"] == []


def test_a_read_only_server_does_not_keep_a_writer_from_its_predecessors_queue(project, serve):
    """A `--read-only` server holds the environment's lock too, and no run queue: a writer
    started beside it still takes over what the killed writer left."""
    first = serve("--no-schedule")
    long_id = first.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    one_id = first.submit("one")["run_id"]
    first.kill()

    reader = serve("--read-only", same_port=False)
    assert "resuming" not in reader.stderr, reader.stderr
    second = serve("--no-schedule")
    log = second.stderr
    assert "another server holds this environment" not in log, log
    assert f"run {long_id} was interrupted when the server last stopped" in log, log
    assert "[barca] resuming 1 queued run" in log, log
    (project / "release-one").touch()
    assert second.finished(one_id)["run"]["status"] == "success"
    assert status(second, long_id) == "interrupted"
    assert started(project, "long") == 1


# ─── a holder that exits while another writing server is up ──────────────────

TOOK_OVER = "[barca] the server that held this environment has exited"
# Longer than a server waits between two tries for the lock (`TAKE_OVER_EVERY`, 2 s).
TWO_TRIES = 5


@pytest.mark.parametrize("how", ["killed", "drained"])
def test_a_queue_whose_holder_exits_beside_another_server_is_resumed(project, serve, how):
    """The server started beside the holder is the only one left when the holder exits: it
    takes the environment and does what a server started afterwards does, once."""
    first = serve("--no-schedule", "--drain-timeout", "1")
    long_id = first.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    one_id = first.submit("one")["run_id"]

    second = serve("--no-schedule", same_port=False)
    assert "another server holds this environment" in second.stderr
    assert status(second, one_id) == "pending" and queue(second)["queued"] == []

    if how == "killed":
        first.kill()
    else:
        # The drain stops the run in flight and puts it back at the head of the queue.
        first.send(signal.SIGTERM)
        assert first.exited() == 0
        assert "2 runs wait in the queue for the next start" in first.stderr, first.stderr

    wait_until(lambda: TOOK_OVER in second.stderr, "the second server to take over", timeout=20)
    (project / "release-long").touch()
    (project / "release-one").touch()
    assert second.finished(one_id)["run"]["status"] == "success"
    log = second.stderr
    if how == "killed":
        # Executing when its server was killed: not started again.
        assert f"run {long_id} was interrupted when the server last stopped" in log, log
        assert "[barca] resuming 1 queued run" in log, log
        assert status(second, long_id) == "interrupted"
        assert started(project, "long") == 1
    else:
        assert "[barca] resuming 2 queued runs" in log, log
        assert "was interrupted" not in log, log
        assert second.finished(long_id)["run"]["status"] == "success"
        assert started(project, "long") == 2
    assert started(project, "one") == 1
    assert log.count(TOOK_OVER) == 1 and log.count("[barca] resuming") == 1, log
    view = queue(second)
    assert view["queued"] == [] and view["running"] == [], view


def test_a_server_that_takes_over_leaves_its_own_runs_as_they_are(project, serve):
    """The queue rows of the server that takes over are in the same table: its executing run
    is not recorded `interrupted` and its queued run does not join the queue twice."""
    first = serve("--no-schedule")
    long_id = first.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    one_id = first.submit("one")["run_id"]

    second = serve("--no-schedule", same_port=False)
    a_id = second.submit("a")["run_id"]
    wait_until(lambda: started(project, "a") == 1, "the second server's run to start")
    b_id = second.submit("b")["run_id"]
    first.kill()

    wait_until(lambda: TOOK_OVER in second.stderr, "the second server to take over", timeout=20)
    wait_until(lambda: "[barca] resuming 1 queued run" in second.stderr, "the resume")
    log = second.stderr
    assert f"run {long_id} was interrupted" in log and f"run {a_id} was" not in log, log
    view = queue(second)
    assert [r["run_id"] for r in view["running"]] == [a_id], view
    assert [r["run_id"] for r in view["queued"]] == [b_id, one_id], view
    assert status(second, a_id) == "running"

    for name in STEPS:
        (project / f"release-{name}").touch()
    for run_id in (a_id, b_id, one_id):
        assert second.finished(run_id)["run"]["status"] == "success"
    assert status(second, long_id) == "interrupted"
    assert [started(project, name) for name in STEPS] == [1, 1, 1, 1]


def test_one_of_the_servers_waiting_takes_over(project, serve):
    """Two servers beside the holder: the lock goes to one of them, and the queue with it."""
    first = serve("--no-schedule")
    assert first.request("POST", "/queue/pause")[0] == 200
    one_id = first.submit("one")["run_id"]
    waiting = [serve("--no-schedule", same_port=False) for _ in range(2)]
    assert first.request("POST", "/queue/resume")[0] == 200
    wait_until(lambda: started(project, "one") == 1, "the run to start")
    long_id = first.submit("long")["run_id"]
    first.kill()

    wait_until(
        lambda: any(TOOK_OVER in server.stderr for server in waiting),
        "one of the servers to take over",
        timeout=20,
    )
    (project / "release-one").touch()
    (project / "release-long").touch()
    time.sleep(TWO_TRIES)
    took = [server for server in waiting if TOOK_OVER in server.stderr]
    other = [server for server in waiting if server not in took]
    assert len(took) == 1 and len(other) == 1
    assert "resuming" not in other[0].stderr and "was interrupted" not in other[0].stderr
    assert "[barca] resuming 1 queued run" in took[0].stderr, took[0].stderr
    assert took[0].finished(long_id)["run"]["status"] == "success"
    assert status(took[0], one_id) == "interrupted"
    assert (started(project, "one"), started(project, "long")) == (1, 1)
    # The one that did not get it goes on waiting, for the server that did.
    took[0].kill()
    wait_until(lambda: TOOK_OVER in other[0].stderr, "the last server to take over", timeout=20)


def test_a_read_only_server_never_takes_the_environment_over(project, serve):
    first = serve("--no-schedule")
    first.submit("long")
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    one_id = first.submit("one")["run_id"]
    reader = serve("--read-only", same_port=False)
    first.kill()

    time.sleep(TWO_TRIES)
    assert TOOK_OVER not in reader.stderr and "resuming" not in reader.stderr, reader.stderr
    assert status(reader, one_id) == "pending"
    # Nobody holds the lock: the next writer takes it as it starts.
    second = serve("--no-schedule")
    log = second.stderr
    assert "another server holds this environment" not in log, log
    assert "[barca] resuming 1 queued run" in log, log
    (project / "release-one").touch()
    assert second.finished(one_id)["run"]["status"] == "success"


def test_a_draining_server_takes_nothing_over(project, serve):
    """It starts nothing any more: the queue the holder left waits for the next start."""
    first = serve("--no-schedule")
    long_id = first.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    second = serve("--no-schedule", "--drain-timeout", "30", same_port=False)
    a_id = second.submit("a")["run_id"]
    wait_until(lambda: started(project, "a") == 1, "the second server's run to start")
    second.send(signal.SIGTERM)
    wait_until(lambda: "draining" in second.stderr, "the second server to drain")
    first.kill()

    time.sleep(TWO_TRIES)
    assert TOOK_OVER not in second.stderr and "was interrupted" not in second.stderr
    (project / "release-a").touch()
    assert second.exited() == 0
    assert TOOK_OVER not in second.stderr, second.stderr
    third = serve("--no-schedule")
    assert f"run {long_id} was interrupted when the server last stopped" in third.stderr
    assert status(third, a_id) == "success"


HOLD_LOCK = """
import fcntl, sys, time
with open(sys.argv[1], "a+") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    lock.truncate(0)
    lock.write(sys.argv[2])
    lock.flush()
    print("held", flush=True)
    sys.stdin.read()
"""


def test_a_holder_that_does_not_say_it_is_read_only_is_waited_for(project, serve):
    """A `--read-only` server of a barca before the ` (read-only)` suffix holds the lock under
    a writer's name. A writer beside it leaves the queue alone, and takes it when the old
    server exits."""
    first = serve("--no-schedule")
    assert first.request("POST", "/queue/pause")[0] == 200
    one_id = first.submit("one")["run_id"]
    first.kill()
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            HOLD_LOCK,
            str(project / ".barca" / "serve.lock"),
            "barca serve, pid 1 on host, http://127.0.0.1:8274",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "held"
        second = serve("--no-schedule", same_port=False)
        log = second.stderr
        assert "another server holds this environment (barca serve, pid 1 on host" in log, log
        assert "resuming" not in log, log
    finally:
        holder.communicate("")
    wait_until(lambda: TOOK_OVER in second.stderr, "the writer to take over", timeout=20)
    wait_until(lambda: "[barca] resuming 1 queued run" in second.stderr, "the resume")
    (project / "release-one").touch()
    assert second.request("POST", "/queue/resume")[0] == 200
    assert second.finished(one_id)["run"]["status"] == "success"
    assert started(project, "one") == 1


@pytest.mark.skipif(os.geteuid() == 0, reason="root opens a file of any mode")
def test_a_lock_file_that_cannot_be_opened_is_reported(project, serve):
    """Not the same as a held lock: the server says a second server is not detected, and
    resumes the recorded queue as before."""
    first = serve("--no-schedule")
    assert first.request("POST", "/queue/pause")[0] == 200
    one_id = first.submit("one")["run_id"]
    first.kill()
    lock = project / ".barca" / "serve.lock"
    lock.chmod(0o000)
    try:
        second = serve("--no-schedule")
        log = second.stderr
        assert "[barca] warning: could not take .barca/serve.lock (" in log, log
        assert "a second server in this project is not detected" in log, log
        assert "another server holds this environment" not in log, log
        assert "[barca] resuming 1 queued run" in log, log
        (project / "release-one").touch()
        assert second.request("POST", "/queue/resume")[0] == 200
        assert second.finished(one_id)["run"]["status"] == "success"
    finally:
        lock.chmod(0o644)


# ─── other live servers, a deleted lock, the socket and the pause (#1358) ───────

SOCKET = "[barca] project socket .barca/serve.sock"


def test_a_server_that_takes_over_leaves_another_live_servers_runs_alone(project, serve):
    """Three servers: when the holder dies, the one that takes the lock takes the dead
    server's rows and not those of the third, which is alive: its executing run is not
    recorded `interrupted` and its queued run starts once, there."""
    first = serve("--no-schedule")
    beside = [serve("--no-schedule", same_port=False) for _ in range(2)]
    runs = {}
    for server, (running, waiting) in zip(beside, (("a", "b"), ("long", "one"))):
        runs[server] = (server.submit(running)["run_id"], server.submit(waiting)["run_id"])
        wait_until(lambda n=running: started(project, n) == 1, f"{running} to start")
    first.kill()

    wait_until(
        lambda: any(TOOK_OVER in server.stderr for server in beside),
        "one of the servers to take over",
        timeout=20,
    )
    time.sleep(TWO_TRIES)
    took = next(server for server in beside if TOOK_OVER in server.stderr)
    other = next(server for server in beside if server is not took)
    assert "was interrupted" not in took.stderr and "resuming" not in took.stderr, took.stderr
    for server in beside:
        executing, queued = runs[server]
        view = queue(server)
        assert [r["run_id"] for r in view["running"]] == [executing], view
        assert [r["run_id"] for r in view["queued"]] == [queued], view
    assert [started(project, name) for name in STEPS] == [1, 0, 1, 0]

    for name in STEPS:
        (project / f"release-{name}").touch()
    for server in beside:
        for run_id in runs[server]:
            assert server.finished(run_id)["run"]["status"] == "success"
    assert [started(project, name) for name in STEPS] == [1, 1, 1, 1]
    assert TOOK_OVER not in other.stderr, other.stderr


def test_the_holder_resumes_what_another_server_left_when_it_was_killed(project, serve):
    """The runs of a server that was not the holder are a dead server's once it is gone: the
    holder ends the executing one `interrupted` and starts the queued one, once."""
    first = serve("--no-schedule")
    second = serve("--no-schedule", same_port=False)
    long_id = second.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    one_id = second.submit("one")["run_id"]
    second.kill()

    wait_until(lambda: "[barca] resuming 1 queued run" in first.stderr, "the resume", timeout=20)
    assert f"run {long_id} was interrupted when the server last stopped" in first.stderr
    (project / "release-one").touch()
    assert first.finished(one_id)["run"]["status"] == "success"
    assert status(first, long_id) == "interrupted"
    time.sleep(TWO_TRIES)
    assert first.stderr.count("[barca] resuming") == 1, first.stderr
    assert (started(project, "long"), started(project, "one")) == (1, 1)


REPLACED = "[barca] warning: .barca/serve.lock was removed or replaced"


def test_a_deleted_lock_does_not_make_a_waiting_server_take_over_a_live_holder(project, serve):
    """`serve.lock` removed under its holder: the waiting server creates and takes a new
    file, which proves nothing. It waits for the holder itself."""
    first = serve("--no-schedule")
    long_id = first.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    one_id = first.submit("one")["run_id"]
    second = serve("--no-schedule", same_port=False)
    (project / ".barca" / "serve.lock").unlink()

    wait_until(lambda: (project / ".barca" / "serve.lock").exists(), "the lock to be re-created")
    time.sleep(TWO_TRIES)
    log = second.stderr
    assert TOOK_OVER not in log and "was interrupted" not in log and "resuming" not in log, log
    assert log.count(REPLACED) == 1, log
    assert SOCKET not in log, log
    assert status(first, long_id) == "running"
    assert [r["run_id"] for r in queue(first)["queued"]] == [one_id]
    assert started(project, "one") == 0
    # A server started now finds a lock nobody holds... the second server's: it waits too.
    third = serve("--no-schedule", same_port=False)
    assert "another server holds this environment" in third.stderr, third.stderr
    third.stop()

    first.kill()
    wait_until(lambda: TOOK_OVER in second.stderr, "the second server to take over", timeout=20)
    wait_until(lambda: "[barca] resuming 1 queued run" in second.stderr, "the resume")
    (project / "release-one").touch()
    assert second.finished(one_id)["run"]["status"] == "success"
    assert status(second, long_id) == "interrupted"
    assert (started(project, "long"), started(project, "one")) == (1, 1)


def test_a_server_started_after_the_lock_was_deleted_leaves_the_live_holders_queue(project, serve):
    """No server waits: the next one started creates the lock and takes it as it starts.
    The holder's rows say whose they are, and it is alive."""
    first = serve("--no-schedule")
    long_id = first.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    one_id = first.submit("one")["run_id"]
    (project / ".barca" / "serve.lock").unlink()

    second = serve("--no-schedule", same_port=False)
    log = second.stderr
    assert REPLACED in log, log
    assert "was interrupted" not in log and "resuming" not in log and SOCKET not in log, log
    assert status(first, long_id) == "running"
    assert [r["run_id"] for r in queue(first)["queued"]] == [one_id]
    # The holder's socket is still the project's.
    done = barca(project, "queue", "--json", "--server=project", env=_env())
    assert done.returncode == 0, done.stderr
    assert [r["run_id"] for r in json.loads(done.stdout)["queued"]] == [one_id]

    first.kill()
    wait_until(lambda: TOOK_OVER in second.stderr, "the second server to take over", timeout=20)
    (project / "release-one").touch()
    assert second.finished(one_id)["run"]["status"] == "success"
    assert (started(project, "long"), started(project, "one")) == (1, 1)


def test_the_server_that_takes_over_opens_the_project_socket(project, serve):
    """`barca queue`, `barca queue pause` and `barca cancel` in the project find the server
    that took over, and still do once the first one is started again beside it."""
    first = serve("--no-schedule")
    second = serve("--no-schedule", same_port=False)
    assert SOCKET in first.stderr and SOCKET not in second.stderr
    long_id = second.submit("long")["run_id"]
    wait_until(lambda: started(project, "long") == 1, "the long step to start")
    first.kill()
    wait_until(lambda: TOOK_OVER in second.stderr, "the second server to take over", timeout=20)
    wait_until(lambda: SOCKET in second.stderr, "the socket to open")

    def in_project(*args: str) -> dict:
        done = barca(project, *args, "--json", "--server=project", env=_env())
        assert done.returncode == 0, (args, done.stderr)
        return json.loads(done.stdout)

    assert [r["run_id"] for r in in_project("queue")["running"]] == [long_id]
    again = serve("--no-schedule")
    assert "another server holds this environment" in again.stderr, again.stderr
    assert SOCKET not in again.stderr
    assert [r["run_id"] for r in in_project("queue")["running"]] == [long_id]
    assert in_project("queue", "pause")["paused"] is True
    assert queue(second)["paused"] is True
    assert in_project("queue", "resume")["paused"] is False
    done = barca(project, "cancel", long_id, "--server=project", env=_env())
    assert done.returncode == 0, done.stderr
    assert second.finished(long_id)["run"]["status"] == "cancelled"
    # It is the second server's own socket, removed when it stops.
    second.stop()
    assert not (project / ".barca" / "serve.sock").exists()


def test_a_server_started_beside_a_paused_holder_starts_paused(project, serve):
    """The pause is one recorded value for the project: a server beside the holder reads it
    as it starts and while it waits, so its own runs wait too, until the queue is resumed."""
    first = serve("--no-schedule")
    assert first.request("POST", "/queue/pause")[0] == 200
    second = serve("--no-schedule", same_port=False)
    assert "[barca] the run queue is paused (since" in second.stderr, second.stderr
    assert queue(second)["paused"] is True
    one_id = second.submit("one")["run_id"]
    time.sleep(TWO_TRIES)
    assert status(second, one_id) == "pending" and started(project, "one") == 0

    assert first.request("POST", "/queue/resume")[0] == 200
    wait_until(lambda: queue(second)["paused"] is False, "the second server to resume")
    wait_until(lambda: started(project, "one") == 1, "its run to start")
    (project / "release-one").touch()
    assert second.finished(one_id)["run"]["status"] == "success"


def test_a_pause_on_either_server_is_the_projects_and_outlasts_a_takeover(project, serve):
    """Paused through the server beside the holder: the holder holds its runs back as well,
    and the server that takes over stays paused until the queue is resumed."""
    first = serve("--no-schedule")
    second = serve("--no-schedule", same_port=False)
    assert second.request("POST", "/queue/pause")[0] == 200
    wait_until(lambda: queue(first)["paused"] is True, "the holder to read the pause")
    # Pausing a paused queue changes nothing, on either server.
    assert first.request("POST", "/queue/pause")[1]["paused_at"] == queue(second)["paused_at"]
    one_id = first.submit("one")["run_id"]
    long_id = second.submit("long")["run_id"]
    first.kill()

    wait_until(lambda: TOOK_OVER in second.stderr, "the second server to take over", timeout=20)
    wait_until(lambda: "[barca] resuming 1 queued run" in second.stderr, "the resume")
    time.sleep(TWO_TRIES)
    view = queue(second)
    assert view["paused"] is True and view["running"] == [], view
    assert sorted(r["run_id"] for r in view["queued"]) == sorted([long_id, one_id]), view
    assert (started(project, "long"), started(project, "one")) == (0, 0)

    for name in ("long", "one"):
        (project / f"release-{name}").touch()
    assert second.request("POST", "/queue/resume")[0] == 200
    for run_id in (long_id, one_id):
        assert second.finished(run_id)["run"]["status"] == "success"


@pytest.mark.skipif(os.geteuid() == 0, reason="root opens a file of any mode")
def test_a_lock_that_becomes_unreadable_while_a_server_waits_is_reported_once(project, serve):
    first = serve("--no-schedule")
    one_id = first.submit("one")["run_id"]
    wait_until(lambda: started(project, "one") == 1, "the step to start")
    second = serve("--no-schedule", same_port=False)
    lock = project / ".barca" / "serve.lock"
    lock.chmod(0o000)
    try:
        warning = "[barca] warning: could not take .barca/serve.lock ("
        wait_until(lambda: warning in second.stderr, "the warning", timeout=20)
        time.sleep(TWO_TRIES)
        log = second.stderr
        assert log.count(warning) == 1 and "Trying again every 2 s" in log, log
        assert TOOK_OVER not in log and "was interrupted" not in log, log
    finally:
        lock.chmod(0o644)
    first.kill()
    wait_until(lambda: TOOK_OVER in second.stderr, "the second server to take over", timeout=20)
    assert status(second, one_id) == "interrupted"
