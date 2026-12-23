"""What a `barca serve` makes of the run queue it finds at startup (#1324).

A server that was killed (SIGKILL, a host that stopped it and then lost it) leaves its queue in
the metadata DB. The next server on the project ends the run that was executing `interrupted`
and starts the queued ones, so a schedule is held back by one of them only until it has run.
A server that is still alive is not a predecessor: a second server started beside it leaves
its queue alone.

Every test runs real servers with one run slot (`--max-runs 1`), as in the report.
"""

import os
import re
import signal
import subprocess
from pathlib import Path

import pytest

from barca.api import _find_binary

from .helpers import RUN, clean_env, free_port, wait_until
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
    # A killed server's worker goes on with the step it was running, and exits when the
    # step ends: end every step, and leave none of those workers behind.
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
