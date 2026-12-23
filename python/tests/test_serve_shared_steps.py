"""Runs of one `barca serve` share the asset steps they are computing (#654).

Two runs that need the same asset step at the same time (the same node, partition key and run
hash) compute it once: the run that reaches it second waits for the first and takes its result
as a cache hit. Tasks are never shared, keys the runs do not have in common run concurrently,
and a run whose owner fails or is cancelled executes the step itself.

Every step holds until the test releases it, so which run reaches a step first is decided by the
test, not by timing.
"""

import json
import os
import sqlite3
import threading
import time
import urllib.request
from pathlib import Path

import pytest

from .helpers import barca, clean_env, wait_until
from .served import Serve

PIPELINE = """
import os
import time
from pathlib import Path

from barca import asset, partitions, task


def hold(name):
    fd = os.open("calls", os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, (name + "\\n").encode())
    finally:
        os.close(fd)
    deadline = time.time() + 120
    while not Path(f"release-{name}").exists() and time.time() < deadline:
        time.sleep(0.05)
    if Path(f"fail-{name}").exists():
        Path(f"fail-{name}").unlink()
        raise RuntimeError(f"{name} failed")


@asset()
def shared() -> int:
    hold("shared")
    return 42


@asset(inputs={"shared": shared})
def below(shared: int) -> int:
    return shared + 1


@asset(inputs={"shared": shared})
def after(shared: int) -> int:
    hold("after")
    return shared + 2


@task()
def explicit() -> None:
    hold("explicit")


TICKER = (
    "import signal, sys, time\\n"
    "signal.signal(signal.SIGTERM, signal.SIG_IGN)\\n"
    "while True:\\n"
    "    with open(sys.argv[1], 'a') as f:\\n"
    "        f.write(f'{time.time()}\\\\n')\\n"
    "    time.sleep(0.01)\\n"
)


@asset()
def stubborn() -> int:
    # Each attempt starts a helper that outlives SIGTERM and ticks while it lives: the
    # attempt's process group is running as long as its ticks go on.
    import subprocess
    import sys

    attempt = len(Path("starts").read_text().split()) if Path("starts").exists() else 0
    with open("starts", "a") as f:
        f.write(f"{time.time()}\\n")
    helper = subprocess.Popen([sys.executable, "-c", TICKER, f"ticks-{attempt}"])
    try:
        hold("stubborn")
    finally:
        helper.kill()
    return 7


@asset(partitions={"k": partitions(["1", "2", "3"])})
def part(k: str) -> str:
    hold(f"part-{k}")
    return k
"""


@pytest.fixture()
def project(tmp_path) -> Path:
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    (tmp_path / "barca.toml").write_text("")
    return tmp_path


@pytest.fixture()
def server(project, serve):
    return serve("--no-schedule", "--max-runs", "4", env=clean_env(BARCA_POOL_SIZE="2"))


def calls(project: Path) -> list[str]:
    path = project / "calls"
    return path.read_text().split() if path.exists() else []


def submit(server: Serve, command: str, target: str, partition: str | None = None) -> str:
    body: dict = {"command": command, "targets": [target]}
    if partition is not None:
        body["partition"] = partition
    status, run = server.request("POST", "/runs", body)
    assert status == 202, run
    return run["run_id"]


def release(project: Path, *names: str) -> None:
    for name in names:
        (project / f"release-{name}").write_text("")


def steps(server: Serve, run_id: str) -> dict[str, dict]:
    """The step reports of a finished run, by node id."""
    run = server.finished(run_id)
    assert run["run"]["status"] == "success", run
    outcome = run["run"]["outcome"]
    return {s["id"]: s for s in outcome["steps"]}


def settle() -> None:
    """Give a run just submitted time to plan and reach the step it waits for."""
    # A fixed wait: a run blocked on another run's step is not observable from outside.
    time.sleep(1.5)


def test_two_runs_of_the_same_uncached_asset_compute_it_once(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "below")
    settle()
    release(project, "shared")

    assert steps(server, first)["pipeline.py:shared"]["status"] == "ran"
    reported = steps(server, second)
    assert reported["pipeline.py:shared"]["status"] == "cached", reported
    assert reported["pipeline.py:below"]["status"] == "ran", reported
    assert calls(project) == ["shared"], "computed once, for both runs"


def test_two_runs_of_a_task_run_it_twice(project, server):
    first = submit(server, "run", "explicit")
    second = submit(server, "run", "explicit")
    wait_until(lambda: calls(project).count("explicit") == 2, "both runs to start the task")
    release(project, "explicit")
    for run in (first, second):
        assert server.finished(run)["run"]["status"] == "success"


def test_runs_share_only_the_partition_keys_they_have_in_common(project, server):
    first = submit(server, "get", "part", partition="k=1")
    wait_until(lambda: calls(project) == ["part-1"], "the first run to start key 1")
    second = submit(server, "get", "part")
    # The keys the first run does not compute start in the second at once.
    wait_until(
        lambda: sorted(calls(project)) == ["part-1", "part-2", "part-3"],
        "the second run to start keys 2 and 3",
    )
    release(project, "part-1", "part-2", "part-3")
    assert server.finished(first)["run"]["status"] == "success"
    reported = steps(server, second)["pipeline.py:part"]
    assert reported["partitions"]["cached"] == 1, reported
    assert reported["partitions"]["will_run"] == 2, reported
    assert sorted(calls(project)) == ["part-1", "part-2", "part-3"], "key 1 once"


def test_a_run_waiting_on_a_step_that_fails_executes_it_itself(project, server):
    (project / "fail-shared").write_text("")
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    settle()
    release(project, "shared")

    assert server.finished(first)["run"]["status"] == "failed"
    assert steps(server, second)["pipeline.py:shared"]["status"] == "ran"
    assert calls(project) == ["shared", "shared"], "the failed attempt and the waiter's own"


def test_a_run_waiting_on_a_cancelled_run_executes_the_step_itself(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    settle()
    status, body = server.request("DELETE", f"/runs/{first}")
    assert status in (200, 202), body
    assert server.finished(first)["run"]["status"] == "cancelled"
    wait_until(lambda: calls(project) == ["shared", "shared"], "the waiter to start shared itself")
    release(project, "shared")
    assert steps(server, second)["pipeline.py:shared"]["status"] == "ran"


def test_the_shared_result_is_recorded_once(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    settle()
    release(project, "shared")
    steps(server, first)
    steps(server, second)
    status = barca(project, "status", "pipeline.py", "--json", env=dict(os.environ))
    assert status.returncode == 0, status.stderr
    node = next(n for n in json.loads(status.stdout)["nodes"] if n["id"] == "pipeline.py:shared")
    assert node["cache"]["state"] == "cached", node


def test_a_cancelled_owners_step_has_stopped_before_the_waiter_starts_it(project, server):
    """The step restarts in the waiting run, never alongside the cancelled owner's attempt.

    The owner's attempt leaves a process that ignores SIGTERM and lives until the worker's
    process group is killed; the waiter's attempt must start after its last tick.
    """
    first = submit(server, "get", "stubborn")
    wait_until(lambda: calls(project) == ["stubborn"], "the first run to start stubborn")
    wait_until(lambda: (project / "ticks-0").exists(), "the first attempt's helper to tick")
    second = submit(server, "get", "stubborn")
    settle()
    status, body = server.request("DELETE", f"/runs/{first}")
    assert status in (200, 202), body
    wait_until(lambda: calls(project).count("stubborn") == 2, "the waiter to start stubborn")
    release(project, "stubborn")
    assert server.finished(first)["run"]["status"] == "cancelled"
    assert steps(server, second)["pipeline.py:stubborn"]["status"] == "ran"
    starts = [float(t) for t in (project / "starts").read_text().split()]
    last_tick = max(float(t) for t in (project / "ticks-0").read_text().split())
    assert len(starts) == 2, starts
    assert starts[1] > last_tick, (
        f"the waiter started the step {last_tick - starts[1]:.3f}s before the cancelled "
        "owner's attempt stopped"
    )


def test_a_run_waiting_on_a_run_that_timed_out_executes_the_step_itself(tmp_path, serve):
    """A run timeout cancels the owner like a user's cancel: its waiter takes the step over."""
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    (tmp_path / "barca.toml").write_text("[server]\nrun_timeout_seconds = 5\n")
    server = serve("--no-schedule", "--max-runs", "4", env=clean_env(BARCA_POOL_SIZE="2"))
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(tmp_path) == ["shared"], "the first run to start shared")
    # Started two seconds later, the waiter times out two seconds after the owner.
    time.sleep(2)
    second = submit(server, "get", "below")
    wait_until(
        lambda: calls(tmp_path) == ["shared", "shared"],
        "the waiter to start shared when the owner times out",
    )
    release(tmp_path, "shared")
    owner = server.finished(first)
    assert owner["run"]["status"] == "failed", owner
    assert "run timed out after 5s" in json.dumps(owner), owner
    reported = steps(server, second)
    assert reported["pipeline.py:shared"]["status"] == "ran", reported
    assert reported["pipeline.py:below"]["status"] == "ran", reported


def test_one_of_several_runs_waiting_on_a_cancelled_owner_executes_the_step(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    waiters = [submit(server, "get", "shared"), submit(server, "get", "below")]
    settle()
    status, body = server.request("DELETE", f"/runs/{first}")
    assert status in (200, 202), body
    wait_until(lambda: calls(project) == ["shared", "shared"], "a waiter to start shared")
    settle()
    assert calls(project) == ["shared", "shared"], "the other waiter waits on the new owner"
    release(project, "shared")
    statuses = sorted(steps(server, run)["pipeline.py:shared"]["status"] for run in waiters)
    assert statuses == ["cached", "ran"], statuses


def test_a_waiter_that_is_cancelled_leaves_the_owner_running(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "below")
    settle()
    status, body = server.request("DELETE", f"/runs/{second}")
    assert status in (200, 202), body
    assert server.finished(second)["run"]["status"] == "cancelled"
    release(project, "shared")
    assert steps(server, first)["pipeline.py:shared"]["status"] == "ran"
    assert calls(project) == ["shared"]


def follow(server: Serve, run_id: str) -> list[dict]:
    """The events of a live run as they arrive (`GET /runs/{id}/events`), in a list that grows."""
    seen: list[dict] = []

    def read() -> None:
        url = f"http://127.0.0.1:{server.port}/runs/{run_id}/events"
        with urllib.request.urlopen(url, timeout=120) as stream:
            for line in stream:
                if line.startswith(b"data:"):
                    seen.append(json.loads(line[5:]))

    threading.Thread(target=read, daemon=True).start()
    return seen


def test_a_waiting_run_takes_a_step_only_once_its_row_is_recorded(project, server):
    """The owner's result reaches a waiting run when its row is in the metadata DB, not before.

    The test holds the database's write lock while the owner's worker reports the step, so the
    row cannot be written: the waiting run is not told the step is cached until it is. (The
    lock is the one use of sqlite3 on a live database here: it reads nothing, and the server
    made the file long before.)
    """
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    events = follow(server, second)
    settle()

    def given() -> bool:
        return any(e.get("node_id") == "pipeline.py:shared" and e.get("cached") for e in events)

    lock = sqlite3.connect(project / ".barca" / "metadata.db", isolation_level=None)
    try:
        lock.execute("BEGIN IMMEDIATE")
        release(project, "shared")
        time.sleep(3)
        early = given()
        lock.execute("ROLLBACK")
    finally:
        lock.close()
    assert not early, "the waiting run was given a result whose row was not recorded"
    wait_until(given, "the waiting run to be given the step")
    assert steps(server, first)["pipeline.py:shared"]["status"] == "ran"
    assert steps(server, second)["pipeline.py:shared"]["status"] == "cached"
    assert calls(project) == ["shared"], "computed once, for both runs"


def test_a_step_its_cancelled_owner_had_finished_is_not_computed_again(project, server):
    """Cancelled after its worker reported the step, the owner records it and the waiter takes it."""
    first = submit(server, "get", "after")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    settle()
    lock = sqlite3.connect(project / ".barca" / "metadata.db", isolation_level=None)
    try:
        # The owner's row for `shared` cannot be written while it goes on to `after`.
        lock.execute("BEGIN IMMEDIATE")
        release(project, "shared")
        wait_until(lambda: calls(project) == ["shared", "after"], "the owner to go on")
        cancelling = threading.Thread(
            target=server.request, args=("DELETE", f"/runs/{first}"), daemon=True
        )
        cancelling.start()
        time.sleep(1)
        lock.execute("ROLLBACK")
    finally:
        lock.close()
    cancelling.join(30)
    assert server.finished(first)["run"]["status"] == "cancelled"
    assert steps(server, second)["pipeline.py:shared"]["status"] == "cached"
    assert calls(project) == ["shared", "after"], "shared computed once"
