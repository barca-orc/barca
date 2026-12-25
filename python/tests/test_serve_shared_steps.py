"""Runs of one `barca serve` share the asset steps they are computing (#654).

Two runs that need the same asset step at the same time (the same node, partition key and run
hash) compute it once: the run that reaches it second waits for the first and takes its result
as a cache hit. Tasks are never shared, keys the runs do not have in common run concurrently,
and a run whose owner fails executes the step itself. A cancelled owner goes on with the steps
another run waits for, and with nothing else.

Every step holds until the test releases it, so which run reaches a step first is decided by the
test, not by timing. That a run waits for another run's step, and that a cancelled run keeps one,
is read from what the server says on stderr (`waits_for`, `keeps`), not assumed after a pause.
"""

import json
import os
import signal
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
    Path(f"pid-{name}").write_text(str(os.getpid()))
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


@asset()
def seed() -> int:
    return 1


@asset()
def one() -> int:
    hold("one")
    return 1


@asset()
def other() -> int:
    hold("other")
    return 2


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


# Two workers a run, and the trace that says when a run waits for another run's step.
TRACED = clean_env(BARCA_POOL_SIZE="2", BARCA_TRACE_TIMING="1")


@pytest.fixture()
def project(tmp_path) -> Path:
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    (tmp_path / "barca.toml").write_text("")
    return tmp_path


@pytest.fixture()
def server(project, serve):
    return serve("--no-schedule", "--max-runs", "4", env=TRACED)


def calls(project: Path) -> list[str]:
    path = project / "calls"
    return path.read_text().split() if path.exists() else []


def submit(
    server: Serve, command: str, target: str | list[str], partition: str | None = None
) -> str:
    body: dict = {"command": command, "targets": [target] if isinstance(target, str) else target}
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


def waits_for(server: Serve, step: str, owner: str, runs: int = 1, timeout: float = 120) -> None:
    """Wait until `runs` runs wait for `step`, which run `owner` is computing.

    The server's trace (`BARCA_TRACE_TIMING`) says it once for each run, after the wait is
    registered: from then on a cancelled `owner` keeps the step.
    """
    line = f"pipeline.py:{step} waits for run {owner}, which is computing it"
    wait_until(
        lambda: server.stderr.count(line) >= runs,
        f"{runs} run(s) to wait for {step} of run {owner}",
        timeout=timeout,
    )


def keeps(server: Serve, run_id: str) -> None:
    """Wait until the cancelled run `run_id` says it goes on with a step another run waits for:
    its other workers have been told to stop by then."""
    line = f"run {run_id} is cancelled; another run waits for"
    wait_until(lambda: line in server.stderr, f"run {run_id} to keep a step", timeout=120)


def test_two_runs_of_the_same_uncached_asset_compute_it_once(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "below")
    waits_for(server, "shared", first)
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


def test_runs_of_one_asset_under_different_run_hashes_both_compute_it(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    # The asset's code changes while the first run computes it: another run hash.
    source = project / "pipeline.py"
    source.write_text(source.read_text().replace("return 42", "return 43"))
    second = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared", "shared"], "the second run to start it too")
    release(project, "shared")
    for run in (first, second):
        assert steps(server, run)["pipeline.py:shared"]["status"] == "ran"
    hashes = {server.finished(run)["steps"][0]["run_hash"] for run in (first, second)}
    assert len(hashes) == 2, hashes


def test_a_run_waiting_on_a_step_that_fails_executes_it_itself(project, server):
    (project / "fail-shared").write_text("")
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    waits_for(server, "shared", first)
    release(project, "shared")

    assert server.finished(first)["run"]["status"] == "failed"
    assert steps(server, second)["pipeline.py:shared"]["status"] == "ran"
    assert calls(project) == ["shared", "shared"], "the failed attempt and the waiter's own"


def cancel(server: Serve, run_id: str) -> None:
    status, body = server.request("DELETE", f"/runs/{run_id}")
    assert status in (200, 202), body


def rows(run: dict) -> dict[str, str]:
    """The step rows of a run, as `GET /runs/{id}` lists them: status by node id."""
    return {s["node_id"]: s["status"] for s in run["steps"]}


def test_a_step_another_run_waits_for_survives_its_owners_cancellation(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "below")
    waits_for(server, "shared", first)
    cancel(server, first)
    keeps(server, first)
    status, live = server.request("GET", f"/runs/{first}")
    assert status == 200 and live["run"]["status"] == "running", live
    release(project, "shared")

    owner = server.finished(first)
    assert owner["run"]["status"] == "cancelled", owner
    assert rows(owner) == {"pipeline.py:shared": "success"}, owner
    reported = steps(server, second)
    assert reported["pipeline.py:shared"]["status"] == "cached", reported
    assert reported["pipeline.py:below"]["status"] == "ran", reported
    assert calls(project) == ["shared"], "computed once, by the cancelled run"


def test_a_step_survives_its_owners_cancellation_for_a_run_that_had_no_capacity_for_it(
    project, serve
):
    """A run that reached the step but could not start it counts among its waiters.

    The server's runs share a capacity of 1, which the first run's step holds. The second run
    has the same step ready and nothing to start it with. It used to stand in the line for the
    capacity and look for another run's claim only once admitted, so it was not waiting for the
    step when the first run was cancelled: the step was stopped, and the second run executed
    it again from the start. It now waits for the first run's step as soon as it reaches it,
    and is not in the line for the capacity, of which the wait takes none.
    """
    server = serve("--no-schedule", "--max-runs", "4", "--capacity", "1", env=TRACED)
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "below")
    waits_for(server, "shared", first, timeout=120)
    capacity = server.get("/queue")["capacity"]
    assert (capacity["in_use"], capacity["waiting"]) == (1, []), capacity
    cancel(server, first)
    keeps(server, first)
    release(project, "shared")

    owner = server.finished(first)
    assert owner["run"]["status"] == "cancelled", owner
    assert rows(owner) == {"pipeline.py:shared": "success"}, owner
    reported = steps(server, second)
    assert reported["pipeline.py:shared"]["status"] == "cached", reported
    assert reported["pipeline.py:below"]["status"] == "ran", reported
    assert calls(project) == ["shared"], "computed once, by the cancelled run"


def test_a_cancelled_owner_stops_the_step_once_its_waiter_is_cancelled_too(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "below")
    waits_for(server, "shared", first)
    cancel(server, first)
    keeps(server, first)
    cancel(server, second)
    # Nothing releases the step: both runs end because it is stopped.
    for run in (second, first):
        assert server.finished(run)["run"]["status"] == "cancelled"
    assert calls(project) == ["shared"]


def test_a_cancelled_owner_stops_the_steps_nobody_waits_for(project, server):
    """The step nobody waits for is stopped, and is another run's as soon as it has stopped.

    A third run that wants the stopped step starts it once the cancelled run's worker on it is
    gone, while the cancelled run still keeps the other step: it does not wait for that one
    to end. Its starting the step is also what says the cancelled attempt is over, so nothing
    here is timed.
    """
    first = submit(server, "get", ["shared", "one"])
    wait_until(lambda: sorted(calls(project)) == ["one", "shared"], "the first run's steps")
    second = submit(server, "get", "below")
    waits_for(server, "shared", first)
    cancel(server, first)
    keeps(server, first)
    third = submit(server, "get", "one")
    wait_until(
        lambda: calls(project).count("one") == 2,
        "the third run to start the step the cancelled run stopped",
    )
    # The cancelled run's `one` would end now too, and be recorded, had its worker been left.
    release(project, "one")
    assert steps(server, third)["pipeline.py:one"]["status"] == "ran"
    status, live = server.request("GET", f"/runs/{first}")
    assert status == 200 and live["run"]["status"] == "running", live
    release(project, "shared")

    owner = server.finished(first)
    assert owner["run"]["status"] == "cancelled", owner
    assert rows(owner) == {"pipeline.py:shared": "success"}, owner
    assert steps(server, second)["pipeline.py:shared"]["status"] == "cached"
    assert sorted(calls(project)) == ["one", "one", "shared"]


def test_a_kept_step_that_loses_its_worker_is_executed_by_the_waiter(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "below")
    waits_for(server, "shared", first)
    cancel(server, first)
    keeps(server, first)
    os.kill(int((project / "pid-shared").read_text()), signal.SIGKILL)

    owner = server.finished(first)
    assert owner["run"]["status"] == "cancelled", owner
    wait_until(lambda: calls(project) == ["shared", "shared"], "the waiter to start shared")
    release(project, "shared")
    reported = steps(server, second)
    assert reported["pipeline.py:shared"]["status"] == "ran", reported
    assert reported["pipeline.py:below"]["status"] == "ran", reported


def test_a_server_that_stops_ends_a_cancelled_run_that_keeps_a_step(project, serve):
    """The step is never released: the server ends only if the kept step is stopped."""
    server = serve(
        "--no-schedule",
        "--max-runs",
        "4",
        "--drain-timeout",
        "2",
        env=TRACED,
    )
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    submit(server, "get", "below")
    waits_for(server, "shared", first)
    cancel(server, first)
    keeps(server, first)
    code = server.stop(timeout=60)
    assert code != -signal.SIGKILL, f"the server did not stop by itself\n{server.err}"
    assert calls(project) == ["shared"]


def test_a_step_that_fails_in_its_cancelled_owner_is_executed_by_the_waiter(project, server):
    (project / "fail-shared").write_text("")
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    waits_for(server, "shared", first)
    cancel(server, first)
    keeps(server, first)
    release(project, "shared")

    assert server.finished(first)["run"]["status"] == "cancelled"
    assert steps(server, second)["pipeline.py:shared"]["status"] == "ran"
    assert calls(project) == ["shared", "shared"], "the failed attempt and the waiter's own"


def test_the_shared_result_is_recorded_once(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    waits_for(server, "shared", first)
    release(project, "shared")
    steps(server, first)
    steps(server, second)
    status = barca(project, "status", "pipeline.py", "--json", env=dict(os.environ))
    assert status.returncode == 0, status.stderr
    node = next(n for n in json.loads(status.stdout)["nodes"] if n["id"] == "pipeline.py:shared")
    assert node["cache"]["state"] == "cached", node


def test_a_cancelled_runs_step_has_stopped_before_another_run_starts_it(project, server):
    """A step nobody waited for restarts in a later run, never alongside the cancelled attempt.

    The cancelled attempt leaves a process that ignores SIGTERM and lives until the worker's
    process group is killed; the next run's attempt must start after its last tick. The next
    run is submitted as the cancellation begins, so it may reach the step while the cancelled
    run still holds it.
    """
    first = submit(server, "get", "stubborn")
    wait_until(lambda: calls(project) == ["stubborn"], "the first run to start stubborn")
    wait_until(lambda: (project / "ticks-0").exists(), "the first attempt's helper to tick")
    cancel(server, first)
    second = submit(server, "get", "stubborn")
    wait_until(lambda: calls(project).count("stubborn") == 2, "the second run to start stubborn")
    release(project, "stubborn")
    assert server.finished(first)["run"]["status"] == "cancelled"
    assert steps(server, second)["pipeline.py:stubborn"]["status"] == "ran"
    starts = [float(t) for t in (project / "starts").read_text().split()]
    last_tick = max(float(t) for t in (project / "ticks-0").read_text().split())
    assert len(starts) == 2, starts
    assert starts[1] > last_tick, (
        f"the second run started the step {last_tick - starts[1]:.3f}s before the cancelled "
        "run's attempt stopped"
    )


def test_a_step_another_run_waits_for_survives_its_owners_timeout(tmp_path, serve):
    """A run timeout cancels the owner like a user's cancel: the step its waiter needs goes on.

    Both runs have the server's one run timeout, so the waiter is started 12 s after the
    owner: it has 12 s to reach the step before the owner times out, and 12 s after that to
    take the result before its own timeout. Nothing is asserted at a moment in between: the
    owner says when it has timed out and keeps the step.
    """
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    (tmp_path / "barca.toml").write_text("[server]\nrun_timeout_seconds = 24\n")
    server = serve("--no-schedule", "--max-runs", "4", env=TRACED)
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(tmp_path) == ["shared"], "the first run to start shared")
    time.sleep(12)
    second = submit(server, "get", "below")
    waits_for(server, "shared", first)
    keeps(server, first)
    status, live = server.request("GET", f"/runs/{first}")
    assert status == 200 and live["run"]["status"] == "running", live
    release(tmp_path, "shared")
    owner = server.finished(first)
    assert owner["run"]["status"] == "failed", owner
    assert "run timed out after 24s" in json.dumps(owner), owner
    reported = steps(server, second)
    assert reported["pipeline.py:shared"]["status"] == "cached", reported
    assert reported["pipeline.py:below"]["status"] == "ran", reported
    assert calls(tmp_path) == ["shared"]


def test_every_run_waiting_on_a_cancelled_owner_takes_its_result(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    waiters = [submit(server, "get", "shared"), submit(server, "get", "below")]
    waits_for(server, "shared", first, runs=2)
    cancel(server, first)
    keeps(server, first)
    release(project, "shared")
    statuses = [steps(server, run)["pipeline.py:shared"]["status"] for run in waiters]
    assert statuses == ["cached", "cached"], statuses
    assert server.finished(first)["run"]["status"] == "cancelled"
    assert calls(project) == ["shared"]


def test_a_waiter_that_is_cancelled_leaves_the_owner_running(project, server):
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "below")
    waits_for(server, "shared", first)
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
    tests here that lock the live database or add an index to it read nothing from it, and the
    server made the file long before.)

    The lock is held until the owner has gone on to its next step, which it does once its
    worker's report of this one is handled (where the waiting run used to be given it), and one
    second more for the event the waiting run must not be sent. It must be let go before the
    recorder's write has waited 5 s for it: past that the owner releases the step and the
    waiting run computes it, which the last lines would report.
    """
    first = submit(server, "get", "after")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    events = follow(server, second)
    waits_for(server, "shared", first)

    def given() -> bool:
        return any(e.get("node_id") == "pipeline.py:shared" and e.get("cached") for e in events)

    lock = sqlite3.connect(project / ".barca" / "metadata.db", isolation_level=None)
    try:
        lock.execute("BEGIN IMMEDIATE")
        release(project, "shared")
        wait_until(lambda: calls(project) == ["shared", "after"], "the owner to go on")
        deadline = time.monotonic() + 1
        while not (early := given()) and time.monotonic() < deadline:
            time.sleep(0.02)
        lock.execute("ROLLBACK")
    finally:
        lock.close()
    assert not early, "the waiting run was given a result whose row was not recorded"
    wait_until(given, "the waiting run to be given the step")
    assert steps(server, second)["pipeline.py:shared"]["status"] == "cached"
    release(project, "after")
    assert steps(server, first)["pipeline.py:shared"]["status"] == "ran"
    assert calls(project) == ["shared", "after"], "computed once, for both runs"


def test_a_step_its_cancelled_owner_had_finished_is_not_computed_again(project, server):
    """Cancelled after its worker reported the step, the owner records it and the waiter takes it.

    Not a reproduction of a fault: it passes without the durable handoff too, where the waiting
    run was given the step at the worker's report. It pins what the handoff must keep: a
    cancelled run's reported step stays claimed until the run's last write records it, where
    releasing it with the run's other claims would have the waiting run compute it again.
    """
    first = submit(server, "get", "after")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    waits_for(server, "shared", first)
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


def block_rows(project: Path) -> None:
    """Refuse every step row from now on, as a full disk would: a unique index over a constant
    admits no second row, and `seeded` wrote the first."""
    db = sqlite3.connect(project / ".barca" / "metadata.db", isolation_level=None)
    try:
        db.execute("CREATE UNIQUE INDEX blocked_progress ON materializations((1))")
    finally:
        db.close()


def unblock_rows(project: Path) -> None:
    db = sqlite3.connect(project / ".barca" / "metadata.db", isolation_level=None)
    try:
        db.execute("DROP INDEX blocked_progress")
    finally:
        db.close()


def seeded(server: Serve) -> None:
    """Record one step row, for `block_rows`."""
    assert server.finished(submit(server, "get", "seed"))["run"]["status"] == "success"


def warnings(server: Serve, run_id: str, what: str) -> int:
    """How many times the server said `what` of `run_id` on stderr."""
    return sum(
        1
        for line in server.stderr.splitlines()
        if f"run {run_id} {what}" in line and "warn" in line
    )


COULD_NOT_RECORD = "could not record its finished steps"
RELEASED = "has not recorded its finished steps for"


def test_two_runs_waiting_on_each_others_steps_end_when_no_row_can_be_written(project, serve):
    """Each of two runs reported a step the other waits for, and no row can be written.

    With one worker each, the first run computes one step and the second the other; each then
    waits for the step the other reported, whose row its recorder cannot write. Held until the
    owner's run ended, the two claims never ended: both runs stayed `running` until cancelled.
    Each run now releases the step 5 s after its writes began to fail, the other run computes
    it, and both end (failed: their own rows cannot be written either).
    """
    server = serve("--no-schedule", "--max-runs", "4", env=clean_env(BARCA_POOL_SIZE="1"))
    seeded(server)
    first = submit(server, "get", ["one", "other"])
    wait_until(lambda: len(calls(project)) == 1, "the first run to start a step")
    second = submit(server, "get", ["one", "other"])
    wait_until(
        lambda: sorted(calls(project)) == ["one", "other"], "the second run to start the other"
    )
    block_rows(project)
    release(project, "one", "other")
    wait_until(
        lambda: sorted(calls(project)) == ["one", "one", "other", "other"],
        "each run to compute the step the other could not record",
    )
    for run in (first, second):
        assert server.finished(run)["run"]["status"] == "failed"
    # Said once a run, not with every write that fails.
    for run in (first, second):
        assert warnings(server, run, COULD_NOT_RECORD) == 1, server.stderr
        assert warnings(server, run, RELEASED) <= 1, server.stderr
    assert warnings(server, first, RELEASED) + warnings(server, second, RELEASED) >= 1, (
        server.stderr
    )
    assert "UNIQUE constraint failed" in server.stderr, "the warning names the error"


def test_a_waiting_run_computes_a_step_its_owner_cannot_record(project, server):
    """A run waiting behind a long run whose rows cannot be written does not wait for its end.

    The owner reported `shared` and is computing `after`. Its recorder's writes fail, so 5 s
    after they began to fail it releases the step and the waiting run computes it, while the
    owner is still going. Rows can be written again after that: the owner records `shared`
    late, which gives it to nobody, and ends as it would have.
    """
    seeded(server)
    first = submit(server, "get", "after")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    waits_for(server, "shared", first)
    block_rows(project)
    release(project, "shared")
    wait_until(
        lambda: calls(project) == ["shared", "after", "shared"],
        "the waiting run to compute shared itself",
    )
    assert server.get(f"/runs/{first}")["run"]["status"] == "running", "the owner is going"
    # Its own row is refused too.
    assert server.finished(second)["run"]["status"] == "failed"
    assert warnings(server, first, COULD_NOT_RECORD) == 1, server.stderr
    assert warnings(server, first, RELEASED) == 1, server.stderr
    unblock_rows(project)
    release(project, "after")
    reported = steps(server, first)
    assert reported["pipeline.py:shared"]["status"] == "ran", reported
    assert reported["pipeline.py:after"]["status"] == "ran", reported
    assert calls(project) == ["shared", "after", "shared"]


def test_a_step_whose_owner_ended_without_recording_it_is_computed_by_the_waiter(project, server):
    """The owner's last write fails: the waiting run computes the step, it is not told `cached`.

    Given the step at the worker's report, the waiting run reported it `cached` and succeeded
    with no row recording it.
    """
    seeded(server)
    first = submit(server, "get", "shared")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    second = submit(server, "get", "shared")
    waits_for(server, "shared", first)
    block_rows(project)
    release(project, "shared")
    assert server.finished(first)["run"]["status"] == "failed"
    wait_until(lambda: calls(project) == ["shared", "shared"], "the waiter to compute shared")
    # Its own row is refused too.
    assert server.finished(second)["run"]["status"] == "failed"
    assert calls(project) == ["shared", "shared"]


def test_a_run_that_starts_before_a_reported_step_is_recorded_does_not_compute_it(project, server):
    """A run submitted between a worker's report of a step and its row waits for the row.

    The row is kept out while the second run starts: it finds nothing cached. It used to find
    no claim either (the claim ended at the report) and computed the step a second time. The
    rows are let in again about 2 s after the first was refused, before the 5 s after which the
    owner would release the step to the waiting run.
    """
    seeded(server)
    first = submit(server, "get", "after")
    wait_until(lambda: calls(project) == ["shared"], "the first run to start shared")
    block_rows(project)
    release(project, "shared")
    wait_until(lambda: calls(project) == ["shared", "after"], "the owner to go on")
    second = submit(server, "get", "shared")
    # Time for the second run to plan and reach the step; it computes it at once if it is
    # going to.
    deadline = time.monotonic() + 1.5
    while calls(project).count("shared") == 1 and time.monotonic() < deadline:
        time.sleep(0.02)
    unblock_rows(project)
    assert steps(server, second)["pipeline.py:shared"]["status"] == "cached"
    release(project, "after")
    assert steps(server, first)["pipeline.py:shared"]["status"] == "ran"
    assert calls(project) == ["shared", "after"], "shared computed once"
