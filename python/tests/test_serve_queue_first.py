"""`queue: "first"` of `POST /runs` and `--queue first` of `barca get` / `barca run` (#1434,
experimental): a requested run that starts ahead of every waiting run, on a server that
allows it (`[server] queue_first = true`).

For a run slot it starts ahead of every waiting run, requested ones included, and may use the
one extra slot whatever holds the others. For the shared capacity its steps are ahead of every
waiting step, and `[server] first_headroom` lets them start above the capacity. Nothing running
is stopped. A server without the setting refuses the request with 403.

Every test runs a real `barca serve`.
"""

import json
import signal
import subprocess
import textwrap
from pathlib import Path

import pytest

from barca.api import _find_binary

from . import helpers
from .helpers import RUN, clean_env, wait_until
from .served import Serve

HELPERS = """
import time
from pathlib import Path

from barca import Schedule, asset, task


def hold(name):
    with open(f"{name}.starts", "a") as f:
        f.write("start\\n")
    deadline = time.time() + 120
    while not Path(f"release-{name}").exists() and time.time() < deadline:
        time.sleep(0.05)
    mark(name)


def mark(name):
    with open("order", "a") as f:
        f.write(name + "\\n")
"""

TASKS = """
@task()
def long() -> None:
    hold("long")

@task()
def long2() -> None:
    hold("long2")

@task()
def one() -> None:
    mark("one")

@task()
def two() -> None:
    mark("two")

@task()
def three() -> None:
    mark("three")

@task()
def four() -> None:
    mark("four")
"""

ALLOWED = "[server]\nqueue_first = true\n"


def write(project: Path, body: str, toml: str = ALLOWED) -> Path:
    (project / "pipeline.py").write_text(HELPERS + textwrap.dedent(body))
    (project / "barca.toml").write_text(_without_share(toml))
    return project


def _without_share(toml: str) -> str:
    """These tests pin the order of the line as `requested_first` alone gives it: scheduled
    runs get no share of the capacity's time (#1105) unless a test sets one."""
    text = textwrap.dedent(toml)
    if "scheduled_share" in text or "first_come" in text or "[server]\n" not in text:
        return text
    return text.replace("[server]\n", "[server]\nscheduled_share = 0\n", 1)


@pytest.fixture()
def project(tmp_path) -> Path:
    root = tmp_path / "p"
    root.mkdir()
    return write(root, TASKS)


@pytest.fixture()
def serve(project, serve):
    def start(*args: str, **options) -> Serve:
        return serve(*args, root=project, env=clean_env(BARCA_POOL_SIZE="2"), **options)

    return start


def barca(cwd: Path, *args: str, **env: str) -> subprocess.CompletedProcess:
    return helpers.barca(cwd, *args, env=clean_env(BARCA_POOL_SIZE="2", **env), timeout=RUN)


def order(project: Path) -> list[str]:
    path = project / "order"
    return path.read_text().split() if path.exists() else []


def started(project: Path, name: str) -> bool:
    return (project / f"{name}.starts").exists()


def release(project: Path, name: str) -> None:
    (project / f"release-{name}").write_text("")


def submit(server: Serve, target: str, *, command: str = "run", **more) -> dict:
    body = {"command": command, "targets": [target], **more}
    status, answer = server.request("POST", "/runs", body)
    assert status == 202, answer
    return answer


def queue(server: Serve) -> dict:
    return server.request("GET", "/queue")[1]


def names(entries: list[dict]) -> list[str]:
    """Each entry's target, as its short name."""
    return [(e["target"] or "").rsplit(":", 1)[-1] for e in entries]


def usage(done: subprocess.CompletedProcess) -> dict:
    assert done.returncode == 2, (done.returncode, done.stderr)
    assert done.stdout == ""
    envelope = json.loads(done.stderr.strip().splitlines()[-1])
    assert envelope["kind"] == "usage", envelope
    return envelope


# ─── a run slot ──────────────────────────────────────────────────────────────


def test_a_run_queued_first_starts_ahead_of_every_waiting_run(project, serve):
    """The rule, with one run slot. Accepted in this order: a request (`one`), a request
    queued last (`three`), a request queued first (`two`), another queued first (`four`).
    They are queued `two`, `four` (queued first, in the order accepted), `one`, `three`, and
    start in that order: `two` in the slot, `four` beside it in the extra slot."""
    server = serve("--no-schedule", "--max-runs", "1")
    assert server.request("POST", "/queue/pause")[0] == 200
    asked = submit(server, "one")
    last = submit(server, "three", queue="last")
    first = submit(server, "two", queue="first")
    second = submit(server, "four", queue="first")
    assert (asked["position"], asked["queue"]) == (1, None), asked
    # Ahead of the request accepted before it, and the answer says why.
    assert (first["position"], first["queue"], first["status"]) == (1, "first", "pending"), first
    # Behind the run queued first before it, ahead of everything else.
    assert (second["position"], second["queue"]) == (2, "first"), second

    waiting = queue(server)["queued"]
    assert names(waiting) == ["two", "four", "one", "three"], waiting
    assert [e["position"] for e in waiting] == [1, 2, 3, 4], waiting
    assert [e["queue"] for e in waiting] == ["first", "first", None, "last"], waiting
    assert server.run(first["run_id"])["run"]["queue"] == "first"
    assert server.run(asked["run_id"])["run"]["queue"] is None

    # `barca queue`: the same key in --json, and the rows say so in the table.
    listed = barca(project, "queue", "--server", server.url, "--json")
    assert listed.returncode == 0, listed.stderr
    assert [e["queue"] for e in json.loads(listed.stdout)["queued"]] == [
        "first",
        "first",
        None,
        "last",
    ]
    table = barca(project, "queue", "--server", server.url, "--pretty")
    assert table.returncode == 0, table.stderr
    marked = [line for line in table.stdout.splitlines() if "queued first" in line]
    assert len(marked) == 2 and first["run_id"] in marked[0], table.stdout

    assert server.request("POST", "/queue/resume")[0] == 200
    assert server.finished(last["run_id"])["run"]["status"] == "success"
    # `two` takes the slot and `four` the extra slot at once (a run queued first may use it
    # whatever holds the slot), so the two run together; the others follow in their order.
    ran = order(project)
    assert sorted(ran) == ["four", "one", "three", "two"], ran
    assert ran.index("two") < ran.index("one") < ran.index("three"), ran
    # Not recorded with the run: the key is `null` once it has finished.
    assert server.run(first["run_id"])["run"]["queue"] is None


def test_a_run_queued_first_takes_the_extra_slot_whatever_holds_the_others(project, serve):
    """With every slot taken by a requested run, a default request waits (the extra slot is
    for running past scheduled work). A run queued first takes the extra slot anyway. It is
    one slot: a second run queued first waits for it, ahead of the default request."""
    server = serve("--no-schedule", "--max-runs", "1")
    held = submit(server, "long")
    wait_until(lambda: started(project, "long"), "the requested run to hold the slot")
    assert held["status"] == "running"
    waiting = submit(server, "one")
    assert (waiting["status"], waiting["position"]) == ("pending", 1), waiting
    # Queued first: it starts beside the requested run, in the extra slot.
    extra = submit(server, "long2", queue="first")
    wait_until(lambda: started(project, "long2"), "the run queued first to start")
    running = {e["run_id"]: e["queue"] for e in queue(server)["running"]}
    assert running == {held["run_id"]: None, extra["run_id"]: "first"}, running
    # The extra slot is taken: the next run queued first waits, at the front.
    second = submit(server, "two", queue="first")
    assert (second["status"], second["position"], second["queue"]) == ("pending", 1, "first")
    assert names(queue(server)["queued"]) == ["two", "one"]
    # Nothing running was stopped, and nothing else ran.
    assert order(project) == []
    release(project, "long2")
    assert server.finished(second["run_id"])["run"]["status"] == "success"
    assert order(project) == ["long2", "two"]
    assert names(queue(server)["queued"]) == ["one"], "the default request still waits"
    release(project, "long")
    assert server.finished(waiting["run_id"])["run"]["status"] == "success"
    assert order(project) == ["long2", "two", "long", "one"]


# ─── step admission under a shared capacity ──────────────────────────────────

# A schedule's tick runs s1 (held until released), then s2 and s3; a request runs r1..r3 and
# another q1..q3. Every step appends its name to `order` as it ends.
ADMISSION = """
@asset(cutoff=False)
def s1() -> int:
    hold("s1")
    return 1

@asset(cutoff=False, inputs={"s1": s1})
def s2(s1: int) -> int:
    mark("s2")
    return s1 + 1

@asset(cutoff=False, inputs={"s2": s2})
def s3(s2: int) -> int:
    mark("s3")
    return s2 + 1

@task(inputs={"s3": s3}, freshness=Schedule("* * * * * *"))
def tick(s3: int) -> None:
    assert s3 == 3

"""

CHAINS = """
@asset(cutoff=False)
def r1() -> int:
    mark("r1")
    return 1

@asset(cutoff=False, inputs={"r1": r1})
def r2(r1: int) -> int:
    mark("r2")
    return r1 + 1

@asset(cutoff=False, inputs={"r2": r2})
def r3(r2: int) -> int:
    mark("r3")
    return r2 + 1

@asset(cutoff=False)
def q1() -> int:
    mark("q1")
    return 1

@asset(cutoff=False, inputs={"q1": q1})
def q2(q1: int) -> int:
    mark("q2")
    return q1 + 1

@asset(cutoff=False, inputs={"q2": q2})
def q3(q2: int) -> int:
    mark("q3")
    return q2 + 1
"""

HOLDERS = """
@task()
def holder() -> None:
    hold("holder")

@task()
def holder2() -> None:
    hold("holder2")
"""


def waiting_steps(server: Serve) -> list[tuple[str, str]]:
    return [
        (w["node"].rsplit(":", 1)[1], w["origin"]) for w in queue(server)["capacity"]["waiting"]
    ]


def test_the_steps_of_a_run_queued_first_are_ahead_of_every_waiting_step(project, serve):
    """Capacity 1, held by the scheduled run's s1. A default request (r3) asks, then a run
    queued first (q3). The steps of the run queued first go first, all of them; then the
    request's; then the scheduled run's remaining steps. Nothing running is stopped: q1
    waits for s1 to end."""
    write(project, ADMISSION + CHAINS)
    server = serve("--capacity", "1", "--max-runs", "4")
    wait_until(lambda: started(project, "s1"), "the scheduled run's first step")
    asked = submit(server, "r3", command="get")
    wait_until(lambda: waiting_steps(server) == [("r1", "requested")], "r1 to wait")
    first = submit(server, "q3", command="get", queue="first")
    assert first["status"] == "running", "a free run slot: it starts, and its steps wait"
    # The line, in the order it is admitted: the run queued first ahead of the request.
    wait_until(
        lambda: waiting_steps(server) == [("q1", "first"), ("r1", "requested")],
        "q1 to wait ahead of r1",
    )
    capacity = queue(server)["capacity"]
    assert (capacity["total"], capacity["in_use"], capacity["first_headroom"]) == (1, 1, 0)
    running = {e["run_id"]: e["queue"] for e in queue(server)["running"]}
    assert (running[first["run_id"]], running[asked["run_id"]]) == ("first", None), running
    assert order(project) == [], "s1 still runs: nothing was stopped"
    release(project, "s1")
    assert server.finished(first["run_id"])["run"]["status"] == "success"
    assert server.finished(asked["run_id"])["run"]["status"] == "success"
    wait_until(lambda: len(order(project)) >= 9, "the scheduled run's steps")
    assert order(project)[:9] == ["s1", "q1", "q2", "q3", "r1", "r2", "r3", "s2", "s3"]


def test_first_come_admission_still_puts_a_first_step_ahead(project, serve):
    """`admission = "first_come"` orders the other steps by arrival; the step of a run queued
    first is ahead of them all the same."""
    write(
        project,
        CHAINS + HOLDERS,
        '[server]\nqueue_first = true\ncapacity = 1\nadmission = "first_come"\n',
    )
    server = serve("--no-schedule", "--max-runs", "4")
    submit(server, "holder")
    wait_until(lambda: started(project, "holder"), "the step that holds the capacity")
    asked = submit(server, "r3", command="get")
    wait_until(lambda: waiting_steps(server) == [("r1", "requested")], "r1 to wait")
    first = submit(server, "q3", command="get", queue="first")
    wait_until(
        lambda: waiting_steps(server) == [("q1", "first"), ("r1", "requested")],
        "q1 to wait ahead of the older r1",
    )
    release(project, "holder")
    assert server.finished(first["run_id"])["run"]["status"] == "success"
    assert server.finished(asked["run_id"])["run"]["status"] == "success"
    ran = order(project)
    assert ran[:2] == ["holder", "q1"], ran
    assert ran.index("q3") < ran.index("r3"), ran


def test_headroom_lets_a_first_step_run_beside_a_long_step(project, serve):
    """`capacity = 1`, `first_headroom = 1`: while a long requested step holds the whole
    capacity, a step of a run queued first starts anyway, above the capacity. A default
    request's step still waits, and a second first step waits for the headroom."""
    write(
        project,
        CHAINS + HOLDERS,
        "[server]\nqueue_first = true\ncapacity = 1\nfirst_headroom = 1\n",
    )
    server = serve("--no-schedule", "--max-runs", "4")
    submit(server, "holder")
    wait_until(lambda: started(project, "holder"), "the long step to hold the capacity")
    asked = submit(server, "r3", command="get")
    wait_until(lambda: waiting_steps(server) == [("r1", "requested")], "r1 to wait")
    # A run queued first finishes all three of its steps beside the long step.
    quick = submit(server, "q3", command="get", queue="first")
    assert server.finished(quick["run_id"])["run"]["status"] == "success"
    assert order(project) == ["q1", "q2", "q3"], "the long step still runs, r1 still waits"
    # One that holds its step shows the weight in use above the capacity.
    held = submit(server, "holder2", queue="first")
    wait_until(lambda: started(project, "holder2"), "the first step to start in the headroom")
    capacity = queue(server)["capacity"]
    assert (capacity["total"], capacity["first_headroom"], capacity["in_use"]) == (1, 1, 2)
    assert waiting_steps(server) == [("r1", "requested")], capacity
    assert capacity["waiting"][0]["waiting_for"] == "weight", capacity
    # The headroom is a bound too: a second first step waits, at the front of the line.
    second = submit(server, "q3", command="get", queue="first", refresh_all=True)
    wait_until(
        lambda: waiting_steps(server) == [("q1", "first"), ("r1", "requested")],
        "the second first step to wait for the headroom",
    )
    release(project, "holder2")
    assert server.finished(held["run_id"])["run"]["status"] == "success"
    assert server.finished(second["run_id"])["run"]["status"] == "success"
    # The long step holds the capacity throughout: the default request has not moved.
    assert waiting_steps(server) == [("r1", "requested")]
    assert "r1" not in order(project)
    release(project, "holder")
    assert server.finished(asked["run_id"])["run"]["status"] == "success"
    ran = order(project)
    assert ran[:4] == ["q1", "q2", "q3", "holder2"], ran
    assert ran[-3:] == ["r1", "r2", "r3"], ran
    assert queue(server)["capacity"]["in_use"] == 0


# ─── who may ask ─────────────────────────────────────────────────────────────


def test_a_server_without_the_setting_refuses_the_place(project, serve):
    write(project, TASKS, "")
    server = serve("--no-schedule")
    status, body = server.request(
        "POST", "/runs", {"command": "run", "targets": ["one"], "queue": "first"}
    )
    assert status == 403, body
    assert body["kind"] == "usage" and body["code"] == 2, body
    assert 'does not accept "queue": "first"' in body["error"], body
    assert "queue_first = true" in body["remediation"], body
    # The CLI: the same envelope, exit 2, as for a read-only server's refusal.
    for command in ("get", "run"):
        envelope = usage(barca(project, command, "one", "--server", server.url, "--queue", "first"))
        assert 'does not accept "queue": "first"' in envelope["error"], envelope
        assert "queue_first = true" in envelope["remediation"], envelope
    # The other places are unaffected, and nothing was queued or run for the refusals.
    assert queue(server)["queued"] == [] and order(project) == []
    done = submit(server, "one", queue="last")
    assert server.finished(done["run_id"])["run"]["status"] == "success"


def test_an_unknown_place_is_refused(project, serve):
    server = serve("--no-schedule")
    status, body = server.request(
        "POST", "/runs", {"command": "run", "targets": ["one"], "queue": "front"}
    )
    assert status == 400, body
    assert "unknown variant `front`" in body["error"], body
    assert "`next`, `last`, `first`" in body["error"], body
    assert queue(server)["queued"] == [] and order(project) == []


def test_the_headroom_needs_the_setting_and_a_capacity(project):
    def refused(toml: str, *args: str) -> str:
        """`barca serve` does not start: exit 2, and what it printed."""
        write(project, TASKS, toml)
        port = str(helpers.free_port())
        done = barca(project, "serve", "pipeline.py", "--port", port, *args)
        assert done.returncode == 2, (done.returncode, done.stderr)
        return done.stderr

    # Without `queue_first` the file is refused, by `barca serve` and by a run here.
    error = refused("[server]\ncapacity = 1\nfirst_headroom = 1\n")
    assert "[server] first_headroom applies only with queue_first = true" in error, error
    envelope = usage(barca(project, "get", "one", "pipeline.py"))
    assert "first_headroom applies only with queue_first = true" in envelope["error"], envelope
    # With it, a server with no shared capacity does not start.
    error = refused("[server]\nqueue_first = true\nfirst_headroom = 1\n")
    assert "[server] first_headroom needs a capacity the server's runs share" in error, error
    # Not a weight.
    for bad in ("-1", "1.5", '"1"'):
        error = refused(f"[server]\nqueue_first = true\ncapacity = 1\nfirst_headroom = {bad}\n")
        assert "first_headroom: expected a whole number of at least 0" in error, error
    assert order(project) == []


def test_the_capacity_comes_from_the_flag_too(project, serve):
    """`--capacity` gives `first_headroom` the capacity it needs."""
    write(project, TASKS, "[server]\nqueue_first = true\nfirst_headroom = 2\n")
    server = serve("--no-schedule", "--capacity", "3")
    capacity = queue(server)["capacity"]
    assert (capacity["total"], capacity["first_headroom"]) == (3, 2), capacity


# ─── a replay, a restart ─────────────────────────────────────────────────────


def test_a_replay_keeps_the_place_and_is_refused_once_the_server_no_longer_allows_it(
    project, serve
):
    port = helpers.free_port()
    server = serve("--no-schedule", "--max-runs", "1", port=port)
    original = submit(server, "one", queue="first")
    assert server.finished(original["run_id"])["run"]["status"] == "success"
    # Paused, so the replay and a request accepted before it both wait.
    assert server.request("POST", "/queue/pause")[0] == 200
    asked = submit(server, "two")
    status, replay = server.request("POST", f"/runs/{original['run_id']}/replay", {})
    assert status == 202, replay
    assert (replay["queue"], replay["position"]) == ("first", 1), replay
    waiting = queue(server)["queued"]
    assert names(waiting) == ["one", "two"], waiting
    assert [e["queue"] for e in waiting] == ["first", None], waiting

    # The place survives a restart while the run waits, also on a server that no longer
    # gives it: the run was accepted.
    assert server.stop(signal.SIGTERM) == 0, server.stderr
    write(project, TASKS, "")
    restarted = serve("--no-schedule", "--max-runs", "1", port=port)
    assert "[barca] resuming 2 queued runs" in restarted.stderr, restarted.stderr
    waiting = queue(restarted)["queued"]
    assert names(waiting) == ["one", "two"], waiting
    assert [e["queue"] for e in waiting] == ["first", None], waiting
    # A new replay is a new request: refused, naming the setting.
    status, body = restarted.request("POST", f"/runs/{original['run_id']}/replay", {})
    assert status == 403, body
    assert "queue_first = true" in body["remediation"], body
    assert len(queue(restarted)["queued"]) == 2
    assert restarted.request("POST", "/queue/resume")[0] == 200
    assert restarted.finished(replay["run_id"])["run"]["status"] == "success"
    assert restarted.finished(asked["run_id"])["run"]["status"] == "success"
    assert order(project) == ["one", "one", "two"]


def test_a_read_only_server_lists_the_recorded_queue_in_the_same_order(project, serve):
    server = serve("--no-schedule", "--max-runs", "1")
    submit(server, "long")
    wait_until(lambda: started(project, "long"), "the long step to start")
    assert server.request("POST", "/queue/pause")[0] == 200
    submit(server, "one")
    submit(server, "three", queue="last")
    submit(server, "two", queue="first")
    reader = serve("--read-only")
    recorded = wait_until(
        lambda: len((q := queue(reader))["queued"]) == 3 and q, "the recorded queue"
    )
    assert names(recorded["queued"]) == ["two", "one", "three"], recorded
    assert [e["queue"] for e in recorded["queued"]] == ["first", None, "last"], recorded
    assert [e["position"] for e in recorded["queued"]] == [1, 2, 3], recorded
    release(project, "long")


# ─── the CLI ─────────────────────────────────────────────────────────────────


def client(cwd: Path, *args: str, **env: str) -> subprocess.Popen:
    return subprocess.Popen(
        [_find_binary(), *args],
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=clean_env(BARCA_POOL_SIZE="2", **env),
    )


def test_the_flag_reaches_the_server_by_each_route(project, serve, tmp_path):
    """`--server URL`, and the project's own server through its socket: each `--queue first`
    is the request's `queue: "first"`."""
    server = serve("--no-schedule", "--max-runs", "1")
    assert server.request("POST", "/queue/pause")[0] == 200
    submit(server, "three")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    clients = [
        client(elsewhere, "run", "one", "--server", server.url, "--queue", "first"),
        client(project, "run", "two", "--queue=first"),
    ]
    try:
        waiting = wait_until(
            lambda: len(q := queue(server)["queued"]) == 3 and q, "the three runs to queue"
        )
        # Both are ahead of the request accepted before them.
        assert [e["queue"] for e in waiting] == ["first", "first", None], waiting
        assert names(waiting)[2] == "three"
        assert server.request("POST", "/queue/resume")[0] == 200
        for proc in clients:
            out, err = proc.communicate(timeout=RUN)
            assert proc.returncode == 0, err
            assert json.loads(out)["status"] == "success", out
        assert ".barca/serve.sock" in err, "the last client went through the socket"
    finally:
        for proc in clients:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def test_the_flag_is_a_usage_error_where_the_command_runs_on_this_machine(project, serve):
    wanted = "--queue places a run in a barca server's run queue"
    for command in (("get", "one", "pipeline.py"), ("run", "one", "pipeline.py")):
        envelope = usage(barca(project, *command, "--queue", "first"))
        assert wanted in envelope["error"], envelope
        assert "--server" in envelope["remediation"], envelope
    server = serve("--no-schedule")
    # Beside the project's server, `--local` runs here.
    envelope = usage(barca(project, "run", "one", "pipeline.py", "--local", "--queue", "first"))
    assert wanted in envelope["error"], envelope
    assert order(project) == [] and queue(server)["queued"] == [], "nothing ran"
    # Not a place: clap's own usage error, naming the values.
    bad = barca(project, "run", "one", "--queue", "front")
    assert bad.returncode == 2, bad.stderr
    assert all(place in bad.stderr for place in ("next", "last", "first")), bad.stderr
