"""Results an earlier run left pending are uploaded beside the next run, not ahead of it (#1323).

A run used to upload this machine's pending results and wait for all of them before it
started a worker: 262 results (1.8 GB) over a slow link held a server's runs for 11 minutes
with no step running and nothing saying why.

The store is a plain directory. Pending uploads are made by a read-only store (every upload
fails after its step succeeded, #390). The slow store is the `put` point of python/tests/hold/
with `BARCA_TEST_STALL=1`: every upload waits in the transfer helper until the test lets go,
so each test decides what is still uploading when it looks.
"""

import json
import os
import signal
import stat
import subprocess
from pathlib import Path

import pytest

from .helpers import SERVE, _find_binary, barca, clean_env, wait_until
from .served import snapshot

pytestmark = pytest.mark.skipif(os.geteuid() == 0, reason="root writes into read-only directories")

HOLD_SHIM = str(Path(__file__).resolve().parent / "hold")

PIPELINE = """
import time
from pathlib import Path

from barca import asset


def ran(name: str) -> None:
    runs = Path(name + ".runs")
    runs.write_text(runs.read_text() + "x" if runs.exists() else "x")


@asset()
def numbers() -> list:
    ran("numbers")
    return [3, 4]


@asset(inputs={"numbers": numbers})
def total(numbers: list) -> dict:
    ran("total")
    return {"sum": sum(numbers)}


@asset()
def other() -> dict:
    ran("other")
    return {"other": 1}


@asset()
def another() -> dict:
    ran("another")
    return {"another": 1}


@asset()
def reading() -> dict:
    return {"read": Path("reading.txt").read_text()}


@asset()
def waits() -> dict:
    Path("waits.started").write_text("")
    deadline = time.time() + 120
    while not Path("waits.release").exists() and time.time() < deadline:
        time.sleep(0.05)
    return {"waited": 1}
"""


def env(store: Path, hold: Path | None = None) -> dict[str, str]:
    e = clean_env(BARCA_POOL_SIZE="2", BARCA_REMOTE_URI=str(store))
    if hold is not None:
        e["PYTHONPATH"] = HOLD_SHIM + os.pathsep + e.get("PYTHONPATH", "")
        e["BARCA_TEST_HOLD"] = f"put:{hold}"
        e["BARCA_TEST_STALL"] = "1"
    return e


def pending(root: Path) -> list[str]:
    with snapshot(root) as db:
        return sorted(
            n.rsplit(":", 1)[1] for (n,) in db.execute("select node_id from pending_uploads")
        )


def stored(artifacts: Path) -> list[str]:
    """The node of every object in the store."""
    return sorted(p.parent.parent.name.rsplit("--", 1)[-1] for p in artifacts.rglob("*.json"))


def lines(stderr: str, has: str) -> list[str]:
    return [line for line in stderr.splitlines() if has in line]


@pytest.fixture
def project(tmp_path):
    """A project whose `numbers` and `total` are computed and recorded, their uploads pending:
    the store refused them. The store accepts uploads again when the test starts."""
    root = tmp_path / "project"
    root.mkdir()
    (root / "pipeline.py").write_text(PIPELINE)
    store = tmp_path / "store"
    artifacts = store / "default" / "artifacts"
    artifacts.mkdir(parents=True)
    artifacts.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        left = barca(root, "get", "total", "pipeline.py", "--json", env=env(store), timeout=SERVE)
        assert left.returncode == 0, left.stderr
        assert json.loads(left.stdout)["uploads"]["pending"] == 2, left.stdout
    finally:
        artifacts.chmod(stat.S_IRWXU)
    assert pending(root) == ["numbers", "total"]
    hold = tmp_path / "hold"
    hold.mkdir()
    return root, store, artifacts, hold


class Started:
    """A `barca` command running in the background, its stderr in a file the test can read
    while it runs."""

    def __init__(self, root: Path, store: Path, hold: Path, *args: str):
        self.err_path = root.parent / "command.err"
        with self.err_path.open("w") as err:
            self.proc = subprocess.Popen(
                [_find_binary(), *args],
                cwd=root,
                env=env(store, hold),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=err,
                text=True,
            )

    @property
    def stderr(self) -> str:
        return self.err_path.read_text()

    def finish(self) -> tuple[int, str]:
        """Wait for the command; its exit code and stdout. Killed if it does not end."""
        try:
            out, _ = self.proc.communicate(timeout=SERVE)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            raise
        return self.proc.returncode, out


def test_a_get_runs_its_steps_while_earlier_results_are_still_uploading(project):
    root, store, artifacts, hold = project
    run = Started(root, store, hold, "get", "other", "pipeline.py", "--json")
    try:
        # The earlier results are with the transfer helper, and none has reached the store.
        wait_until((hold / "put.started").exists, "an earlier upload to start", proc=run.proc)
        # The step runs all the same: before #1323 no worker started until they were uploaded.
        wait_until(
            (root / "other.runs").exists, "the step to run beside the uploads", proc=run.proc
        )
        assert stored(artifacts) == []
        assert set(pending(root)) >= {"numbers", "total"}

        # A second command beside this one leaves the earlier uploads to the run that has
        # them: it uploads nothing twice, and says nothing about them.
        beside = barca(root, "get", "total", "pipeline.py", "--json", env=env(store))
        assert beside.returncode == 0, beside.stderr
        assert "pending result" not in beside.stderr, beside.stderr
        assert "uploads" not in json.loads(beside.stdout), beside.stdout
        assert stored(artifacts) == []
    finally:
        (hold / "release").write_text("")
        code, out = run.finish()
    err = run.stderr
    assert code == 0, err
    doc = json.loads(out)
    assert doc["steps_executed"] == 1
    assert "uploads" not in doc, doc

    # stderr says what goes beside the run when it starts, what the end of the run waits
    # for, and what became of the earlier results.
    assert len(lines(err, "uploading 2 pending results")) == 1, err
    assert "beside this run's steps" in lines(err, "uploading 2 pending results")[0], err
    waiting = lines(err, "waiting for confirmation of")
    assert len(waiting) == 1 and "2 of them from an earlier run" in waiting[0], err
    assert len(lines(err, "[barca] uploaded 2 pending results")) == 1, err
    assert lines(err, "[barca] uploaded 1 artifact "), err

    # Every object is in the store once, and nothing is left pending or computed twice.
    assert stored(artifacts) == ["numbers", "other", "total"]
    assert pending(root) == []
    assert (root / "numbers.runs").read_text() == "x"
    assert (root / "total.runs").read_text() == "x"
    assert (root / "other.runs").read_text() == "x"
    status = barca(root, "status", "pipeline.py", "--json", env=env(store))
    states = {n["name"]: n["cache"]["state"] for n in json.loads(status.stdout)["nodes"]}
    assert (states["numbers"], states["total"], states["other"]) == ("cached",) * 3, states


def test_a_cancelled_run_keeps_the_earlier_results_pending_and_the_next_uploads_them(project):
    root, store, artifacts, hold = project
    run = Started(root, store, hold, "get", "other", "pipeline.py", "--json")
    try:
        # The step is done and the run waits for the store, which answers nothing.
        wait_until(
            lambda: "waiting for confirmation of" in run.stderr,
            "the end of the run to wait for the uploads",
            proc=run.proc,
        )
        run.proc.send_signal(signal.SIGINT)
        code = run.proc.wait(timeout=SERVE)
    finally:
        # The cancelled run stopped its helper; a run that never got there is let go.
        (hold / "release").write_text("")
        run.finish()
    err = run.stderr
    assert code == 130, err
    # Nothing reached the store; the earlier results and the step this run computed are all
    # still owed, and the run says so for both.
    assert stored(artifacts) == []
    assert pending(root) == ["numbers", "other", "total"]
    assert lines(err, "[barca] warning: 1 result not uploaded"), err
    earlier = lines(err, "2 pending results from an earlier run still not uploaded")
    assert len(earlier) == 1, err

    # The next command uploads all three and computes nothing.
    again = barca(root, "get", "other", "pipeline.py", "--json", env=env(store), timeout=SERVE)
    assert again.returncode == 0, again.stderr
    assert json.loads(again.stdout)["steps_executed"] == 0
    assert "uploads" not in json.loads(again.stdout), again.stdout
    assert lines(again.stderr, "uploading 3 pending results"), again.stderr
    assert stored(artifacts) == ["numbers", "other", "total"]
    assert pending(root) == []
    assert (root / "other.runs").read_text() == "x"


def test_a_server_starts_runs_while_earlier_results_are_still_uploading(project, serve):
    root, store, artifacts, hold = project
    server = serve("--no-schedule", root=root, env=env(store, hold))
    first = server.request("POST", "/get/waits")[1]["run_id"]
    # The run's step is running while the earlier uploads are held: the server's capacity is
    # in use. Before #1323 the run showed `running` with nothing in use until they finished.
    wait_until((hold / "put.started").exists, "an earlier upload to start")
    wait_until((root / "waits.started").exists, "the run's step to start beside the uploads")
    queue = server.request("GET", "/queue")[1]
    assert [r["run_id"] for r in queue["running"]] == [first], queue
    assert stored(artifacts) == []

    # A second run starts too. The earlier uploads are the first run's: it takes none.
    second = server.request("POST", "/get/another")[1]["run_id"]
    wait_until((root / "another.runs").exists, "the second run's step to run")
    assert len(lines(server.stderr, "uploading 2 pending results")) == 1, server.stderr

    (root / "waits.release").write_text("")
    # Both runs are at their end, waiting for the store; each says for what.
    wait_until(
        lambda: len(lines(server.stderr, "waiting for confirmation of")) == 2,
        "both runs to wait for their uploads",
    )
    waiting = lines(server.stderr, "waiting for confirmation of")
    assert len([w for w in waiting if "2 of them from an earlier run" in w]) == 1, waiting
    assert server.request("GET", f"/runs/{first}")[1]["run"]["status"] == "running"
    assert stored(artifacts) == []
    # The status is `running` and no more; the run's own logs say what it is waiting for.
    logs = json.dumps(server.request("GET", f"/runs/{first}/logs")[1])
    assert "2 of them from an earlier run; waiting for confirmation of" in logs, logs

    (hold / "release").write_text("")
    for run_id in (first, second):
        wait_until(
            lambda run_id=run_id: server.request("GET", f"/runs/{run_id}")[1]["run"]["status"]
            == "success",
            f"run {run_id} to finish",
        )
    assert stored(artifacts) == ["another", "numbers", "total", "waits"]
    assert pending(root) == []
    assert len(lines(server.stderr, "uploaded 2 pending results")) == 1, server.stderr
    assert (root / "numbers.runs").read_text() == "x"
    assert (root / "total.runs").read_text() == "x"


def test_a_server_stopped_during_the_uploads_says_what_was_not_uploaded(project, serve):
    root, store, artifacts, hold = project
    (root / "barca.toml").write_text("[server]\ndrain_timeout = 1\n")
    server = serve("--no-schedule", root=root, env=env(store, hold))
    going = server.request("POST", "/get/other")[1]["run_id"]
    wait_until(
        lambda: lines(server.stderr, "waiting for confirmation of"),
        "the run to wait for its uploads",
    )
    server.send(signal.SIGTERM)
    assert server.exited() == 0, server.stderr
    assert f"[barca] run {going} stopped and put back in the queue" in server.stderr
    assert lines(server.stderr, "[barca] warning: 1 result not uploaded"), server.stderr
    assert lines(server.stderr, "2 pending results from an earlier run still not uploaded"), (
        server.stderr
    )
    assert stored(artifacts) == []
    assert pending(root) == ["numbers", "other", "total"]

    # The restarted server's requeued run uploads all three beside its work and runs nothing.
    restarted = serve("--no-schedule", root=root, env=env(store))
    wait_until(
        lambda: restarted.request("GET", f"/runs/{going}")[1]["run"]["status"] == "success",
        "the requeued run to finish",
    )
    assert stored(artifacts) == ["numbers", "other", "total"]
    assert pending(root) == []
    assert (root / "other.runs").read_text() == "x"


def test_a_result_computed_again_while_its_earlier_upload_is_in_flight_ends_up_in_the_store(
    project,
):
    """The run takes an earlier run's pending upload of `reading`, and then computes
    `reading` again (`--refresh`) while that upload is still with the store. The two go to
    the same store location, one after the other, and the store ends with what this run
    computed, which is what its row records."""
    root, store, artifacts, hold = project
    (root / "reading.txt").write_text("old")
    artifacts.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        left = barca(root, "get", "reading", "pipeline.py", "--json", env=env(store))
    finally:
        artifacts.chmod(stat.S_IRWXU)
    assert left.returncode == 0, left.stderr
    assert pending(root) == ["numbers", "reading", "total"]

    (root / "reading.txt").write_text("new")
    run = Started(
        root, store, hold, "get", "reading", "pipeline.py", "--json", "--refresh", "reading"
    )
    try:
        wait_until(
            lambda: "waiting for confirmation of" in run.stderr,
            "the end of the run to wait for the uploads",
            proc=run.proc,
        )
        assert stored(artifacts) == []
    finally:
        (hold / "release").write_text("")
        code, out = run.finish()
    err = run.stderr
    assert code == 0, err
    assert "uploads" not in json.loads(out), out
    # Three were taken; the one this run computed again is the run's own artifact now.
    assert lines(err, "uploading 3 pending results"), err
    waiting = lines(err, "waiting for confirmation of")
    assert "uploading 4 artifacts" in waiting[0] and "2 of them from an earlier run" in waiting[0]
    assert lines(err, "[barca] uploaded 2 pending results"), err
    assert lines(err, "[barca] uploaded 1 artifact "), err

    (reading,) = [p for p in artifacts.rglob("*.json") if p.parent.parent.name.endswith("reading")]
    assert json.loads(reading.read_text()) == {"read": "new"}
    assert pending(root) == []
    status = barca(root, "status", "pipeline.py", "--json", env=env(store))
    states = {n["name"]: n["cache"]["state"] for n in json.loads(status.stdout)["nodes"]}
    assert states["reading"] == "cached", states
