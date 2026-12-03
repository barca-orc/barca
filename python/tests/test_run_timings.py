"""Where a run's time went (#1160): `timings` in the run JSON, and several targets in one
command.

A `get` that computes nothing can still take seconds on a large project: the sensors' own
work, a metadata backup. `timings` attributes it, so the cost has a name. Checking several
outputs is one command with several targets, separated by commas or spaces before the files.
"""

import json

from .helpers import QUICK, barca

PIPELINE = """
import time

from barca import asset, sensor


@sensor()
def feed() -> int:
    time.sleep(0.3)
    return 1


@asset(inputs={"n": feed})
def clean(n: int) -> dict:
    return {"n": n}


@asset(inputs={"c": clean})
def report(c: dict) -> dict:
    return c
"""

SPANS = (
    "plan_seconds",
    "start_seconds",
    "steps_seconds",
    "publish_seconds",
    "record_seconds",
    "backup_seconds",
)


def get(cwd, *args):
    proc = barca(cwd, "get", *args, "pipeline.py", "--json", timeout=QUICK)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def test_a_run_reports_where_its_time_went(tmp_path):
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    get(tmp_path, "report")

    # A no-op: everything is cached, and the one thing that runs is the sensor.
    result = get(tmp_path, "report")
    timings = result["timings"]
    assert result["steps_executed"] == 1
    assert set(timings) == {*SPANS, "sensor_seconds", "sensors"}
    assert all(timings[span] >= 0 for span in SPANS), timings
    assert timings["sensors"] == 1
    # The sensor's own 0.3 s is the run's cost, inside the steps' span.
    assert 0.3 <= timings["sensor_seconds"] <= timings["steps_seconds"], timings
    # The spans follow one another: together they are the run.
    total = sum(timings[span] for span in SPANS)
    assert total <= result["elapsed_seconds"] + 0.05, (total, result["elapsed_seconds"])
    assert result["elapsed_seconds"] - total < 0.25, (total, result["elapsed_seconds"])
    # Without an artifact store there is no backup.
    assert timings["backup_seconds"] < 0.1, timings


def test_several_targets_pay_the_fixed_cost_once(tmp_path):
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    result = get(tmp_path, "clean,report")
    assert list(result["targets"]) == ["clean", "report"]
    # One command, one poll of the sensor.
    assert result["timings"]["sensors"] == 1


def test_a_dry_run_has_no_timings(tmp_path):
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    proc = barca(tmp_path, "get", "report", "pipeline.py", "--dry-run", "--json", timeout=QUICK)
    assert proc.returncode == 0, proc.stderr
    assert "timings" not in json.loads(proc.stdout)


def test_targets_separated_by_spaces_are_one_run(tmp_path):
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    proc = barca(tmp_path, "get", "clean", "report", "pipeline.py", "--json", timeout=QUICK)
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout)
    assert list(result["targets"]) == ["clean", "report"]
    assert result["timings"]["sensors"] == 1


def test_a_target_after_the_files_says_how_to_pass_it(tmp_path):
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    proc = barca(tmp_path, "get", "clean", "pipeline.py", "report", "--json", timeout=QUICK)
    assert proc.returncode == 2, proc.stderr
    envelope = json.loads([line for line in proc.stderr.splitlines() if line.startswith("{")][-1])
    assert envelope["kind"] == "usage", envelope
    assert "'report' is not a .py file" in envelope["error"], envelope
    assert "barca get <target> report <files>" in json.dumps(envelope), envelope


def test_refresh_with_a_space_is_still_an_error(tmp_path):
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    proc = barca(
        tmp_path,
        "get",
        "report",
        "--refresh",
        "clean",
        "report",
        "pipeline.py",
        "--json",
        timeout=QUICK,
    )
    assert proc.returncode == 2, proc.stderr
    envelope = json.loads([line for line in proc.stderr.splitlines() if line.startswith("{")][-1])
    assert envelope["kind"] == "usage", envelope
    assert "--refresh clean,report" in json.dumps(envelope), envelope


SERVED = """
import time

from barca import task


@task()
def slow() -> None:
    time.sleep(2.5)


@task()
def quick() -> None:
    pass
"""


def _timings_of_the_second_run(tmp_path, *flags: str) -> dict:
    """`slow` then `quick`, one request each, on a server started with `flags`: the timings
    of the run of `quick`."""
    from .served import Serve

    (tmp_path / "pipeline.py").write_text(SERVED)
    with Serve(tmp_path, "--no-schedule", *flags) as serve:
        first = serve.post("/runs", {"command": "run", "targets": ["slow"]})["run_id"]
        serve.wait(
            "slow to start",
            lambda: serve.run(first)["run"]["status"] == "running"
            and serve.get("/queue")["capacity"]["in_use"] == 1,
        )
        second = serve.post("/runs", {"command": "run", "targets": ["quick"]})["run_id"]
        run = serve.finished(second)
        assert run["run"]["status"] == "success", run
        return run["run"]["outcome"]["timings"]


def test_a_served_run_reports_how_long_it_was_queued(tmp_path):
    """#951: one run at a time, so the second request waits in the queue for the first."""
    timings = _timings_of_the_second_run(tmp_path, "--max-runs", "1", "--capacity", "1")
    assert 1.0 < timings["queued_seconds"] < 30, timings
    # It began with the capacity free.
    assert timings["capacity_wait_seconds"] < 1.0, timings


def test_a_served_run_reports_how_long_its_step_waited_for_capacity(tmp_path):
    """#951: two runs at once on a capacity of 1, so the second starts at once and its step
    waits for the first run's."""
    timings = _timings_of_the_second_run(tmp_path, "--max-runs", "2", "--capacity", "1")
    assert timings["queued_seconds"] < 1.0, timings
    assert 1.0 < timings["capacity_wait_seconds"] < 30, timings
    assert timings["capacity_wait_seconds"] <= timings["steps_seconds"], timings
