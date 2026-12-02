"""Where a run's time went (#1160): `timings` in the run JSON, and several targets in one
command.

A `get` that computes nothing can still take seconds on a large project: the sensors' own
work, a metadata backup. `timings` attributes it, so the cost has a name. Checking several
outputs is one command with a comma-separated target list; a target after a space is taken
for a file, and the error says how to pass it.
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


def test_a_second_target_after_a_space_says_how_to_pass_it(tmp_path):
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    proc = barca(tmp_path, "get", "clean", "report", "pipeline.py", "--json", timeout=QUICK)
    assert proc.returncode == 2, proc.stderr
    envelope = json.loads([line for line in proc.stderr.splitlines() if line.startswith("{")][-1])
    assert envelope["kind"] == "usage", envelope
    assert "'report' is not a .py file" in envelope["error"], envelope
    assert "barca get <target>,report <files>" in json.dumps(envelope), envelope
