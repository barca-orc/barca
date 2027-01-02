"""Computed and published (#1006, #1158): no step waits for a sink's destination.

A step prepares its sinks as local files and is done; the run's publisher
(`python -m barca._sinks publish`) moves them to their paths while the steps go on, several at
once, and the run waits for it at its end. These tests slow the publisher down (never the
steps) and check that:

- the step after a slow sink runs while that sink is still being published;
- the keys of a partitioned asset are published side by side, with one worker, with and
  without `batch=`: a thousand small keys are bound by the destination, not by one request at a
  time;
- a sink that is not published is owed: the step and the run succeed, the run's JSON and a
  warning say so, `barca status` shows it, and the next run publishes it without running the
  step;
- nothing is left in the run's sink staging.
"""

import json
import os
import time
from pathlib import Path

import pytest

from .helpers import SERVE, barca

pytest.importorskip("pandas")


def run(cwd: Path, *args: str, env: dict | None = None):
    full = {**os.environ, "PYTHONPATH": f"{cwd}{os.pathsep}{os.environ.get('PYTHONPATH', '')}"}
    full.update(env or {})
    return barca(cwd, *args, env=full, timeout=SERVE)


def get(cwd: Path, target: str, env: dict | None = None) -> tuple[dict, str]:
    proc = run(cwd, "get", target, "pipeline.py", "--sinks", "declared", "--json", env=env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return json.loads(proc.stdout), proc.stderr


def cache_of(cwd: Path, node: str) -> dict:
    proc = run(cwd, "status", "pipeline.py", "--json")
    assert proc.returncode == 0, proc.stderr
    (found,) = [n for n in json.loads(proc.stdout)["nodes"] if n["id"] == node]
    return found["cache"]


def slow_publisher(cwd: Path, seconds: float, what: str) -> None:
    """Make every publication of `what` (`copy_file` for a file sink, `swap_in` for a dataset
    key) take `seconds` longer, in whichever process publishes."""
    patch = {
        "copy_file": (
            "_copy = _sinks.copy_file\n"
            "def slow(source, dest):\n"
            f"    time.sleep({seconds})\n"
            "    return _copy(source, dest)\n"
            "_sinks.copy_file = slow\n"
        ),
        "swap_in": (
            "_swap = _sinks._LocalTarget.swap_in\n"
            "def slow(self, stage, rel, marker_layout):\n"
            f"    time.sleep({seconds})\n"
            "    return _swap(self, stage, rel, marker_layout)\n"
            "_sinks._LocalTarget.swap_in = slow\n"
        ),
    }[what]
    (cwd / "sitecustomize.py").write_text("import time\nfrom barca import _sinks\n" + patch)


CHAIN = """
import time

from barca import asset, sink


@asset()
def first() -> dict:
    return {"n": 1}
sink("exports/first.json", asset=first)


@asset(inputs={"first": first})
def second(first: dict) -> dict:
    with open("second-ran.txt", "w") as f:
        f.write(str(time.time()))
    return {"n": first["n"] + 1}
"""


def test_the_next_step_runs_while_a_sink_is_published(tmp_path):
    (tmp_path / "pipeline.py").write_text(CHAIN)
    slow_publisher(tmp_path, 1.5, "copy_file")

    result, _ = get(tmp_path, "second", env={"BARCA_POOL_SIZE": "1"})

    assert result["steps_executed"] == 2
    second_ran = float((tmp_path / "second-ran.txt").read_text())
    published = (tmp_path / "exports/first.json").stat().st_mtime
    # `second` ran about 1.5 s before `first`'s sink landed: it did not wait for it.
    assert published - second_ran > 1.0, (published, second_ran)
    assert json.loads((tmp_path / "exports/first.json").read_text()) == {"n": 1}
    steps = {s["id"]: s for s in result["steps"]}
    assert steps["pipeline.py:first"]["sink_seconds"] >= 1.5, steps
    assert steps["pipeline.py:first"]["elapsed_seconds"] < 1.0, steps


KEYED = """
import pandas as pd
from barca import asset, partitions, sink

KEYS = [f"r{{i:02d}}" for i in range(40)]


@asset(partitions={{"retailer": partitions(KEYS)}}{batch})
def scored(retailer: {annotation}) -> pd.DataFrame:
    {body}
sink("exports/scored/", asset=scored)
"""


@pytest.mark.parametrize("batched", [True, False])
def test_the_keys_of_an_asset_are_published_side_by_side(tmp_path, batched):
    if batched:
        text = KEYED.format(
            batch=", batch=20",
            annotation="list[str]",
            body='return pd.DataFrame({"retailer": retailer, "n": [1] * len(retailer)})',
        )
    else:
        text = KEYED.format(batch="", annotation="str", body='return pd.DataFrame({"n": [1]})')
    (tmp_path / "pipeline.py").write_text(text)
    slow_publisher(tmp_path, 0.2, "swap_in")

    started = time.perf_counter()
    result, _ = get(tmp_path, "scored", env={"BARCA_POOL_SIZE": "1"})
    seconds = time.perf_counter() - started

    assert result["steps_executed"] == 40
    assert "sinks" not in result
    keys = sorted(p.name for p in (tmp_path / "exports/scored").iterdir() if p.is_dir())
    assert keys == [f"retailer=r{i:02d}" for i in range(40)]
    # One key after another is 8 s of publishing, with one worker; side by side, under 1 s.
    assert seconds < 6.0, seconds
    # Each key's own publication is on its step, although they overlapped.
    (step,) = result["steps"]
    assert step["sink_seconds"] >= 40 * 0.2, step
    assert not list((tmp_path / ".barca/staging").glob("*/sinks-*")), "staging is left behind"


OWED = """
from barca import asset, sink


@asset()
def report() -> dict:
    return {"rows": 3}
sink("exports/report.json", asset=report)
"""


def test_an_owed_sink_is_reported_and_published_by_the_next_run(tmp_path):
    (tmp_path / "pipeline.py").write_text(OWED)
    # A directory where the sink's file belongs: the sink cannot be published.
    (tmp_path / "exports/report.json/theirs").mkdir(parents=True)

    result, stderr = get(tmp_path, "report")

    assert result["status"] == "success" and result["steps_executed"] == 1
    assert result["sinks"]["owed"] == 1
    assert result["sinks"]["nodes"] == ["pipeline.py:report"]
    assert "IsADirectoryError" in result["sinks"]["error"]
    assert (
        "[barca] warning: 1 sink not published (pipeline.py:report -> exports/report.json)"
        in stderr
    ), stderr
    assert "the next run publishes the sink" in stderr

    assert cache_of(tmp_path, "pipeline.py:report")["state"] == "unsynced"
    assert cache_of(tmp_path, "pipeline.py:report")["reason"] == "sink_owed"
    assert (
        "exports/report.json is not published" in cache_of(tmp_path, "pipeline.py:report")["detail"]
    )

    # Still owed: a cache hit says so again, and runs nothing.
    result, stderr = get(tmp_path, "report")
    assert result["steps_executed"] == 0 and result["sinks"]["owed"] == 1, result

    # Once the path is free, the next run publishes it from the cached result.
    (tmp_path / "exports/report.json/theirs").rmdir()
    (tmp_path / "exports/report.json").rmdir()
    result, stderr = get(tmp_path, "report")
    assert result["steps_executed"] == 0 and "sinks" not in result, result
    assert json.loads((tmp_path / "exports/report.json").read_text()) == {"rows": 3}
    assert "not published" not in stderr
    assert cache_of(tmp_path, "pipeline.py:report")["reason"] == "materialized"

    # And nothing more after that.
    result, stderr = get(tmp_path, "report")
    assert result["steps_executed"] == 0 and "republished" not in stderr, stderr


def test_a_sink_that_cannot_be_prepared_still_fails_its_step(tmp_path):
    (tmp_path / "pipeline.py").write_text(OWED.replace("report.json", "report.parquet"))

    proc = run(tmp_path, "get", "report", "pipeline.py", "--sinks", "declared", "--json")

    assert proc.returncode == 1, proc.stderr
    envelope = json.loads([line for line in proc.stderr.splitlines() if line.startswith("{")][-1])
    assert envelope["kind"] == "step_failed" and envelope["phase"] == "sink", envelope
    assert "cannot be written as parquet" in envelope["error"], envelope
    assert not (tmp_path / "exports").exists()


# ---------------------------------------------------------------------------
# The staging limit is a setting (#1006)
# ---------------------------------------------------------------------------

BUDGET_PIPELINE = """
import os
from barca import asset


@asset
def budget() -> str:
    return os.environ.get("BARCA_SINK_STAGING_BUDGET", "unset")
"""


def _budget(tmp_path, env=None, toml=None):
    (tmp_path / "pipeline.py").write_text(BUDGET_PIPELINE)
    if toml is not None:
        (tmp_path / "barca.toml").write_text(toml)
    full = {k: v for k, v in os.environ.items() if not k.startswith("BARCA_SINK_STAGING")}
    full.update(env or {})
    return barca(
        tmp_path,
        "get",
        "budget",
        "pipeline.py",
        "--refresh-all",
        "-o",
        "value",
        env=full,
        timeout=SERVE,
    )


def test_staging_limit_defaults_to_8_gib(tmp_path):
    out = _budget(tmp_path)
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout) == str(8 << 30)


def test_staging_limit_from_toml_and_environment(tmp_path):
    toml = '[execution]\nsink_staging_max_size = "500MB"\n'
    out = _budget(tmp_path, toml=toml)
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout) == "500000000"
    # The environment variable wins over barca.toml.
    out = _budget(tmp_path, env={"BARCA_SINK_STAGING_MAX_SIZE": "2GiB"}, toml=toml)
    assert json.loads(out.stdout) == str(2 << 30)
    out = _budget(tmp_path, env={"BARCA_SINK_STAGING_MAX_SIZE": "off"}, toml=toml)
    assert json.loads(out.stdout) == "unset"


def test_invalid_staging_limit_is_a_usage_error(tmp_path):
    out = _budget(tmp_path, env={"BARCA_SINK_STAGING_MAX_SIZE": "lots"})
    assert out.returncode == 2, out.stderr
    assert "BARCA_SINK_STAGING_MAX_SIZE" in out.stderr
    out = _budget(tmp_path, toml="[execution]\nsink_staging_max_size = true\n")
    assert out.returncode == 2, out.stderr
    assert "[execution] sink_staging_max_size" in out.stderr


def test_a_step_publishes_its_own_sinks_past_the_limit(tmp_path, monkeypatch):
    from barca import _sinks

    staging = tmp_path / "123" / "sinks-run"
    staging.mkdir(parents=True)
    (staging / "waiting.bin").write_bytes(b"x" * 100)
    monkeypatch.setattr(_sinks, "_waiting", (0.0, 0))
    monkeypatch.delenv("BARCA_SINK_STAGING_BUDGET", raising=False)
    assert not _sinks.over_budget(staging)  # no limit
    monkeypatch.setenv("BARCA_SINK_STAGING_BUDGET", "100")
    assert not _sinks.over_budget(staging)  # at the limit, not past it
    monkeypatch.setattr(_sinks, "_waiting", (0.0, 0))
    monkeypatch.setenv("BARCA_SINK_STAGING_BUDGET", "99")
    assert _sinks.over_budget(staging)


def test_write_only_sink_reuses_only_confirmed_bytes(tmp_path, monkeypatch):
    from barca import _sinks

    monkeypatch.chdir(tmp_path)
    writes = []
    target = "s3://reports/out.json"
    source = tmp_path / "result.json"

    class WriteOnly:
        def open(self, *args):
            raise PermissionError("write-only")

    def upload(src, dest):
        writes.append((dest, src.read_bytes()))
        return src.stat().st_size

    monkeypatch.setattr(_sinks._storage, "get_fs", lambda uri: WriteOnly())
    monkeypatch.setattr(_sinks, "copy_file", upload)
    for contents in [b"1", b"1", b"2", b"2"]:
        source.write_bytes(contents)
        assert _sinks._publish_file(source, target) == 1
    assert writes == [(target, b"1"), (target, b"2")]
