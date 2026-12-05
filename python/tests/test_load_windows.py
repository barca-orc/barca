"""A large dispatch is handed to the coordinator a window at a time (#655).

A step of more keys than a window holds (10,000 steps) is loaded in parts, and each part is
read and released when its steps are over. Nothing a run produces or records may differ for
it: these tests run one pipeline whole and in windows of eight steps
(`BARCA_TEST_LOAD_WINDOW`) and compare what each left.

Contract: specs/behavior/performance.md ("Cold runs over many keys").
"""

import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path

from .helpers import barca, clean_env

KEYS = 40

PIPELINE = """
import json
import pathlib

from barca import asset, collect, partitions_from, sensor

HERE = pathlib.Path(__file__).parent
FAILS = json.loads((HERE / "fails.json").read_text())


@sensor()
def versions() -> dict:
    return {f"r{i}": 1 for i in range(KEYS)}


@asset(partitions={"retailer": partitions_from(versions)}, retries=3)
def cleaned(retailer: str, versions: int) -> dict:
    tried = HERE / f"tried-{retailer}"
    if retailer in FAILS["once"] and not tried.exists():
        tried.write_text("")
        raise RuntimeError("once")
    if retailer in FAILS["always"]:
        raise ValueError("never")
    return {"retailer": retailer, "amount": int(retailer[1:])}


@asset(partitions={"retailer": partitions_from(cleaned)}, batch=4)
def scored(retailer: list[str], cleaned: dict[str, dict]) -> dict:
    with (HERE / "calls.txt").open("a") as f:
        f.write(json.dumps(sorted(retailer)) + "\\n")
    return {r: cleaned[r]["amount"] * 2 for r in retailer}


@asset(inputs={"scores": collect(scored)})
def total(scores: list) -> int:
    return sum(scores)
""".replace("KEYS", str(KEYS))

# What differs between two runs of one pipeline whatever they do.
TIMED = re.compile(r"seconds|elapsed|peak_rss|^run_id$")


def run(root: Path, name: str, window: int | None, once=(), always=()) -> dict:
    """Run the pipeline in `root/name`; what the run printed, did and recorded."""
    project = root / name
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(PIPELINE)
    (project / "fails.json").write_text(json.dumps({"once": list(once), "always": list(always)}))
    env = clean_env(BARCA_POOL_SIZE="2", BARCA_TRACE_TIMING="1")
    if window:
        env["BARCA_TEST_LOAD_WINDOW"] = str(window)
    proc = barca(project, "get", "total", "pipeline.py", "--json", env=env)
    calls = project / "calls.txt"
    with closing(sqlite3.connect(project / ".barca/metadata.db")) as db:
        rows = db.execute(
            "SELECT node_id, run_hash, status, attempts, artifact_path, artifact_format, "
            "artifact_size_bytes, output_hash, error_message, error_type, skip_reason, "
            "batch_id IS NOT NULL FROM materializations ORDER BY node_id, id"
        ).fetchall()
        rows = [tuple(here(project, field) for field in row) for row in rows]
        batches = db.execute(
            "SELECT group_concat(node_id, ' ') FROM (SELECT node_id, batch_id FROM "
            "materializations WHERE batch_id IS NOT NULL ORDER BY node_id) GROUP BY batch_id"
        ).fetchall()
    return {
        "code": proc.returncode,
        "document": scrub(json.loads(here(project, proc.stdout))),
        "windows": [int(n) for n in re.findall(r"_loaded \((\d+) window", proc.stderr)],
        "progress": re.findall(r"\[barca\] (\d+/\d+ steps)", proc.stderr),
        "calls": sorted(calls.read_text().splitlines()) if calls.exists() else [],
        "rows": rows,
        "batches": sorted(b[0] for b in batches),
        "artifacts": {
            str(p.relative_to(project)): p.read_bytes()
            for p in sorted((project / ".barca").rglob("*"))
            if p.is_file() and "artifacts" in p.parts
        },
    }


def here(project: Path, text):
    """`text` without the project's own path, which a traceback names."""
    return text.replace(str(project), "") if isinstance(text, str) else text


def total(project: Path, document: dict) -> int:
    return json.loads((project / document["final_output"]["_barca_artifact"]["path"]).read_text())


def scrub(value):
    if isinstance(value, dict):
        return {k: scrub(v) for k, v in value.items() if not TIMED.search(k)}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    return value


def same(windowed: dict, whole: dict) -> None:
    assert max(whole["windows"]) == 1, whole["windows"]
    assert max(windowed["windows"]) > 2, windowed["windows"]
    for part in ("code", "progress", "calls", "batches", "rows", "artifacts", "document"):
        assert windowed[part] == whole[part], part


def test_a_run_in_windows_leaves_what_the_run_loaded_whole_does(tmp_path):
    whole = run(tmp_path, "whole", None, once=["r13"])
    windowed = run(tmp_path, "windowed", 8, once=["r13"])
    same(windowed, whole)
    assert windowed["code"] == 0
    assert total(tmp_path / "windowed", windowed["document"]) == sum(2 * i for i in range(KEYS))
    assert windowed["progress"][-1] == f"{2 * KEYS + 2}/{2 * KEYS + 2} steps"
    # Every key was computed once, in calls of four, and the retried key says so.
    assert len(windowed["calls"]) == KEYS // 4
    attempts = {row[0]: row[3] for row in windowed["rows"]}
    assert attempts["pipeline.py:cleaned[retailer=r13]"] == 2
    assert sum(attempts.values()) == 2 * KEYS + 3


def test_a_key_that_fails_in_one_window_fails_only_what_reads_it(tmp_path):
    whole = run(tmp_path, "whole", None, always=["r29"])
    windowed = run(tmp_path, "windowed", 8, always=["r29"])
    same(windowed, whole)
    assert windowed["code"] == 1
    assert windowed["document"]["failed_node"] == "pipeline.py:cleaned[retailer=r29]"
    statuses = {row[0]: row[2] for row in windowed["rows"]}
    assert statuses["pipeline.py:cleaned[retailer=r29]"] == "failed"
    # Every other key of both steps ran, in the windows before and after the failure.
    done = [node for node, status in statuses.items() if status == "success"]
    assert len(done) == 1 + 2 * (KEYS - 1), statuses
    assert "pipeline.py:scored[retailer=r29]" not in done
    assert "pipeline.py:total" not in done

    # The next run computes what is missing and nothing else.
    project = tmp_path / "windowed"
    (project / "fails.json").write_text(json.dumps({"once": [], "always": []}))
    env = clean_env(BARCA_POOL_SIZE="2", BARCA_TEST_LOAD_WINDOW="8")
    again = barca(project, "get", "total", "pipeline.py", "--json", env=env)
    assert again.returncode == 0, again.stderr
    document = json.loads(again.stdout)
    assert document["steps_executed"] == 4, document
    assert total(project, document) == sum(2 * i for i in range(KEYS))
