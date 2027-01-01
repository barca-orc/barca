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
# The worker can reset its peak RSS at the start of a step (Linux; `barca/_rss.py`).
PEAK_PER_STEP = Path("/proc/self/clear_refs").exists()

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

# Two steps in chains of their own and one that reads both key for key, so in a later phase
# than either (#1192): it is loaded beside them, a key starting when its own two inputs are
# done. `joined` is a call for each key; `counted` is cut by count, by the coordinator.
LATER = """
import json
import pathlib
import time

from barca import asset, collect, partitions

HERE = pathlib.Path(__file__).parent
FAILS = json.loads((HERE / "fails.json").read_text())
RETAILERS = [f"r{i:02}" for i in range(KEYS)]


def span(name):
    with (HERE / "spans.txt").open("a") as f:
        f.write(f"{name} {time.time()}\\n")


@asset(partitions={"retailer": partitions(RETAILERS)})
def left(retailer: str) -> int:
    if retailer in FAILS["always"]:
        raise ValueError("never")
    if retailer in FAILS["once"]:
        time.sleep(SLOW)
    span(f"left[{retailer}]")
    return int(retailer[1:])


@asset(partitions={"retailer": partitions(RETAILERS)})
def right(retailer: str) -> int:
    return 100


@asset(partitions={"retailer": partitions(RETAILERS)}, inputs={"a": left, "b": right}, batch=1)
def joined(retailer: list[str], a: dict[str, int], b: dict[str, int]) -> dict:
    span(f"joined[{retailer[0]}]")
    return {r: a[r] + b[r] for r in retailer}


@asset(partitions={"retailer": partitions(RETAILERS)}, inputs={"a": left, "b": right}, batch=4)
def counted(retailer: list[str], a: dict[str, int], b: dict[str, int]) -> dict:
    with (HERE / "calls.txt").open("a") as f:
        f.write(json.dumps(sorted(retailer)) + "\\n")
    return {r: a[r] - b[r] for r in retailer}


@asset(inputs={"sums": collect(joined), "differences": collect(counted)})
def total(sums: list, differences: list) -> int:
    return sum(sums) + sum(differences)
""".replace("KEYS", str(KEYS))
SLOW = 4.0

# What differs between two runs of one pipeline whatever they do.
TIMED = re.compile(r"seconds|elapsed|peak_rss|^run_id$")


def run(
    root: Path,
    name: str,
    window: int | None,
    once=(),
    always=(),
    pipeline=PIPELINE,
    target="total",
) -> dict:
    """Run the pipeline in `root/name`; what the run printed, did and recorded."""
    project = root / name
    project.mkdir(exist_ok=True)
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(pipeline.replace("SLOW", str(SLOW)))
    (project / "fails.json").write_text(json.dumps({"once": list(once), "always": list(always)}))
    env = clean_env(BARCA_POOL_SIZE="2", BARCA_TRACE_TIMING="1")
    if window:
        env["BARCA_TEST_LOAD_WINDOW"] = str(window)
    proc = barca(project, "get", target, "pipeline.py", "--json", env=env)
    calls = project / "calls.txt"
    spans = project / "spans.txt"
    with closing(sqlite3.connect(project / ".barca/metadata.db")) as db:
        rows = db.execute(
            "SELECT node_id, run_hash, status, attempts, artifact_path, artifact_format, "
            "artifact_size_bytes, output_hash, error_message, error_type, skip_reason, "
            "batch_id IS NOT NULL, components, rows, observation_hash, sinks_json, "
            "cpu_seconds IS NOT NULL, max_rss_bytes, run_id IS NOT NULL "
            "FROM materializations ORDER BY node_id, id"
        ).fetchall()
        rows = [
            tuple(here(project, field) for field in (*row[:-2], measured(row[-2]), row[-1]))
            for row in rows
        ]
        batches = db.execute(
            "SELECT group_concat(node_id, ' ') FROM (SELECT node_id, batch_id FROM "
            "materializations WHERE batch_id IS NOT NULL ORDER BY node_id) GROUP BY batch_id"
        ).fetchall()
    return {
        "code": proc.returncode,
        "document": scrub(json.loads(here(project, proc.stdout))),
        "windows": [int(n) for n in re.findall(r"_loaded \((\d+) window", proc.stderr)],
        "preparations": [int(n) for n in re.findall(r"key_preparation (\d+) keys", proc.stderr)],
        "window_limit": window,
        "progress": re.findall(r"\[barca\] (\d+/\d+ steps)", proc.stderr),
        "calls": sorted(calls.read_text().splitlines()) if calls.exists() else [],
        "ended": {
            name: float(at)
            for name, at in (line.split() for line in spans.read_text().splitlines())
        }
        if spans.exists()
        else {},
        "rows": rows,
        "batches": sorted(b[0] for b in batches),
        "artifacts": {
            str(p.relative_to(project)): p.read_bytes()
            for p in sorted((project / ".barca").rglob("*"))
            if p.is_file() and "artifacts" in p.parts
        },
    }


def measured(peak: int | None) -> bool | None:
    """Whether a step's row has a peak RSS, where that is the same for the same step in any
    run: on Linux, where the worker resets the peak before each step (`barca/_rss.py`).
    Elsewhere a step has one only if it raised the peak of the worker's whole life, which
    depends on what that worker ran before it, so a run in windows and a run loaded whole
    differ by design: there the value is checked for what it may be and left out of the rows.
    """
    assert peak is None or peak > 0, peak
    return (peak is not None) if PEAK_PER_STEP else None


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


def same(windowed: dict, whole: dict, beside: bool = False) -> None:
    """`beside`: steps of two phases ran at once, and are reported in the order they ended."""
    assert max(whole["windows"]) == 1, whole["windows"]
    # Decisions now split before coordinator loads: each load can itself be a single
    # window. Prove that preparation really split, rather than relying on a later split.
    assert max(windowed["preparations"]) <= windowed["window_limit"]
    assert max(whole["preparations"]) > max(windowed["preparations"])
    # Downstream keys become ready in timing-dependent groups. Compare work covered,
    # since the total fragment count can coincide even when the first load split.
    assert sum(windowed["preparations"]) == sum(whole["preparations"])
    for part in ("code", "progress", "calls", "batches", "rows", "artifacts"):
        assert windowed[part] == whole[part], part
    documents = [dict(ran["document"]) for ran in (windowed, whole)]
    if beside:
        for document, ran in zip(documents, (windowed, whole), strict=True):
            document["steps"] = sorted(document["steps"], key=lambda step: step["id"])
            if "failed_node" in document:
                # Both failures are in the same earliest phase. The contract reports
                # whichever is collected first, which can change with overlapping loads.
                failed = {row[0] for row in ran["rows"] if row[2] == "failed"}
                assert document["failed_node"] in failed
                document["failed_node"] = "first collected failure"
    assert documents[0] == documents[1]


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


def test_a_step_of_a_later_phase_starts_beside_a_step_loaded_in_windows(tmp_path):
    # `left` is slow for one key of its first window, which keeps that window open while the
    # others are loaded and read. Once the last of them is loaded, every key of `left` is
    # with the coordinator or recorded, and `joined` is loaded beside it: its other keys are
    # over before the slow one. With #655 it waited for the whole of `left`.
    whole = run(tmp_path, "whole", None, once=["r05"], pipeline=LATER)
    windowed = run(tmp_path, "windowed", 8, once=["r05"], pipeline=LATER)
    same(windowed, whole, beside=True)
    assert windowed["code"] == 0, windowed["document"]
    for ran, at_least in ((whole, 1), (windowed, KEYS // 2)):
        ended = ran["ended"]
        early = [
            name
            for name, at in ended.items()
            if name.startswith("joined[") and at < ended["left[r05]"]
        ]
        # (A worker takes several keys of a step at a time, and the slow key holds the ones
        # taken with it: more of them when the step is loaded whole.)
        assert len(early) >= at_least, sorted(early)
    # The step itself was loaded in windows too: it holds no more of the run than `left`.
    assert max(windowed["preparations"]) <= windowed["window_limit"]
    # Calls cut by count are cut over one load, so that step waits for `left` as a whole
    # when `left` is loaded in windows, and is cut the same either way.
    assert len(windowed["calls"]) == KEYS // 4


def test_a_key_that_fails_under_a_step_started_beside_its_windows_fails_what_reads_it(tmp_path):
    # r03 fails in a window that is read before `joined` is loaded (its key is dropped when
    # the step is prepared), r37 in one the coordinator still holds (its key is skipped
    # there). Both are reported as the whole load reports them.
    whole = run(tmp_path, "whole", None, once=["r05"], always=["r03", "r37"], pipeline=LATER)
    windowed = run(tmp_path, "windowed", 8, once=["r05"], always=["r03", "r37"], pipeline=LATER)
    same(windowed, whole, beside=True)
    assert windowed["code"] == 1
    statuses = {row[0]: row[2] for row in windowed["rows"]}
    for key in ("r03", "r37"):
        assert statuses[f"pipeline.py:left[retailer={key}]"] == "failed"
        assert f"pipeline.py:joined[retailer={key}]" not in statuses
    done = [node for node, status in statuses.items() if status == "success"]
    assert sum(node.startswith("pipeline.py:joined[") for node in done) == KEYS - 2
    assert sum(node.startswith("pipeline.py:counted[") for node in done) == KEYS - 2
    assert "pipeline.py:total" not in done


# More keys than a run lists (1,000): what the run returns of `second` is a count, how many
# it computed and the first thousand of those.
MANY = 1100
LISTED = """
import json
import pathlib

from barca import asset, partitions

HERE = pathlib.Path(__file__).parent
FAILS = json.loads((HERE / "fails.json").read_text())
KEYS = [f"k{i:04}" for i in range(MANY)]


@asset(partitions={"k": partitions(KEYS)}, retries=2)
def first(k: str) -> int:
    tried = HERE / f"tried-{k}"
    if k in FAILS["once"] and not tried.exists():
        tried.write_text("")
        raise RuntimeError("once")
    return int(k[1:]) + FAILS.get("add", 0)


@asset(partitions={"k": partitions(KEYS)}, inputs={"a": first})
def second(k: str, a: int) -> int:
    return a + 1
""".replace("MANY", str(MANY))


def test_a_target_of_more_keys_than_are_listed_is_reported_and_recorded_the_same(tmp_path):
    # What a run keeps of a finished step is its output and nothing else, and the keys it
    # returns are summarized without being listed (#655). The document, the rows (with their
    # attempts, components and whether the worker's times are there) and the artifacts are
    # those of the run loaded whole, for a run that computes every key, one that finds every
    # key cached, and one that computes some of them again.
    whole = run(tmp_path, "whole", None, once=["k0700"], pipeline=LISTED, target="second")
    windowed = run(tmp_path, "windowed", 64, once=["k0700"], pipeline=LISTED, target="second")
    same(windowed, whole)
    assert windowed["code"] == 0, windowed["document"]
    returned = windowed["document"]["final_output"]["_barca_partitions"]
    assert (returned["keys"], returned["computed"], returned["cached"]) == (MANY, MANY, 0)
    assert list(returned["outputs"]) == [f"k=k{i:04}" for i in range(1000)]
    rows = {row[0]: row for row in windowed["rows"]}
    assert len(windowed["rows"]) == len(rows) == 2 * MANY
    assert rows["pipeline.py:first[k=k0700]"][3] == 2
    # Every row was written by whoever had it, with what the worker reported.
    assert all(row[2] == "success" and row[12] and row[16] and row[18] for row in rows.values())
    steps = {step["id"]: step for step in windowed["document"]["steps"]}
    assert steps["pipeline.py:first"]["attempts"] == 2
    assert steps["pipeline.py:second"]["attempts"] == 1

    # Finished exact estimates are recorded while their in-memory entries leave the model.
    # Every key still has history for the next admission, including the retried key.
    for name in ("whole", "windowed"):
        with closing(sqlite3.connect(tmp_path / name / ".barca/metadata.db")) as db:
            for base in ("pipeline.py:first", "pipeline.py:second"):
                count, minimum = db.execute(
                    "SELECT COUNT(*), MIN(samples) FROM cost_estimates "
                    "WHERE base_id = ? AND node_id != ?",
                    (base, base),
                ).fetchone()
                assert count == MANY
                assert minimum >= 1

    # Again: every key is cached, and the summary says so.
    for name, window in (("whole", None), ("windowed", 64)):
        again = run(tmp_path, name, window, pipeline=LISTED, target="second")
        assert again["code"] == 0, again["document"]
        returned = again["document"]["final_output"]["_barca_partitions"]
        assert (returned["keys"], returned["computed"], returned["cached"]) == (MANY, 0, MANY)
        assert again["document"]["steps_executed"] == 0
        assert len(again["rows"]) == 2 * MANY
