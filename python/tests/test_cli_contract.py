"""The CLI contract (`barca docs contract`): JSON output schemas, the error envelope and the
`--agent` line formats, snapshotted from the real binary.

Each case runs one command on the fixture pipeline below and reduces its output to a schema:
every key path with its JSON type, never values. Paths, run ids, hashes and timings therefore
never reach a snapshot. The schemas are compared against `snapshots/cli_contract/<case>.txt`
and against the generated tables in `crates/barca-cli/docs/contract.md`, so a change to any
command's output fails CI until both are updated in the same PR:

    scripts/update-cli-snapshots.sh            # everything (help, flags, schemas), then review
    BARCA_UPDATE_SNAPSHOTS=1 pytest python/tests/test_cli_contract.py   # just this half

The `--help` snapshots and the flag tables live in `crates/barca-cli/src/contract.rs`
(`cargo test -p barca`).
"""

import json
import os
import re
import shutil
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path

import pytest
from barca.api import _find_binary
from .helpers import QUICK, RUN, SERVE

REPO = Path(__file__).resolve().parents[2]
SNAPSHOTS = Path(__file__).resolve().parent / "snapshots" / "cli_contract"
CONTRACT_MD = REPO / "crates" / "barca-cli" / "docs" / "contract.md"
UPDATE = os.environ.get("BARCA_UPDATE_SNAPSHOTS", "") not in ("", "0")
UPDATE_HINT = (
    "If this change to the CLI surface is deliberate, update the snapshots and the contract in "
    "the same PR: scripts/update-cli-snapshots.sh (or BARCA_UPDATE_SNAPSHOTS=1 pytest "
    "python/tests/test_cli_contract.py), then review the diff."
)

SQL_FILE = "queries.sql"

PIPELINE = """
import os

import pandas as pd
from barca import asset, collect, partitions, task, group


@asset()
def numbers() -> list:
    return [{"n": 1}, {"n": 2}, {"n": 3}]


@asset(inputs={"rows": numbers}, env=["CONTRACT_REGION", "CONTRACT_API_TOKEN"])
def total(rows: list) -> dict:
    return {"total": sum(r["n"] for r in rows)}


@asset(inputs={"rows": numbers})
def frame(rows: list) -> pd.DataFrame:
    return pd.DataFrame(rows)


@asset(partitions={"k": partitions(["a", "b"])})
def per_key(k: str) -> dict:
    return {"key": k}


@asset(inputs={"parts": collect(per_key)})
def keys(parts: list) -> list:
    return sorted(p["key"] for p in parts)


@asset(partitions={"k": partitions(["ok", "bad"])})
def flaky(k: str) -> dict:
    if k == "bad":
        raise ValueError("contract fixture partition failure")
    return {"key": k}


# `rows` is never used and `CONTRACT_REPORT_TITLE` is read without being declared: the plan
# warnings of the fixture (`unused_input`, `undeclared_env`), so the commands that plan `report`
# show a filled `warnings` array and the others an empty one.
@task(inputs={"t": total, "rows": numbers})
def report(t: dict, rows: list) -> dict:
    print("task output" + os.environ.get("CONTRACT_REPORT_TITLE", ""))
    return {"reported": t["total"]}


@task(inputs={"t": total})
def broken(t: dict) -> None:
    raise ValueError("contract fixture failure")

preparation = group("Preparation", members=[numbers], output=numbers)
training = group("Training", members=[preparation, total, report], output=total)

"""


def _graph_asset(node: str) -> dict:
    return {
        "id": node,
        "kind": "asset",
        "runtime": "python",
        "content": {
            "source_file": "graph.py",
            "function_name": node,
            "param_types": {},
            "return_type": None,
        },
        "output_format": "json",
        "code_digest": "fixture-v1",
    }


def _graph_document() -> dict:
    return {
        "schema_version": 1,
        "graph_id": "contract-fixture",
        "nodes": [
            {
                **_graph_asset("result"),
                "partitions": {"k": {"type": "static", "values": ["a", "b"]}},
            },
            _graph_asset("other"),
        ],
    }


GRAPH_SOURCE = "def result(k): return k\n\ndef other(): return 42\n"


# (case, argv, which stream holds the JSON, expected exit code). Run in this order on one
# project, so the state each command sees (what is cached, the run history) is fixed.
CASES: list[tuple[str, list[str], str, int]] = [
    ("plan", ["plan", "pipeline.py"], "stdout", 0),
    ("list", ["list", "pipeline.py", "--json"], "stdout", 0),
    ("list_groups", ["list", "pipeline.py", "--groups", "--json"], "stdout", 0),
    ("list_truncated", ["list", "pipeline.py", "--json", "--limit", "1"], "stdout", 0),
    ("get_dry_run", ["get", "total", "pipeline.py", "--dry-run", "--json"], "stdout", 0),
    ("get", ["get", "total", "pipeline.py", "--json"], "stdout", 0),
    ("get_cached", ["get", "total", "pipeline.py", "--cached-only=local", "--json"], "stdout", 0),
    (
        "get_cached_miss",
        ["get", "per_key", "pipeline.py", "--cached-only=local", "--partition", "k=a,b", "--json"],
        "stdout",
        1,
    ),
    (
        "get_cached_error",
        ["get", "per_key", "pipeline.py", "--cached-only=local", "--partition", "k=a,b", "--json"],
        "stderr",
        1,
    ),
    ("get_value", ["get", "total", "pipeline.py", "-o", "value", "--json"], "stdout", 0),
    ("get_artifact_pointer", ["get", "frame", "pipeline.py", "--json"], "stdout", 0),
    ("sql", ["sql", "select * from frame order by n", "pipeline.py", "--json"], "stdout", 0),
    # A file of statements: two that run (the first cut off at one row) and one that fails.
    ("sql_script", ["sql", "-f", SQL_FILE, "pipeline.py", "--json", "-l", "1"], "stdout", 2),
    ("get_partitioned", ["get", "keys", "pipeline.py", "--json"], "stdout", 0),
    ("get_partition_keys", ["get", "per_key", "pipeline.py", "--json"], "stdout", 0),
    (
        "get_partition_values",
        ["get", "per_key", "pipeline.py", "--partition", "k=a", "-o", "value", "--json"],
        "stdout",
        0,
    ),
    # No target, one key: `per_key` and `flaky` are narrowed (`flaky` has no key `a`), and the
    # fan-in `keys` is skipped (`partition_selection`).
    (
        "get_partition_selection",
        ["get", "pipeline.py", "--partition", "k=a", "--json"],
        "stdout",
        0,
    ),
    (
        "get_partition_selection_dry_run",
        ["get", "pipeline.py", "--partition", "k=a", "--dry-run", "--json"],
        "stdout",
        0,
    ),
    ("plan_partition_selection", ["plan", "pipeline.py", "--partition", "k=a"], "stdout", 0),
    ("get_multi_target", ["get", "total,frame", "pipeline.py", "--json"], "stdout", 0),
    ("run", ["run", "report", "pipeline.py", "--json"], "stdout", 0),
    (
        "run_dry_run_multi_target",
        ["run", "report,broken", "pipeline.py", "--dry-run", "--json"],
        "stdout",
        0,
    ),
    ("run_failed", ["run", "broken", "pipeline.py", "--json"], "stdout", 1),
    ("error_step_failed", ["run", "broken", "pipeline.py", "--json"], "stderr", 1),
    (
        "run_multi_target_failed",
        ["run", "report,broken", "pipeline.py", "--json"],
        "stdout",
        1,
    ),
    ("status", ["status", "pipeline.py", "--json", "--sample", "1"], "stdout", 0),
    ("status_by_cause", ["status", "--cause", "failing", "--fields", "id,cause,root"], "stdout", 0),
    ("status_problems", ["status", "pipeline.py", "--problems", "--json"], "stdout", 0),
    ("status_rollup", ["status", "pipeline.py", "--rollup", "--json"], "stdout", 0),
    ("history", ["history", "--json", "--limit", "1"], "stdout", 0),
    (
        "history_filtered",
        [
            *["history", "--status", "failed", "--target", "broken", "--since", "1d"],
            *["--until", "2999-01-01", "--not-triggered-by", "schedule", "--search", "BROKEN"],
            "--json",
        ],
        "stdout",
        0,
    ),
    (
        "history_activity",
        ["history", "--activity", "--not-triggered-by", "schedule", "--json"],
        "stdout",
        0,
    ),
    ("stats", ["stats", "total", "pipeline.py", "--json"], "stdout", 0),
    ("doctor", ["doctor", "pipeline.py", "--json"], "stdout", 0),
    # A dry run deletes nothing, so the cases after it see the same project. A moved-aside
    # directory is put in place first so every tier of the list has an entry.
    ("gc_dry_run", ["gc", "--max-size", "1", "--dry-run", "--json"], "stdout", 0),
    ("docs_index", ["docs", "--json"], "stdout", 0),
    ("docs_topic", ["docs", "cache", "--json"], "stdout", 0),
    ("error_usage", ["get", "nope", "pipeline.py", "--json"], "stderr", 2),
    ("error_usage_parse", ["list", "pipeline.py", "--jsn", "--json"], "stderr", 2),
    ("history_reconciled", ["history", "--reconcile", "orphan-run", "--json"], "stdout", 0),
    # Last, so no other case sees the failed run.
    ("get_partition_failed", ["get", "flaky", "pipeline.py", "--json"], "stdout", 1),
    # The keys of one partitioned node (#990), read after `flaky` ran: one key succeeded and
    # one failed.
    ("status_keys", ["status", "flaky", "pipeline.py", "--keys", "--json"], "stdout", 0),
    ("status_grid", ["status", "flaky", "pipeline.py", "--grid", "--json"], "stdout", 0),
    # The same keys asked for (#1036): filtered, ordered and paged, then in one picture.
    (
        "status_keys_filtered",
        [
            "status",
            "flaky",
            "pipeline.py",
            "--keys",
            "--state",
            "failed",
            "--value",
            "k=bad",
            "--error",
            "0",
            "--match",
            "BAD",
            "--sort",
            "attempted",
            "--limit",
            "1",
            "--json",
        ],
        "stdout",
        0,
    ),
    ("status_overview", ["status", "flaky", "pipeline.py", "--overview", "--json"], "stdout", 0),
    ("status_key", ["status", "flaky", "pipeline.py", "--key", "k=ok", "--json"], "stdout", 0),
    (
        "graph_plan",
        ["graph", "graph.json", "result", "--plan", "--partition", "k=a"],
        "stdout",
        0,
    ),
    ("graph_run", ["graph", "graph.json", "result"], "stdout", 0),
    ("graph_multi", ["graph", "graph.json", "result", "other"], "stdout", 0),
    # Last: an evaluation records nothing in the project, so no case above or below sees it.
    (
        "evaluate",
        ["evaluate", "total", "pipeline.py", "--given", 'numbers=[{"n": 4}]'],
        "stdout",
        0,
    ),
    # A row without `n` raises: the document is still printed, and the command exits 1.
    (
        "evaluate_failed",
        ["evaluate", "total", "pipeline.py", "--given", "numbers=[{}]"],
        "stdout",
        1,
    ),
]

# Cases that need a setup of their own, run after CASES: (case, stream, expected exit code).
# `get_artifact_mismatch` is `MISMATCH_ARGV` on a second machine of a project with an artifact
# store, after one stored object was overwritten (see `_artifact_mismatch_run`).
STORE_PIPELINE = """
from barca import asset


@asset()
def numbers() -> list:
    return [1, 2, 3]


@asset()
def side() -> int:
    return 10


@asset(inputs={"numbers": numbers})
def total(numbers: list) -> dict:
    return {"total": sum(numbers)}


@asset(inputs={"t": total, "side": side})
def summary(t: dict, side: int) -> dict:
    return {"summary": t["total"] + side}
"""
MISMATCH_ARGV = ["get", "summary", "pipeline.py", "--refresh", "total", "--json"]
SETUP_CASES: list[tuple[str, list[str], str, int]] = [
    ("get_artifact_mismatch", MISMATCH_ARGV, "stdout", 0),
    ("logs", ["logs", "RUN_ID", "--step", "report", "--json"], "stdout", 0),
    ("history_run", ["history", "RUN_ID", "--json"], "stdout", 0),
    (
        "get_bytes_changed",
        ["get", "value", "pipeline.py", "--refresh", "value", "--json"],
        "stdout",
        0,
    ),
    ("status_bytes_changed", ["status", "pipeline.py", "--json"], "stdout", 0),
]
# A project whose artifact store refuses uploads (a read-only directory) after every step
# succeeded (#390): the run, the status and the dry run that report the pending uploads.
UPLOAD_CASES: list[tuple[str, list[str], str, int]] = [
    ("get_uploads_pending", ["get", "summary", "pipeline.py", "--json"], "stdout", 0),
    ("status_unsynced", ["status", "pipeline.py", "--json"], "stdout", 0),
    (
        "get_dry_run_uploads_pending",
        ["get", "summary", "pipeline.py", "--dry-run", "--json"],
        "stdout",
        0,
    ),
]
TIMING_CASE = (
    "get_timing_retry",
    ["get", "value", "pipeline.py", "--json", "--agent"],
    "stdout",
    0,
)
# `get` on a project over a 1-byte cache limit: the result gains `cache`, after a recompute
# made a superseded result to evict (see `_cache_limit_run`).
CACHE_CASE = ("get_cache_evicted", ["get", "total", "pipeline.py", "--json"], "stdout", 0)
# A project whose asset's code was edited after it ran (#558): status and the dry run name what
# changed (`cache.changed`, `steps[].changed`).
CHANGED_CASES: list[tuple[str, list[str], str, int]] = [
    ("status_changed", ["status", "pipeline.py", "--json"], "stdout", 0),
    ("get_dry_run_changed", ["get", "total", "pipeline.py", "--dry-run", "--json"], "stdout", 0),
]
# A project with sensors (#1160): a dry run says where each sensor's value came from
# (`sensors`), assumed from the record or, under `--poll-sensors`, evaluated now. In the
# second case one sensor's value changed and the other fails, so the command exits 1.
SENSOR_PIPELINE = """
from pathlib import Path
from barca import asset, sensor

HERE = Path(__file__).parent


@sensor()
def etag() -> str:
    return (HERE / "etag.txt").read_text()


@sensor()
def feed() -> str:
    if (HERE / "down").exists():
        raise RuntimeError("contract fixture sensor failure")
    return "ok"


@asset(inputs={"etag": etag})
def bronze(etag: str) -> str:
    return etag


@asset(inputs={"feed": feed})
def fed(feed: str) -> str:
    return feed
"""
SENSOR_CASES: list[tuple[str, list[str], str, int]] = [
    ("get_dry_run_sensors", ["get", "pipeline.py", "--dry-run", "--json"], "stdout", 0),
    (
        "get_dry_run_poll_sensors",
        ["get", "pipeline.py", "--dry-run", "--poll-sensors", "--json"],
        "stdout",
        1,
    ),
]
# A target below a fan-in (#1390): `share` reads `total = collect(base)`, so its selected key
# needs every key of `base` and `total`, which `partition_selection.upstream_nodes` names. The
# dry run first, on the fresh project, then the run, both with `--with-upstream`.
UPSTREAM_PIPELINE = """
from barca import asset, collect, partitions


@asset(partitions={"k": partitions(["a", "b", "c"])})
def base(k: str) -> int:
    return len(k)


@asset(inputs={"values": collect(base)})
def total(values: list) -> int:
    return sum(values)


@asset(inputs={"b": base, "t": total}, partitions={"k": partitions(["a", "b", "c"])})
def share(k: str, b: int, t: int) -> str:
    return f"{k}: {b} of {t}"
"""
_UPSTREAM_ARGV = ["get", "share", "pipeline.py", "--partition", "k=a", "--with-upstream"]
UPSTREAM_CASES: list[tuple[str, list[str], str, int]] = [
    ("get_partition_upstream_dry_run", [*_UPSTREAM_ARGV, "--dry-run", "--json"], "stdout", 0),
    ("get_partition_upstream", [*_UPSTREAM_ARGV, "--json"], "stdout", 0),
]
PARTITION_RUN_CASE = ("run_partitioned", ["run", "per_key", "pipeline.py", "--json"], "stdout", 0)
# An asset with a `@sink` (#1004): its step reports `sink_seconds` in the run and in history.
SINK_CASES: list[tuple[str, list[str], str, int]] = [
    ("get_sink", ["get", "exported", "pipeline.py", "--sinks", "declared", "--json"], "stdout", 0),
    ("history_sink", ["history", "RUN_ID", "--json"], "stdout", 0),
]
# An asset whose `@sink` cannot be published (#1006): the run succeeds and reports it owed.
SINK_OWED_CASE = (
    "get_sinks_owed",
    ["get", "exported", "pipeline.py", "--sinks", "declared", "--json"],
    "stdout",
    0,
)
# A run whose sinks are redirected (#1389): the run reports `sinks_mode`.
SINKS_MODE_CASE = (
    "get_sinks_mode",
    ["get", "exported", "pipeline.py", "--sinks", "local:redirected", "--json"],
    "stdout",
    0,
)
# Its dry run reports the same `sinks_mode` and writes nothing.
SINKS_MODE_DRY_RUN_CASE = (
    "get_dry_run_sinks_mode",
    ["get", "exported", "pipeline.py", "--sinks", "off", "--dry-run", "--json"],
    "stdout",
    0,
)
ATTEMPT_CASES = [
    ("history_requeued", ["history", "RUN_ID", "--json"], "stdout", 0),
    ("history_attempt", ["history", "ATTEMPT_ID", "--json"], "stdout", 0),
]

CANCEL_CASE = ("cancel_queued", ["cancel", "RUN_ID", "--server", "SERVER", "--json"], "stdout", 0)
# `history RUN_ID --keys --json` (#1387) prints one object per line, of three types: a schema
# for each, over the lines of runs that between them have every status of a key.
KEYS_ARGV = ["history", "RUN_ID", "--keys", "--json"]
KEYS_CASES = [(f"history_keys_{kind}", KEYS_ARGV, "stdout", 0) for kind in ("run", "key", "node")]
KEYS_PIPELINE = """
from barca import Skip, asset, partitions, task

@asset()
def upstream() -> str:
    return "VERSION"

@asset(partitions={"key": partitions(["k0", "k1"])}, inputs={"upstream": upstream})
def scored(key: str, upstream: str) -> dict:
    return {"key": key, "from": upstream}

@task()
def idle() -> None:
    raise Skip("no work")

@task()
def broken() -> None:
    raise ValueError("no")
"""
ALL_CASES = (
    CASES
    + SETUP_CASES
    + UPLOAD_CASES
    + [TIMING_CASE, CACHE_CASE]
    + CHANGED_CASES
    + SENSOR_CASES
    + UPSTREAM_CASES
    + [PARTITION_RUN_CASE]
    + SINK_CASES
    + [SINK_OWED_CASE, SINKS_MODE_CASE, SINKS_MODE_DRY_RUN_CASE]
    + ATTEMPT_CASES
    + [CANCEL_CASE]
    + KEYS_CASES
)

# Values that are user data, not barca's schema: recorded as `<user value>`.
USER_VALUES = {
    "final_output",
    "final_output.<key>",
    "targets.<name>.final_output",
    "targets.<name>.final_output.<key>",
    "nodes[].shape.sample",
    "rows",
    "statements[].rows",
    "values.<name>",
}
# Objects keyed by user-chosen names (targets, environment variables): keys become `<name>`.
# `error` of `status --grid`: a failed cell's index to its error group.
# `values` of `barca evaluate`: target to value.
NAME_MAPS = {"steps[].env", "targets", "error", "values"}
# A partitioned target's `final_output`: an object keyed by partition key (`k=a`), each an
# artifact pointer or a value. Keys become `<key>`.
PARTITION_MAPS = {"final_output", "targets.<name>.final_output"}


def _is_pointer(v) -> bool:
    return isinstance(v, dict) and "_barca_artifact" in v


def _is_partition_map(path: str, v) -> bool:
    return (
        path in PARTITION_MAPS
        and isinstance(v, dict)
        and not _is_pointer(v)
        and bool(v)
        and all(re.fullmatch(r"[^=,]+=[^,]*(,[^=,]+=[^,]*)*", k) for k in v)
    )


# `--agent` stderr lines, normalized: timings and counters become placeholders.
AGENT_RUNS = [
    ["get", "keys", "pipeline.py", "--agent", "--refresh-all"],
    ["get", "total", "pipeline.py", "--agent"],
    ["run", "broken", "pipeline.py", "--agent"],
    ["run", "report", "pipeline.py", "--agent"],
]


def _type(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "integer"
    if isinstance(v, float):
        return "number"
    if isinstance(v, str):
        return "string"
    if isinstance(v, list):
        return "array"
    return "object"


def schema(doc, *examples) -> dict[str, tuple[str, bool]]:
    """Paths across observed documents -> (type union, present on every parent instance)."""
    types: dict[str, set[str]] = {}
    seen: dict[str, int] = {}  # path -> how many values were seen there
    objects: dict[str, int] = {}  # path -> how many of those were objects
    parents: dict[str, str] = {}  # path -> parent object path

    def walk(path: str, v) -> None:
        seen[path] = seen.get(path, 0) + 1
        if isinstance(v, dict):
            objects[path] = objects.get(path, 0) + 1
        if _is_partition_map(path, v):
            types.setdefault(path, set()).add("object")
            for child in v.values():
                parents[f"{path}.<key>"] = path
                walk(f"{path}.<key>", child)
            return
        if path in USER_VALUES and not _is_pointer(v):
            types.setdefault(path, set()).add("<user value>")
            return
        types.setdefault(path, set()).add(_type(v))
        if isinstance(v, dict):
            for k, child in v.items():
                key = "<name>" if path in NAME_MAPS else k
                child_path = f"{path}.{key}" if path else key
                parents[child_path] = path
                walk(child_path, child)
        elif isinstance(v, list):
            for child in v:
                parents[f"{path}[]"] = path
                walk(f"{path}[]", child)

    for example in (doc, *examples):
        walk("", example)
    out = {}
    for path, ts in types.items():
        if not path:
            continue
        parent = parents[path]
        # A key is optional when its parent appeared as an object more often than the key did
        # (a `null` parent does not count). Array items and `<name>` entries are never optional.
        optional = (
            not path.endswith("[]")
            and not path.endswith("<name>")
            and not path.endswith("<key>")
            and seen[path] < objects.get(parent, 1)
        )
        out[path] = ("|".join(sorted(ts)), not optional)
    return dict(sorted(out.items()))


def command_schema(doc, *, slow_import=False):
    # Import reporting has a real wall-time threshold. Keep normal cases stable on
    # slow CI hosts and snapshot that optional field in the controlled timing case.
    if not slow_import and isinstance(doc, dict):
        for step in doc.get("steps", []):
            step.pop("import_seconds", None)
    # A dry run's memory estimate (#1152) is there when the step's earlier runs measured a
    # peak: every step on Linux, only some elsewhere. Its shape is held by contract.md's
    # experimental table and test_memory_budget.py, not by the snapshots.
    if isinstance(doc, dict) and doc.get("dry_run"):
        for step in doc.get("steps", []):
            step.pop("memory", None)
    return schema(doc)


def render_snapshot(argv: list[str], stream: str, code: int, s: dict, what: str = "") -> str:
    lines = [f"# barca {' '.join(argv)}  ({stream}, exit {code}){what}"]
    for path, (ty, always) in s.items():
        lines.append(f"{path} : {ty}{'' if always else '  (optional)'}")
    return "\n".join(lines) + "\n"


def render_table(s: dict) -> str:
    rows = ["| Key | Type | Present |", "|---|---|---|"]
    for path, (ty, always) in s.items():
        ty = ty.replace("|", " \\| ").replace("<user value>", "`<user value>`")
        rows.append(f"| `{path}` | {ty} | {'always' if always else 'sometimes'} |")
    return "\n".join(rows)


def normalize_agent_line(line: str) -> str:
    if line.startswith("[barca] importing "):
        return "[barca] importing <module>"
    line = re.sub(r"\d+(\.\d+)?s\b", "<secs>s", line)
    line = re.sub(r"\(\d+/\d+\)", "(<n>/<total>)", line)
    line = re.sub(r"\] \d+/\d+ steps", "] <n>/<total> steps", line)
    return line


# ─── generated blocks in contract.md ─────────────────────────────────────────


def block_bounds(doc: str, name: str) -> tuple[int, int]:
    begin = f"<!-- BEGIN GENERATED {name} -->"
    end = f"<!-- END GENERATED {name} -->"
    start = doc.find(begin)
    assert start >= 0, f"contract.md has no `{name}` block markers"
    start += len(begin)
    stop = doc.find(end, start)
    assert stop >= 0, f"contract.md has no end marker for `{name}`"
    return start, stop


def get_block(doc: str, name: str) -> str:
    start, stop = block_bounds(doc, name)
    return doc[start:stop].strip("\n")


def set_block(doc: str, name: str, content: str) -> str:
    start, stop = block_bounds(doc, name)
    return doc[:start] + "\n" + content.strip("\n") + "\n" + doc[stop:]


def check(path: Path, actual: str) -> None:
    if UPDATE:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(actual)
        return
    assert path.exists(), f"missing snapshot {path.relative_to(REPO)}\n\n{UPDATE_HINT}"
    expected = path.read_text()
    assert expected == actual, f"{path.relative_to(REPO)} is out of date.\n\n{UPDATE_HINT}"


# ─── running the fixture ─────────────────────────────────────────────────────


def _env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("BARCA_")}
    env.pop("CONTRACT_API_TOKEN", None)
    env["CONTRACT_REGION"] = "eu"
    env["BARCA_PROGRESS_SECS"] = "0"  # no "still running" lines from a slow CI machine
    return env


@pytest.fixture(scope="module")
def runs(tmp_path_factory) -> dict:
    """Run every case once, in order, on one project. Returns case -> (schema, rendered)."""
    binary = _find_binary()
    cwd = tmp_path_factory.mktemp("contract")
    (cwd / "pipeline.py").write_text(PIPELINE)
    (cwd / "graph.py").write_text(GRAPH_SOURCE)
    (cwd / "graph.json").write_text(json.dumps(_graph_document()))
    env = _env()

    def barca(argv: list[str]) -> subprocess.CompletedProcess:
        return subprocess.run(
            [binary, *argv], cwd=cwd, env=env, capture_output=True, text=True, timeout=SERVE
        )

    out: dict = {}
    for case, argv, stream, code in CASES:
        if case == "sql_script":
            (cwd / SQL_FILE).write_text(
                "select * from frame order by n;\nset threads = 2;\nselect * from nowhere;\nselect 1"
            )
        if case == "gc_dry_run":
            aside = cwd / ".barca/artifacts/pipeline.py--numbers/old.json.moved-aside"
            aside.mkdir(parents=True)
            (aside / "junk").write_text("x")
        if case == "history_reconciled":
            with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
                conn.execute(
                    "INSERT INTO runs(run_id,command,files,target,status,steps_total,steps_executed,pid,host,owner) "
                    "VALUES ('orphan-run','get','[]','total','running',3,1,1,'unavailable-container','')"
                )
                conn.commit()
        # error_step_failed reads the same invocation's stderr as run_failed.
        if case == "error_step_failed":
            proc = out["run_failed"][2]
        else:
            proc = barca(argv)
        assert proc.returncode == code, (
            f"barca {' '.join(argv)}: exit {proc.returncode}, expected {code}\n"
            f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
        text = (
            proc.stdout
            if stream == "stdout"
            else next(line for line in reversed(proc.stderr.splitlines()) if line.startswith("{"))
        )
        doc = json.loads(text)
        s = command_schema(doc)
        if case == "sql_script":
            examples = []
            for source, expected in (("select 1 as n", 0), ("-- comment only", 0), ("select '", 2)):
                (cwd / SQL_FILE).write_text(source)
                sample = barca(argv)
                assert sample.returncode == expected, sample.stderr
                examples.append(json.loads(sample.stdout))
            s = schema(doc, *examples)
        out[case] = (s, render_snapshot(argv, stream, code, s), proc)

    run_id = json.loads(out["run_multi_target_failed"][2].stdout)["run_id"]
    logs_argv = ["logs", run_id, "--step", "report", "--json"]
    proc = barca(logs_argv)
    assert proc.returncode == 0, proc.stderr
    s = command_schema(json.loads(proc.stdout))
    out["logs"] = (s, render_snapshot(SETUP_CASES[1][1], "stdout", 0, s), proc)
    proc = barca(["history", run_id, "--json"])
    assert proc.returncode == 0, proc.stderr
    s = command_schema(json.loads(proc.stdout))
    out["history_run"] = (s, render_snapshot(SETUP_CASES[2][1], "stdout", 0, s), proc)

    # Nullable linked-attempt fields are exercised by real CLI reads of recorded evidence.
    with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
        conn.execute(
            "INSERT INTO runs(run_id,command,files,status,parent_run_id,run_attempt,stop_reason) "
            "VALUES ('archived-execution','get','[]','interrupted',?,1,'server restart (requeued)')",
            (run_id,),
        )
        conn.commit()
    for case, selected in (("history_requeued", run_id), ("history_attempt", "archived-execution")):
        proc = barca(["history", selected, "--json"])
        assert proc.returncode == 0, proc.stderr
        s = command_schema(json.loads(proc.stdout))
        argv = next(argv for name, argv, _, _ in ATTEMPT_CASES if name == case)
        out[case] = (s, render_snapshot(argv, "stdout", 0, s), proc)

    digest_case = tmp_path_factory.mktemp("contract_digest")
    (digest_case / "pipeline.py").write_text(
        "from pathlib import Path\nfrom barca import asset\n@asset()\ndef value(): return Path('external.txt').read_text()\n"
    )
    (digest_case / "external.txt").write_text("before")
    baseline = subprocess.run(
        [binary, "get", "value", "pipeline.py", "--json"],
        cwd=digest_case,
        env=env,
        capture_output=True,
        text=True,
        timeout=RUN,
    )
    assert baseline.returncode == 0, baseline.stderr
    (digest_case / "external.txt").write_text("after")
    for case, argv, stream, code in SETUP_CASES[3:]:
        proc = subprocess.run(
            [binary, *argv], cwd=digest_case, env=env, capture_output=True, text=True, timeout=RUN
        )
        assert proc.returncode == code, proc.stderr
        s = command_schema(json.loads(proc.stdout))
        out[case] = (s, render_snapshot(argv, stream, code, s), proc)

    store_case = tmp_path_factory.mktemp("contract_store")
    proc = _artifact_mismatch_run(binary, store_case, env)
    s = command_schema(json.loads(proc.stdout))
    out["get_artifact_mismatch"] = (s, render_snapshot(MISMATCH_ARGV, "stdout", 0, s), proc)

    upload_case = tmp_path_factory.mktemp("contract_uploads")
    upload_procs, retried = _pending_upload_runs(binary, upload_case, env)
    for (case, argv, stream, code), upload_proc in zip(UPLOAD_CASES, upload_procs):
        s = command_schema(json.loads(upload_proc.stdout))
        out[case] = (s, render_snapshot(argv, stream, code, s), upload_proc)

    timing_case = tmp_path_factory.mktemp("contract_timing")
    (timing_case / "pipeline.py").write_text(
        "import time\nfrom pathlib import Path\nfrom barca import asset\n"
        "time.sleep(1.1)\n@asset(retries=2)\ndef value():\n"
        "    path = Path('attempted')\n    if not path.exists():\n"
        "        path.touch()\n        raise ValueError('retry fixture')\n    return 42\n"
    )
    _, argv, stream, code = TIMING_CASE
    timing = subprocess.run(
        [binary, *argv], cwd=timing_case, env=env, capture_output=True, text=True, timeout=RUN
    )
    assert timing.returncode == code, timing.stderr
    timing_doc = json.loads(timing.stdout)
    assert timing_doc["steps"][0]["attempts"] == 2
    # The retry ran in the same worker (#523), so the module was imported once.
    assert timing_doc["steps"][0]["import_seconds"] > 1
    s = command_schema(timing_doc, slow_import=True)
    out[TIMING_CASE[0]] = (s, render_snapshot(argv, stream, code, s), timing)

    cache_case = tmp_path_factory.mktemp("contract_cache")
    proc_cache = _cache_limit_run(binary, cache_case, env)
    s = command_schema(json.loads(proc_cache.stdout))
    out[CACHE_CASE[0]] = (s, render_snapshot(CACHE_CASE[1], "stdout", 0, s), proc_cache)

    changed_case = tmp_path_factory.mktemp("contract_changed")
    for case, changed in _changed_runs(binary, changed_case, env):
        argv, stream, code = next(c[1:] for c in CHANGED_CASES if c[0] == case)
        s = command_schema(json.loads(changed.stdout))
        out[case] = (s, render_snapshot(argv, stream, code, s), changed)

    sensor_case = tmp_path_factory.mktemp("contract_sensors")
    for case, polled in _sensor_runs(binary, sensor_case, env):
        argv, stream, code = next(c[1:] for c in SENSOR_CASES if c[0] == case)
        s = command_schema(json.loads(polled.stdout))
        out[case] = (s, render_snapshot(argv, stream, code, s), polled)

    upstream_case = tmp_path_factory.mktemp("contract_upstream")
    (upstream_case / "pipeline.py").write_text(UPSTREAM_PIPELINE)
    for case, argv, stream, code in UPSTREAM_CASES:
        below = subprocess.run(
            [binary, *argv],
            cwd=upstream_case,
            env=env,
            capture_output=True,
            text=True,
            timeout=RUN,
        )
        assert below.returncode == code, below.stderr
        doc = json.loads(below.stdout)
        assert doc["partition_selection"]["upstream_nodes"] == [
            "pipeline.py:base",
            "pipeline.py:total",
        ]
        s = command_schema(doc)
        out[case] = (s, render_snapshot(argv, stream, code, s), below)

    agent: set[str] = set()
    for line in proc.stderr.splitlines():
        if line.startswith(
            ("[barca] checking artifact store ", "[barca] uploading ", "[barca] env ")
        ):
            line = line.replace(str(store_case / "store"), "<store>")
            line = re.sub(r"uploading \d+ artifacts", "uploading <n> artifacts", line)
            # How many were left when the steps ended depends on timing (#1192): none left
            # is `; all confirmed`, the same line of the contract.
            line = re.sub(r"confirmation of \d+ \([^)]*\)", "confirmation of <n> (<size>)", line)
            line = line.replace("; all confirmed", "; waiting for confirmation of <n> (<size>)")
            agent.add(normalize_agent_line(line))
    for line in timing.stderr.splitlines():
        if line.startswith("[barca] "):
            agent.add(normalize_agent_line(line))
    for line in retried.stderr.splitlines():
        # What a run took from an earlier one (#1323): the line when it starts, the wait at
        # its end, which counts them, and what became of them.
        if line.startswith(("[barca] uploading ", "[barca] uploaded ")) and (
            "pending" in line or "earlier run" in line
        ):
            line = line.replace(str(upload_case / "store"), "<store>")
            line = re.sub(r"(uploading|uploaded) \d+ pending", r"\1 <n> pending", line)
            line = re.sub(r"earlier run \([^)]*\)", "earlier run (<size>)", line)
            line = re.sub(r"uploading \d+ artifacts", "uploading <n> artifacts", line)
            line = re.sub(r"\d+ of them from", "<n> of them from", line)
            line = re.sub(r"confirmation of \d+ \([^)]*\)", "confirmation of <n> (<size>)", line)
            line = line.replace("; all confirmed", "; waiting for confirmation of <n> (<size>)")
            agent.add(normalize_agent_line(line))
    for argv in AGENT_RUNS:
        proc = barca(argv)
        for line in proc.stderr.splitlines():
            if line.startswith("[barca] "):
                agent.add(normalize_agent_line(line))
    out["agent_lines"] = sorted(agent)
    task_case = tmp_path_factory.mktemp("contract_partitioned_task")
    (task_case / "pipeline.py").write_text(
        "from barca import task, partitions\n"
        "@task(partitions={'k': partitions(['a', 'b'])})\n"
        "def per_key(k: str):\n    return {'key': k}\n"
    )
    case, argv, stream, code = PARTITION_RUN_CASE
    task_proc = subprocess.run(
        [binary, *argv], cwd=task_case, env=env, capture_output=True, text=True, timeout=RUN
    )
    assert task_proc.returncode == code, task_proc.stderr
    task_doc = json.loads(task_proc.stdout)
    assert task_doc["final_output"] == {"k=a": {"key": "a"}, "k=b": {"key": "b"}}
    s = command_schema(task_doc)
    out[case] = (s, render_snapshot(argv, stream, code, s), task_proc)

    sink_case = tmp_path_factory.mktemp("contract_sink")
    (sink_case / "pipeline.py").write_text(
        "from barca import asset, sink\n"
        "@asset()\ndef exported() -> dict:\n    return {'x': 1}\nsink('out.json', asset=exported)\n"
    )
    sink_run = None
    for case, argv, stream, code in SINK_CASES:
        if sink_run is not None:
            argv = [a.replace("RUN_ID", json.loads(sink_run.stdout)["run_id"]) for a in argv]
        proc = subprocess.run(
            [binary, *argv], cwd=sink_case, env=env, capture_output=True, text=True, timeout=RUN
        )
        assert proc.returncode == code, proc.stderr
        doc = json.loads(proc.stdout)
        assert doc["steps"][0]["sink_seconds"] >= 0
        sink_run = sink_run or proc
        s = command_schema(doc)
        shown = next(c[1] for c in SINK_CASES if c[0] == case)
        out[case] = (s, render_snapshot(shown, stream, code, s), proc)
    owed_case = tmp_path_factory.mktemp("contract_sink_owed")
    (owed_case / "pipeline.py").write_text(
        "from barca import asset, sink\n"
        "@asset()\ndef exported() -> dict:\n    return {'x': 1}\nsink('out.json', asset=exported)\n"
    )
    # A directory at the sink's path: the sink cannot be published.
    (owed_case / "out.json" / "theirs").mkdir(parents=True)
    case, argv, stream, code = SINK_OWED_CASE
    proc = subprocess.run(
        [binary, *argv], cwd=owed_case, env=env, capture_output=True, text=True, timeout=RUN
    )
    assert proc.returncode == code, proc.stderr
    doc = json.loads(proc.stdout)
    assert doc["sinks"]["owed"] == 1 and doc["status"] == "success", doc
    s = command_schema(doc)
    out[case] = (s, render_snapshot(argv, stream, code, s), proc)
    out.update(_keys_runs(binary, tmp_path_factory.mktemp("contract_keys"), env))
    mode_case = tmp_path_factory.mktemp("contract_sinks_mode")
    (mode_case / "pipeline.py").write_text(
        "from barca import asset, sink\n"
        "@asset()\ndef exported() -> dict:\n    return {'x': 1}\nsink('out.json', asset=exported)\n"
    )
    case, argv, stream, code = SINKS_MODE_CASE
    proc = subprocess.run(
        [binary, *argv], cwd=mode_case, env=env, capture_output=True, text=True, timeout=RUN
    )
    assert proc.returncode == code, proc.stderr
    doc = json.loads(proc.stdout)
    assert doc["sinks_mode"]["mode"] == "local" and not (mode_case / "out.json").exists(), doc
    assert (mode_case / "redirected" / "_rel" / "out.json").exists()
    s = command_schema(doc)
    out[case] = (s, render_snapshot(argv, stream, code, s), proc)
    case, argv, stream, code = SINKS_MODE_DRY_RUN_CASE
    proc = subprocess.run(
        [binary, *argv], cwd=mode_case, env=env, capture_output=True, text=True, timeout=RUN
    )
    assert proc.returncode == code, proc.stderr
    doc = json.loads(proc.stdout)
    assert doc["dry_run"] and doc["sinks_mode"] == {"mode": "off"}, doc
    assert "[barca] sinks: off for this run (--sinks)" in proc.stderr, proc.stderr
    assert not (mode_case / "out.json").exists()
    s = command_schema(doc)
    out[case] = (s, render_snapshot(argv, stream, code, s), proc)
    from .served import Serve

    cancel_root = cwd / "cancel-project"
    cancel_root.mkdir()
    (cancel_root / "pipeline.py").write_text("from barca import task\n@task()\ndef one(): pass\n")
    with Serve(cancel_root, "--no-schedule", env=env) as server:
        server.post("/queue/pause", {})
        run_id = server.submit("one")["run_id"]
        case, argv, stream, code = CANCEL_CASE
        proc = subprocess.run(
            [binary, "cancel", run_id, "--server", server.url, "--json"],
            cwd=cancel_root,
            env=env,
            capture_output=True,
            text=True,
            timeout=RUN,
        )
        assert proc.returncode == code, proc.stderr
        doc = json.loads(proc.stdout)
        assert doc == {"run_id": run_id, "status": "cancelled"}
        s = command_schema(doc)
        out[case] = (s, render_snapshot(argv, stream, code, s), proc)
    return out


def _keys_runs(binary: str, cwd: Path, env: dict) -> dict:
    """The lines of `history RUN_ID --keys --json` for runs that between them have a key of
    every status (`computed`, `cached`, `unknown`, `skipped`, `failed`), a recorded run and
    one that is not: a schema for each type of line."""

    def barca(*argv: str, code: int = 0) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [binary, *argv], cwd=cwd, env=env, capture_output=True, text=True, timeout=RUN
        )
        assert proc.returncode == code, f"barca {' '.join(argv)}\n{proc.stdout}{proc.stderr}"
        return proc

    def run(version: str, *argv: str, code: int = 0) -> str:
        (cwd / "pipeline.py").write_text(KEYS_PIPELINE.replace("VERSION", version))
        barca(*argv, "pipeline.py", "--json", code=code)
        history = json.loads(barca("history", "--json", "--limit", "1").stdout)
        return history["runs"][0]["run_id"]

    def lines(run_id: str) -> list[dict]:
        out = barca("history", run_id, "--keys", "--json").stdout
        return [json.loads(line) for line in out.splitlines()]

    first = run("A", "get", "scored")
    run("B", "get", "scored")
    back = run("A", "get", "scored")
    skipped = run("A", "run", "idle")
    failed = run("A", "run", "broken", code=1)
    # What the metadata trim does to a superseded result whose file is gone: the row the
    # third run read for one key is deleted, so that key is not known any more.
    with sqlite3.connect(cwd / ".barca" / "metadata.db") as conn:
        conn.execute(
            "DELETE FROM materializations WHERE run_id = ? AND node_id = ?",
            (first, "pipeline.py:scored[key=k0]"),
        )
    seen = [line for run_id in (first, back, skipped, failed) for line in lines(run_id)]
    statuses = {line["status"] for line in seen if line["type"] == "key"}
    assert statuses == {"computed", "cached", "unknown", "skipped", "failed"}, statuses
    recorded = {line["recorded"] for line in seen if line["type"] == "run"}
    assert recorded == {True, False}, seen
    out = {}
    for case, argv, stream, code in KEYS_CASES:
        kind = case.rsplit("_", 1)[1]
        of_kind = [line for line in seen if line["type"] == kind]
        s = schema(*of_kind)
        what = f": each `{kind}` line, one JSON object"
        out[case] = (s, render_snapshot(argv, stream, code, s, what), None)
    return out


def _changed_runs(
    binary: str, cwd: Path, env: dict
) -> list[tuple[str, subprocess.CompletedProcess]]:
    """`CHANGED_CASES` after `numbers`, which `total` reads, was edited since `total` ran."""

    def barca(argv: list[str]) -> subprocess.CompletedProcess:
        return subprocess.run(
            [binary, *argv],
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=RUN,
            check=False,
        )

    (cwd / "pipeline.py").write_text(STORE_PIPELINE)
    first = barca(["get", "total", "pipeline.py", "--json"])
    assert first.returncode == 0, first.stderr
    (cwd / "pipeline.py").write_text(STORE_PIPELINE.replace("[1, 2, 3]", "[1, 2, 3, 4]"))
    runs = []
    for case, argv, _, code in CHANGED_CASES:
        proc = barca(argv)
        assert proc.returncode == code, proc.stderr
        runs.append((case, proc))
    return runs


def _sensor_runs(
    binary: str, cwd: Path, env: dict
) -> list[tuple[str, subprocess.CompletedProcess]]:
    """`SENSOR_CASES`: a dry run after a run, then one that evaluates the sensors after `etag`
    changed and `feed` started to fail."""

    def barca(argv: list[str]) -> subprocess.CompletedProcess:
        return subprocess.run(
            [binary, *argv],
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=RUN,
            check=False,
        )

    (cwd / "pipeline.py").write_text(SENSOR_PIPELINE)
    (cwd / "etag.txt").write_text("v1")
    first = barca(["get", "pipeline.py", "--json"])
    assert first.returncode == 0, first.stderr
    runs = []
    for case, argv, _, code in SENSOR_CASES:
        if case == "get_dry_run_poll_sensors":
            (cwd / "etag.txt").write_text("v2")
            (cwd / "down").write_text("")
        proc = barca(argv)
        assert proc.returncode == code, proc.stderr
        runs.append((case, proc))
    return runs


def _cache_limit_run(binary: str, cwd: Path, env: dict) -> subprocess.CompletedProcess:
    """`CACHE_CASE` after `numbers` changed once, with `BARCA_CACHE_MAX_SIZE=1`: the run evicts
    the superseded `numbers` result and everything else it does not hold."""

    def barca(argv: list[str], **extra: str) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [binary, *argv],
            cwd=cwd,
            env={**env, **extra},
            capture_output=True,
            text=True,
            timeout=RUN,
        )
        assert proc.returncode == 0, f"barca {' '.join(argv)}\n{proc.stderr}"
        return proc

    pipeline = (
        "from barca import asset\n\n@asset()\ndef numbers() -> list:\n    return [1, 2, 3]\n\n"
        "@asset()\ndef other() -> int:\n    return 7\n\n"
        "@asset(inputs={'n': numbers})\ndef total(n: list) -> int:\n    return sum(n)\n"
    )
    (cwd / "pipeline.py").write_text(pipeline)
    barca(["get", "pipeline.py", "--json"])
    (cwd / "pipeline.py").write_text(pipeline.replace("[1, 2, 3]", "[1, 2, 3, 4]"))
    proc = barca(CACHE_CASE[1], BARCA_CACHE_MAX_SIZE="1")
    assert "[barca] cache " in proc.stderr and "evicted" in proc.stderr, proc.stderr
    return proc


def _artifact_mismatch_run(binary: str, tmp: Path, env: dict) -> subprocess.CompletedProcess:
    """`MISMATCH_ARGV` where the store's copy of `numbers` is not the one that was recorded.

    One machine fills a plain-directory store, the object of `numbers` is then overwritten
    (as a refresh elsewhere would), and a second machine that restored the history from the
    store's backup (RFC-0009) recomputes `total`, which reads it. `numbers` (the owner) and
    `total` (which read it) carry the marker; `side` and `summary` do not, so the key is seen
    to be optional.
    """
    store = tmp / "store"
    env = {**env, "BARCA_REMOTE_URI": str(store)}

    def barca(machine: str, argv: list[str]) -> subprocess.CompletedProcess:
        cwd = tmp / machine
        cwd.mkdir(exist_ok=True)
        (cwd / "pipeline.py").write_text(STORE_PIPELINE)
        proc = subprocess.run(
            [binary, *argv], cwd=cwd, env=env, capture_output=True, text=True, timeout=SERVE
        )
        assert proc.returncode == 0, f"{machine}: barca {' '.join(argv)}\n{proc.stderr}"
        return proc

    barca("producer", ["get", "summary", "pipeline.py", "--json"])
    (stored,) = store.glob("default/artifacts/*--numbers/*/*.json")
    stored.write_text("[5, 5]")
    barca("reader", ["state", "restore", "--json"])
    return barca("reader", MISMATCH_ARGV)


def _pending_upload_runs(
    binary: str, tmp: Path, env: dict
) -> tuple[list[subprocess.CompletedProcess], subprocess.CompletedProcess]:
    """`UPLOAD_CASES` with uploads refused, then the run that uploads them once they are not."""
    store = tmp / "store"
    artifacts = store / "default" / "artifacts"
    artifacts.mkdir(parents=True)
    cwd = tmp / "project"
    cwd.mkdir()
    (cwd / "pipeline.py").write_text(STORE_PIPELINE)
    env = {**env, "BARCA_REMOTE_URI": str(store)}

    def barca(argv: list[str]) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [binary, *argv], cwd=cwd, env=env, capture_output=True, text=True, timeout=SERVE
        )
        assert proc.returncode == 0, f"barca {' '.join(argv)}\n{proc.stderr}"
        return proc

    artifacts.chmod(0o500)
    try:
        procs = [barca(argv) for _, argv, _, _ in UPLOAD_CASES]
    finally:
        artifacts.chmod(0o700)
    return procs, barca(["get", "summary", "pipeline.py", "--json"])


@pytest.mark.parametrize("case", [c[0] for c in ALL_CASES])
def test_json_schema_matches_snapshot(runs, case):
    _, rendered, _ = runs[case]
    check(SNAPSHOTS / f"{case}.txt", rendered)


def test_agent_lines_match_snapshot(runs):
    header = "# barca --agent stderr lines, normalized (<secs>, <n>/<total>), sorted\n"
    check(SNAPSHOTS / "agent_lines.txt", header + "\n".join(runs["agent_lines"]) + "\n")


def test_contract_doc_tables_match_the_schemas(runs):
    """Every schema table in contract.md is generated from these runs, so it cannot drift."""
    doc = CONTRACT_MD.read_text()
    tables = {f"schema {case}": render_table(runs[case][0]) for case, *_ in ALL_CASES}
    tables["agent-lines"] = "```\n" + "\n".join(runs["agent_lines"]) + "\n```"
    if UPDATE:
        for name, table in tables.items():
            doc = set_block(doc, name, table)
        CONTRACT_MD.write_text(doc)
        return
    for name, table in tables.items():
        assert get_block(doc, name) == table, (
            f"the `{name}` block of crates/barca-cli/docs/contract.md is out of date.\n\n"
            f"{UPDATE_HINT}"
        )


def test_no_stale_snapshots():
    known = {f"{c[0]}.txt" for c in ALL_CASES} | {"agent_lines.txt"}
    stale = sorted(p.name for p in SNAPSHOTS.glob("*.txt") if p.name not in known)
    if UPDATE:
        for name in stale:
            (SNAPSHOTS / name).unlink()
        return
    assert not stale, f"snapshots with no case (remove them): {stale}\n\n{UPDATE_HINT}"


def test_error_envelope_shape(runs):
    """The envelope is the same object for every kind; step_failed adds four keys."""
    base = {"error": "string", "code": "integer", "kind": "string", "remediation": "string"}
    for case in ("error_usage", "error_usage_parse"):
        s = runs[case][0]
        assert {k: v[0] for k, v in s.items()} == base, (case, s)
    failed = {k: v[0] for k, v in runs["error_step_failed"][0].items()}
    assert failed == {
        **base,
        "node": "string",
        "traceback": "string",
        "artifact_dir": "string",
        "phase": "string",
    }, failed


def test_schema_reduction_ignores_values():
    a = {"run_id": "abc", "steps": [{"id": "x", "env": {"A": "1"}}, {"id": "y"}], "n": 1.5}
    b = {"run_id": "zzz", "steps": [{"id": "q", "env": {"B": None}}, {"id": "r"}], "n": 0.25}
    sa, sb = schema(a), schema(b)
    assert sa["steps[].env"] == ("object", False)
    assert sa["steps[].env.<name>"] == ("string", True)
    assert sb["steps[].env.<name>"] == ("null", True)
    assert {k: v for k, v in sa.items() if "env" not in k} == {
        k: v for k, v in sb.items() if "env" not in k
    }


def test_schema_reduction_names_partition_keys():
    pointer = {"_barca_artifact": {"path": "p", "format": "json", "size_bytes": 1}}
    s = schema({"final_output": {"k=a": pointer, "k=b": pointer}})
    assert s["final_output"] == ("object", True)
    assert s["final_output.<key>"] == ("object", True)
    assert s["final_output.<key>._barca_artifact.path"] == ("string", True)
    assert schema({"final_output": {"k=a,r=x": {"key": "a"}}})["final_output.<key>"] == (
        "<user value>",
        True,
    )
    # A value that is an ordinary object is user data, not a mapping of partition keys.
    assert schema({"final_output": {"total": 6}}) == {"final_output": ("<user value>", True)}


def test_warnings_is_always_an_array_filled_only_where_the_plan_has_report(runs):
    """`barca docs contract`, "Plan warnings": the key is on every plan/get/run document; the
    fixture's unused input (`report`'s `rows`) and undeclared environment read
    (`CONTRACT_REPORT_TITLE`) fill it exactly where `report` is planned."""
    with_warning = {
        "plan",
        "plan_partition_selection",
        "run",
        "run_dry_run_multi_target",
        "run_multi_target_failed",
    }
    without = {
        "graph_plan",
        "graph_run",
        "graph_multi",
        "evaluate",
        "evaluate_failed",
        "get_partition_selection",
        "get_partition_selection_dry_run",
        "get_dry_run",
        "get",
        "get_value",
        "get_artifact_pointer",
        "get_partitioned",
        "get_partition_keys",
        "get_partition_values",
        "get_partition_failed",
        "get_multi_target",
        "run_failed",
    }
    item = {
        "warnings[]": ("object", True),
        "warnings[].kind": ("string", True),
        "warnings[].message": ("string", True),
        "warnings[].node": ("string", True),
        "warnings[].param": ("string", True),
    }
    for case in with_warning | without:
        s, _, proc = runs[case]
        assert s["warnings"] == ("array", True), case
        assert {k: v for k, v in s.items() if k.startswith("warnings[")} == (
            item if case in with_warning else {}
        ), case
        doc = json.loads(proc.stdout)
        expected = (
            [
                ("undeclared_env", "pipeline.py:report", "CONTRACT_REPORT_TITLE"),
                ("unused_input", "pipeline.py:report", "rows"),
            ]
            if case in with_warning
            else []
        )
        assert [(w["kind"], w["node"], w["param"]) for w in doc["warnings"]] == expected, case
    for case, *_ in CASES:
        if case not in with_warning | without:
            assert "warnings" not in runs[case][0], case


def test_artifact_mismatch_is_a_boolean_on_the_steps_concerned_and_absent_elsewhere(runs):
    """`barca docs contract`, "A store copy that differs from its recorded hash"."""
    s, _, proc = runs["get_artifact_mismatch"]
    # Present on some steps only, and always `true` where present: never `false` or `null`.
    assert s["steps[].artifact_mismatch"] == ("boolean", False)
    assert s["steps[].warning"] == ("string", False)
    doc = json.loads(proc.stdout)
    marked = {st["id"]: st for st in doc["steps"] if "artifact_mismatch" in st}
    assert sorted(marked) == ["pipeline.py:numbers", "pipeline.py:total"]
    assert all(st["artifact_mismatch"] is True and st["warning"] for st in marked.values())
    # 5 + 5 + 10: the store's copy was used.
    pointer = doc["final_output"]["_barca_artifact"]
    assert json.loads(Path(pointer["path"]).read_text()) == {"summary": 20}
    # It is a step-level finding of the run: the plan-warnings array does not carry it.
    assert doc["warnings"] == []
    assert "[barca] warning: pipeline.py:numbers: the copy at " in proc.stderr
    # No other fixture run has a mismatch, so no other schema has the key.
    for case, *_ in CASES:
        assert "steps[].artifact_mismatch" not in runs[case][0], case


@pytest.mark.parametrize("command", ["list", "status"])
def test_inspection_contract_over_one_hundred_nodes(tmp_path, command):
    """JSON has complete coverage by default; an explicit bound keeps the envelope."""
    source = "from barca import asset\n" + "\n".join(
        f"@asset()\ndef node_{i}():\n    return {i}\n" for i in range(121)
    )
    (tmp_path / "large.py").write_text(source)

    def invoke(*extra):
        result = subprocess.run(
            [_find_binary(), command, "large.py", "--json", *extra],
            cwd=tmp_path,
            env=_env(),
            capture_output=True,
            text=True,
            timeout=QUICK,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    full = invoke()
    assert len(full["nodes"]) == full["total"] == 121
    assert full["truncated"] is False and "hint" not in full
    bounded = invoke("--limit", "100")
    assert len(bounded["nodes"]) == 100 and bounded["total"] == 121
    assert bounded["truncated"] is True and "--all" in bounded["hint"]


REMEDIATION_PIPELINE = "from barca import asset\n\n@asset()\ndef good() -> int:\n    return 1\n"
LIST_HINT = "Run `barca list pipeline.py` to see available assets and tasks."


@pytest.mark.parametrize(
    "case",
    ["unknown_target", "url_on_a_directory_store", "removed_setting"],
)
def test_only_a_target_error_carries_the_barca_list_remediation(tmp_path, case):
    """`barca docs contract`, "Positional rules": the `barca list` remediation belongs to an
    unknown (or ambiguous) target; any other usage error states its own fix (#492)."""
    (tmp_path / "pipeline.py").write_text(REMEDIATION_PIPELINE)
    env = _env()
    argv = ["get", "good", "pipeline.py", "--json"]
    if case == "unknown_target":
        argv[1] = "nope"
    elif case == "url_on_a_directory_store":
        (tmp_path / "barca.toml").write_text(f'[remote]\nuri = "{tmp_path / "store"}"\n')
        argv += ["-o", "url"]
    else:
        env["BARCA_STATE"] = "optimistic"
    proc = subprocess.run(
        [_find_binary(), *argv], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=RUN
    )
    assert proc.returncode == 2, proc.stderr
    envelope = json.loads(
        next(line for line in reversed(proc.stderr.splitlines()) if line.startswith("{"))
    )
    assert envelope["kind"] == "usage", envelope
    remediation = envelope["remediation"]
    if case == "unknown_target":
        assert remediation == LIST_HINT, envelope
    elif case == "url_on_a_directory_store":
        assert "barca list" not in remediation, envelope
        assert remediation.startswith("Set [remote] uri in barca.toml"), envelope
        assert remediation.endswith("or use -o path."), envelope
    else:
        assert "barca list" not in remediation, envelope
        assert remediation.startswith("Remove it:"), envelope
        assert "BARCA_STATE" in envelope["error"], envelope


def test_sql_script_schema_includes_success_and_parse_failure(runs):
    fields = runs["sql_script"][0]
    assert fields["failed"] == ("integer|null", True)
    assert fields["error"] == ("null|string", True)


@pytest.mark.skipif(not shutil.which("duckdb"), reason="needs DuckDB CLI")
def test_graph_duckdb_assets_without_python(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "duckdb").symlink_to(shutil.which("duckdb"))
    binary = shutil.copy(_find_binary(), tmp_path / "barca")
    env = _env()
    env.pop("VIRTUAL_ENV", None)
    env["PATH"] = str(tmp_path)
    source = {
        "id": "numbers",
        "kind": "asset",
        "runtime": "duckdb",
        "output_format": "parquet",
        "content": {"sql": "SELECT 21 AS n"},
    }
    result = {
        **source,
        "id": "doubled",
        "inputs": {"numbers": {"node": "numbers", "format": "parquet"}},
        "content": {"sql": "SELECT n * 2 AS answer FROM numbers"},
    }

    def invoke():
        return subprocess.run(
            [binary, "graph", "-", "doubled"],
            cwd=tmp_path,
            env=env,
            input=json.dumps(
                {"schema_version": 1, "graph_id": "tables", "nodes": [source, result]}
            ),
            capture_output=True,
            text=True,
            timeout=RUN,
        )

    first = invoke()
    assert first.returncode == 0, (first.stderr, first.stdout)
    data = json.loads(first.stdout)
    assert data["steps_executed"] == 2
    path = data["final_output"]["_barca_artifact"]["path"]
    assert (
        subprocess.check_output(
            ["duckdb", "-csv", "-noheader", "-c", f"select answer from '{path}'"],
            cwd=tmp_path,
            text=True,
        ).strip()
        == "42"
    )
    assert json.loads(invoke().stdout)["steps_executed"] == 0
    result["content"]["sql"] = "SELECT missing FROM numbers"
    failed = invoke()
    assert failed.returncode != 0
    assert "missing" in failed.stdout + failed.stderr


def test_graph_file_and_stdin_share_planning_execution_and_cache(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "graph.py").write_text(GRAPH_SOURCE)
    nested = tmp_path / "nested"
    nested.mkdir()
    source = json.dumps(_graph_document())
    (nested / "graph.json").write_text(source)
    env = _env()
    env["BARCA_SERVER"] = "http://127.0.0.1:1"

    def invoke(path, *args):
        return subprocess.run(
            [_find_binary(), "graph", path, "result", "--partition", "k=a", *args],
            cwd=nested,
            env=env,
            input=source if path == "-" else None,
            capture_output=True,
            text=True,
            timeout=RUN,
        )

    plans = [invoke(path, "--plan") for path in ("graph.json", "-")]
    for plan in plans:
        assert plan.returncode == 0, plan.stderr
    assert plans[0].stdout == plans[1].stdout
    assert json.loads(plans[0].stdout)["total_steps"] == 1
    assert not (tmp_path / ".barca").exists()

    first, second = invoke("graph.json"), invoke("-")
    for run in (first, second):
        assert run.returncode == 0, run.stderr
    executed, reused = (json.loads(run.stdout) for run in (first, second))
    assert executed["steps_executed"] == 1
    assert reused["steps_executed"] == 0
    assert executed["final_output"] == reused["final_output"]


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"schema_version": 999}, "schema_version 999"),
        ({"nodes": [{**_graph_asset("result"), "content": {}}]}, "content: missing field"),
        (
            {"nodes": [{**_graph_asset("result"), "runtime": "duckdb"}]},
            "DuckDB requires content.sql",
        ),
        (
            {"nodes": [{**_graph_asset("result"), "runtime": "unsupported"}]},
            "result is a step of the runtime 'unsupported'",
        ),
    ],
)
def test_graph_diagnostics_match_for_both_transports(tmp_path, change, error):
    source = json.dumps({**_graph_document(), **change})
    (tmp_path / "graph.json").write_text(source)
    for flags in ([], ["--plan"]):
        for path in ("graph.json", "-"):
            proc = subprocess.run(
                [_find_binary(), "graph", path, "result", *flags],
                cwd=tmp_path,
                env=_env(),
                input=source if path == "-" else None,
                capture_output=True,
                text=True,
                timeout=RUN,
            )
            assert proc.returncode == 2, proc.stderr
            assert proc.stdout == ""
            assert error in proc.stderr
    assert not (tmp_path / ".barca" / "metadata.db").exists()
