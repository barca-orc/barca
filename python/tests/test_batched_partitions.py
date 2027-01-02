"""Batched partitions (RFC-0013): `batch=` groups the keys of a partitioned step that need to
run into fewer calls of its function.

The function receives the list of its call's keys, a partitioned input as a dict of key to
value (or one lazy table), and returns a dict of key to value or a table with the dimension as
a column. Each key keeps the run hash, artifact and materialization it has without batching.

Contract: specs/behavior/execution.md (INV-BATCH-01, INV-BATCH-02, INV-BATCH-03).
"""

import hashlib
import json
import os
import sqlite3
import subprocess
import textwrap
from contextlib import closing
from pathlib import Path

import pytest

from .helpers import barca, clean_env, free_port, key_artifacts

HEADER = """
import json
import pathlib

from barca import Failed, asset, batches, batches_by, collect, partitions, partitions_from, sensor

HERE = pathlib.Path(__file__).parent
CALLS = HERE / "calls.txt"


def _called(name, keys):
    with CALLS.open("a") as f:
        f.write(json.dumps([name, list(keys)]) + "\\n")


@sensor()
def versions() -> tuple[bool, dict]:
    return True, json.loads((HERE / "versions.json").read_text())


@asset(partitions={"retailer": partitions_from(versions)})
def cleaned(retailer: str, versions: str) -> dict:
    return {"retailer": retailer, "version": versions, "amount": int(retailer[1:])}
"""


def env() -> dict[str, str]:
    # Five keys over three workers make unequal chunks; grouping must not follow the
    # bin-packer's stream order (the production CI pool exposed this).
    return clean_env(BARCA_POOL_SIZE="3")


def run(project: Path, *args: str) -> subprocess.CompletedProcess:
    return barca(project, *args, env=env())


def get(project: Path, target: str, *flags: str) -> dict:
    proc = run(project, "get", target, "pipeline.py", "--json", *flags)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def value(project: Path, target: str, *flags: str) -> object:
    proc = run(project, "get", target, "pipeline.py", "-o", "value", *flags)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def calls(project: Path) -> list:
    """The calls made since the last look: [name, keys], in order."""
    path = project / "calls.txt"
    lines = path.read_text().splitlines() if path.exists() else []
    path.write_text("")
    return [json.loads(line) for line in lines]


def set_versions(project: Path, versions: dict) -> None:
    (project / "versions.json").write_text(json.dumps(versions))


def write(project: Path, body: str) -> Path:
    (project / "pipeline.py").write_text(HEADER + textwrap.dedent(body))
    return project


def step(result: dict, name: str) -> dict:
    return next(s for s in result["steps"] if s["id"] == f"pipeline.py:{name}")


def outputs(project: Path, result: dict) -> dict:
    """Each key's artifact path (relative: it names the run hash) and bytes."""
    out = {}
    for key, pointer in result["final_output"].items():
        path = pointer["_barca_artifact"]["path"]
        out[key] = (path, (project / path).read_bytes())
    return out


SCORED_DICT = """
def region_of(retailer):
    return "even" if int(retailer[1:]) % 2 == 0 else "odd"


@asset(partitions={"retailer": partitions_from(cleaned)}, batch=BATCH)
def scored(retailer: list[str], cleaned: dict[str, dict]) -> dict:
    _called("scored", retailer)
    return {r: {"retailer": r, "score": cleaned[r]["amount"] * 2} for r in retailer}
"""


@pytest.fixture()
def keys5(tmp_path) -> Path:
    set_versions(tmp_path, {f"r{i}": "a" for i in range(1, 6)})
    return tmp_path


def scored(project: Path, batch: str) -> Path:
    return write(project, SCORED_DICT.replace("BATCH", batch))


# ─── Priority 1: the call ────────────────────────────────────────────────────


def test_one_call_receives_every_key_and_each_key_is_its_own_step(keys5):
    scored(keys5, '"all"')
    res = get(keys5, "scored")
    assert calls(keys5) == [["scored", ["r1", "r2", "r3", "r4", "r5"]]]
    assert value(keys5, "scored")["retailer=r3"] == {"retailer": "r3", "score": 6}
    # One materialization per key, each with its own run hash.
    assert step(res, "scored")["partitions"]["will_run"] == 5
    paths = {p["_barca_artifact"]["path"] for p in res["final_output"].values()}
    assert len(paths) == 5

    # History: one call, its keys under it, all with the call's batch id.
    detail = json.loads(run(keys5, "history", res["run_id"], "--json").stdout)
    keys = [s for s in detail["steps"] if s["node_id"].startswith("pipeline.py:scored[")]
    assert len(keys) == 5 and len({s["batch"] for s in keys}) == 1
    pretty = run(keys5, "history", res["run_id"], "--pretty").stdout
    assert "pipeline.py:scored[5 keys]" in pretty


def test_a_run_reports_calls_and_where_their_time_went(keys5):
    scored(keys5, "2")
    done = run(keys5, "get", "scored", "pipeline.py", "--json", "--agent")
    assert done.returncode == 0, done.stderr
    result = json.loads(done.stdout)
    steps = {s["id"]: s for s in result["steps"]}
    assert "batch_execution" not in steps["pipeline.py:versions"]
    assert "batch_execution" not in steps["pipeline.py:cleaned"]
    calls = steps["pipeline.py:scored"]["batch_execution"]
    assert (calls["calls"], calls["keys"]) == (3, 5)
    for phase in ("import", "load", "compute", "split", "write"):
        assert calls[f"{phase}_seconds"] >= 0
    assert calls["write_seconds"] > 0
    assert result["metadata_seconds"] > 0

    # One line for the node beside its per-key lines, kept in the run's logs too.
    lines = done.stderr.splitlines()
    summary = [line for line in lines if line.startswith("[barca] batch:")]
    assert len(summary) == 1
    assert summary[0].startswith("[barca] batch:pipeline.py:scored 3 calls, 5 keys | import ")
    end_of_run = next(line for line in lines if " steps | done " in line)
    assert lines.index(summary[0]) < lines.index(end_of_run)
    logs = run(keys5, "logs", result["run_id"])
    assert summary[0] in logs.stdout + logs.stderr
    assert "[barca] metadata " in logs.stdout + logs.stderr

    # Nothing ran in a call: no totals, no lines.
    again = run(keys5, "get", "scored", "pipeline.py", "--json", "--agent")
    assert "[barca] batch:" not in again.stderr
    assert "metadata_seconds" not in json.loads(again.stdout)


FAILING_KEYS = """
@asset(partitions={"retailer": partitions_from(cleaned)}, batch=2)
def scored(retailer: list[str], cleaned: dict[str, dict]) -> dict:
    bad = (HERE / "bad.txt").exists()
    return {r: Failed(f"no plan for {r}") if bad and r in ("r2", "r4") else {"r": r} for r in retailer}
"""


def test_a_partitioned_node_reports_its_failed_keys_and_its_runs(keys5):
    from . import served
    from .test_http_openapi_client import validate

    write(keys5, FAILING_KEYS)
    assert run(keys5, "get", "scored", "pipeline.py").returncode == 0
    (keys5 / "bad.txt").touch()
    # New inputs: every key has to run again, and r2 and r4 have no result for them.
    set_versions(keys5, {f"r{i}": "b" for i in range(1, 6)})
    failing = run(keys5, "get", "scored", "pipeline.py", "--json")
    assert failing.returncode == 1, failing.stderr

    stats = json.loads(run(keys5, "stats", "scored", "pipeline.py", "--json").stdout)
    assert stats["total_runs"] == 2
    [latest, first] = stats["recent_runs"]
    assert (latest["status"], latest["keys"], latest["failed_keys"]) == ("failed", 5, 2)
    assert (first["status"], first["keys"], first["failed_keys"]) == ("success", 5, 0)

    with served.Serve(keys5, "--no-schedule", env=env()) as serve:
        serve.ready()
        state = {n["name"]: n for n in serve.get("/state")}
        partitions = state["scored"]["partitions"]
        assert partitions["failed"] == 2
        assert partitions["failed_keys"] == ["retailer=r2", "retailer=r4"]
        assert "failed" not in state["cleaned"]["partitions"]

        failed = serve.get("/assets/scored/partitions?status=failed")
        validate({"$ref": "#/components/schemas/PartitionKeys"}, failed)
        assert [k["key"] for k in failed["keys"]] == ["retailer=r2", "retailer=r4"]
        assert (failed["total"], failed["recorded"], failed["failed"]) == (2, 5, 2)
        # The key's own value does not split one problem into a group per key.
        assert failed["errors"] == [{"error": "BatchKeyFailed: no plan for <retailer>", "keys": 2}]
        found = serve.get("/assets/scored/partitions?q=R3&limit=1")
        assert [k["key"] for k in found["keys"]] == ["retailer=r3"] and found["keys"][0][
            "artifact_path"
        ]
        page = serve.get("/assets/scored/partitions?limit=2&offset=4")
        assert [k["key"] for k in page["keys"]] == ["retailer=r5"] and page["total"] == 5

        view = serve.get(f"/runs/{latest['run_id']}")
        validate({"$ref": "#/components/schemas/RunView"}, view)
        # Every planned node (in plan order when the server can rebuild the plan, #776; failed
        # nodes first otherwise), the failed one with its counts.
        nodes = view["steps_page"]["nodes"]
        summary = next(n for n in nodes if n["node_id"] == "pipeline.py:scored")
        assert {n["node_id"] for n in nodes if n is not summary} == {
            "pipeline.py:versions",
            "pipeline.py:cleaned",
        }
        assert (summary["keys"], summary["failed"], summary["calls"]) == (5, 2, 3)

    # The fix: only the failed keys run, and nothing is reported failed any more.
    (keys5 / "bad.txt").unlink()
    fixed = get(keys5, "scored")
    assert fixed["steps_executed"] == 3, "the versions sensor and the two failed keys"
    status = json.loads(run(keys5, "status", "pipeline.py", "--json").stdout)
    nodes = status["nodes"] if isinstance(status, dict) else status
    [node] = [n for n in nodes if n["name"] == "scored"]
    assert "failed" not in node["partitions"]


def test_only_stale_keys_are_grouped(keys5):
    scored(keys5, '"all"')
    get(keys5, "scored")
    calls(keys5)
    set_versions(keys5, {"r1": "a", "r2": "b", "r3": "a", "r4": "b", "r5": "a"})
    res = get(keys5, "scored")
    assert calls(keys5) == [["scored", ["r2", "r4"]]]
    assert step(res, "scored")["partitions"]["will_run_keys"] == ["retailer=r2", "retailer=r4"]
    # Nothing changed: no call at all.
    get(keys5, "scored")
    assert calls(keys5) == []


@pytest.mark.parametrize("source", ["static", "dict"])
def test_batch_boundaries_follow_declared_order_across_worker_chunks(keys5, source):
    order = ["r5", "r1", "r4", "r2", "r3"]
    set_versions(keys5, dict.fromkeys(order, "a"))
    declaration = f"partitions({order!r})" if source == "static" else "partitions_from(cleaned)"
    write(
        keys5,
        f"""
        @asset(partitions={{"retailer": {declaration}}}, batch=2)
        def scored(retailer: list[str], cleaned: dict = None):
            _called("scored", retailer)
            return {{r: cleaned[r] if cleaned else r for r in retailer}}
    """,
    )
    get(keys5, "scored")
    assert sorted(keys for _, keys in calls(keys5)) == sorted([order[:2], order[2:4], order[4:]])


@pytest.mark.parametrize(
    "batch, groups",
    [
        ("2", [["r1", "r2"], ["r3", "r4"], ["r5"]]),
        ('"all"', [["r1", "r2", "r3", "r4", "r5"]]),
        ('batches([["r5", "r1"], ["r2", "r3"]])', [["r1", "r5"], ["r2", "r3"], ["r4"]]),
        ("batches_by(region_of)", [["r1", "r3", "r5"], ["r2", "r4"]]),
        ("batches_by(region_of, max_size=2)", [["r1", "r3"], ["r5"], ["r2", "r4"]]),
        (
            'batches_by(lambda r: 1 if r in ["r1", "r2"] else "1")',
            [["r1", "r2"], ["r3", "r4", "r5"]],
        ),
    ],
)
def test_batching_never_changes_a_cached_result(tmp_path, batch, groups):
    """Each form: computed with batching, every key is a cache hit without it (the same run
    hash and bytes), and the other way round."""
    batched = tmp_path / "batched"
    single = tmp_path / "single"
    for p in (batched, single):
        p.mkdir()
        set_versions(p, {f"r{i}": "a" for i in range(1, 6)})
        scored(p, batch)

    with_batch = get(batched, "scored")
    made = sorted(sorted(keys) for _, keys in calls(batched))
    assert made == sorted(groups)
    # Without batching: every key cached, no call.
    again = get(batched, "scored", "--batch", "none")
    assert calls(batched) == []
    assert step(again, "scored")["partitions"]["cached"] == 5
    assert outputs(batched, again) == outputs(batched, with_batch)

    # The reverse: one key per call first, then batched: every key cached.
    without = get(single, "scored", "--batch", "none")
    assert sorted(calls(single)) == sorted(["scored", [f"r{i}"]] for i in range(1, 6))
    get(single, "scored")
    assert calls(single) == []
    # And the two projects agree key by key: same run hash (the path) and same bytes.
    assert outputs(single, without) == outputs(batched, with_batch)


def test_dict_results_must_cover_the_call_and_nothing_else(keys5):
    write(
        keys5,
        """
        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all")
        def missing(retailer: list[str], cleaned: dict) -> dict:
            return {r: r for r in retailer if r != "r2"}

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all")
        def extra(retailer: list[str], cleaned: dict) -> dict:
            return {**{r: r for r in retailer}, "r99": "x"}

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all")
        def several_extra(retailer: list[str], cleaned: dict) -> dict:
            return {**{r: r for r in retailer}, **{f"x{i}": i for i in range(12)}}

        @asset(
            partitions={"retailer": partitions_from(cleaned)}, batch="all", extra_keys="drop"
        )
        def dropped(retailer: list[str], cleaned: dict) -> dict:
            return {**{r: r for r in retailer}, "r99": "x"}

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all")
        def failing(retailer: list[str], cleaned: dict) -> dict:
            return {r: Failed(f"{r} has no data") if r == "r4" else r for r in retailer}
        """,
    )
    proc = run(keys5, "get", "missing", "pipeline.py", "--json")
    assert proc.returncode == 1
    assert "batch returned no result for retailer=r2" in proc.stderr
    assert set(json.loads(proc.stdout)["final_output"]) == {
        "retailer=r1",
        "retailer=r3",
        "retailer=r4",
        "retailer=r5",
    }

    proc = run(keys5, "get", "extra", "pipeline.py", "--json")
    assert proc.returncode == 1
    # The error names every key outside the call, and the call's own (#668).
    # (A failed call is retried in smaller calls, so the last error is of a one-key call.)
    assert (
        "returned a result for 1 key that is not in the call: retailer=r99. The call's 1 key: "
        "retailer=r" in proc.stderr
    ), proc.stderr
    assert 'extra_keys="drop"' in proc.stderr
    detail = json.loads(run(keys5, "history", "--limit", "1", "--json").stdout)["runs"][0]
    rows = json.loads(run(keys5, "history", detail["run_id"], "--json").stdout)["steps"]
    assert {s["status"] for s in rows if "extra[" in s["node_id"]} == {"failed"}

    # More than ten: the first ten, then how many more.
    proc = run(keys5, "get", "several_extra", "pipeline.py", "--json")
    assert proc.returncode == 1
    assert "for 12 keys that are not in the call: " in proc.stderr, proc.stderr
    assert "and 2 more. The call's 1 key" in proc.stderr, proc.stderr

    # extra_keys="drop": the call's own keys are written, the others left out with a warning.
    proc = run(keys5, "get", "dropped", "pipeline.py", "--json")
    assert proc.returncode == 0, proc.stderr
    assert (
        "[barca] warning: the batched call returned a result for 1 key that is not in the "
        'call (retailer=r99); left out (extra_keys="drop")' in proc.stderr
    ), proc.stderr
    assert set(json.loads(proc.stdout)["final_output"]) == {f"retailer=r{i}" for i in range(1, 6)}

    proc = run(keys5, "get", "failing", "pipeline.py", "--json")
    assert proc.returncode == 1
    assert "r4 has no data" in proc.stderr
    # The other keys succeeded and are cached: only r4 runs again.
    res = json.loads(run(keys5, "get", "failing", "pipeline.py", "--json").stdout)
    assert step(res, "failing")["partitions"]["will_run_keys"] == ["retailer=r4"]


def test_a_call_that_raises_fails_every_key_and_a_retry_reruns_only_failed_keys(keys5):
    write(
        keys5,
        """
        FLAG = HERE / "fail_once.txt"

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all", retries=2)
        def flaky(retailer: list[str], cleaned: dict) -> dict:
            _called("flaky", retailer)
            if FLAG.exists():
                FLAG.unlink()
                return {r: Failed("first attempt") if r in ("r2", "r5") else r for r in retailer}
            return {r: r for r in retailer}

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all")
        def broken(retailer: list[str], cleaned: dict) -> dict:
            print("about to fail")
            raise ValueError("boom")
        """,
    )
    (keys5 / "fail_once.txt").write_text("")
    res = get(keys5, "flaky")
    assert calls(keys5) == [
        ["flaky", ["r1", "r2", "r3", "r4", "r5"]],
        ["flaky", ["r2", "r5"]],
    ]
    assert step(res, "flaky")["attempts"] == 2

    proc = run(keys5, "get", "broken", "pipeline.py", "--json")
    assert proc.returncode == 1
    run_id = json.loads(proc.stdout)["run_id"]
    rows = json.loads(run(keys5, "history", run_id, "--json").stdout)["steps"]
    failed = [s for s in rows if "broken[" in s["node_id"]]
    assert len(failed) == 5 and all(s["status"] == "failed" for s in failed)
    assert all("boom" in s["error_message"] for s in failed)
    # The call's output is recorded once and found from any of its keys.
    logs = run(keys5, "logs", run_id, "--step", "broken[retailer=r3]", "--pretty")
    assert logs.returncode == 0, logs.stderr
    assert "about to fail" in logs.stdout
    assert failed[0]["output_tail"] == ["about to fail"]


# ─── Failed keys block their own keys (#764) ─────────────────────────────────

CHAIN = (
    # This checks blocked-key diagnostics with known consumer hashes.
    FAILING_KEYS.replace("@asset(", "@asset(cutoff=True, ")
    + """
@asset()
def prices() -> int:
    return 2

# A second input ends the planner's chain: `promo` and `orders` are a phase after `scored`.
@asset(cutoff=True, partitions={"retailer": partitions_from(scored)}, batch="all", inputs={"prices": prices})
def promo(retailer: list[str], scored: dict, prices: int) -> dict:
    _called("promo", retailer)
    return {r: {"promo": scored[r]["r"] * prices} for r in retailer}

@asset(cutoff=True, partitions={"retailer": partitions_from(promo)})
def orders(retailer: str, promo: dict) -> dict:
    return {"orders": promo["promo"]}

@asset(inputs={"orders": collect(orders)})
def summary(orders: list) -> dict:
    return {"n": len(orders)}
"""
)


def skipped_keys(result: dict) -> list[tuple[str, str]]:
    return sorted(
        (s["id"], s["detail"]) for s in result["steps"] if s.get("reason") == "upstream_key_failed"
    )


def test_a_failed_key_blocks_only_its_own_key_down_the_chain_and_a_fan_in_whole(keys5):
    from . import served
    from .test_http_openapi_client import validate

    write(keys5, CHAIN)
    (keys5 / "bad.txt").touch()
    proc = run(keys5, "get", "summary", "pipeline.py", "--json")
    assert proc.returncode == 1, proc.stderr
    res = json.loads(proc.stdout)
    # Two calls of two keys fail; which one is reported first depends on the workers.
    assert res["failed_node"] in {
        "pipeline.py:scored[retailer=r2]",
        "pipeline.py:scored[retailer=r4]",
    }
    assert step(res, "scored")["status"] == "failed"
    # The other three keys of the consumers ran, in one call; the two blocked keys are steps of
    # their own, naming what they read.
    assert step(res, "promo")["status"] == "ran"
    assert step(res, "promo")["partitions"]["will_run"] == 3
    assert step(res, "orders")["status"] == "ran"
    assert calls(keys5) == [["promo", ["r1", "r3", "r5"]]]
    assert skipped_keys(res) == [
        ("pipeline.py:orders[retailer=r2]", "depends on 'promo[retailer=r2]', which was skipped"),
        ("pipeline.py:orders[retailer=r4]", "depends on 'promo[retailer=r4]', which was skipped"),
        ("pipeline.py:promo[retailer=r2]", "depends on 'scored[retailer=r2]', which failed"),
        ("pipeline.py:promo[retailer=r4]", "depends on 'scored[retailer=r4]', which failed"),
    ]
    # The fan-in reads every key: skipped whole, as before.
    summary = step(res, "summary")
    assert (summary["status"], summary["reason"]) == ("skipped", "upstream_failed")
    assert summary["detail"] == "depends on 'scored', which failed"
    assert "5 downstream steps skipped (exit 1)" in proc.stderr

    # The consumer alone: its computed keys are cached, the blocked ones skipped again.
    proc = run(keys5, "get", "promo", "pipeline.py", "--json")
    assert proc.returncode == 1, proc.stderr
    res = json.loads(proc.stdout)
    assert step(res, "promo")["status"] == "cached"
    assert sorted(res["final_output"]) == ["retailer=r1", "retailer=r3", "retailer=r5"]
    assert [k for k, _ in skipped_keys(res)] == [
        "pipeline.py:promo[retailer=r2]",
        "pipeline.py:promo[retailer=r4]",
    ]
    assert calls(keys5) == []

    # Status: the consumers are blocked, not stale because of their upstream.
    status = json.loads(run(keys5, "status", "pipeline.py", "--json").stdout)
    nodes = {n["name"]: n for n in status["nodes"]}
    assert (nodes["promo"]["cache"]["state"], nodes["promo"]["cache"]["reason"]) == (
        "blocked",
        "upstream_failed",
    )
    assert (
        nodes["promo"]["cache"]["detail"]
        == "2 of 2 missing keys wait on 'scored': the same keys of it failed"
    )
    assert nodes["orders"]["cache"]["state"] == "blocked"
    assert "scored" in nodes["orders"]["cache"]["detail"]
    assert nodes["scored"]["partitions"]["failed"] == 2
    # The same counts as fields (#992): how many keys are blocked and on which node, and how
    # many a run computes. `failed`, `blocked` and `behind` add up to `missing`.
    promo = nodes["promo"]["partitions"]
    assert (promo["blocked"], promo["blocked_on"], promo["behind"]) == (2, "pipeline.py:scored", 0)
    assert promo["missing"] == promo.get("failed", 0) + promo["blocked"] + promo["behind"]
    scored = nodes["scored"]["partitions"]
    assert "blocked" not in scored and "blocked_on" not in scored
    assert scored["missing"] == scored["failed"] + scored["behind"]
    assert nodes["summary"]["cache"]["reason"] == "cutoff_pending"
    assert status["summary"]["blocked"] == 2
    only = json.loads(run(keys5, "status", "pipeline.py", "--state", "blocked", "--json").stdout)
    assert {n["name"] for n in only["nodes"]} == {"promo", "orders"}
    table = run(keys5, "status", "pipeline.py", "--pretty").stdout
    assert "2 of 2 missing keys wait on 'scored'" in table and "2 blocked," in table
    with served.Serve(keys5, "--no-schedule", env=env()) as serve:
        serve.ready()
        state = serve.get("/state")
        validate({"type": "array", "items": {"$ref": "#/components/schemas/NodeState"}}, state)
        by_name = {n["name"]: n for n in state}
        assert by_name["promo"]["cache"]["state"] == "blocked"
        assert by_name["promo"]["partitions"]["missing"] == 2

    # The fix is upstream: only the blocked keys run below it.
    (keys5 / "bad.txt").unlink()
    res = get(keys5, "summary")
    assert step(res, "scored")["partitions"]["will_run"] == 2
    assert step(res, "promo")["partitions"]["will_run"] == 2
    assert calls(keys5) == [["promo", ["r2", "r4"]]]
    assert step(res, "summary")["status"] == "ran"
    assert skipped_keys(res) == []
    status = json.loads(run(keys5, "status", "pipeline.py", "--json").stdout)
    assert status["summary"]["blocked"] == 0


def test_within_one_phase_a_skipped_key_is_its_own_step(tmp_path):
    # Static keys: the planner fuses the chain into one phase, and the coordinator skips the key
    # that reads the failed one while the others run.
    write(
        tmp_path,
        """
        @asset(partitions={"k": partitions(["a", "b", "c"])})
        def first(k: str) -> dict:
            if k == "b":
                raise ValueError("no b")
            return {"k": k}

        @asset(partitions={"k": partitions(["a", "b", "c"])}, inputs={"first": first})
        def second(k: str, first: dict) -> dict:
            return {"k": first["k"]}
        """,
    )
    proc = run(tmp_path, "get", "second", "pipeline.py", "--json")
    assert proc.returncode == 1, proc.stderr
    res = json.loads(proc.stdout)
    assert step(res, "first")["status"] == "failed"
    assert step(res, "second")["status"] == "ran"
    assert sorted(res["final_output"]) == ["k=a", "k=c"]
    assert skipped_keys(res) == [
        ("pipeline.py:second[k=b]", "depends on 'first[k=b]', which failed")
    ]
    assert "1 downstream steps skipped (exit 1)" in proc.stderr


# ─── Priority 2 and 3: tables ────────────────────────────────────────────────

TABLES = """
import duckdb
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.dataset as ds


@asset(partitions={"retailer": partitions_from(versions)})
def rows(retailer: str) -> pd.DataFrame:
    n = int(retailer[1:])
    return pd.DataFrame({"retailer": [retailer] * n, "amount": list(range(n))})


@asset(partitions={"retailer": partitions_from(rows)}, batch="all")
def by_duckdb(retailer: list[str], rows: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    _called("by_duckdb", retailer)
    return rows.aggregate("retailer, sum(amount)::BIGINT AS total, count(*) AS n")


@asset(partitions={"retailer": partitions_from(rows)}, batch="all")
def by_polars(retailer: list[str], rows: pl.LazyFrame) -> pl.DataFrame:
    return rows.group_by("retailer").agg(pl.col("amount").sum().alias("total")).collect()


@asset(partitions={"retailer": partitions_from(rows)}, batch="all")
def by_arrow(retailer: list[str], rows: ds.Dataset) -> pa.Table:
    return rows.to_table().group_by("retailer").aggregate([("amount", "sum")])


@asset(partitions={"retailer": partitions_from(rows)}, batch="all")
def by_pandas(retailer: list[str], rows: dict[str, pd.DataFrame]) -> pd.DataFrame:
    frame = pd.concat([rows[r] for r in retailer])
    return frame[frame["amount"] > 0].groupby("retailer", as_index=False)["amount"].sum()


@asset(partitions={"retailer": partitions_from(rows)}, batch="all")
def extra_rows(retailer: list[str], rows: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    return duckdb.sql("SELECT 'r99' AS retailer, 1 AS x")


@asset(partitions={"retailer": partitions_from(rows)}, batch="all", extra_keys="drop")
def dropped_rows(retailer: list[str], rows: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    return duckdb.sql(
        "SELECT retailer, amount FROM rows UNION ALL SELECT 'r99' AS retailer, 1 AS amount"
    )


@asset(partitions={"retailer": partitions_from(rows)}, batch="all")
def no_column(retailer: list[str], rows: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    return rows.aggregate("sum(amount) AS total")


@asset(partitions={"retailer": partitions_from(versions)})
def not_a_table(retailer: str) -> dict:
    return {"x": 1}


@asset(partitions={"retailer": partitions_from(not_a_table)}, batch="all")
def lazy_over_json(retailer: list[str], not_a_table: duckdb.DuckDBPyRelation) -> dict:
    return {r: 1 for r in retailer}
"""


@pytest.fixture()
def tables(tmp_path) -> Path:
    set_versions(tmp_path, {"r1": "a", "r2": "a", "r3": "a"})
    return write(tmp_path, TABLES)


def test_table_outputs_are_split_by_the_dimension_column(tables):
    assert value(tables, "by_duckdb") == {
        "retailer=r1": [{"retailer": "r1", "total": 0, "n": 1}],
        "retailer=r2": [{"retailer": "r2", "total": 1, "n": 2}],
        "retailer=r3": [{"retailer": "r3", "total": 3, "n": 3}],
    }
    assert calls(tables) == [["by_duckdb", ["r1", "r2", "r3"]]]
    assert value(tables, "by_polars")["retailer=r3"] == [{"retailer": "r3", "total": 3}]
    assert value(tables, "by_arrow")["retailer=r2"] == [{"retailer": "r2", "amount_sum": 1}]
    by_pandas = value(tables, "by_pandas")
    # r1 has no row with amount > 0: an empty table with the schema.
    assert by_pandas["retailer=r1"] == []
    assert by_pandas["retailer=r3"] == [{"retailer": "r3", "amount": 3}]
    # Each key's artifact is a table a one-key consumer reads like any other.
    res = get(tables, "by_duckdb")
    path = res["final_output"]["retailer=r2"]["_barca_artifact"]["path"]
    assert path.endswith(".parquet")


def test_a_table_with_rows_for_another_key_or_no_dimension_column_fails_the_call(tables):
    proc = run(tables, "get", "extra_rows", "pipeline.py")
    assert proc.returncode == 1
    assert "returned rows for 1 key that is not in the call: retailer=r99" in proc.stderr
    proc = run(tables, "get", "dropped_rows", "pipeline.py", "--json")
    assert proc.returncode == 0, proc.stderr
    assert "returned rows for 1 key that is not in the call (retailer=r99); left out" in proc.stderr
    assert "retailer=r99" not in json.loads(proc.stdout)["final_output"]
    proc = run(tables, "get", "no_column", "pipeline.py")
    assert proc.returncode == 1
    assert "has no column retailer" in proc.stderr


def test_a_lazy_input_over_a_non_tabular_upstream_names_the_dict_form(tables):
    proc = run(tables, "get", "lazy_over_json", "pipeline.py")
    assert proc.returncode == 1
    assert "Annotate it dict[str, T]" in proc.stderr


# ─── Priority 4: groups ──────────────────────────────────────────────────────


@pytest.mark.parametrize("group_expression", ["GROUPS", '[[FIRST, "r2"], ["r3"]]'])
def test_strict_groups_and_evaluated_groups(keys5, group_expression):
    write(
        keys5,
        """
        GROUPS = [["r1", "r2"], ["r3"]]
        FIRST = "r1"

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch=batches(GROUPS))
        def evaluated(retailer: list[str], cleaned: dict) -> dict:
            _called("evaluated", retailer)
            return {r: r for r in retailer}

        @asset(
            partitions={"retailer": partitions_from(cleaned)},
            batch=batches([["r1", "r2"]], strict=True),
        )
        def strict(retailer: list[str], cleaned: dict) -> dict:
            return {r: r for r in retailer}
        """.replace("batches(GROUPS)", f"batches({group_expression})"),
    )
    get(keys5, "evaluated")
    assert sorted(k for _, k in calls(keys5)) == [["r1", "r2"], ["r3"], ["r4"], ["r5"]]
    proc = run(keys5, "get", "strict", "pipeline.py")
    assert proc.returncode == 2
    assert "strict=True" in proc.stderr and "retailer=r3" in proc.stderr
    last = json.loads(run(keys5, "history", "--limit", "1", "--json").stdout)["runs"][0]
    assert last["status"] == "failed"


def test_a_grouping_that_cannot_be_evaluated_is_a_load_error_naming_the_node(keys5):
    write(
        keys5,
        """
        def explode():
            raise RuntimeError("no groups today")

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch=batches(explode()))
        def scored(retailer: list[str], cleaned: dict) -> dict:
            return {r: r for r in retailer}
        """,
    )
    proc = run(keys5, "get", "scored", "pipeline.py")
    assert proc.returncode == 2
    assert "pipeline.py:scored" in proc.stderr and "no groups today" in proc.stderr

    write(
        keys5,
        """
        @asset(
            partitions={"retailer": partitions_from(cleaned)},
            batch=batches_by(lambda r: None),
        )
        def scored(retailer: list[str], cleaned: dict) -> dict:
            return {r: r for r in retailer}
        """,
    )
    proc = run(keys5, "get", "scored", "pipeline.py")
    assert proc.returncode == 2
    assert "a label must be a string or an integer" in proc.stderr


@pytest.mark.parametrize(
    "decorator, says",
    [
        ('batch=0, partitions={"retailer": partitions(["a"])}', "at least 1"),
        ('batch=-2, partitions={"retailer": partitions(["a"])}', "at least 1"),
        ('batch="many", partitions={"retailer": partitions(["a"])}', "many"),
        ('batch="all"', "declares no partitions="),
        ('batch=batches([[]]), partitions={"retailer": partitions(["a"])}', "empty group"),
        (
            'batch=batches([["a"], ["a"]]), partitions={"retailer": partitions(["a"])}',
            "in two groups",
        ),
    ],
)
def test_invalid_batch_values_are_usage_errors(tmp_path, decorator, says):
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, batches, partitions\n\n"
        f"@asset({decorator})\n"
        "def scored(retailer: list[str] = None) -> dict:\n    return {}\n"
    )
    proc = run(tmp_path, "get", "scored", "pipeline.py")
    assert proc.returncode == 2, proc.stderr
    assert says in proc.stderr


def test_a_scalar_annotation_and_a_sensor_are_refused(tmp_path):
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, partitions, sensor\n\n"
        '@asset(partitions={"retailer": partitions(["a"])}, batch=2)\n'
        "def scored(retailer: str) -> dict:\n    return {}\n"
    )
    proc = run(tmp_path, "get", "scored", "pipeline.py")
    assert proc.returncode == 2
    assert "annotate it `list[str]`" in proc.stderr
    (tmp_path / "pipeline.py").write_text(
        "from barca import partitions, sensor\n\n"
        '@sensor(partitions={"retailer": partitions(["a"])}, batch=2)\n'
        "def polled(retailer: list[str]) -> tuple[bool, dict]:\n    return True, {}\n"
    )
    proc = run(tmp_path, "get", "polled", "pipeline.py")
    assert proc.returncode == 2
    assert "batch" in proc.stderr


# ─── Priority 5: the override ────────────────────────────────────────────────


def test_the_per_run_override(keys5):
    scored(keys5, "2")
    get(keys5, "scored", "--batch", "all", "--refresh", "scored")
    assert calls(keys5) == [["scored", ["r1", "r2", "r3", "r4", "r5"]]]
    get(keys5, "scored", "--batch", "scored=3", "--refresh", "scored")
    assert sorted(k for _, k in calls(keys5)) == [["r1", "r2", "r3"], ["r4", "r5"]]
    get(keys5, "scored", "--batch", "all", "--batch", "scored=none", "--refresh", "scored")
    assert len(calls(keys5)) == 5

    proc = run(keys5, "get", "scored", "pipeline.py", "--batch", "cleaned=all")
    assert proc.returncode == 2
    assert "'cleaned' does not declare batch=" in proc.stderr
    proc = run(keys5, "get", "scored", "pipeline.py", "--batch", "nope=all")
    assert proc.returncode == 2
    proc = run(keys5, "get", "scored", "pipeline.py", "--batch", "0")
    assert proc.returncode == 2

    # The Python API passes it on.
    import barca

    cwd = os.getcwd()
    os.chdir(keys5)
    try:
        barca.get("scored", "pipeline.py", refresh=["scored"], batch={"scored": "all"})
    finally:
        os.chdir(cwd)
    assert calls(keys5) == [["scored", ["r1", "r2", "r3", "r4", "r5"]]]


# ─── Priority 6: observability ───────────────────────────────────────────────


def test_the_dry_run_says_how_the_keys_are_grouped(keys5):
    scored(keys5, "2")
    get(keys5, "cleaned")
    proc = run(keys5, "get", "scored", "pipeline.py", "--dry-run", "--json")
    assert proc.returncode == 0, proc.stderr
    s = step(json.loads(proc.stdout), "scored")
    assert s["batch"] == {"grouping": "batch=2", "keys": 5, "calls": 3}
    assert s["detail"].endswith("5 keys in 3 calls (batch=2)")
    proc = run(keys5, "get", "scored", "pipeline.py", "--dry-run", "--batch", "all")
    assert "5 keys in 1 call (batch=all)" in proc.stdout


# ─── Priority 7: composition ─────────────────────────────────────────────────


def test_partition_narrows_then_groups(keys5):
    scored(keys5, '"all"')
    get(keys5, "scored", "--partition", "retailer=r2,r4")
    assert calls(keys5) == [["scored", ["r2", "r4"]]]


def test_cutoff_sinks_and_collect_stay_per_key(keys5):
    write(
        keys5,
        """
        import pandas as pd

        from barca import sink

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all", cutoff=True)
        def stable(retailer: list[str], cleaned: dict) -> dict:
            _called("stable", retailer)
            return {r: {"retailer": r} for r in retailer}

        @asset(partitions={"retailer": partitions_from(stable)}, batch="all")
        def downstream(retailer: list[str], stable: dict[str, dict]) -> dict:
            _called("downstream", retailer)
            return {r: stable[r]["retailer"] for r in retailer}

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all")
        def table(retailer: list[str], cleaned: dict) -> pd.DataFrame:
            return pd.DataFrame({"retailer": retailer, "x": [1] * len(retailer)})
        sink("out/", asset=table)

        @asset(inputs={"all_rows": collect(downstream)})
        def summary(all_rows: list) -> list:
            return sorted(all_rows)
        """,
    )
    assert value(keys5, "summary") == ["r1", "r2", "r3", "r4", "r5"]
    calls(keys5)
    # A dataset sink writes one directory per key.
    get(keys5, "table", "--sinks", "declared")
    assert sorted(p.name for p in (keys5 / "out").iterdir() if p.is_dir()) == [
        f"retailer=r{i}" for i in range(1, 6)
    ]
    # cutoff: r3's value changes, `stable` reruns r3 with the same bytes, downstream stays cached.
    set_versions(keys5, {"r1": "a", "r2": "a", "r3": "b", "r4": "a", "r5": "a"})
    get(keys5, "summary")
    assert calls(keys5) == [["stable", ["r3"]]]


SCHEDULED = """
import json
import pathlib

from barca import Schedule, asset, partitions_from, sensor

HERE = pathlib.Path(__file__).parent
CALLS = HERE / "calls.txt"


def _called(name, keys):
    with CALLS.open("a") as f:
        f.write(json.dumps([name, list(keys)]) + "\\n")


@sensor(freshness=Schedule("* * * * * *", batch=2))
def versions() -> tuple[bool, dict]:
    return True, json.loads((HERE / "versions.json").read_text())


@asset(partitions={"retailer": partitions_from(versions)}, batch="all")
def scored(retailer: list[str], versions: dict[str, str]) -> dict:
    _called("scored", retailer)
    return {r: {"retailer": r, "version": versions[r]} for r in retailer}
"""


def test_under_serve_a_schedule_and_a_run_request_override_the_grouping(tmp_path):
    from . import served
    from .test_http_openapi_client import validate

    (tmp_path / "pipeline.py").write_text(SCHEDULED)
    set_versions(tmp_path, {f"r{i}": "a" for i in range(1, 6)})
    with served.Serve(tmp_path, env=env()) as serve:

        def scored_keys():
            rows = serve.rows()
            return sum(n for k, n in rows.items() if k.startswith("scored["))

        serve.wait("the first tick", lambda: scored_keys() >= 5)
        serve.settle(2)
        # Schedule(..., batch=2) overrides batch="all" for its ticks.
        assert sorted(k for _, k in calls(tmp_path)) == [["r1", "r2"], ["r3", "r4"], ["r5"]]
        set_versions(tmp_path, {**{f"r{i}": "a" for i in range(1, 6)}, "r4": "b"})
        serve.wait("the tick after the change", lambda: scored_keys() >= 6)
        serve.settle(2)
        assert calls(tmp_path) == [["scored", ["r4"]]]

        # A run request's batch.
        answer = serve.post(
            "/runs",
            {"command": "get", "targets": ["scored"], "refresh": ["scored"], "batch": ["all"]},
        )
        view = serve.finished(answer["run_id"])
        assert view["run"]["status"] == "success", view
        validate({"$ref": "#/components/schemas/RunView"}, view)
        made = [c for c in calls(tmp_path) if c[1] == ["r1", "r2", "r3", "r4", "r5"]]
        assert made, "the refresh ran as one call"
        keys = [s for s in view["steps"] if s["node_id"].startswith("pipeline.py:scored[")]
        assert len(keys) == 5 and len({s["batch"] for s in keys}) == 1
        request = {
            "command": "get",
            "targets": ["scored"],
            "refresh": ["scored"],
            "batch": ["2"],
            "dry_run": True,
        }
        validate({"$ref": "#/components/schemas/RunRequest"}, request)
        predicted = serve.post("/runs", request)
        validate({"$ref": "#/components/schemas/Explain"}, predicted)
        assert step(predicted, "scored")["batch"]["grouping"] == "batch=2"
        # A bad value is a 400.
        import urllib.error

        with pytest.raises(urllib.error.HTTPError) as bad:
            serve.post("/runs", {"command": "get", "targets": ["scored"], "batch": ["0"]})
        assert bad.value.code == 400


LEDGER = """
from barca import asset, partitions


@asset(partitions={"retailer": partitions(["r1", "r2", "r3", "r4"])}, batch="all")
def scored(retailer: list[str]) -> dict:
    return {r: {"retailer": r} for r in retailer}
"""


def test_with_a_server_the_ledger_stays_per_key(tmp_path):
    """A laptop computes in one call; another laptop, one key per call, hits every key in the
    server's ledger: lookups and posts are per key."""
    from .test_server_ledger import Server, toml

    store = tmp_path / "store"
    store.mkdir()
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    roots = {name: tmp_path / name for name in ("server", "a", "b")}
    for name, root in roots.items():
        root.mkdir()
        (root / "pipeline.py").write_text(LEDGER)
        (root / "barca.toml").write_text(toml(store, None if name == "server" else url))
    server = Server(roots["server"], port)
    try:
        a = run(roots["a"], "get", "scored", "pipeline.py", "--json")
        assert a.returncode == 0, a.stderr
        assert step(json.loads(a.stdout), "scored")["partitions"]["will_run"] == 4
        b = run(roots["b"], "get", "scored", "pipeline.py", "--json", "--batch", "none")
        assert b.returncode == 0, b.stderr
        result = json.loads(b.stdout)
        assert result["steps_executed"] == 0, result
        assert step(result, "scored")["partitions"]["cached"] == 4
    finally:
        server.stop()


def test_compound_keys_receive_aligned_lists_and_return_tuple_keys(tmp_path):
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, partitions, batches_by

def region(key):
    return key["region"]

@asset(partitions={"region": partitions(["eu", "us"]),
                   "month": partitions(["jan", "feb"])}, batch=batches_by(region))
def scored(region: list[str], month: list[str]):
    assert len(set(region)) == 1
    return {(m, r): m + ":" + r for m, r in zip(month, region)}
""")
    assert value(tmp_path, "scored") == {
        "month=jan,region=eu": "jan:eu",
        "month=feb,region=eu": "feb:eu",
        "month=jan,region=us": "jan:us",
        "month=feb,region=us": "feb:us",
    }
    result = get(tmp_path, "scored", "--batch", "none")
    assert result["steps_executed"] == 0


def test_table_keys_preserve_reserved_looking_and_escaped_values(tmp_path):
    (tmp_path / "pipeline.py").write_text("""
import duckdb
from barca import asset, partitions

@asset(partitions={"retailer": partitions(["NULL", "a/b", "r=1", "café"])}, batch="all")
def scored(retailer: list[str]):
    return duckdb.sql("SELECT unnest(?) AS retailer", params=[retailer])
""")
    result = value(tmp_path, "scored")
    assert {k: rows[0]["retailer"] for k, rows in result.items()} == {
        f"retailer={k}": k for k in ["NULL", "a/b", "r=1", "café"]
    }


@pytest.mark.parametrize("kind", ["duckdb", "polars", "arrow"])
def test_compound_lazy_inputs_keep_every_dimension(tmp_path, kind):
    annotation, body = {
        "duckdb": ("duckdb.DuckDBPyRelation", "return cleaned"),
        "polars": ("pl.LazyFrame", "return cleaned.collect()"),
        "arrow": ("ds.Dataset", "return cleaned.to_table()"),
    }[kind]
    (tmp_path / "pipeline.py").write_text(f"""
import duckdb
import pandas as pd
import polars as pl
import pyarrow.dataset as ds
from barca import asset, partitions

@asset(partitions={{"region": partitions(["eu", "us"]), "month": partitions(["jan", "feb"])}})
def cleaned(region, month):
    return pd.DataFrame({{"amount": [len(region + month)]}})

@asset(inputs={{{"cleaned"!r}: cleaned}}, partitions={{"region": partitions(["eu", "us"]), "month": partitions(["jan", "feb"])}}, batch="all")
def scored(region: list[str], month: list[str], cleaned: {annotation}):
    {body}
""")
    result = value(tmp_path, "scored")
    assert len(result) == 4
    for key, rows in result.items():
        assert len(rows) == 1
        row = rows[0]
        assert key == f"month={row['month']},region={row['region']}"
        assert row["amount"] == 5


@pytest.mark.parametrize("retries", [0, 2])
def test_worker_death_retries_every_unfinished_key_of_the_call(keys5, retries):
    write(
        keys5,
        """
        import os

        @asset(partitions={"retailer": partitions_from(cleaned)}, batch="all", retries=2)
        def scored(retailer: list[str], cleaned: dict):
            _called("scored", retailer)
            marker = HERE / "died"
            if not marker.exists():
                marker.touch()
                os._exit(7)
            return {r: cleaned[r] for r in retailer}
    """.replace("retries=2", f"retries={retries}"),
    )
    result = get(keys5, "scored")
    recorded = calls(keys5)
    assert recorded[0] == ["scored", ["r1", "r2", "r3", "r4", "r5"]]
    assert sorted(recorded[1:]) == [
        ["scored", ["r1", "r2", "r3"]],
        ["scored", ["r4", "r5"]],
    ]
    assert step(result, "scored")["attempts"] == 2
    assert len(result["final_output"]) == 5


def test_weight_is_charged_per_call_and_limits_parallel_calls(tmp_path):
    (tmp_path / "barca.toml").write_text("[execution]\ncapacity = 2\npool_size = 2\n")
    (tmp_path / "pipeline.py").write_text("""
import fcntl
import json
import time
from pathlib import Path
from barca import asset, partitions

def record(delta):
    with Path("concurrency").open("a+") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.seek(0)
        active, peak = json.loads(f.read() or "[0, 0]")
        active += delta
        f.seek(0)
        f.truncate()
        f.write(json.dumps([active, max(peak, active)]))

@asset(partitions={"retailer": partitions(["a", "b", "c", "d"])}, batch=2, weight=2)
def scored(retailer: list[str]):
    record(1)
    time.sleep(0.2)
    record(-1)
    return {r: r for r in retailer}
""")
    result = get(tmp_path, "scored")
    assert len(result["final_output"]) == 4
    assert json.loads((tmp_path / "concurrency").read_text()) == [0, 1]


@pytest.mark.parametrize("table", [False, True])
def test_batched_tasks_work_through_run_python_and_server_capacity(tmp_path, monkeypatch, table):
    import barca
    from .served import Serve

    (tmp_path / "pipeline.py").write_text(
        """
import pandas as pd
from barca import task, partitions

@task(partitions={"retailer": partitions(["a", "b", "c"])}, batch="all")
def job(retailer: list[str]):
    return {r: r.upper() for r in retailer}
""".replace(
            "return {r: r.upper() for r in retailer}",
            'return pd.DataFrame({"retailer": retailer, "value": [r.upper() for r in retailer]})'
            if table
            else "return {r: r.upper() for r in retailer}",
        )
    )
    cli = run(tmp_path, "run", "job", "pipeline.py", "--json")
    assert cli.returncode == 0, cli.stderr
    assert len(json.loads(cli.stdout)["final_output"]) == 3
    monkeypatch.chdir(tmp_path)
    expected = {
        f"retailer={k}": ([{"retailer": k, "value": k.upper()}] if table else k.upper())
        for k in ("a", "b", "c")
    }
    assert barca.run("job", "pipeline.py", batch={"job": 1}) == expected
    with Serve(tmp_path, "--no-schedule", "--capacity", "1", env=env()) as serve:
        serve.ready()
        # Three keys need only one capacity admission: the call is the unit of weight.
        assert (
            barca.run("job", "pipeline.py", batch="all", server=f"http://127.0.0.1:{serve.port}")
            == expected
        )


# ─── A batched function is never called with a single key ────────────────────

# `plain` and `lone` (not batched) and `scored` (batched) are all inputs of `both`. When `both`
# is due and their artifacts are gone, they are computed again in one phase, with the plain
# steps ahead of the batched call in the queue: a lease that starts with a plain step must not
# carry the first keys of the call away from it.
GUARDED = """
import os

TYPES = HERE / "types.txt"
STATE = HERE / "state.json"
N = 300


def _state():
    return json.loads(STATE.read_text()) if STATE.exists() else {}


@asset(partitions={"retailer": partitions_from(cleaned)})
def plain(retailer: str, cleaned: dict) -> dict:
    return {"retailer": retailer}


@asset()
def lone() -> int:
    return 1


@asset(partitions={"retailer": partitions_from(cleaned)}, batch=2, retries=3)
def scored(retailer: list[str], cleaned: dict[str, dict]) -> dict:
    with TYPES.open("a") as f:
        f.write(type(retailer).__name__ + "\\n")
    state = _state()
    if state.get("die") and not (HERE / "died").exists():
        (HERE / "died").touch()
        os._exit(9)
    if state.get("fail_once") and not (HERE / "failed").exists():
        (HERE / "failed").touch()
        return {r: Failed("once") if r == retailer[0] else rows(r) for r in retailer}
    return {r: rows(r) for r in retailer}


def rows(r):
    return [{"retailer": r, "row": i} for i in range(3)]


@asset(inputs={"p": collect(plain), "s": collect(scored), "l": lone})
def both(p: list, s: list, l: int) -> int:
    return len(p) + len(s) + VERSION
"""

KEYS = 300


def guarded(project: Path, version: int, state: dict) -> None:
    write(project, GUARDED.replace("VERSION", str(version)))
    (project / "state.json").write_text(json.dumps(state))
    for stale in ("died", "failed"):
        (project / stale).unlink(missing_ok=True)


def evict(project: Path, *targets: str) -> None:
    """Delete the artifacts of `targets`, as the cache size limit does."""
    paths = []
    for target in targets:
        out = get(project, target)["final_output"]
        for pointer in [out] if "_barca_artifact" in out else out.values():
            paths.append(project / pointer["_barca_artifact"]["path"])
    for path in paths:
        path.unlink()
    (project / "types.txt").write_text("")


def check_scored(project: Path) -> None:
    """Every key has its rows, and the function only ever got lists of keys."""
    result = value(project, "scored")
    assert sorted(result) == sorted(f"retailer=r{i}" for i in range(1, KEYS + 1))
    for key, rows in result.items():
        r = key.split("=", 1)[1]
        assert rows == [{"retailer": r, "row": i} for i in range(3)], key
    seen = (project / "types.txt").read_text().split()
    assert seen, "the batched function never ran"
    assert set(seen) == {"list"}, f"called with a single key: {set(seen) - {'list'}}"


def test_a_batched_function_never_gets_a_single_key_when_its_artifacts_are_recovered(keys5):
    set_versions(keys5, {f"r{i}": "a" for i in range(1, KEYS + 1)})
    guarded(keys5, 0, {})
    get(keys5, "both")
    for version, state in enumerate(({}, {"fail_once": True}, {"die": True}), start=1):
        # Unchanged inputs and run hashes; `both` is due, and the files it reads are gone.
        guarded(keys5, version, state)
        evict(keys5, "scored", "plain", "lone")
        res = get(keys5, "both")
        assert res["final_output"]
        check_scored(keys5)


@pytest.mark.parametrize("pool,count", [(1, 3), (2, 3), (3, 5), (14, 200), (16, 200), (24, 200)])
@pytest.mark.parametrize("batch", ['"all"', "2", "7", "batches([KEYS[::2], KEYS[1::2]])"])
@pytest.mark.parametrize("chained", [False, True])
def test_bin_packed_batch_chunks_finish(tmp_path, pool, count, batch, chained):
    """#1100: unequal chunks of a node/chain can land in the same stream twice."""
    keys = [str(i) for i in range(count)]
    source = f"""
import json
from pathlib import Path
from barca import asset, batches, collect, partitions
KEYS = {keys!r}

@asset(partitions={{"key": partitions({keys!r})}}, batch={batch})
def rows(key):
    with Path("calls.txt").open("a") as f:
        f.write(json.dumps(["rows", key]) + "\\n")
    return {{k: int(k) for k in key}}

@asset(partitions={{"key": partitions({keys!r})}})
def other(key):
    return int(key)
"""
    if chained:
        source += f"""
@asset(partitions={{"key": partitions({keys!r})}}, inputs={{"rows": rows}}, batch={batch})
def scaled(key, rows):
    return {{k: rows[k] * 2 for k in key}}

@asset(partitions={{"key": partitions({keys!r})}}, inputs={{"other": other}}, batch={batch})
def shifted(key, other):
    return {{k: other[k] + 1 for k in key}}
"""
    left, right = ("scaled", "shifted") if chained else ("rows", "other")
    source += f"""
@asset(inputs={{"left": collect({left}), "right": collect({right})}})
def top(left, right):
    return [sorted(left), sorted(right)]
"""
    (tmp_path / "pipeline.py").write_text(source)
    expected = [list(range(count)), list(range(count))]
    if chained:
        expected = [[i * 2 for i in range(count)], [i + 1 for i in range(count)]]
    if batch == '"all"':
        groups = [keys]
    elif batch.isdigit():
        size = int(batch)
        groups = [keys[i : i + size] for i in range(0, count, size)]
    else:
        groups = [keys[::2], keys[1::2]]
    for flags in [(), ("--refresh", "rows")]:
        proc = barca(
            tmp_path,
            "get",
            "top",
            "pipeline.py",
            "-o",
            "value",
            *flags,
            env=clean_env(BARCA_POOL_SIZE=str(pool)),
            timeout=30,
        )
        assert proc.returncode == 0, proc.stderr
        assert json.loads(proc.stdout) == expected
        assert sorted(group for name, group in calls(tmp_path) if name == "rows") == sorted(groups)


def test_misspelled_batch_arguments_are_usage_errors(tmp_path):
    """#668: `batches=` names `batch`, and `extra_keys=` takes "drop" or "error" only."""
    source = textwrap.dedent(
        """
        from barca import asset, partitions

        @asset(partitions={{"k": partitions(["a", "b"])}}, {argument})
        def v(k: list[str]) -> dict:
            return {{x: 1 for x in k}}
        """
    )
    (tmp_path / "pipeline.py").write_text(source.format(argument="batches=2"))
    proc = run(tmp_path, "get", "v", "pipeline.py")
    assert proc.returncode == 2, proc.stderr
    assert "`batches` is not an argument of @asset. Did you mean `batch`?" in proc.stderr
    (tmp_path / "pipeline.py").write_text(source.format(argument='batch=2, extra_keys="ignore"'))
    proc = run(tmp_path, "get", "v", "pipeline.py")
    assert proc.returncode == 2, proc.stderr
    error = json.loads(proc.stderr.strip().splitlines()[-1])["error"]
    assert 'extra_keys= must be "drop" or "error", got `"ignore"`' in error, error


def test_recovered_keys_of_a_batched_node_run_in_calls_of_the_declared_size(tmp_path):
    """#1097: keys whose artifacts are gone and needed again are grouped like any others.

    A consumer that must run reads 120 results of a `batch=50` node whose artifacts were
    deleted behind barca's back: the node runs again in calls of 50, 50 and 20, not one key
    per call. Three missing keys are one call of three.
    """
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent(
            """
            from pathlib import Path
            from barca import asset, partitions

            KEYS = [f"k{i:03d}" for i in range(120)]
            V = 1

            @asset(partitions={"k": partitions(KEYS)}, batch=50)
            def src(k: list[str]) -> dict:
                with open(Path(__file__).parent / "calls.log", "a") as f:
                    f.write(f"{len(k)}\\n")
                return {x: {"k": x} for x in k}

            @asset(partitions={"k": partitions(KEYS)}, inputs={"s": src})
            def use(k: str, s: dict) -> dict:
                return {"k": s["k"], "v": V}
            """
        )
    )
    calls = tmp_path / "calls.log"

    def rerun(version: int, delete: int | None) -> list[int]:
        files = sorted(p for p in (tmp_path / ".barca/artifacts").rglob("*") if p.is_file())
        gone = [p for p in files if "src" in p.parent.parent.name][:delete]
        for path in gone:
            path.unlink()
        source = (tmp_path / "pipeline.py").read_text()
        (tmp_path / "pipeline.py").write_text(
            source.replace(f"V = {version - 1}", f"V = {version}")
        )
        calls.write_text("")
        proc = run(tmp_path, "get", "use", "pipeline.py", "--json")
        assert proc.returncode == 0, proc.stderr
        return sorted(int(n) for n in calls.read_text().split())

    proc = run(tmp_path, "get", "use", "pipeline.py", "--json")
    assert proc.returncode == 0, proc.stderr
    assert sorted(int(n) for n in calls.read_text().split()) == [20, 50, 50]
    assert rerun(2, None) == [20, 50, 50]
    assert rerun(3, 3) == [3]


def test_keys_with_no_rows_get_the_bytes_an_encode_of_their_own_gives(tmp_path):
    """#1104: a call's keys with no rows share one empty table, encoded once and copied.

    The same node run with every key in one call (one encode, five copies) and with one key
    per call (`--batch 1`: an encode per key, as before) writes the same bytes for empty keys.
    Nonempty keys retain all rows but their default within-key order is not canonical.
    The run reports how many keys were empty and what the split spent in DuckDB's write.
    """
    pytest.importorskip("duckdb")
    source = textwrap.dedent(
        """
        import duckdb
        from barca import asset, partitions

        KEYS = [f"k{i}" for i in range(10)]

        @asset(partitions={"k": partitions(KEYS)}, batch="all")
        def rows(k: list[str]) -> duckdb.DuckDBPyRelation:
            wanted = ", ".join(f"'{x}'" for x in k)
            return duckdb.sql(
                "SELECT * FROM (SELECT 'k' || (i % 4)::VARCHAR AS k, i AS n "
                f"FROM range(40) t(i)) WHERE k IN ({wanted})"
            )
        """
    )

    def artifacts(root: Path, *flags: str) -> tuple[dict[str, bytes], dict]:
        root.mkdir()
        (root / "pipeline.py").write_text(source)
        res = get(root, "rows", *flags)
        files = {key: p.read_bytes() for key, p in key_artifacts(root, "rows").items()}
        assert len(list((root / ".barca/artifacts").rglob("*.parquet"))) == len(files)
        return files, res

    together, res = artifacts(tmp_path / "together")
    alone, _ = artifacts(tmp_path / "alone", "--batch", "1")
    assert len(together) == 10 and together.keys() == alone.keys()
    import pyarrow as pa
    import pyarrow.parquet as pq

    for key, data in together.items():
        if key[-1] in "456789":
            assert data == alone[key]
        else:
            rows = pq.read_table(pa.BufferReader(data)).to_pylist()
            other = pq.read_table(pa.BufferReader(alone[key])).to_pylist()
            assert sorted(rows, key=lambda row: row["n"]) == sorted(other, key=lambda row: row["n"])
    # Six keys (k4 to k9) have no rows: one table, the same bytes for each.
    empty = {name: data for name, data in together.items() if name[-1] in "456789"}
    assert len(empty) == 6 and len(set(empty.values())) == 1
    # Their hash and row count are the encoded table's, not read back per key (#1192): what
    # is recorded is what the files hold.
    with closing(sqlite3.connect(tmp_path / "together" / ".barca/metadata.db")) as db:
        recorded = db.execute(
            "SELECT artifact_path, artifact_size_bytes, output_hash, rows FROM materializations "
            "WHERE status = 'success' AND node_id LIKE '%rows[%'"
        ).fetchall()
    assert len(recorded) == 10
    for path, size, digest, rows in recorded:
        data = (tmp_path / "together" / path).read_bytes()
        assert (size, digest) == (len(data), hashlib.sha256(data).hexdigest()), path
        assert rows == (0 if data in empty.values() else 10), (path, rows)
    step = next(s for s in res["steps"] if s.get("batch_execution"))
    report = step["batch_execution"]
    assert report["calls"] == 1 and report["keys"] == 10, report
    assert report["split_empty_keys"] == 6, report
    assert 0 < report["split_copy_seconds"] <= report["split_seconds"], report


def test_a_divided_call_says_why_and_its_time_is_counted(tmp_path):
    """#1181: a call whose keys run again in smaller calls leaves its reason and its time."""
    project = tmp_path
    write(
        project,
        """
from barca import asset, partitions

@asset(partitions={"r": partitions([f"r{i}" for i in range(8)])}, batch="all")
def scored(r: list[str]) -> dict:
    if "r5" in r:
        raise RuntimeError(f"cannot do {len(r)} keys with r5")
    return {k: 1 for k in r}
""",
    )
    proc = run(project, "get", "scored", "pipeline.py", "--json", "--agent")
    assert proc.returncode == 1, proc.stderr
    # One call of all 8, then halves until r5 is alone: the keys that can be computed are.
    assert (
        "batch:pipeline.py:scored call of 8 keys failed after " in proc.stderr
        and "(RuntimeError: cannot do 8 keys with r5); 8 keys run again in 2 calls of at most 4"
        in proc.stderr
    ), proc.stderr
    assert "call of 2 keys failed" in proc.stderr
    assert "4 more calls wrote no key" in proc.stderr
    res = json.loads(proc.stdout)
    assert len(res["final_output"]) == 7
    report = next(s for s in res["steps"] if s.get("batch_execution"))["batch_execution"]
    assert report["calls"] == 3 and report["keys"] == 7, report
    # 8, 4 and 2 keys ran again; the call of r5 alone failed for good.
    assert report["retried_calls"] == 3 and report["abandoned_calls"] == 4, report
    assert [
        (r["keys"], r["failed"], r["next_calls"], r["next_size"]) for r in report["retried"]
    ] == [
        (8, 8, 2, 4),
        (4, 4, 2, 2),
        (2, 2, 2, 1),
    ]
    assert report["retried"][0]["error"] == "RuntimeError: cannot do 8 keys with r5"
    assert report["abandoned_seconds"] > 0
    # #1192: at the end, what the division came to: r5 failed for good, so no size is blamed.
    divided = report["divided"]
    assert divided["first_error"] == "RuntimeError: cannot do 8 keys with r5", divided
    assert {k: divided[k] for k in divided if k not in ("failed_seconds", "first_error")} == {
        "calls": 3,
        "failed_calls": 4,
        "largest_failed": 8,
        "smallest_failed": 1,
        "same_error_calls": 1,
        "keys_succeeded": 7,
        "keys_failed": 1,
    }, divided
    assert divided["failed_seconds"] >= report["abandoned_seconds"] > 0, divided
    line = next(x for x in proc.stderr.splitlines() if "divided after a failure" in x)
    assert line.startswith(
        "[barca] batch:pipeline.py:scored 3 calls divided after a failure (failed with 8 down "
        "to 1 key in 4 calls, "
    ), line
    assert line.endswith(
        "s); 7 keys succeeded, 1 failed; first error: RuntimeError: cannot do 8 keys with r5"
    ), line
    logs = run(project, "logs", res["run_id"]).stdout
    assert "call of 8 keys failed" in logs, logs
    assert "3 calls divided after a failure" in logs, logs


def test_a_call_that_passes_only_when_smaller_is_named_at_the_end(tmp_path):
    """#1192: a call that fails above a size and whose keys all pass in smaller calls ends
    the run successfully, and the end of the run says the failure may be size-dependent:
    on stderr in every output mode, in `barca logs` and in the JSON."""
    project = tmp_path
    write(
        project,
        """
from barca import asset, partitions

@asset(partitions={"r": partitions([f"r{i}" for i in range(8)])}, batch="all")
def scored(r: list[str]) -> dict:
    if len(r) > 2:
        raise RuntimeError("expression depth exceeded")
    return {k: 1 for k in r}
""",
    )
    proc = run(project, "get", "scored", "pipeline.py", "--json")
    assert proc.returncode == 0, proc.stderr
    res = json.loads(proc.stdout)
    report = next(s for s in res["steps"] if s.get("batch_execution"))["batch_execution"]
    # 8 fails, its halves of 4 fail, and the four calls of 2 pass.
    assert report["calls"] == 4 and report["keys"] == 8, report
    divided = report["divided"]
    assert {k: divided[k] for k in divided if k != "failed_seconds"} == {
        "calls": 3,
        "failed_calls": 3,
        "largest_failed": 8,
        "smallest_failed": 4,
        "same_error_calls": 3,
        "keys_succeeded": 8,
        "keys_failed": 0,
        "first_error": "RuntimeError: expression depth exceeded",
    }, divided
    lines = [x for x in proc.stderr.splitlines() if "divided after a failure" in x]
    assert len(lines) == 1, proc.stderr
    assert lines[0].startswith(
        "[barca] batch:pipeline.py:scored 3 calls divided after a failure (failed with 8 down "
        "to 4 keys in 3 calls, "
    ), lines[0]
    assert lines[0].endswith(
        "s); 8 keys succeeded, 0 failed; first error: RuntimeError: expression depth exceeded "
        "(the same in all 3 calls) | succeeded only in smaller calls: this may be a "
        "size-dependent failure"
    ), lines[0]
    logs = run(project, "logs", res["run_id"]).stdout
    assert "succeeded only in smaller calls" in logs, logs
    # A run with no divided call has no `divided` and no line.
    write(
        project,
        """
from barca import asset, partitions

@asset(partitions={"r": partitions([f"r{i}" for i in range(8)])}, batch="all")
def scored(r: list[str]) -> dict:
    return {k: 2 for k in r}
""",
    )
    proc = run(project, "get", "scored", "pipeline.py", "--json")
    assert proc.returncode == 0 and "divided" not in proc.stderr, proc.stderr
    report = next(s for s in json.loads(proc.stdout)["steps"] if s.get("batch_execution"))[
        "batch_execution"
    ]
    assert "divided" not in report, report


RELATION = """
import duckdb

from barca import asset, partitions

KEYS = [f"k{i}" for i in range(4)]


@asset(partitions={"k": partitions(KEYS)}, batch="all"SORT)
def rows(k: list[str]) -> duckdb.DuckDBPyRelation:
    wanted = ", ".join(f"'{x}'" for x in k)
    return duckdb.sql(
        "SELECT 'k' || (i % 4)::VARCHAR AS k, i AS n, (i * 7) % 5 AS m "
        f"FROM range(40) t(i) WHERE 'k' || (i % 4)::VARCHAR IN ({wanted}) ORDER BY m"
    )
"""


def test_a_returned_relation_reports_its_query_memory_and_plan(tmp_path):
    """#1183: the run says the split ran the step's query and what DuckDB held; the plan of
    that copy is written when the step is named in BARCA_BATCH_PROFILE."""
    write(tmp_path, RELATION.replace("SORT", ""))
    proc = barca(
        tmp_path,
        "get",
        "rows",
        "pipeline.py",
        "--json",
        env=env() | {"BARCA_BATCH_PROFILE": "rows"},
    )
    assert proc.returncode == 0, proc.stderr
    report = next(
        s["batch_execution"] for s in json.loads(proc.stdout)["steps"] if s.get("batch_execution")
    )
    assert report["split_query_calls"] == 1, report
    assert report["split_duckdb_peak_bytes"] >= 0, report
    assert report["split_duckdb_memory_limit_bytes"] > 0, report
    summary = next(
        line for line in proc.stderr.splitlines() if "batch:pipeline.py:rows 1 call" in line
    )
    assert "| split includes the returned relation's query | DuckDB peak " in summary, summary
    # One profile for the one call: DuckDB's own JSON, with the copy's operators.
    profiles = list((tmp_path / ".barca/profiles").glob("*-rows-*.json"))
    assert len(profiles) == 1, profiles
    assert "COPY" in profiles[0].read_text().upper()
    logs = run(tmp_path, "logs", json.loads(proc.stdout)["run_id"]).stdout
    assert f"DuckDB profile of the split: {profiles[0]}" in proc.stderr
    assert f"DuckDB profile of the split: {profiles[0]}" in logs

    # Not named: no profile.
    other = tmp_path / "other"
    other.mkdir()
    write(other, RELATION.replace("SORT", ""))
    assert run(other, "get", "rows", "pipeline.py").returncode == 0
    assert not (other / ".barca/profiles").exists()


def test_sort_by_orders_each_key_by_the_declared_columns(tmp_path):
    """#1184: a step that declares sort_by= has each key sorted by those columns only, the
    same bytes one key per call or all in one; a column it does not return fails the call."""
    import pyarrow.parquet as pq

    def artifacts(root: Path, sort: str, *flags: str) -> dict[str, bytes]:
        root.mkdir()
        write(root, RELATION.replace("SORT", sort))
        proc = run(root, "get", "rows", "pipeline.py", *flags)
        assert proc.returncode == 0, proc.stderr
        files = key_artifacts(root, "rows")
        assert len(list((root / ".barca/artifacts").rglob("*.parquet"))) == len(files)
        return files

    by_n = artifacts(tmp_path / "n", ', sort_by=["n"]')
    assert len(by_n) == 4
    for path in by_n.values():
        n = pq.read_table(path).column("n").to_pylist()
        assert n == sorted(n) and len(n) == 10
    # Explicit ordering by m first, then n.
    by_m = artifacts(tmp_path / "m", ', sort_by=["m", "n"]')
    for path in by_m.values():
        table = pq.read_table(path)
        pairs = list(zip(table.column("m").to_pylist(), table.column("n").to_pylist()))
        assert pairs == sorted(pairs)
        assert table.column("n").to_pylist() != sorted(table.column("n").to_pylist())
    alone = artifacts(tmp_path / "alone", ', sort_by=["m", "n"]', "--batch", "1")
    assert {k: p.read_bytes() for k, p in by_m.items()} == {
        k: p.read_bytes() for k, p in alone.items()
    }

    # Changing sort_by changes the stored bytes, so it is a new definition: the keys run again.
    write(tmp_path / "n", RELATION.replace("SORT", ', sort_by=["m", "n"]'))
    again = get(tmp_path / "n", "rows")
    assert step(again, "rows")["status"] == "ran", again
    assert step(get(tmp_path / "n", "rows"), "rows")["status"] == "cached"

    bad = tmp_path / "bad"
    bad.mkdir()
    write(bad, RELATION.replace("SORT", ', sort_by=["nope"]'))
    proc = run(bad, "get", "rows", "pipeline.py")
    assert proc.returncode == 1
    assert "sort_by= names the column nope" in proc.stderr, proc.stderr

    unread = tmp_path / "unread"
    unread.mkdir()
    write(unread, RELATION.replace("SORT", ', sort_by="n"'))
    proc = run(unread, "get", "rows", "pipeline.py")
    assert proc.returncode == 2, proc.stderr
    assert "sort_by= must be a list of column names" in proc.stderr, proc.stderr


# A batched reader with two inputs is a later phase of the plan than either: by the time it is
# prepared the failed key of `base` is known, and its key is taken out of the reader's steps.
BLOCKED_KEY = """
import json
import os
import pathlib

from barca import asset, partitions

HERE = pathlib.Path(__file__).parent
KEYS = ["k0", "k1", "k2", "k3"]


@asset(partitions={"key": partitions(KEYS)})
def base(key: str) -> int:
    if (HERE / f"fail-{key}").exists():
        raise RuntimeError(f"no {key}")
    return 1


@asset(partitions={"key": partitions(KEYS)})
def other(key: str) -> int:
    return 1


@asset(inputs={"v": base, "o": other}, partitions={"key": partitions(KEYS)}, batch=2)
def reader(key: list[str] = (), v: dict = None, o: dict = None) -> dict:
    with (HERE / "calls.txt").open("a") as f:
        f.write(json.dumps(sorted(key)) + "\\n")
    return {k: v[k] + o[k] for k in key}
"""


@pytest.mark.parametrize("batch", ["1", "2", '"all"'])
@pytest.mark.parametrize("pool", ["2", "4"])
def test_a_key_whose_input_failed_is_skipped_and_the_rest_of_the_batched_node_ran(
    tmp_path, batch, pool
):
    """With a worker per key, taking the blocked key out left a step of the node without keys,
    which ran as an unpartitioned step: the function was called once more with no key, and the
    node was reported `failed`, twice."""
    (tmp_path / "pipeline.py").write_text(BLOCKED_KEY.replace("batch=2", f"batch={batch}"))
    (tmp_path / "fail-k2").write_text("")
    environment = clean_env(BARCA_POOL_SIZE=pool)
    proc = barca(tmp_path, "get", "reader", "pipeline.py", "--json", env=environment)
    assert proc.returncode == 1, proc.stderr
    doc = json.loads(proc.stdout)
    assert doc["failed_node"] == "pipeline.py:base[key=k2]"
    assert sorted(doc["final_output"]) == ["key=k0", "key=k1", "key=k3"]

    # One line a node, and one for the key that could not run.
    ids = [step["id"] for step in doc["steps"]]
    assert sorted(ids) == sorted(set(ids)), ids
    by_id = {step["id"]: step for step in doc["steps"]}
    assert by_id["pipeline.py:base"]["status"] == "failed"
    assert by_id["pipeline.py:reader"]["status"] == "ran", by_id["pipeline.py:reader"]
    skipped = by_id["pipeline.py:reader[key=k2]"]
    assert (skipped["status"], skipped["reason"], skipped["detail"]) == (
        "skipped",
        "upstream_key_failed",
        "depends on 'base[key=k2]', which failed",
    )

    # The function was called with the keys that could run, and never without a key.
    calls = [json.loads(line) for line in (tmp_path / "calls.txt").read_text().splitlines()]
    assert sorted(k for call in calls for k in call) == ["k0", "k1", "k3"], calls
    assert all(calls), calls

    # The record has the one failure: no step of `reader` failed, and none without a key ran.
    history = barca(tmp_path, "history", doc["run_id"], "--json", env=environment)
    recorded = {s["node_id"]: s["status"] for s in json.loads(history.stdout)["steps"]}
    assert {n: s for n, s in recorded.items() if "reader" in n} == {
        f"pipeline.py:reader[key={k}]": "success" for k in ("k0", "k1", "k3")
    }, recorded
    assert [n for n, s in recorded.items() if s == "failed"] == ["pipeline.py:base[key=k2]"]

    # Once the input can be computed, the key that was skipped runs, and nothing else of it.
    (tmp_path / "fail-k2").unlink()
    (tmp_path / "calls.txt").unlink()
    fixed = barca(tmp_path, "get", "reader", "pipeline.py", "--json", env=environment)
    assert fixed.returncode == 0, fixed.stderr
    assert sorted(json.loads(fixed.stdout)["final_output"]) == [f"key=k{i}" for i in range(4)]
    assert (tmp_path / "calls.txt").read_text().splitlines() == ['["k2"]']


@pytest.mark.parametrize("library", ["pyarrow", "polars"])
def test_native_split_profile_and_empty_keys_reach_the_worker(tmp_path, library):
    import pyarrow.parquet as pq

    constructor = "pa.table" if library == "pyarrow" else "pl.DataFrame"
    write(
        tmp_path,
        f"""
        import pyarrow as pa
        import polars as pl
        from barca import asset, partitions

        @asset(partitions={{"k": partitions(["a", "b", "empty"])}}, batch="all")
        def rows(k: list[str]):
            return {constructor}({{"k": ["a", "a", "b"], "value": [9, 2, 7]}})
    """,
    )
    proc = barca(
        tmp_path,
        "get",
        "rows",
        "pipeline.py",
        "--json",
        env=env() | {"BARCA_BATCH_PROFILE": "rows"},
    )
    assert proc.returncode == 0, proc.stderr
    profiles = list((tmp_path / ".barca/profiles").glob("*-rows-*.json"))
    assert len(profiles) == 1
    profile = json.loads(profiles[0].read_text())
    assert profile == {
        "backend": "native_table_slices",
        "library": library,
        "rows": 3,
        "keys": 3,
        "empty_keys": 1,
        "value_buffers_copied": False,
    }
    assert f"split profile: {profiles[0]}" in proc.stderr
    logs = run(tmp_path, "logs", json.loads(proc.stdout)["run_id"]).stdout
    assert f"split profile: {profiles[0]}" in logs
    artifacts = key_artifacts(tmp_path, "rows")
    assert len(artifacts) == 3
    tables = [pq.read_table(path) for path in artifacts.values()]
    assert sorted(table.num_rows for table in tables) == [0, 1, 2]
    assert all(table.column_names == ["k", "value"] for table in tables)
