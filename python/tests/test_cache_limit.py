"""The size limit for `.barca/` (RFC-0012, #457), end to end on the real binary.

The eviction order itself is a pure function with its own tests (`crates/barca-store/src/gc/`);
these check what a user sees: which files go, which stay, what comes back and what is said.
"""

import hashlib
import json
import re
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path

import pytest
from barca.api import _find_binary

from . import helpers
from .helpers import RUN, clean_env, wait_until
from .served import snapshot

PIPELINE = """
import time
from pathlib import Path

from barca import asset, task, Manual

VERSION = 3


@asset()
def source() -> list:
    return list(range(VERSION))


@asset(inputs={"s": source})
def features(s: list) -> list:
    return [x * 2 for x in s]


@asset(inputs={"f": features})
def report(f: list) -> dict:
    return {"sum": sum(f)}


@asset()
def other() -> dict:
    return {"other": [1] * 50}


@asset(freshness=Manual)
def reference() -> dict:
    return {"ref": [1] * 50}


# `_r` orders the task after `report` without loading it.
@task(inputs={"_r": report})
def slow(_r: dict) -> None:
    Path("slow.started").write_text("")
    deadline = time.time() + 60
    while not Path("release").exists() and time.time() < deadline:
        time.sleep(0.05)
"""


def env(**extra: str) -> dict[str, str]:
    return clean_env(BARCA_PROGRESS_SECS="0", **extra)


def barca(cwd: Path, *args: str, code: int = 0, **extra: str) -> subprocess.CompletedProcess:
    proc = helpers.barca(cwd, *args, env=env(**extra))
    assert proc.returncode == code, (
        f"barca {' '.join(args)}: exit {proc.returncode}\nstdout: {proc.stdout}\n"
        f"stderr: {proc.stderr}"
    )
    return proc


def gc(cwd: Path, *args: str, **extra: str) -> dict:
    return json.loads(barca(cwd, "gc", "--json", *args, **extra).stdout)


def rows(cwd: Path, sql: str, *params) -> list[tuple]:
    """Query a snapshot of the metadata DB (a barca run may be live, see `served`)."""
    with snapshot(cwd) as conn:
        assert conn is not None, "no metadata DB yet"
        return conn.execute(sql, params).fetchall()


def execute(cwd: Path, sql: str, *params) -> None:
    """Write to the metadata DB; only called while no barca process runs."""
    with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
        conn.execute(sql, params)
        conn.commit()


def current(cwd: Path, node: str) -> str:
    """The artifact path of the newest successful result of `node`."""
    ((path,),) = rows(
        cwd,
        "SELECT artifact_path FROM materializations WHERE node_id = ? AND status = 'success' "
        "ORDER BY id DESC LIMIT 1",
        f"pipeline.py:{node}",
    )
    return path


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture()
def project(tmp_path) -> Path:
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    (tmp_path / "barca.toml").write_text("")
    return tmp_path


def recompute_with_new_source(cwd: Path) -> None:
    """Every asset computed, then `source` (and so `features` and `report`) under new hashes:
    their first results are superseded."""
    barca(cwd, "get", "pipeline.py", "--json")
    text = (cwd / "pipeline.py").read_text().replace("VERSION = 3", "VERSION = 4")
    (cwd / "pipeline.py").write_text(text)
    barca(cwd, "get", "pipeline.py", "--json")


def moved_aside(cwd: Path) -> Path:
    aside = cwd / ".barca/artifacts/pipeline.py--source/old.json.moved-aside"
    aside.mkdir(parents=True)
    (aside / "junk").write_text("x" * 100)
    return aside


# ─── the order, and where it stops ──────────────────────────────────────────


def test_tiers_go_in_order_and_eviction_stops_at_80_percent(project):
    recompute_with_new_source(project)
    aside = moved_aside(project)
    superseded = {
        p
        for (p,) in rows(
            project,
            "SELECT artifact_path FROM materializations WHERE node_id IN "
            "('pipeline.py:source', 'pipeline.py:features', 'pipeline.py:report') "
            "AND status = 'success' AND id NOT IN (SELECT MAX(id) FROM materializations "
            "GROUP BY node_id)",
        )
    }
    assert len(superseded) == 3

    free = gc(project, "--max-size", "off", "--dry-run")
    assert free["limit_bytes"] is None
    assert [t["tier"] for t in free["tiers"]] == ["leftovers", "superseded"]
    assert free["evicted"][0]["path"] == str(aside.relative_to(project))
    assert {e["path"] for e in free["evicted"][1:]} == superseded

    # A limit whose low watermark is just below what tiers 1 and 2 leave: one current result
    # must go too, and nothing after it.
    target = free["after_bytes"] - 1
    limit = target * 100 // 80 + 1
    plan = gc(project, "--max-size", str(limit), "--dry-run")
    tiers = [e["tier"] for e in plan["evicted"]]
    order = ["leftovers", "superseded", "store_held", "current"]
    assert tiers == sorted(tiers, key=order.index)
    assert tiers.count("current") >= 1
    assert plan["after_bytes"] <= plan["target_bytes"]
    assert plan["after_bytes"] + plan["evicted"][-1]["bytes"] > plan["target_bytes"]
    assert plan["target_bytes"] == limit * 80 // 100


def test_a_dry_run_lists_exactly_what_gc_then_deletes(project):
    recompute_with_new_source(project)
    moved_aside(project)
    predicted = gc(project, "--max-size", "1", "--dry-run")
    assert predicted["dry_run"] is True
    assert all((project / e["path"]).exists() for e in predicted["evicted"])
    done = gc(project, "--max-size", "1")
    assert done["dry_run"] is False
    assert [(e["tier"], e["path"]) for e in done["evicted"]] == [
        (e["tier"], e["path"]) for e in predicted["evicted"]
    ]
    assert not any((project / e["path"]).exists() for e in done["evicted"])


def test_gc_json_says_what_the_metadata_database_is_made_of(project):
    """`metadata` of `barca gc --json` (#1272): every table with the bytes of its rows and
    indexes and its row count, against SQLite's own counts, and a dry run changes nothing."""
    recompute_with_new_source(project)
    db = project / ".barca" / "metadata.db"
    before = db.read_bytes()
    report = gc(project, "--dry-run")
    assert db.read_bytes() == before
    (meta,) = report["metadata"]
    assert meta["env"] == "default" and meta["path"] == ".barca/metadata.db"
    # A tenth of the limit (by default a share of the filesystem), at most 1 GiB.
    assert 0 < meta["allowance_bytes"] <= 1 << 30
    tables = {t["table"]: t for t in meta["tables"]}
    with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        for table in ("materializations", "runs", "logs"):
            (rows,) = conn.execute(f"SELECT count(*) FROM {table}").fetchone()
            assert tables[table]["rows"] == rows, table
        assert tables["materializations"]["rows"] > 0
        (pages,) = conn.execute("PRAGMA page_count").fetchone()
        (page_size,) = conn.execute("PRAGMA page_size").fetchone()
        (free,) = conn.execute("PRAGMA freelist_count").fetchone()
    # Every page of the file but its first-page bookkeeping is a table's, an index's or free.
    parts = sum(t["bytes"] + t["index_bytes"] for t in meta["tables"])
    assert meta["free_bytes"] == free * page_size
    assert 0 <= pages * page_size - parts - meta["free_bytes"] <= 2 * page_size
    sizes = [t["bytes"] + t["index_bytes"] for t in meta["tables"]]
    assert sizes == sorted(sizes, reverse=True)
    assert "barca gc" in meta["prune"] and "metadata_max_size" in meta["prune"]
    # A real pass reports it too, as it is after the pass.
    assert gc(project)["metadata"][0]["tables"]


# ─── protections ────────────────────────────────────────────────────────────


def test_a_get_over_the_limit_keeps_what_it_produced_read_and_returned(project):
    barca(project, "get", "pipeline.py", "--json")
    other = current(project, "other")
    reference = current(project, "reference")
    out = barca(
        project, "get", "report", "pipeline.py", "-o", "value", "--json", BARCA_CACHE_MAX_SIZE="1"
    )
    result = json.loads(out.stdout)
    assert result["final_output"] == {"sum": 6}
    assert set(result["cache"]) == {"size_bytes", "limit_bytes", "evicted_files", "evicted_bytes"}
    assert result["cache"]["limit_bytes"] == 1
    assert result["cache"]["evicted_files"] >= 1
    assert re.search(r"\[barca\] cache .* over its 1 B limit; evicted \d+ files? ", out.stderr)
    # The command's own cone (returned, and read from cache) is still there.
    for node in ("source", "features", "report"):
        assert (project / current(project, node)).is_file(), node
    # `reference` is Manual and the project has no store: nothing would ever recompute it.
    assert (project / reference).is_file()
    # `other` was neither read nor returned: evicted, and recorded as such.
    assert not (project / other).exists()
    ((evicted_at,),) = rows(
        project, "SELECT evicted_at FROM materializations WHERE artifact_path = ?", other
    )
    assert evicted_at is not None
    # Nothing is evicted when nothing is over the limit, and then there is no `cache` key.
    again = json.loads(barca(project, "get", "report", "pipeline.py", "--json").stdout)
    assert "cache" not in again


PARTITIONED = """
from barca import asset, partitions


@asset(partitions={"region": partitions(["emea", "amer", "apac"])})
def sales(region: str) -> dict:
    return {"region": region, "rows": [1] * 50}


@asset()
def other() -> dict:
    return {"other": [1] * 50}
"""


def test_a_get_over_the_limit_keeps_every_partition_key_it_returns(tmp_path):
    """`get` of a partitioned target returns every key's path (#287): all of them stay, even
    when every key came from the cache."""
    (tmp_path / "pipeline.py").write_text(PARTITIONED)
    (tmp_path / "barca.toml").write_text("")
    barca(tmp_path, "get", "pipeline.py", "--json")
    other = tmp_path / current(tmp_path, "other")
    out = barca(tmp_path, "get", "sales", "pipeline.py", "--json", BARCA_CACHE_MAX_SIZE="1")
    result = json.loads(out.stdout)
    returned = result["final_output"]
    assert sorted(returned) == ["region=amer", "region=apac", "region=emea"]
    assert result["cache"]["evicted_files"] >= 1
    assert not other.exists()
    for key, pointer in returned.items():
        assert (tmp_path / pointer["_barca_artifact"]["path"]).exists(), key


def test_a_live_run_in_another_process_leaves_all_but_tiers_1_and_2(project):
    recompute_with_new_source(project)
    moved_aside(project)
    slow = subprocess.Popen(
        [_find_binary(), "run", "slow", "pipeline.py", "--json"],
        cwd=project,
        env=env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_until(lambda: (project / "slow.started").exists(), "the task to start", proc=slow)
        predicted = gc(project, "--max-size", "1", "--dry-run")
        done = gc(project, "--max-size", "1")
        assert done["restricted"] and "in progress" in done["restricted"]
        assert {e["tier"] for e in done["evicted"]} == {"leftovers", "superseded"}
        assert [e["path"] for e in done["evicted"]] == [e["path"] for e in predicted["evicted"]]
        for node in ("source", "features", "report", "other", "reference"):
            assert (project / current(project, node)).is_file(), node
    finally:
        (project / "release").write_text("")
        _, err = slow.communicate(timeout=RUN)
    assert slow.returncode == 0, err
    # The run is over: the rest may go.
    assert "current" in {e["tier"] for e in gc(project, "--max-size", "1")["evicted"]}


# ─── what comes back ────────────────────────────────────────────────────────


def test_evicted_results_come_back_with_the_same_bytes_and_say_they_were_evicted(project):
    first = json.loads(
        barca(project, "get", "report", "pipeline.py", "-o", "value", "--json").stdout
    )
    files = {node: project / current(project, node) for node in ("source", "features", "report")}
    before = {node: digest(path) for node, path in files.items()}
    done = gc(project, "--max-size", "1")
    assert {e["node"] for e in done["evicted"] if e.get("node")} >= {
        "pipeline.py:source",
        "pipeline.py:features",
        "pipeline.py:report",
    }
    assert not any(path.exists() for path in files.values())

    status = json.loads(barca(project, "status", "report", "pipeline.py", "--json").stdout)
    report = next(n for n in status["nodes"] if n["id"] == "pipeline.py:report")
    assert (report["cache"]["state"], report["cache"]["reason"]) == ("stale", "evicted")
    dry = json.loads(barca(project, "get", "report", "pipeline.py", "--dry-run", "--json").stdout)
    assert {s["reason"] for s in dry["steps"]} == {"evicted"}

    out = barca(project, "get", "report", "pipeline.py", "-o", "value", "--json")
    result = json.loads(out.stdout)
    assert result["final_output"] == first["final_output"]
    assert {s["reason"] for s in result["steps"]} == {"evicted"}
    for node in ("source", "features", "report"):
        line = (
            f"[barca] pipeline.py:{node}: its cached result was evicted to stay under the "
            "cache limit; computing it again"
        )
        assert line in out.stderr
    assert "is missing" not in out.stderr
    # Same run hashes, so the same paths, and the same bytes.
    assert {node: digest(path) for node, path in files.items()} == before


# ─── last_read_at ────────────────────────────────────────────────────────────


def read_at(cwd: Path, node: str) -> str | None:
    ((value,),) = rows(
        cwd,
        "SELECT last_read_at FROM materializations WHERE artifact_path = ? "
        "ORDER BY id DESC LIMIT 1",
        current(cwd, node),
    )
    return value


def test_last_read_at_moves_on_step_input_get_and_sql(project):
    barca(project, "get", "report", "pipeline.py", "--json")
    execute(project, "UPDATE materializations SET last_read_at = NULL")
    # `report` changes: it runs and reads the cached `features`; `source` is not read.
    text = (project / "pipeline.py").read_text()
    (project / "pipeline.py").write_text(text.replace('{"sum": sum(f)}', '{"sum": sum(f) + 1}'))
    barca(project, "get", "report", "pipeline.py", "--json")
    assert read_at(project, "features") is not None
    assert read_at(project, "source") is None
    # `get` returning a cached result reads it.
    execute(project, "UPDATE materializations SET last_read_at = NULL")
    barca(project, "get", "features", "pipeline.py", "--json")
    assert read_at(project, "features") is not None
    assert read_at(project, "report") is None
    # A query names a view.
    pytest.importorskip("duckdb")
    barca(project, "get", "other", "pipeline.py", "--json")
    execute(project, "UPDATE materializations SET last_read_at = NULL")
    barca(project, "sql", "select * from other", "pipeline.py", "--json")
    assert read_at(project, "other") is not None
    assert read_at(project, "features") is None


# ─── configuration ──────────────────────────────────────────────────────────


def test_an_invalid_limit_is_a_usage_error_naming_where_it_came_from(project):
    out = barca(project, "get", "report", "pipeline.py", code=2, BARCA_CACHE_MAX_SIZE="lots")
    assert "BARCA_CACHE_MAX_SIZE: invalid cache size 'lots'" in out.stderr
    (project / "barca.toml").write_text('[cache]\nmax_size = "20XB"\n')
    out = barca(project, "get", "report", "pipeline.py", code=2)
    assert "[cache] max_size: invalid cache size '20XB'" in out.stderr
    out = barca(project, "gc", "--max-size", "nope", code=2)
    assert "--max-size" in out.stderr


def test_barca_toml_sets_the_limit_and_off_turns_it_off(project):
    barca(project, "get", "pipeline.py", "--json")
    (project / "barca.toml").write_text('[cache]\nmax_size = "off"\n')
    result = json.loads(barca(project, "gc", "--json", "--dry-run").stdout)
    assert result["limit_bytes"] is None
    (project / "barca.toml").write_text('[cache]\nmax_size = "1"\n')
    out = barca(project, "get", "report", "pipeline.py", "--json")
    assert json.loads(out.stdout)["cache"]["limit_bytes"] == 1
    # The variable wins over the file.
    out = barca(project, "get", "report", "pipeline.py", "--json", BARCA_CACHE_MAX_SIZE="off")
    assert "cache" not in json.loads(out.stdout)
    doctor = json.loads(barca(project, "doctor", "pipeline.py", "--json").stdout)
    check = next(c for c in doctor["checks"] if c["name"] == "cache_size")
    assert check["ok"] and check["data"]["limit_bytes"] == 1
    assert check["data"]["source"] == "[cache] max_size"


# ─── the check after a command is cheap ─────────────────────────────────────


def test_the_check_after_a_command_is_bounded_at_100k_rows(project):
    barca(project, "get", "report", "pipeline.py", "--json")
    with closing(sqlite3.connect(project / ".barca/metadata.db")) as conn:
        conn.executemany(
            "INSERT INTO materializations (node_id, run_hash, artifact_path, "
            "artifact_size_bytes, status) VALUES (?, ?, ?, 10, 'success')",
            (
                (f"pipeline.py:n{i % 1000}", f"h{i}", f".barca/artifacts/n/h{i}.json")
                for i in range(100_000)
            ),
        )
        conn.commit()
    timings = []
    for _ in range(3):
        out = barca(
            project,
            "get",
            "report",
            "pipeline.py",
            "--json",
            BARCA_CACHE_MAX_SIZE="100GB",
            BARCA_TRACE_TIMING="1",
        )
        (ms,) = re.findall(r"\[trace\] cache size check ([\d.]+)ms", out.stderr)
        timings.append(float(ms))
    # The first check walks everything (there is no measurement yet); the next ones are one
    # aggregate query and a walk of the small directories.
    assert max(timings[1:]) < 1000, timings


# ─── under serve ─────────────────────────────────────────────────────────────


def test_serve_evicts_after_runs_reports_health_and_warns_about_the_working_set_once(
    project, serve
):
    server = serve("--no-schedule", env=env(BARCA_CACHE_MAX_SIZE="1"))
    for _ in range(2):
        run_id = server.request("POST", "/get/report")[1]["run_id"]
        server.wait(
            "the run",
            lambda: server.get(f"/status/{run_id}")["run"]["status"]
            in ("success", "failed", "cancelled"),
        )
        state = server.get(f"/status/{run_id}")
        assert state["run"]["status"] == "success", state
        assert state["run"]["outcome"]["cache"]["limit_bytes"] == 1, state
    cache = server.wait("a measurement", lambda: server.get("/health")["cache"])
    assert cache["limit_bytes"] == 1 and cache["size_bytes"] > 1
    server.kill()
    text = server.stderr
    assert text.count("cache working set") == 1, text


BUSY_GENERATIONS = """
import os
import time
from pathlib import Path
from barca import asset, sensor, task

@sensor()
def generation() -> str:
    return Path("generation").read_text()

@asset(inputs={"generation": generation})
def payload(generation: str) -> str:
    return generation + "x" * (2 * 1024 * 1024)

@task(inputs={"payload": payload})
def consume(payload: str) -> None:
    generation = payload[0]
    staging = Path(".barca/staging") / str(os.getpid())
    staging.mkdir(parents=True, exist_ok=True)
    writing = staging / ("in-progress-" + generation)
    writing.write_text("still writing")
    Path("started-" + generation).touch()
    deadline = time.time() + 60
    while not Path("release-" + generation).exists():
        if time.time() > deadline:
            raise RuntimeError("test release timed out")
        time.sleep(0.02)
    assert writing.read_text() == "still writing"
    writing.unlink()
    assert len(payload) == 2 * 1024 * 1024 + 1
"""


def test_periodic_gc_revisits_released_generations_with_a_busy_queue(tmp_path, serve):
    """Two generations overlap; freeing the older reader must unblock periodic GC (#1054)."""
    (tmp_path / "pipeline.py").write_text(BUSY_GENERATIONS)
    (tmp_path / "barca.toml").write_text(
        '[cache]\nmax_size = "1MiB"\n[server]\nmax_runs = 2\ncapacity = 2\n'
        "[execution]\ncapacity = 1\n"
    )
    (tmp_path / "generation").write_text("1")
    server = serve("--no-schedule", env=env(BARCA_TEST_CACHE_CHECKPOINT_SECS="1"))
    try:
        first = server.request("POST", "/run/consume")[1]["run_id"]
        server.wait("first reader", lambda: (tmp_path / "started-1").exists())
        old = server.wait(
            "first payload file",
            lambda: next((tmp_path / ".barca").glob("**/artifacts/*payload/*/*"), None),
        )
        (tmp_path / "generation").write_text("2")
        second = server.request("POST", "/run/consume")[1]["run_id"]
        server.wait("second reader", lambda: (tmp_path / "started-2").exists())
        newer = server.wait(
            "second payload file",
            lambda: next(
                (p for p in (tmp_path / ".barca").glob("**/artifacts/*payload/*/*") if p != old),
                None,
            ),
        )
        assert old != newer and old.exists() and newer.exists()
        server.wait(
            "protected overshoot measured",
            lambda: (tmp_path / ".barca/gc-state.json").exists()
            and json.loads((tmp_path / ".barca/gc-state.json").read_text()).get("short_size", 0)
            >= 4 * 1024 * 1024,
        )
        # Keep accepted work queued throughout the release of the first reader.
        third = server.request("POST", "/run/consume")[1]["run_id"]
        assert server.get("/health")["queue"]["queued"] >= 1
        (tmp_path / "release-1").touch()
        server.wait(
            "first completes", lambda: server.get(f"/runs/{first}")["run"]["status"] == "success"
        )
        server.wait("old generation evicted by periodic GC", lambda: not old.exists(), timeout=8)
        assert newer.exists(), "active reader's generation was evicted"
        assert server.get(f"/runs/{second}")["run"]["status"] == "running"
        predicted = gc(tmp_path, "--dry-run")
        assert predicted["evicted_files"] == 0, predicted
        pressure = predicted["pressure"]
        assert pressure["budget_bytes"] == predicted["budget_after_bytes"]
        assert pressure["overshoot_bytes"] == max(0, predicted["budget_after_bytes"] - 1024 * 1024)
        assert pressure["protected_bytes"] >= newer.stat().st_size
        assert sum(pressure["protected_by_reason"].values()) == pressure["protected_bytes"]
        health = server.get("/health")["cache"]["pressure"]
        assert health["overshoot_bytes"] > 0 and health["protected_bytes"] > 0
        assert "cache remains" in server.stderr
        (tmp_path / "release-2").touch()
        for run_id in (second, third):
            server.wait(
                "reader completes",
                lambda: server.get(f"/runs/{run_id}")["run"]["status"] == "success",
            )
    finally:
        (tmp_path / "release-1").touch()
        (tmp_path / "release-2").touch()


def test_periodic_gc_collects_generations_from_previous_deploys(tmp_path, serve):
    (tmp_path / "pipeline.py").write_text(BUSY_GENERATIONS)
    (tmp_path / "barca.toml").write_text("")
    old = []
    for generation in range(4):
        (tmp_path / "generation").write_text(str(generation))
        barca(tmp_path, "get", "payload", "pipeline.py", BARCA_CACHE_MAX_SIZE="off")
        old.append(tmp_path / current(tmp_path, "payload"))
    assert len(set(old)) == 4 and all(path.exists() for path in old)
    server = serve(
        "--no-schedule", env=env(BARCA_CACHE_MAX_SIZE="1MiB", BARCA_TEST_CACHE_CHECKPOINT_SECS="1")
    )
    server.wait("predeploy generations collected", lambda: all(not p.exists() for p in old[:-1]))
    manual = gc(tmp_path, "--dry-run")
    assert not any(e["tier"] == "superseded" for e in manual["evicted"]), manual
    assert server.get("/health")["status"] == "ok"


def test_an_invalid_metadata_share_is_a_usage_error_naming_where_it_came_from(project):
    # `[cache] metadata_max_size` takes the values of `max_size` (#1082).
    out = barca(
        project, "get", "report", "pipeline.py", code=2, BARCA_CACHE_METADATA_MAX_SIZE="lots"
    )
    assert "BARCA_CACHE_METADATA_MAX_SIZE: invalid cache size 'lots'" in out.stderr
    (project / "barca.toml").write_text('[cache]\nmetadata_max_size = "20XB"\n')
    out = barca(project, "get", "report", "pipeline.py", code=2)
    assert "[cache] metadata_max_size: invalid cache size '20XB'" in out.stderr
    (project / "barca.toml").write_text('[cache]\nmetadata_max_size = "2GB"\n')
    barca(project, "get", "report", "pipeline.py")


def test_automatic_eviction_keeps_disappeared_upstream_keys(tmp_path):
    pipeline = tmp_path / "pipeline.py"
    for keys in (["one", "two"], ["one"]):
        pipeline.write_text(f"""
from barca import asset, partitions_from

@asset()
def keys():
    return {keys!r}

@asset(partitions={{"k": partitions_from(keys)}})
def report(k):
    return {{"key": k}}

@asset()
def other():
    return 42
""")
        barca(tmp_path, "get", "report", "--json", BARCA_CACHE_MAX_SIZE="off")
    retained = current(tmp_path, "report[k=two]")
    barca(tmp_path, "get", "other", "--json", BARCA_CACHE_MAX_SIZE="1")
    assert json.loads((tmp_path / retained).read_bytes()) == {"key": "two"}
    # The operator can still choose to reclaim this space.
    assert retained in {
        row["path"] for row in gc(tmp_path, "--max-size", "1", "--dry-run")["evicted"]
    }


def test_automatic_cleanup_keeps_last_sensor_observation(tmp_path):
    (tmp_path / "pipeline.py").write_text("""
from pathlib import Path
from barca import asset, sensor

@sensor()
def observation():
    return False if Path("unchanged").exists() else (True, "first")

@asset()
def other():
    return 42
""")
    barca(tmp_path, "get", "observation", "--json", BARCA_CACHE_MAX_SIZE="off")
    (tmp_path / "unchanged").touch()
    barca(tmp_path, "get", "other", "--json", BARCA_CACHE_MAX_SIZE="1")
    result = barca(tmp_path, "get", "observation", "-o", "value")
    assert json.loads(result.stdout) == "first"
