"""Compact inspection agrees with full membership prediction and rejects invalid evidence."""

import json
import sqlite3
from contextlib import closing

from .test_incremental_dag import get, project, run
from .helpers import clean_env


def status(root):
    result, trace = run(root, "status", "pipeline.py")
    return {node["name"]: node for node in result["nodes"]}, trace


def test_compact_inspection_revalidates_changes(tmp_path):
    versions = project(tmp_path, 17)
    get(tmp_path)
    get(tmp_path)
    nodes, trace = status(tmp_path)
    assert "dry run: phase" not in trace, trace
    assert nodes["report"]["partitions"]["cached"] == 17
    assert nodes["report"]["cache"]["state"] == "cached"
    assert "assumes sensor" in nodes["cleaned"]["cache"]["detail"]

    # A new observation with the same keyed values retains compact evidence.
    get(tmp_path)
    nodes, trace = status(tmp_path)
    assert "dry run: phase" not in trace, trace
    assert nodes["report"]["partitions"]["cached"] == 17

    # Current membership is not all historical materializations.
    del versions["c3"]
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    get(tmp_path)
    nodes, _ = status(tmp_path)
    assert nodes["report"]["partitions"]["total"] == 16

    # A code edit cannot retain a proof under the former definition.
    source = tmp_path / "pipeline.py"
    source.write_text(source.read_text().replace('"score":', '"changed_score":'))
    nodes, trace = status(tmp_path)
    assert "dry run: phase" in trace
    assert nodes["report"]["cache"]["state"] == "stale"
    get(tmp_path)
    # A failed new attempt invalidates the successful generation.
    (tmp_path / "fail").touch()
    versions["c4"] = 5
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    get(tmp_path, expected=1)
    nodes, trace = status(tmp_path)
    assert "dry run: phase" in trace
    assert nodes["report"]["partitions"]["failed"] == 1


def artifact_of(root, step):
    """The artifact of `step`'s newest successful result (`report[customer=c1]`)."""
    with closing(sqlite3.connect(root / ".barca/metadata.db")) as db:
        (path,) = db.execute(
            "SELECT artifact_path FROM materializations WHERE node_id = ? "
            "AND status = 'success' ORDER BY id DESC LIMIT 1",
            (f"pipeline.py:{step}",),
        ).fetchone()
    return root / path


def expanded_status(root, *targets):
    """`barca status` decided by the full predictor: the proofs are put back afterwards."""
    with closing(sqlite3.connect(root / ".barca/metadata.db")) as db:
        proofs = db.execute("SELECT id, generation, snapshot FROM freshness_proofs").fetchall()
        db.execute("DELETE FROM freshness_proofs")
        db.commit()
    try:
        result, trace = run(root, "status", *targets, "pipeline.py")
    finally:
        with closing(sqlite3.connect(root / ".barca/metadata.db")) as db:
            db.executemany(
                "INSERT INTO freshness_proofs (id, generation, snapshot) VALUES (?, ?, ?)", proofs
            )
            db.commit()
    assert "dry run: phase" in trace, trace
    return {node["name"]: node for node in result["nodes"]}


def compact_status(root, *targets):
    result, trace = run(root, "status", *targets, "pipeline.py")
    assert "dry run: phase" not in trace, trace
    return {node["name"]: node for node in result["nodes"]}


def test_compact_inspection_checks_selected_missing_artifact(tmp_path):
    project(tmp_path, 7)
    get(tmp_path)
    get(tmp_path)
    nodes, trace = status(tmp_path)
    assert "dry run: phase" not in trace, trace
    with closing(sqlite3.connect(tmp_path / ".barca/metadata.db")) as db:
        artifact = db.execute(
            "SELECT artifact_path FROM materializations WHERE node_id LIKE '%:report[%' "
            "AND status = 'success' ORDER BY id DESC LIMIT 1"
        ).fetchone()[0]
    (tmp_path / artifact).unlink()
    # Answered without expanding every key (#656), and as the full predictor answers.
    nodes = compact_status(tmp_path)
    assert nodes["report"]["cache"]["state"] == "partial"
    assert nodes["report"]["partitions"]["missing"] == 1
    assert nodes == expanded_status(tmp_path)


def test_missing_artifacts_are_reported_as_the_full_prediction_reports_them(tmp_path):
    """A missing artifact counts only when something reads it: the returned node's keys, and
    the same keys of what a key computed again reads. Each case is decided twice, from the
    proofs and by the full predictor, and the two answers are the same document (#656)."""
    project(tmp_path, 70)
    get(tmp_path)
    get(tmp_path)

    def agree(*targets):
        compact = compact_status(tmp_path, *targets)
        assert compact == expanded_status(tmp_path, *targets)
        return compact

    def lose(step):
        path = artifact_of(tmp_path, step)
        kept = path.read_bytes()
        path.unlink()
        return path, kept

    agree()
    # An intermediate result nothing reads: still cached.
    cleaned_9, cleaned_9_bytes = lose("cleaned[customer=c9]")
    nodes = agree()
    assert nodes["cleaned"]["cache"]["state"] == "cached"
    assert nodes["report"]["cache"]["state"] == "cached"
    # As the target, its own artifacts are read.
    nodes = agree("cleaned")
    assert nodes["cleaned"]["partitions"]["missing_keys"] == ["customer=c9"]

    # A returned key, whose input is there.
    report_3, report_3_bytes = lose("report[customer=c3]")
    nodes = agree()
    assert nodes["report"]["cache"]["state"] == "partial"
    assert nodes["report"]["cache"]["reason"] == "partitions_missing"
    assert nodes["report"]["partitions"]["missing_keys"] == ["customer=c3"]
    assert nodes["cleaned"]["cache"]["state"] == "cached"

    # A returned key whose input is gone too: both are computed again.
    lose("report[customer=c9]")
    nodes = agree()
    assert nodes["report"]["partitions"]["missing_keys"] == ["customer=c3", "customer=c9"]
    assert nodes["cleaned"]["partitions"]["missing_keys"] == ["customer=c9"]
    assert nodes["cleaned"]["partitions"]["cached"] == 69
    agree("cleaned")
    agree("cleaned,report")

    # More keys than the report previews.
    for i in range(20, 50):
        lose(f"report[customer=c{i}]")
    lose("cleaned[customer=c33]")
    nodes = agree()
    assert nodes["report"]["partitions"]["missing"] == 32
    assert len(nodes["report"]["partitions"]["missing_keys"]) == 20
    assert nodes["cleaned"]["partitions"]["missing"] == 2

    # A file put back is found: nothing remembers that it was gone.
    report_3.write_bytes(report_3_bytes)
    cleaned_9.write_bytes(cleaned_9_bytes)
    nodes = agree()
    assert nodes["report"]["partitions"]["missing"] == 31
    assert nodes["cleaned"]["partitions"]["missing_keys"] == ["customer=c33"]

    # A directory where the file was is not a result.
    report_3.unlink()
    report_3.mkdir()
    nodes = agree()
    assert nodes["report"]["partitions"]["missing"] == 32

    # A run computes exactly what status said it would, and status is clean again.
    report_3.rmdir()
    nodes = agree()
    predicted = sum(nodes[name]["partitions"]["missing"] for name in ("cleaned", "report"))
    assert predicted == 1 + 32
    result, _ = get(tmp_path)
    assert result["steps_executed"] == 1 + predicted, result["steps_executed"]
    nodes = agree()
    assert nodes["report"]["cache"]["state"] == "cached"
    assert nodes["cleaned"]["cache"]["state"] == "cached"


def test_every_artifact_of_the_returned_node_missing(tmp_path):
    project(tmp_path, 9)
    get(tmp_path)
    get(tmp_path)
    for i in range(9):
        artifact_of(tmp_path, f"report[customer=c{i}]").unlink()
    nodes = compact_status(tmp_path)
    assert nodes["report"]["cache"]["state"] == "stale"
    assert nodes["report"]["cache"]["reason"] == "artifact_missing"
    assert nodes["report"]["partitions"]["cached"] == 0
    assert nodes == expanded_status(tmp_path)


def test_compact_and_full_predictions_agree(tmp_path):
    project(tmp_path, 11)
    get(tmp_path)
    get(tmp_path)
    compact, _ = status(tmp_path)
    with closing(sqlite3.connect(tmp_path / ".barca/metadata.db")) as db:
        db.execute("DELETE FROM freshness_proofs")
        db.commit()
    expanded, _ = status(tmp_path)
    assert compact == expanded


def test_historical_selection_is_checked_not_newest_materialization(tmp_path):
    versions = project(tmp_path, 5)
    get(tmp_path)
    versions["c1"] = 2
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    get(tmp_path)
    versions["c1"] = 1
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    get(tmp_path)
    nodes, trace = status(tmp_path)
    assert "dry run: phase" not in trace, trace
    assert nodes["report"]["partitions"]["cached"] == 5
    with closing(sqlite3.connect(tmp_path / ".barca/metadata.db")) as db:
        selected = db.execute(
            "SELECT artifact_path FROM materializations WHERE node_id = 'pipeline.py:report[customer=c1]' ORDER BY id LIMIT 1"
        ).fetchone()[0]
    (tmp_path / selected).unlink()
    nodes, _ = status(tmp_path)
    assert nodes["report"]["cache"]["state"] != "cached"


def test_served_availability_expires_without_database_changes(tmp_path, serve):
    import time

    project(tmp_path, 5)
    get(tmp_path)
    get(tmp_path)
    with closing(sqlite3.connect(tmp_path / ".barca/metadata.db")) as db:
        artifact = db.execute(
            "SELECT artifact_path FROM materializations WHERE node_id LIKE '%:report[%' "
            "AND status = 'success' ORDER BY id DESC LIMIT 1"
        ).fetchone()[0]
    server = serve("--no-schedule", env=clean_env(INCREMENTAL_FACTOR="2", BARCA_POOL_SIZE="2"))
    rows = server.get("/state")
    assert next(n for n in rows if n["id"].endswith(":report"))["cache"]["state"] == "cached"
    (tmp_path / artifact).unlink()
    deadline = time.monotonic() + 32
    while True:
        rows = server.get("/state")
        node = next(n for n in rows if n["id"].endswith(":report"))
        if node["cache"]["state"] != "cached":
            break
        assert time.monotonic() < deadline, node
        time.sleep(0.2)
    assert server.get("/health")


def test_unchanged_served_run_reuses_availability_evidence(tmp_path, serve):
    project(tmp_path, 7)
    get(tmp_path)
    get(tmp_path)
    server = serve(
        "--no-schedule",
        env=clean_env(INCREMENTAL_FACTOR="2", BARCA_POOL_SIZE="2", BARCA_TRACE_TIMING="1"),
    )
    server.get("/state")
    before = server.stderr.count("inspection: selected artifacts")
    assert before == 2, server.stderr
    get(tmp_path)
    server.get("/state")
    server.get("/state")
    assert server.stderr.count("inspection: selected artifacts") == before, server.stderr


def test_gc_eviction_invalidates_compact_availability(tmp_path):
    project(tmp_path, 5)
    get(tmp_path)
    get(tmp_path)
    nodes, trace = status(tmp_path)
    assert "dry run: phase" not in trace
    report, _ = run(tmp_path, "gc", "--max-size", "1")
    assert report["evicted"], report
    nodes, trace = status(tmp_path)
    assert nodes["report"]["cache"]["state"] != "cached"
    assert nodes == expanded_status(tmp_path)
    get(tmp_path)
    nodes, _ = status(tmp_path)
    assert nodes["report"]["cache"]["state"] == "cached"


def test_late_proof_cannot_revive_inspection_after_interrupted_refresh(tmp_path):
    import os
    import signal
    import subprocess

    from barca.api import _find_binary
    from .helpers import wait_until

    project(tmp_path, 7)
    source = tmp_path / "pipeline.py"
    source.write_text(
        source.read_text().replace(
            "def versions():\n",
            "def versions():\n"
            '    if Path("hold").exists():\n'
            "        import time\n"
            '        Path("started").touch()\n'
            '        while Path("hold").exists():\n'
            "            time.sleep(0.01)\n",
        )
    )
    get(tmp_path)
    get(tmp_path)
    _, trace = status(tmp_path)
    assert "dry run: phase" not in trace
    database = tmp_path / ".barca/metadata.db"
    with closing(sqlite3.connect(database)) as db:
        old_proofs = db.execute("SELECT id, generation, snapshot FROM freshness_proofs").fetchall()
        generation = db.execute("SELECT max(id) FROM materializations").fetchone()[0]
    assert old_proofs
    (tmp_path / "hold").touch()
    proc = subprocess.Popen(
        [_find_binary(), "get", "report", "pipeline.py", "--local", "--refresh-all", "--json"],
        cwd=tmp_path,
        env=clean_env(INCREMENTAL_FACTOR="2", BARCA_POOL_SIZE="2"),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        wait_until((tmp_path / "started").exists, "refresh sensor to start", proc=proc)
    finally:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)
        (tmp_path / "hold").unlink()
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT max(id) FROM materializations").fetchone()[0] == generation
        # Simulate a publisher that prepared evidence before refresh and commits late.
        db.executemany(
            "INSERT OR REPLACE INTO freshness_proofs (id, generation, snapshot) VALUES (?, ?, ?)",
            old_proofs,
        )
        db.commit()
    nodes, trace = status(tmp_path)
    assert "dry run: phase" in trace, trace
    assert nodes["cleaned"]["partitions"]["cached"] < 7, nodes["cleaned"]
    assert nodes["report"]["cache"]["state"] == "unknown"
    assert nodes["report"]["cache"]["reason"] == "cutoff_pending"
    get(tmp_path)
    nodes, _ = status(tmp_path)
    assert nodes["report"]["partitions"]["cached"] == 7
