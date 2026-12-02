"""Explicit recovery for stopped runs whose owner cannot be verified (#290)."""

import json
import os
import sqlite3
import subprocess
from contextlib import closing

import pytest
from barca.api import _find_binary

from .helpers import QUICK, barca, wait_until


def cli(project, *args):
    return barca(project, *args, env={**os.environ, "BARCA_REMOTE": "off"}, timeout=QUICK)


@pytest.fixture()
def stale(tmp_path):
    # Fixtures create a real run and artifact, then reproduce a legacy row from
    # an inaccessible owner. Its successful materialization must survive recovery.
    (tmp_path / "p.py").write_text(
        "from barca import asset\n@asset()\ndef value():\n    return 42\n"
    )
    proc = cli(tmp_path, "get", "value", "p.py", "-o", "value", "--json")
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout)
    path = tmp_path / ".barca/metadata.db"
    with closing(sqlite3.connect(path)) as conn:
        conn.execute(
            "UPDATE runs SET status='running', owner='', pid=1, host='unavailable-container', "
            "finished_at=NULL, elapsed_seconds=NULL WHERE run_id=?",
            (result["run_id"],),
        )
        conn.commit()
        rows = conn.execute("SELECT * FROM materializations").fetchall()
    return tmp_path, path, result["run_id"], rows


@pytest.mark.parametrize(
    "mode", [["--json"], ["--pretty"], ["--fields", "run_id,status,finished_at"]]
)
def test_unknown_owner_is_reconciled_only_on_explicit_request(stale, mode):
    project, path, run_id, materializations = stale
    before = cli(project, "history", "--json")
    assert before.returncode == 0, before.stderr
    assert json.loads(before.stdout)["runs"][0]["status"] == "running"
    reconciled = cli(project, "history", "--reconcile", run_id, *mode)
    assert reconciled.returncode == 0, reconciled.stderr
    if "--pretty" in mode:
        assert run_id[:12] in reconciled.stdout and "interrupted" in reconciled.stdout
    else:
        result = json.loads(reconciled.stdout)
        assert result["total"] == 1 and not result["truncated"]
        assert result["runs"][0]["run_id"] == run_id
        assert result["runs"][0]["status"] == "interrupted"
        assert result["runs"][0]["finished_at"] is None
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT status, finished_at, elapsed_seconds FROM runs WHERE run_id=?", (run_id,)
        ).fetchone() == ("interrupted", None, None)
        assert conn.execute("SELECT * FROM materializations").fetchall() == materializations
    cached = cli(project, "get", "value", "p.py", "-o", "value", "--json")
    assert cached.returncode == 0, cached.stderr
    assert json.loads(cached.stdout)["steps_executed"] == 0
    assert json.loads(cached.stdout)["final_output"] == 42


def test_missing_terminal_and_conflicting_requests_are_usage_errors(stale):
    project, path, run_id, _ = stale
    for args in [("missing",), (run_id, "--all"), (run_id, "--limit", "1")]:
        result = cli(project, "history", "--reconcile", *args, "--json")
        assert result.returncode == 2, result.stderr
    assert cli(project, "history", "--reconcile", run_id, "--json").returncode == 0
    terminal = cli(project, "history", "--reconcile", run_id, "--json")
    assert terminal.returncode == 2 and "already interrupted" in terminal.stderr
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("UPDATE runs SET status='success' WHERE run_id=?", (run_id,))
        conn.commit()
    assert cli(project, "history", "--reconcile", run_id, "--json").returncode == 2


def test_reconciliation_refuses_a_proven_live_owner(tmp_path):
    (tmp_path / "p.py").write_text("""
from barca import asset
from pathlib import Path
import time
@asset(timeout_seconds=20)
def held():
    Path("ready").touch()
    while not Path("release").exists():
        time.sleep(0.01)
    return 42
""")
    proc = subprocess.Popen(
        [_find_binary(), "get", "held", "p.py", "-o", "value", "--json"],
        cwd=tmp_path,
        env={**os.environ, "BARCA_REMOTE": "off"},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_until(
            (tmp_path / "ready").exists, "the ready event", timeout=15, interval=0.01, proc=proc
        )
        history = cli(tmp_path, "history", "--json")
        assert history.returncode == 0, history.stderr
        run = json.loads(history.stdout)["runs"][0]
        assert run["status"] == "running"
        denied = cli(tmp_path, "history", "--reconcile", run["run_id"], "--json")
        assert denied.returncode == 2 and "live owner" in denied.stderr
        after = cli(tmp_path, "history", "--json")
        assert after.returncode == 0, after.stderr
        assert json.loads(after.stdout)["runs"][0]["status"] == "running"
    finally:
        (tmp_path / "release").touch()
        try:
            stdout, stderr = proc.communicate(timeout=QUICK)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise
    assert proc.returncode == 0, stderr
    assert json.loads(stdout)["final_output"] == 42


def test_gc_names_unknown_owners_and_reconcile_all_clears_them(stale):
    """#1082: rows a replaced container left `running` hold back `barca gc`. It says so, and
    one command records them all as interrupted without touching what they computed."""
    project, path, run_id, materializations = stale
    held = cli(project, "gc", "--json")
    assert held.returncode == 0, held.stderr
    restricted = json.loads(held.stdout)["restricted"]
    assert "1 run is recorded as running by an owner this machine cannot check" in restricted
    assert run_id in restricted and "barca history --reconcile all" in restricted

    done = cli(project, "history", "--reconcile", "all", "--json")
    assert done.returncode == 0, done.stderr
    assert "[barca] reconciled 1 run as interrupted" in done.stderr, done.stderr
    result = json.loads(done.stdout)
    assert [(r["run_id"], r["status"]) for r in result["runs"]] == [(run_id, "interrupted")]
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT * FROM materializations").fetchall() == materializations

    free = cli(project, "gc", "--json")
    assert free.returncode == 0, free.stderr
    assert json.loads(free.stdout)["restricted"] is None
    # Nothing left to reconcile is not an error.
    again = cli(project, "history", "--reconcile", "all", "--json")
    assert again.returncode == 0, again.stderr
    assert json.loads(again.stdout)["runs"] == []
