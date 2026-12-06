"""Opt-in durable metadata-backup deferral (#1272): artifacts first, retry next run."""

import json
import signal
import sqlite3
import subprocess
from pathlib import Path

import pytest

from barca.api import _find_binary

from .helpers import RUN, barca, clean_env, wait_until

PIPELINE = """
from barca import asset


@asset
def value() -> dict:
    return {"value": 7}
"""


@pytest.fixture
def project(tmp_path):
    root, store = tmp_path / "project", tmp_path / "store"
    root.mkdir()
    store.mkdir()
    (root / "pipeline.py").write_text(PIPELINE)
    (root / "barca.toml").write_text(
        f'[remote]\nuri = "{store}"\nbackup_interval = "off"\ndefer_backup = true\n'
    )
    return root, store


def pending(root: Path):
    return sorted((root / ".barca/backups").glob(".deferred-db-*.json"))


def test_artifacts_are_confirmed_before_return_and_the_next_pipeline_retries(project):
    root, store = project
    first = barca(root, "get", "value", "--json", env=clean_env())
    assert first.returncode == 0, first.stderr
    run_id = json.loads(first.stdout)["run_id"]
    assert "metadata backup deferred" in first.stderr
    (request,) = pending(root)
    recorded = json.loads(request.read_text())
    assert recorded["run_id"] == run_id
    assert request.stat().st_mode & 0o777 == 0o600
    assert not list((root / ".barca/backups").glob("*.db"))
    assert not list((store / "default/state/backups").glob("*.json"))
    (artifact,) = (store / "default/artifacts").rglob("*.json")
    assert json.loads(artifact.read_text()) == {"value": 7}
    for args in [
        ("status", "--json"),
        ("state", "backups", "--json"),
        ("get", "value", "--dry-run", "--json"),
    ]:
        inspected = barca(root, *args, env=clean_env())
        assert inspected.returncode == 0, inspected.stderr
        assert json.loads(request.read_text())["nonce"] == recorded["nonce"]
    second = barca(root, "get", "value", "--json", env=clean_env(BARCA_DEFER_BACKUP="false"))
    assert second.returncode == 0, second.stderr
    assert json.loads(second.stdout)["steps_executed"] == 0
    assert not pending(root)
    (sidecar,) = (store / "default/state/backups").glob("*.json")
    assert json.loads(sidecar.read_text())["run_id"] == run_id
    other = root.parent / "restore"
    other.mkdir()
    (other / "barca.toml").write_text(f'[remote]\nuri = "{store}"\n')
    restored = barca(other, "state", "restore", "--json", env=clean_env())
    assert restored.returncode == 0, restored.stderr
    with sqlite3.connect(other / ".barca/metadata.db") as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert (
            conn.execute("SELECT status FROM runs WHERE run_id=?", (run_id,)).fetchone()[0]
            == "success"
        )
        assert conn.execute("SELECT count(*) FROM materializations").fetchone()[0] == 1
        # A no-op follow-up may skip its own backup (#554), but must not leave a
        # phantom running run in the earlier deferred snapshot.
        assert conn.execute("SELECT run_id, status FROM runs").fetchall() == [(run_id, "success")]


def test_a_failed_run_still_takes_its_final_backup(project):
    root, store = project
    (root / "pipeline.py").write_text(
        PIPELINE.replace('return {"value": 7}', 'raise ValueError("failed")')
    )
    failed = barca(root, "get", "value", "--json", env=clean_env())
    assert failed.returncode == 1, failed.stderr
    assert not pending(root)
    assert list((store / "default/state/backups").glob("*.json"))


def test_a_cancelled_run_is_not_reported_as_deferred_success(project):
    root, _store = project
    (root / "pipeline.py").write_text("""
import time
from pathlib import Path
from barca import asset


@asset
def value() -> dict:
    Path("ready").write_text("ready")
    time.sleep(30)
    return {"value": 7}
""")
    proc = subprocess.Popen(
        [_find_binary(), "get", "value", "--json"],
        cwd=root,
        env=clean_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_until(lambda: (root / "ready").exists(), timeout=30)
        proc.send_signal(signal.SIGINT)
        _out, err = proc.communicate(timeout=RUN)
        assert proc.returncode == 130, err
        assert "metadata backup deferred" not in err
        assert not pending(root)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate(timeout=RUN)
