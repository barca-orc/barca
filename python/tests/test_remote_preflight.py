"""Remote startup and upload reporting through the real CLI and HTTP server."""

import json
import os
import sqlite3
import subprocess
import time

import pytest
from barca.api import _find_binary

from . import helpers
from .helpers import QUICK, clean_env, wait_until
from .served import Serve


@pytest.fixture()
def project(tmp_path):
    (tmp_path / "pipeline.py").write_text(
        "from pathlib import Path\nfrom barca import asset\n"
        'Path("user.imported").touch()\n@asset()\ndef quick():\n    Path("user.started").touch()\n    return 1\n'
    )
    (tmp_path / "barca.toml").write_text(
        '[remote]\nartifacts_uri = "s3://bucket/project/default/artifacts"\ntransfer_timeout = 1\n'
    )
    shim = tmp_path / "shim"
    shim.mkdir()
    (shim / "sitecustomize.py").write_text("""
import os, time
from barca import _storage

# Force the real helper watchdog to finish before the coordinator deadline.
# This changes only the child helper environment, after CLI configuration.
if os.environ.get("PREFLIGHT_MODE") == "helper_timeout":
    os.environ["BARCA_TRANSFER_TIMEOUT"] = "0.1"

def check(root):
    from pathlib import Path
    Path("helper.pid").write_text(str(os.getpid()))
    mode = os.environ.get("PREFLIGHT_MODE", "ok")
    if mode == "denied":
        raise PermissionError("bad credentials")
    if mode in ("stall", "helper_timeout"):
        time.sleep(60)

def put(local, remote):
    time.sleep(float(os.environ.get("UPLOAD_DELAY", "0.3")))
    if os.environ.get("UPLOAD_FAIL"):
        raise PermissionError("upload denied")

_storage.check_store = check
_storage.put_file = put
""")
    env = clean_env(BARCA_POOL_SIZE="2")
    env["PYTHONPATH"] = str(shim) + os.pathsep + os.environ.get("PYTHONPATH", "")
    return tmp_path, env


def run(root, env):
    return helpers.barca(root, "get", "quick", "pipeline.py", "--agent", env=env, timeout=QUICK)


@pytest.mark.parametrize(
    "mode,details",
    [
        ("denied", ("bad credentials",)),
        ("helper_timeout", ("TimeoutError: transfer attempt made no progress within 0.1s",)),
        (
            "stall",
            ("timed out after 1s", "TimeoutError: transfer attempt made no progress within 1s"),
        ),
    ],
)
def test_a_bad_store_is_rejected_before_importing_user_code(project, mode, details):
    root, env = project
    env["PREFLIGHT_MODE"] = mode
    started = time.monotonic()
    out = run(root, env)
    assert out.returncode == 3, out.stderr
    assert time.monotonic() - started < 8
    assert "[barca] checking artifact store s3://bucket/project" in out.stderr
    # The coordinator deadline and helper watchdog both bound this same probe.
    # Either can resolve first under load; both retain an actionable timeout.
    assert any(detail in out.stderr for detail in details), out.stderr
    assert not (root / "user.started").exists()
    assert not (root / "user.imported").exists()
    with pytest.raises(ProcessLookupError):
        os.kill(int((root / "helper.pid").read_text()), 0)
    envelope = json.loads(
        next(line for line in reversed(out.stderr.splitlines()) if line.startswith("{"))
    )
    assert envelope["kind"] == "infra"
    # The remediation says what to check, not the generic "Retrying may succeed".
    assert "barca does not create it" in envelope["remediation"], envelope
    assert "BARCA_REMOTE=off" in envelope["remediation"], envelope
    assert "Retrying may succeed" not in out.stderr, out.stderr
    with sqlite3.connect(root / ".barca/metadata.db") as db:
        assert db.execute("SELECT status, steps_executed FROM runs").fetchall() == [("failed", 0)]


def test_serve_records_preflight_failure_without_running_user_code(project):
    root, env = project
    env["PREFLIGHT_MODE"] = "denied"
    server = Serve(root, "--no-schedule", env=env)
    try:
        status, accepted = server.request("POST", "/get/quick")
        assert status == 200, accepted

        def failed():
            status, body = server.request("GET", f"/runs/{accepted['run_id']}")
            # The store check is barca's environment failing, not a step: a `failed` outcome
            # with an infra envelope.
            return body if status == 200 and body["run"]["status"] == "failed" else None

        body = wait_until(failed, "a failed preflight run")
        assert body["run"]["outcome"]["envelope"]["kind"] == "infra", body
        assert "bad credentials" in json.dumps(body)
        assert not (root / "user.started").exists()
        assert not (root / "user.imported").exists()
    finally:
        server.kill()


def test_upload_wait_and_failure_attempts_are_reported(project):
    root, env = project
    env["UPLOAD_FAIL"] = "1"
    out = run(root, env)
    # The step succeeded; only its upload failed: a warning, not a failed run (#390).
    assert out.returncode == 0, out.stderr
    assert "[barca] uploading 1 artifacts to s3://bucket/project" in out.stderr
    assert "timeout 1s per attempt" in out.stderr
    assert "[barca] warning: 1 result not uploaded to s3://bucket/project" in out.stderr
    assert "(1 attempt)" in out.stderr
    assert "upload denied" in out.stderr
    assert (root / "user.started").exists()


def test_first_run_can_create_a_directory_store(project):
    root, env = project
    (root / "barca.toml").write_text('[remote]\nuri = "store"\n')
    # No probe shim: exercise actual local storage operations.
    env["PYTHONPATH"] = os.environ.get("PYTHONPATH", "")
    out = run(root, env)
    assert out.returncode == 0, out.stderr
    assert list((root / "store").rglob("*.json"))


def test_transfer_errors_redact_uri_and_storage_secrets(monkeypatch):
    from barca import _storage

    monkeypatch.setenv("BARCA_STORAGE_OPTIONS", '{"s3":{"secret":"TOPSECRET"}}')
    assert _storage.safe_error("failed s3://user:pass@bucket/path?token=signed TOPSECRET") == (
        "failed s3://<redacted>@bucket/path <redacted>"
    )


def test_transfer_trace_redacts_uri_passwords_and_signed_queries(project):
    root, env = project
    (root / "barca.toml").write_text(
        "[remote]\nartifacts_uri = "
        '"s3://user:TRACE_PASSWORD@bucket/project?token=TRACE_SIGNATURE/default/artifacts"\n'
        "transfer_timeout = 1\n"
    )
    env["BARCA_TRACE_TIMING"] = "1"
    out = run(root, env)
    assert out.returncode == 0, out.stderr
    assert "[trace]  transfer probe s3://<redacted>@bucket/project done" in out.stderr
    assert "[trace]  transfer put s3://<redacted>@bucket/project" in out.stderr
    assert "TRACE_PASSWORD" not in out.stderr
    assert "TRACE_SIGNATURE" not in out.stderr


def test_upload_progress_is_visible_while_the_drain_is_still_running(project):
    root, env = project
    (root / "barca.toml").write_text(
        '[remote]\nartifacts_uri = "s3://bucket/project/default/artifacts"\ntransfer_timeout = 15\n'
    )
    # The line comes every BARCA_PROGRESS_SECS while the upload is unconfirmed (#1192).
    env["UPLOAD_DELAY"] = "4"
    env["BARCA_PROGRESS_SECS"] = "1"
    with subprocess.Popen(
        [_find_binary(), "get", "quick", "pipeline.py", "--agent"],
        cwd=root,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as proc:
        lines = []
        for line in proc.stderr:
            lines.append(line)
            if "still waiting for artifact uploads" in line:
                assert proc.poll() is None
                break
        stdout, stderr = proc.communicate(timeout=QUICK)
        assert proc.returncode == 0, "".join(lines) + stderr
        assert "[barca] uploading 1 artifacts" in "".join(lines)
        assert "waiting for confirmation of 1 (" in "".join(lines)
        assert "still waiting for artifact uploads" in "".join(lines)
        assert "0 of 1 confirmed" in "".join(lines)
        assert "uploaded 1 artifact" in stderr
        assert json.loads(stdout)["steps_executed"] == 1
