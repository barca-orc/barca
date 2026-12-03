"""How long the CLI waits on a server (#1082): `[server] request_timeout_seconds` and
`BARCA_SERVER_REQUEST_TIMEOUT`. A server that does not answer in time is reported as possibly
slow, not as a failed submit, and the error names the setting that waits longer."""

import json
import socket
import threading
import time

import pytest

from .helpers import QUICK, barca, clean_env


@pytest.fixture
def silent_server():
    """A server that accepts connections and never answers."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    held: list[socket.socket] = []
    stop = threading.Event()

    def accept():
        listener.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = listener.accept()
            except OSError:
                continue
            held.append(conn)

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{listener.getsockname()[1]}"
    finally:
        stop.set()
        thread.join(timeout=3)
        for conn in held:
            conn.close()
        listener.close()


def envelope(stderr: str) -> dict:
    return json.loads([line for line in stderr.splitlines() if line.startswith("{")][-1])


def test_a_server_that_does_not_answer_is_named_slow_with_the_setting(tmp_path, silent_server):
    started = time.monotonic()
    proc = barca(
        tmp_path,
        "history",
        "--server",
        silent_server,
        "--json",
        env=clean_env(BARCA_SERVER_REQUEST_TIMEOUT="1"),
        timeout=QUICK,
    )
    waited = time.monotonic() - started
    assert proc.returncode == 3, proc.stderr
    assert waited < 15, waited
    error = envelope(proc.stderr)
    text = json.dumps(error)
    assert f"the barca server at {silent_server} did not answer within 1 s" in text, error
    assert "slow rather than down" in text, error
    assert "BARCA_SERVER_REQUEST_TIMEOUT" in text and "request_timeout_seconds" in text, error


def test_barca_toml_sets_the_wait(tmp_path, silent_server):
    (tmp_path / "barca.toml").write_text("[server]\nrequest_timeout_seconds = 2\n")
    proc = barca(
        tmp_path, "history", "--server", silent_server, "--json", env=clean_env(), timeout=QUICK
    )
    assert proc.returncode == 3, proc.stderr
    assert "did not answer within 2 s" in proc.stderr, proc.stderr


@pytest.mark.parametrize(
    ("setting", "toml"),
    [
        ("BARCA_SERVER_REQUEST_TIMEOUT", None),
        ("BARCA_SERVER_HEALTH_TIMEOUT", None),
        ("[server] request_timeout_seconds", "[server]\nrequest_timeout_seconds = 0\n"),
        ("[server] health_timeout_seconds", '[server]\nhealth_timeout_seconds = "5s"\n'),
    ],
)
def test_an_invalid_wait_is_a_usage_error(tmp_path, silent_server, setting, toml):
    if toml:
        (tmp_path / "barca.toml").write_text(toml)
        env = clean_env()
    else:
        env = clean_env(**{setting: "soon"})
    proc = barca(tmp_path, "history", "--server", silent_server, "--json", env=env, timeout=QUICK)
    assert proc.returncode == 2, proc.stderr
    assert envelope(proc.stderr)["error"].startswith(f"{setting}:"), proc.stderr
