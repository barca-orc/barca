"""`--with-upstream` on a barca server (#1390): a `get` or `run` that goes to a server carries
the flag (`RunRequest.with_upstream`), and the server decides as a local run does, from its
own cache: the same usage error with the same count without the flag, the run with it, no
flag for cache hits. The flag stays with a run that waits in the queue over a restart, and a
server that does not take it is refused on the client before anything is sent.
"""

import http.server
import json
import threading
from pathlib import Path

import barca
import pytest

from .helpers import clean_env, wait_until
from .served import Serve
from .test_partition_upstream import ALL_KEYS, PIPELINE, cli, doc, error, make, ran, steps

REFUSAL = (
    "--partition: the selected keys read 'base', 'total' whole, and bringing them up to date "
    "would run 3 steps outside the selection (base: 2 keys; total)."
)
UPSTREAM = ["pipeline.py:base", "pipeline.py:total"]


@pytest.fixture()
def project(tmp_path):
    return make(tmp_path / "project")


@pytest.fixture()
def server(project):
    served = Serve(project, "--no-schedule", env=clean_env(BARCA_POOL_SIZE="2"))
    yield served
    served.stop()


def artifacts(project: Path) -> dict[str, bytes]:
    """Every result file of the project, by node directory and file name (the run hash)."""
    root = project / ".barca" / "artifacts"
    return {
        f"{path.parent.parent.name}/{path.name}": path.read_bytes()
        for path in root.glob("*/*/*")
        if path.is_file()
    }


def select(server: Serve, *more: str, target: str = "report", command: str = "get"):
    return (command, target, "--partition", "k=a", "--server", server.url, *more)


def test_without_the_flag_a_server_refuses_as_a_local_run_does(project, server, tmp_path):
    local = make(tmp_path / "local")
    here = error(cli(local, "get", "report", "pipeline.py", "--partition", "k=a", code=2))
    assert here["error"] == REFUSAL
    for more in [(), ("--dry-run",)]:
        there = error(cli(project, *select(server, *more), "--json", code=2))
        assert there["error"] == here["error"]
        assert there["remediation"] == here["remediation"]
        assert (there["kind"], there["code"]) == ("usage", 2)
    assert not artifacts(project)


def test_with_the_flag_a_server_computes_what_a_local_run_computes(project, server, tmp_path):
    dry = doc(cli(project, *select(server, "--with-upstream", "--dry-run"), "--json"))
    expected = {"base": ALL_KEYS, "total": None, "share": ["k=a"], "report": ["k=a"]}
    assert ran(dry) == expected
    assert dry["partition_selection"]["upstream_nodes"] == UPSTREAM
    assert not artifacts(project)

    proc = cli(project, *select(server, "--with-upstream"), "--json", "-o", "value")
    d = doc(proc)
    assert d["final_output"] == {"k=a": "A: 1 OF 6"}
    assert ran(d) == expected
    assert d["steps_executed"] == 6
    assert d["partition_selection"]["upstream_nodes"] == UPSTREAM
    assert (
        "[barca] note: --partition: the selected keys read base, total whole: they are brought "
        "up to date over every key, from cache where fresh."
    ) in proc.stderr

    # The same run on this machine, in a project of its own: the same steps, and every result
    # file has the same name (the run hash) and the same bytes.
    local = make(tmp_path / "local")
    same = ("get", "report", "pipeline.py", "--partition", "k=a", "--with-upstream")
    here = doc(cli(local, *same, "--json", "-o", "value"))
    assert here["final_output"] == d["final_output"]
    assert ran(here) == ran(d)
    assert artifacts(project) == artifacts(local)

    # A full build that never saw a selection has them all, under the same names.
    full = make(tmp_path / "full")
    whole = doc(cli(full, "get", "report", "pipeline.py", "--json", "-o", "value"))
    assert whole["final_output"]["k=a"] == d["final_output"]["k=a"]
    assert steps(whole)["total"]["run_hash"] == steps(d)["total"]["run_hash"]
    built = artifacts(full)
    assert artifacts(project).items() <= built.items()

    # And the server's full build computes only what the selection left out.
    rest = doc(cli(project, "get", "report", "--server", server.url, "--json"))
    assert ran(rest) == {"share": ["k=b", "k=c"], "report": ["k=b", "k=c"]}
    assert artifacts(project) == built


def test_a_cached_upstream_needs_no_flag_on_a_server(project, server):
    cli(project, "get", "total", "--server", server.url)
    d = doc(cli(project, *select(server), "--json"))
    assert ran(d) == {"share": ["k=a"], "report": ["k=a"]}
    assert d["partition_selection"]["upstream_nodes"] == UPSTREAM
    # A task below the fan-in, another key: the flag is accepted and changes nothing.
    d = doc(
        cli(
            project,
            "run",
            "notify",
            "--partition",
            "k=b",
            "--with-upstream",
            "--server",
            server.url,
            "--json",
        )
    )
    assert ran(d) == {"share": ["k=b"], "report": ["k=b"], "notify": ["k=b"]}


def test_a_task_and_the_python_api_carry_the_flag(project, server, monkeypatch):
    monkeypatch.chdir(project)
    for key, value in clean_env(BARCA_POOL_SIZE="2").items():
        monkeypatch.setenv(key, value)
    with pytest.raises(barca.BarcaError, match="--with-upstream") as refused:
        barca.run("notify", partition="k=a", server=server.url)
    assert refused.value.kind == "usage"
    assert barca.run("notify", partition="k=a", with_upstream=True, server=server.url) == {
        "k=a": "sent A: 1 OF 6"
    }
    # Cached by now: no flag needed.
    assert barca.get("report", partition="k=a", server=server.url) == {"k=a": "A: 1 OF 6"}


def test_the_api_takes_the_field_and_refuses_it_where_it_applies_to_nothing(server):
    assert server.get("/health")["capabilities"]["with_upstream"] is True
    body = {"command": "get", "targets": ["report"], "partition": "k=a"}
    status, refused = server.request("POST", "/runs", {**body, "dry_run": True})
    assert (status, refused["error"], refused["code"]) == (400, REFUSAL, 2)
    status, plan = server.request("POST", "/runs", {**body, "dry_run": True, "with_upstream": True})
    assert status == 200, plan
    assert plan["summary"]["will_run"] == 6
    for bad in [
        {"command": "get", "targets": ["report"], "with_upstream": True},
        {"command": "get", "partition": "k=a", "with_upstream": True},
    ]:
        status, answer = server.request("POST", "/runs", bad)
        assert status == 400, answer
        assert "`with_upstream` needs" in answer["error"]
    # A run without the flag ends as the usage error; with it, it runs.
    refused = server.finished(server.post("/runs", body)["run_id"])
    assert refused["run"]["status"] == "failed"
    assert refused["run"]["outcome"]["envelope"]["error"] == REFUSAL
    assert refused["run"]["outcome"]["envelope"]["code"] == 2
    assert "with_upstream" not in refused["run"]["scope"]
    run = server.finished(server.post("/runs", {**body, "with_upstream": True})["run_id"])
    assert run["run"]["status"] == "success", run
    assert run["run"]["outcome"]["steps_executed"] == 6
    assert run["run"]["scope"]["with_upstream"] is True


HELD = (
    PIPELINE
    + """

@task()
def hold() -> None:
    import time
    from pathlib import Path
    Path("holding").touch()
    while not Path("release").exists():
        time.sleep(0.02)
"""
)


def test_a_queued_run_keeps_the_flag_over_a_restart(tmp_path):
    project = make(tmp_path / "project")
    (project / "pipeline.py").write_text(HELD)
    env = clean_env(BARCA_POOL_SIZE="2")
    body = {"command": "get", "targets": ["report"], "partition": "k=a"}
    first = Serve(project, "--no-schedule", "--max-runs", "1", "--drain-timeout", "1", env=env)
    try:
        held = first.post("/runs", {"command": "run", "targets": ["hold"]})["run_id"]
        wait_until((project / "holding").exists, "the one run slot to be taken")
        with_flag = first.post("/runs", {**body, "with_upstream": True})
        without = first.post("/runs", body)
        assert with_flag["status"] == without["status"] == "pending"
        assert first.stop() == 0, first.stderr
        assert not (project / ".barca" / "artifacts" / "base").exists()
    finally:
        first.stop()
    (project / "release").touch()
    second = Serve(project, "--no-schedule", "--max-runs", "1", port=first.port, env=env)
    try:
        assert second.finished(held)["run"]["status"] == "success"
        run = second.finished(with_flag["run_id"])
        assert run["run"]["status"] == "success", run
        assert run["run"]["outcome"]["steps_executed"] == 6
        assert run["run"]["outcome"]["partition_selection"]["upstream_nodes"] == UPSTREAM
        assert run["run"]["scope"]["with_upstream"] is True
        # The run queued without the flag did not gain it: by the time it starts, the run
        # ahead of it has cached the upstream, so it needs none and runs nothing.
        cached = second.finished(without["run_id"])
        assert cached["run"]["status"] == "success", cached
        assert cached["run"]["outcome"]["steps_executed"] == 0
        assert "with_upstream" not in cached["run"]["scope"]
    finally:
        second.stop()


def test_a_run_queued_without_the_flag_is_refused_after_a_restart(tmp_path):
    project = make(tmp_path / "project")
    (project / "pipeline.py").write_text(HELD)
    env = clean_env(BARCA_POOL_SIZE="2")
    first = Serve(project, "--no-schedule", "--max-runs", "1", "--drain-timeout", "1", env=env)
    try:
        held = first.post("/runs", {"command": "run", "targets": ["hold"]})["run_id"]
        wait_until((project / "holding").exists, "the one run slot to be taken")
        body = {"command": "get", "targets": ["report"], "partition": "k=a"}
        without = first.post("/runs", body)["run_id"]
        assert first.stop() == 0, first.stderr
    finally:
        first.stop()
    (project / "release").touch()
    second = Serve(project, "--no-schedule", "--max-runs", "1", port=first.port, env=env)
    try:
        assert second.finished(held)["run"]["status"] == "success"
        refused = second.finished(without)
        assert refused["run"]["status"] == "failed"
        assert refused["run"]["outcome"]["envelope"]["error"] == REFUSAL
    finally:
        second.stop()


class _OldServer(http.server.BaseHTTPRequestHandler):
    """A server that does not take the flag: `GET /health` as 0.64.0 answers it (no
    `capabilities.with_upstream`), and every request it gets, recorded."""

    seen: list[tuple[str, str]] = []

    def _answer(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.seen.append(("GET", self.path))
        if self.path == "/health":
            return self._answer(
                200,
                {
                    "status": "ok",
                    "version": "0.64.0",
                    "api_version": 1,
                    "env": "dev",
                    "capabilities": {"event_resume": 1, "ledger_post_bytes": 2097152},
                },
            )
        return self._answer(404, {"error": "not found", "code": 2, "kind": "usage"})

    def do_POST(self):
        self.seen.append(("POST", self.path))
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        return self._answer(500, {"error": "must not be asked", "code": 3, "kind": "infra"})

    def log_message(self, *args):
        pass


def test_a_server_that_does_not_take_the_flag_is_refused_before_anything_is_sent(project):
    _OldServer.seen = []
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _OldServer)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{httpd.server_address[1]}"
    try:
        for command, target in [("get", "report"), ("run", "notify")]:
            args = (command, target, "--partition", "k=a", "--with-upstream", "--server", url)
            for more in [(), ("--dry-run",)]:
                e = error(cli(project, *args, *more, "--json", code=2))
                assert e["error"] == (
                    f"--with-upstream is not taken by the barca server at {url} (barca 0.64.0): "
                    "it computes what the selected keys read whole only from cache"
                )
                assert "Upgrade the server" in e["remediation"]
                assert "--local" in e["remediation"]
        assert all(method == "GET" for method, _ in _OldServer.seen), _OldServer.seen
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=10)
