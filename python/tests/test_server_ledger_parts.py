"""A run too large for one request reaches the server's ledger (#1343, #1357).

`POST /ledger/runs` and `POST /ledger/lookup` take a body of at most 2 MiB
(`capabilities.ledger_post_bytes` of `GET /health`). A client sends a larger run in several
requests, each verified and recorded on its own, and asks about a larger plan in several
lookups (`specs/interfaces/server-api.openapi.yaml`).

The posting machine keeps such a run's post without its step rows: it reads them from the
run's rows a request at a time, and takes a post that failed part way up after the last
request the server acknowledged (#1357).

The runs here are one batched asset of some thousand keys, so a step costs a few bytes of
JSON and the run is over the limit by its step rows alone.
"""

import json
import shutil
import sqlite3
import subprocess
import threading
import time
import urllib.error
import urllib.request
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from barca.api import _find_binary

from .helpers import RUN, free_port, wait_until
from .test_server_ledger import Team, _pool_env, barca, computed, posts, toml

LIMIT = 2 * 1024 * 1024

pytestmark = pytest.mark.timeout(700)


def pipeline(keys: int) -> str:
    return f"""
import time
from pathlib import Path

from barca import asset, collect, partitions


@asset(cutoff=False, partitions={{"k": partitions([f"{{i:06d}}" for i in range({keys})])}}, batch=5000)
def wide(k: list) -> dict:
    return {{key: int(key) for key in k}}


@asset(cutoff=False, inputs={{"values": collect(wide)}})
def total(values: list) -> int:
    return len(values)


@asset(cutoff=False)
def slow() -> int:
    return 7


@asset(inputs={{"slow": slow, "total": total}})
def held(slow: int, total: int) -> int:
    # Stop the server only after the last cache lookup.
    Path("slow.started").write_text("")
    deadline = time.time() + 120
    while not Path("release").exists() and time.time() < deadline:
        time.sleep(0.05)
    return slow + total


@asset()
def small() -> int:
    return 1
"""


def wide_team(tmp_path: Path, keys: int) -> Team:
    team = Team(tmp_path)
    for root in (team.server_root, team.a, team.b):
        (root / "pipeline.py").write_text(pipeline(keys))
    return team


def get(root: Path, *args: str, timeout: float = 600) -> tuple[dict, str]:
    out = barca(root, "get", *args, "--json", timeout=timeout)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout), out.stderr


def post_of(root: Path, run_id: str) -> dict:
    [post] = [p for p in posts(root) if p["client_run_id"] == run_id]
    return post


def kept(post: dict) -> dict:
    """What `ledger_posts.body` keeps of a post too large for one request: the run and where
    its step rows are, and none of them."""
    body = json.loads(post["body"])
    assert "steps" not in body, sorted(body)
    assert len(post["body"]) < 4096, len(post["body"])
    return body["rows"]


def run_steps(root: Path, run_id: str) -> list[dict]:
    """The step rows of `run_id` on the machine at `root`, which its post carries: the newest
    row of each step (every node of this pipeline is an asset)."""
    with closing(sqlite3.connect(root / ".barca" / "metadata.db")) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT node_id, run_hash, artifact_path AS path FROM materializations m "
            "WHERE run_id = ? AND id = (SELECT MAX(id) FROM materializations n "
            "WHERE n.run_id = m.run_id AND n.node_id = m.node_id) ORDER BY id",
            (run_id,),
        )
        return [dict(r) for r in rows]


def lookup(team: Team, steps: list[dict]) -> list[bool]:
    """Whether the server's ledger holds each of `steps`."""
    status, body = team.server.request(
        "POST",
        "/ledger/lookup",
        {"hashes": [{"node_id": s["node_id"], "run_hash": s["run_hash"]} for s in steps]},
    )
    assert status == 200, body
    return [r["exists"] for r in body["results"]]


def server_run(team: Team, client_run_id: str) -> dict | None:
    """The server's run for a client's run, with its step rows; `None` if it has none."""
    for run in team.server.history():
        if run.get("client_run_id") == client_run_id:
            status, view = team.server.get(f"/runs/{run['run_id']}?all=true")
            assert status == 200, view
            return view
    return None


def run_until_the_server_is_gone(team: Team, root: Path) -> str:
    """`get held` on `root` with the server stopped while the run works: the run succeeds and
    its post stays on this machine (`unsynced`). The run id."""
    proc = subprocess.Popen(
        [_find_binary(), "get", "--ledger", "held", "--json"],
        cwd=root,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=_pool_env(),
    )
    wait_until(lambda: (root / "slow.started").exists(), "the slow step to start", proc=proc)
    team.server.stop()
    (root / "release").write_text("")
    stdout, stderr = proc.communicate(timeout=RUN)
    assert proc.returncode == 0, stderr
    run_id = json.loads(stdout)["run_id"]
    assert f"run {run_id} was not recorded on the server" in stderr, stderr
    assert post_of(root, run_id)["state"] == "unsynced"
    return run_id


def test_a_run_over_one_request_is_recorded_and_another_machine_hits_all_of_it(tmp_path):
    keys = 6000
    team = wide_team(tmp_path, keys)
    try:
        result, err = get(team.a, "total")
        assert "warning" not in err, err
        run_id = result["run_id"]
        post = post_of(team.a, run_id)
        # The run does not fit one request (this test is about nothing otherwise), and its
        # post is kept without its step rows.
        assert kept(post)["bases"] == ["pipeline.py:total", "pipeline.py:wide"]
        assert post["state"] == "shared", post["error"]
        assert post["attempts"] == 1

        recorded = server_run(team, run_id)
        assert recorded is not None, team.server.history()
        assert recorded["run"]["status"] == "success"
        assert recorded["run"]["steps_executed"] == keys + 1
        nodes = [s["node_id"] for s in recorded["steps"]]
        assert len(nodes) == len(set(nodes)) == keys + 1

        # The other machine asks about the same plan (in several lookups) and computes none
        # of it.
        result_b, err_b = get(team.b, "total")
        assert computed(result_b) == set(), err_b
        assert result_b["final_output"]
    finally:
        team.stop()


def test_a_run_refused_part_way_keeps_what_was_verified_and_the_next_command_finishes_it(tmp_path):
    keys = 6000
    team = wide_team(tmp_path, keys)
    try:
        run_id = run_until_the_server_is_gone(team, team.a)
        assert kept(post_of(team.a, run_id))["parts"] == 0
        steps = run_steps(team.a, run_id)
        assert len(steps) == keys + 3
        # An object of a late step disappears from the store before the post is sent again.
        first, late, last = steps[0], steps[keys - 500], steps[-1]
        gone = Path(late["path"])
        aside = tmp_path / "kept.json"
        shutil.move(gone, aside)

        team.start()
        _, err = get(team.a, "small")
        assert f"run {run_id} is still not recorded on the server {team.url}" in err, err
        [line] = [line for line in err.splitlines() if "is still not recorded" in line]
        assert "request " in line and " of the run failed" in line, line
        assert f"the server refused it: {late['node_id']}: there is no object at" in line, line
        assert (
            "the server acknowledged the requests before it, and the run is not recorded there"
            in line
        ), line
        post = post_of(team.a, run_id)
        assert post["state"] == "unsynced"
        assert "no object" in post["error"]
        # The requests the server answered before the refused one are kept with the post.
        acknowledged = kept(post)["parts"]
        assert acknowledged >= 1, post["body"]
        assert f"request {acknowledged + 1} of the run failed" in line, line

        # What the ledger holds of the run: the results of the requests before the refused
        # one, each checked in the store; nothing of the refused request or after it; no run.
        assert lookup(team, [first, late, last]) == [True, False, False]
        assert server_run(team, run_id) is None
        held = [s for s in steps if s["path"]]
        assert all(Path(s["path"]).exists() for s, there in zip(held, lookup(team, held)) if there)

        # The other machine is told of exactly those: it hits them and computes the rest.
        # (Its own post lists the steps its run computed.)
        result_b, _ = get(team.b, "total")
        recomputed = {s["node_id"] for s in run_steps(team.b, result_b["run_id"])}
        assert first["node_id"] not in recomputed
        assert {late["node_id"], "pipeline.py:total"} <= recomputed
        assert len(recomputed) < keys

        # The object is back: the next command sends the run from the request that was
        # refused, and the run is recorded once, with the steps of every request.
        shutil.move(aside, gone)
        _, err = get(team.a, "small")
        assert f"[barca] recorded run {run_id} on the server" in err, err
        assert post_of(team.a, run_id)["state"] == "shared"
        recorded = server_run(team, run_id)
        assert recorded is not None
        assert recorded["run"]["steps_executed"] == keys + 3
        nodes = [s["node_id"] for s in recorded["steps"]]
        assert len(nodes) == len(set(nodes)), "a request sent again added a row twice"
        # Rows of this run: every step but those machine B recorded first, with the same bytes.
        assert set(nodes) | recomputed >= {s["node_id"] for s in steps}
        assert lookup(team, [first, late, last]) == [True, True, True]

        # Nothing is left to send.
        _, err = get(team.a, "small")
        assert "recorded run" not in err and "warning" not in err, err
    finally:
        team.stop()


class Proxy:
    """A reverse proxy in front of a server, for what a client meets that this build's server
    does not do: `old` drops `capabilities.ledger_post_bytes` from `GET /health` (a server of
    0.63 or earlier), and `max_body` answers `413` with its own page to a larger body of a
    `POST` to `limited`. `fail_run_post` answers `503` to that `POST /ledger/runs`, and
    `delay_run_post` holds each `POST /ledger/runs` for that many seconds before the server
    gets it, and a cleared `gate` holds it until the test sets the event."""

    def __init__(self, upstream: str) -> None:
        self.old = False
        self.max_body: int | None = None
        self.limited = "/ledger/runs"
        self.bodies: list[tuple[str, int]] = []
        # `part` of each `POST /ledger/runs` body, and the 1-based one of them to answer 503.
        self.parts: list[int | None] = []
        self.fail_run_post: int | None = None
        self.delay_run_post = 0.0
        self.gate = threading.Event()
        self.gate.set()
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args) -> None:
                pass

            def forward(self, body: bytes | None) -> None:
                headers = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("host", "content-length", "connection")
                }
                request = urllib.request.Request(
                    upstream + self.path, data=body, headers=headers, method=self.command
                )
                try:
                    with urllib.request.urlopen(request, timeout=120) as r:
                        status, answer = r.status, r.read()
                except urllib.error.HTTPError as e:
                    status, answer = e.code, e.read()
                except urllib.error.URLError as e:
                    # The server is not running.
                    self.answer(502, str(e.reason).encode(), "text/plain")
                    return
                if self.path == "/health" and proxy.old:
                    health = json.loads(answer)
                    health["capabilities"].pop("ledger_post_bytes")
                    answer = json.dumps(health).encode()
                self.answer(status, answer, "application/json")

            def answer(self, status: int, body: bytes, kind: str) -> None:
                self.send_response(status)
                self.send_header("Content-Type", kind)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:
                self.forward(None)

            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                proxy.bodies.append((self.path, len(body)))
                if self.path == "/ledger/runs":
                    proxy.parts.append(json.loads(body).get("part"))
                    time.sleep(proxy.delay_run_post)
                    proxy.gate.wait(timeout=120)
                    if proxy.fail_run_post == len(proxy.parts):
                        error = {
                            "kind": "infra",
                            "code": 3,
                            "error": "the proxy is out",
                            "remediation": None,
                        }
                        self.answer(503, json.dumps(error).encode(), "application/json")
                        return
                over = proxy.max_body is not None and len(body) > proxy.max_body
                if over and self.path == proxy.limited:
                    page = b"<html><body><h1>413 Request Entity Too Large</h1></body></html>"
                    self.answer(413, page, "text/html")
                    return
                self.forward(body)

        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.httpd = ThreadingHTTPServer(("127.0.0.1", self.port), Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def posts(self) -> list[int]:
        """The sizes of the `POST /ledger/runs` bodies so far."""
        return [size for path, size in self.bodies if path == "/ledger/runs"]

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=10)


@pytest.fixture()
def proxied(tmp_path):
    """A team whose machine `a` reaches the server through a `Proxy`."""
    team = wide_team(tmp_path, 6000)
    proxy = Proxy(team.url)
    (team.a / "barca.toml").write_text(toml(team.store, proxy.url))
    try:
        yield team, proxy
    finally:
        proxy.stop()
        team.stop()


def test_a_server_that_takes_no_parts_is_not_sent_a_large_run_and_the_run_waits(proxied):
    team, proxy = proxied
    proxy.old = True
    out = barca(team.a, "get", "total", "--json", timeout=600)
    # The run is a success here whatever happens to its post (`barca docs server-mode`).
    assert out.returncode == 0, out.stderr
    run_id = json.loads(out.stdout)["run_id"]
    [line] = [line for line in out.stderr.splitlines() if "warning" in line]
    assert f"run {run_id} was not recorded on the server {proxy.url}" in line, line
    assert "does not take a run in several requests (barca 0.63 or earlier)" in line, line
    assert "upgrade the server" in line, line
    assert "(unsynced) and the next command against the server sends it again" in line, line
    # Nothing was sent: such a server would record the first request as the whole run.
    assert proxy.posts() == []
    post = post_of(team.a, run_id)
    assert post["state"] == "unsynced"
    assert "upgrade the server" in post["error"]
    assert server_run(team, run_id) is None

    # `barca status` shows the results as not in the ledger.
    status = barca(team.a, "status", "--json")
    assert status.returncode == 0, status.stderr
    assert json.loads(status.stdout)["summary"]["unsynced"] >= 1

    # A run that fits one request still reaches such a server, whole.
    _, err = get(team.a, "small")
    assert "run " + run_id + " is still not recorded" in err, err
    [small] = [size for size in proxy.posts()]
    assert small < LIMIT

    # The server is upgraded: the next command sends the waiting run, in parts.
    proxy.old = False
    del proxy.bodies[:]
    _, err = get(team.a, "small")
    assert f"[barca] recorded run {run_id} on the server" in err, err
    assert post_of(team.a, run_id)["state"] == "shared"
    assert len(proxy.posts()) > 1
    assert max(proxy.posts()) <= 1_000_000 + 2048, proxy.posts()
    recorded = server_run(team, run_id)
    assert recorded is not None
    assert len(recorded["steps"]) == 6001


def test_a_413_names_the_size_and_leaves_the_run_for_the_next_command(proxied):
    team, proxy = proxied
    # A proxy that allows less than one part of a run.
    proxy.max_body = 100_000
    out = barca(team.a, "get", "total", "--json", timeout=600)
    assert out.returncode == 0, out.stderr
    run_id = json.loads(out.stdout)["run_id"]
    [line] = [line for line in out.stderr.splitlines() if "warning" in line]
    assert f"run {run_id} was not recorded on the server {proxy.url}" in line, line
    assert "request 1 of the " in line, line
    assert "the server answered 413: the request (" in line, line
    assert "is larger than the server, or a proxy in front of it, accepts" in line, line
    # Not described as a server that cannot be reached, and the proxy's page is not printed.
    assert "could not be reached" not in line and "<html>" not in line, line
    assert "(unsynced) and the next command against the server sends it again" in line, line
    # One request was tried, and the command did not try again.
    assert len(proxy.posts()) == 1
    assert post_of(team.a, run_id)["state"] == "unsynced"
    assert server_run(team, run_id) is None

    proxy.max_body = None
    _, err = get(team.a, "small")
    assert f"[barca] recorded run {run_id} on the server" in err, err
    assert post_of(team.a, run_id)["state"] == "shared"
    assert server_run(team, run_id) is not None

    # The same answer to a lookup ends the command before it runs anything (exit 3): a run
    # decided without the ledger would stop agreeing with everyone else's.
    proxy.max_body, proxy.limited = 100_000, "/ledger/lookup"
    for root in (team.a, team.server_root):
        (root / "pipeline.py").write_text(pipeline(6000).replace("int(key)", "int(key) + 1"))
    out = barca(team.a, "get", "total", "--json", timeout=600)
    assert out.returncode == 3, out.stderr
    error = json.loads(out.stderr.strip().splitlines()[-1])
    assert error["kind"] == "infra"
    assert "POST /ledger/lookup: the server answered 413: the request (" in error["error"]
    assert "--local" in error["remediation"]


def test_a_post_that_failed_part_way_is_taken_up_at_the_request_that_failed(proxied):
    """#1357: every command sent every request of a waiting run again. The requests the
    server answered are not sent again: the next command starts at the one that failed."""
    team, proxy = proxied
    proxy.fail_run_post = 3
    out = barca(team.a, "get", "total", "--json", timeout=600)
    assert out.returncode == 0, out.stderr
    run_id = json.loads(out.stdout)["run_id"]
    [line] = [line for line in out.stderr.splitlines() if "warning" in line]
    assert f"run {run_id} was not recorded on the server {proxy.url}" in line, line
    assert "request 3 of the run failed (the server answered 503: the proxy is out)" in line
    assert proxy.parts == [1, 2, 3]
    post = post_of(team.a, run_id)
    assert post["state"] == "unsynced"
    assert kept(post)["parts"] == 2
    assert server_run(team, run_id) is None

    proxy.fail_run_post = None
    del proxy.parts[:]
    _, err = get(team.a, "small")
    assert f"[barca] recorded run {run_id} on the server" in err, err
    # The waiting run from its third request to its last, then the run of this command
    # (one request, not numbered).
    assert proxy.parts[0] == 3, proxy.parts
    assert proxy.parts == [*range(3, len(proxy.parts) + 2), None], proxy.parts
    recorded = server_run(team, run_id)
    assert recorded is not None
    assert recorded["run"]["steps_executed"] == 6001
    nodes = [s["node_id"] for s in recorded["steps"]]
    assert len(nodes) == len(set(nodes)) == 6001
    assert post_of(team.a, run_id)["state"] == "shared"


@pytest.mark.timeout(900)
def test_a_run_of_50000_steps_is_recorded(tmp_path):
    keys = 50_000
    team = wide_team(tmp_path, keys)
    try:
        result, err = get(team.a, "wide", timeout=600)
        assert "warning" not in err, err
        run_id = result["run_id"]
        post = post_of(team.a, run_id)
        assert post["state"] == "shared", post["error"]
        # What the machine keeps of the post does not grow with the run (#1357).
        kept(post)

        [run] = [r for r in team.server.history() if r.get("client_run_id") == run_id]
        assert run["status"] == "success"
        assert run["steps_executed"] == keys
        steps = run_steps(team.a, run_id)
        assert len(steps) == keys
        # Every step of the run is in the ledger (asked 4,000 at a time, as a client asks).
        held = 0
        for start in range(0, len(steps), 4000):
            held += sum(lookup(team, steps[start : start + 4000]))
        assert held == keys

        # The other machine's plan is decided against the ledger: every key is a hit.
        out = barca(team.b, "get", "wide", "--dry-run", "--json", timeout=600)
        assert out.returncode == 0, out.stderr
        summary = json.loads(out.stdout)["summary"]
        assert summary["cached"] == keys, summary
    finally:
        team.stop()
