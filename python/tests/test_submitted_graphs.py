"""Graphs submitted to `POST /dynamic` run on a real `barca serve`, as the project's own
definitions do (`specs/behavior/submitted-graphs.md`)."""

import json
import urllib.error
import urllib.request
from pathlib import Path

import pytest

import barca

from .served import Serve

OPERATIONS = '[server]\noperations = ["ops.py"]\n'

IRIS_OPS = """
import collections
from os import system  # an import is not an operation


def iris():
    rows = []
    for species in ("setosa", "versicolor", "virginica"):
        rows += [{"species": species} for _ in range(50)]
    return rows


def counts(rows):
    return dict(collections.Counter(r["species"] for r in rows))


def _private():
    return 1
"""

EACH_50 = {"setosa": 50, "versicolor": 50, "virginica": 50}


def node(node_id, function=None, kind="asset", file="ops.py", **fields):
    content = {"source_file": file, "function_name": function or node_id, "return_type": None}
    return {
        "id": node_id,
        "kind": kind,
        "runtime": "python",
        "content": content,
        "output_format": "json",
        **fields,
    }


def reads(**inputs):
    return {param: {"node": upstream} for param, upstream in inputs.items()}


def document(graph_id, *nodes):
    return {"schema_version": 1, "graph_id": graph_id, "nodes": list(nodes)}


def iris_graph(graph_id="flowers"):
    return document(
        graph_id,
        node("raw", "iris"),
        node("species", "counts", inputs=reads(rows="raw")),
    )


def request(server, method, path, body=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f"{server.url}{path}", data=data, headers=headers, method=method)
    try:
        response = urllib.request.urlopen(req, timeout=60)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        payload = response.read()
        return response.status, json.loads(payload) if payload else None


def submit(server, doc, expect=(200, 201), token=None):
    status, body = request(server, "POST", "/dynamic", doc, token)
    assert status in expect, f"{status} {body}"
    return body


def refused(server, doc, *says):
    status, body = request(server, "POST", "/dynamic", doc)
    assert status == 400, f"{status} {body}"
    for words in says:
        assert words in body["error"], body["error"]


def listed(server):
    return {a["id"] for a in server.get("/assets")}


def get(server, target, **options):
    return barca.get(target, server=server.url, **options)


def last_steps(server):
    """The node ids and statuses of the newest run."""
    run_id = server.get("/runs?limit=1")["runs"][0]["run_id"]
    view = server.get(f"/runs/{run_id}?all=true")
    return sorted((s["node_id"], s["status"]) for s in view["steps"])


@pytest.fixture(autouse=True)
def outside_any_project(tmp_path, monkeypatch):
    """The client is not in the server's project: it reaches it by URL alone."""
    client = tmp_path / "client"
    client.mkdir()
    monkeypatch.chdir(client)
    for name in ("BARCA_SERVER", "BARCA_SERVER_TOKEN", "BARCA_ENV"):
        monkeypatch.delenv(name, raising=False)


def make_project(root: Path, toml=OPERATIONS, **files) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "barca.toml").write_text(toml)
    for name, text in files.items():
        (root / f"{name}.py").write_text(text)
    return root


def server_on(root, *args, files=("ops.py",)):
    return Serve(root, *args, files=files)


# ─── An empty project ────────────────────────────────────────────────────────


def test_a_submitted_graph_runs_survives_a_restart_and_is_reused(tmp_path):
    root = make_project(tmp_path / "p", ops=IRIS_OPS)
    with server_on(root) as server:
        receipt = submit(server, iris_graph(), expect=(201,))
        assert receipt["nodes"] == 2
        assert submit(server, iris_graph(), expect=(200,)) == receipt

    with server_on(root) as server:
        assert get(server, "species") == EACH_50
        assert last_steps(server) == [("raw", "success"), ("species", "success")]
        assert get(server, "species") == EACH_50
        assert get(server, "species", cached_only=True) == EACH_50
        assert {"raw", "species"} <= listed(server)


def test_editing_an_operation_recomputes_without_a_digest_from_the_client(tmp_path):
    ops = "FACTOR = 2\n\n\ndef number():\n    return 21 * FACTOR\n"
    root = make_project(tmp_path / "p", ops=ops)
    with server_on(root) as server:
        submit(server, document("g", node("number")))
        assert get(server, "number") == 42
        (root / "ops.py").write_text(ops.replace("FACTOR = 2", "FACTOR = 3"))
        assert get(server, "number") == 63


# ─── One graph with the project's Python ─────────────────────────────────────

MIXED_PIPELINE = """
from barca import asset, asset_ref

from ops import iris


@asset()
def flowers():
    return iris()


@asset(inputs={"found": asset_ref("species")})
def total(found: dict):
    return sum(found.values())
"""

MIXED_GRAPH = document("middle", node("species", "counts", inputs=reads(rows="flowers")))


def test_python_and_submitted_nodes_depend_on_each_other(tmp_path):
    root = make_project(tmp_path / "p", ops=IRIS_OPS, pipeline=MIXED_PIPELINE)
    with server_on(root, files=("pipeline.py",)) as server:
        waiting = server.get("/health")["load_errors"]
        assert any("species" in e["error"] for e in waiting), waiting

        submit(server, MIXED_GRAPH)
        assert server.get("/health")["load_errors"] == []
        assert get(server, "total") == 150
        assert last_steps(server) == [
            ("pipeline.py:flowers", "success"),
            ("pipeline.py:total", "success"),
            ("species", "success"),
        ]

    with server_on(root, files=("pipeline.py",)) as server:
        assert get(server, "total") == 150


def test_a_refused_submission_leaves_the_graph_in_force(tmp_path):
    root = make_project(tmp_path / "p", ops=IRIS_OPS, pipeline=MIXED_PIPELINE)
    with server_on(root, files=("pipeline.py",)) as server:
        submit(server, MIXED_GRAPH)
        submit(server, document("reader", node("again", "counts", inputs=reads(rows="flowers"))))

        # A name the project has.
        refused(server, document("x", node("total", "iris")), "total", "pipeline.py")
        # A name another submission has.
        refused(server, document("x", node("species", "iris")), "species", "middle")
        # A cycle through the project's Python: total reads species reads total.
        refused(
            server,
            document("middle", node("species", "counts", inputs=reads(rows="total"))),
            "cycle",
        )
        # A missing input.
        refused(
            server,
            document("x", node("y", "counts", inputs=reads(rows="nowhere"))),
            "nowhere",
        )
        # Taking out a node the project's Python reads.
        refused(server, document("middle"), "pipeline.py:total")

        assert get(server, "total") == 150
        assert get(server, "again") == EACH_50

        # A graph nothing reads can be taken out.
        submit(server, document("reader"))
        assert "again" not in listed(server) and "species" in listed(server)


def test_a_queued_run_keeps_the_graph_it_was_accepted_with(tmp_path):
    ops = "def one():\n    return 1\n\n\ndef two():\n    return 2\n"
    root = make_project(tmp_path / "p", ops=ops)
    with server_on(root) as server:
        submit(server, document("g", node("answer", "one")))
        assert request(server, "POST", "/queue/pause")[0] == 200
        status, handle = request(
            server, "POST", "/runs", {"command": "get", "targets": ["answer"], "values": True}
        )
        assert status == 202, handle
        submit(server, document("g", node("answer", "two")))

    with server_on(root) as server:
        assert request(server, "POST", "/queue/resume")[0] == 200
        server.wait(
            "the queued run",
            lambda: (
                server.get(f"/runs/{handle['run_id']}")["run"]["status"]
                not in ("pending", "running")
            ),
        )
        status, output = request(server, "GET", f"/runs/{handle['run_id']}/output")
        assert (status, output) == (200, 1), (status, output)
        assert get(server, "answer") == 2


# ─── What a submission may not do ────────────────────────────────────────────


def test_only_listed_public_functions_can_be_called(tmp_path):
    root = make_project(tmp_path / "p", ops=IRIS_OPS, other="def secret():\n    return 'no'\n")
    not_offered = "is not an operation of this server"
    with server_on(root) as server:
        refused(server, document("x", node("a", "secret", file="other.py")), not_offered)
        refused(server, document("x", node("a", "_private")), not_offered)
        refused(server, document("x", node("a", "system")), not_offered)
        refused(server, document("x", node("a", "nothing")), not_offered)
        refused(server, document("x", node("a", file="../p/ops.py")), "project-relative")
        refused(server, document("x", node("a", file=str(root / "ops.py"))), "project-relative")
        sink = [{"path": str(tmp_path / "out.json")}]
        refused(server, document("x", node("a", "iris", sinks=sink)), "cannot declare sinks")
        sql = node("a", "iris")
        sql.update(runtime="duckdb", content={"sql": "select 1"})
        refused(server, document("x", sql), "runs no 'duckdb' runtime")
        refused(server, {"schema_version": 1}, "graph document")
        assert listed(server) == set()
    assert not (tmp_path / "out.json").exists()


def test_a_server_with_no_operations_runs_no_submitted_graph(tmp_path):
    root = make_project(tmp_path / "p", toml="", ops=IRIS_OPS)
    with server_on(root) as server:
        refused(server, iris_graph(), "[server] operations")


def test_a_read_only_server_refuses_a_submission(tmp_path):
    root = make_project(tmp_path / "p", ops=IRIS_OPS)
    with server_on(root) as server:
        submit(server, iris_graph())
        assert get(server, "species") == EACH_50
    with server_on(root, "--read-only") as server:
        submit(server, iris_graph("more"), expect=(403,))


def test_token_authentication_covers_submitted_graphs(tmp_path, monkeypatch):
    from .test_server_tokens import TokenServer, cli, exchange

    root = make_project(tmp_path / "p", ops=IRIS_OPS, pipeline="")
    code = cli(root, "tokens", "bootstrap").stdout.strip()
    server = TokenServer(root, "--auth", "token", "--no-schedule")
    try:
        status, connection = exchange(server, "POST", "/auth/bootstrap", body={"code": code})
        assert status in (200, 201), connection
        submit(server, iris_graph(), expect=(401,))
        submit(server, iris_graph(), expect=(401,), token="barca_nonsense")
        assert request(server, "GET", f"/dynamic/{'0' * 64}")[0] == 401
        submit(server, iris_graph(), expect=(201,), token=connection["token"])
        monkeypatch.setenv("BARCA_SERVER_TOKEN", connection["token"])
        assert barca.get("species", server=f"http://127.0.0.1:{server.port}") == EACH_50
    finally:
        server.kill()


def test_a_removed_operation_drops_its_graph_and_nothing_else(tmp_path):
    root = make_project(tmp_path / "p", ops=IRIS_OPS, pipeline=MIXED_PIPELINE.split("@asset(in")[0])
    with server_on(root, files=("pipeline.py",)) as server:
        submit(server, document("g", node("species", "counts", inputs=reads(rows="flowers"))))
        assert get(server, "species") == EACH_50
    (root / "ops.py").write_text(IRIS_OPS.replace("def counts", "def _counts"))
    with server_on(root, files=("pipeline.py",)) as server:
        errors = server.get("/health")["load_errors"]
        assert [e["file"] for e in errors] == ["graph:g"], errors
        assert len(get(server, "flowers")) == 150


def test_cli_submits_exact_document_without_running_it(tmp_path):
    from .helpers import barca as cli, clean_env

    root = make_project(tmp_path / "p", ops=IRIS_OPS)
    path = Path.cwd() / "flowers.json"
    path.write_text(json.dumps(iris_graph(), indent=2) + "\n")
    with server_on(root) as server:
        for flag in ("--submit", f"--submit={server.url}"):
            done = cli(
                path.parent, "graph", path.name, flag, env=clean_env(BARCA_SERVER=server.url)
            )
            assert done.returncode == 0, done.stderr
            receipt = json.loads(done.stdout)
            assert receipt["graph_id"] == "flowers" and receipt["nodes"] == 2
            with urllib.request.urlopen(server.url + "/dynamic/" + receipt["revision"]) as response:
                assert response.read() == path.read_bytes()
        assert not server.get("/runs")["runs"]
        assert get(server, "species") == EACH_50


def test_duckdb_uses_only_a_deployed_query_and_tracks_edits(tmp_path):
    import shutil

    if not shutil.which("duckdb"):
        pytest.skip("needs DuckDB CLI")
    root = make_project(tmp_path / "p", '[server]\noperations = ["approved.sql"]\n', ops="")
    query = root / "approved.sql"
    query.write_text("select 42 as answer")
    sql = node(
        "answer", runtime="duckdb", content={"source_file": "approved.sql"}, output_format="parquet"
    )
    with server_on(root, "--no-schedule") as server:
        for content in [
            {"sql": "select 1"},
            {"source_file": "unlisted.sql"},
            {"source_file": "approved.sql", "sql": "select 1"},
        ]:
            refused(
                server, document("tables", {**sql, "content": content}), "listed .sql operation"
            )
        submit(server, document("tables", sql))

        def answer():
            result = server.post("/runs", {"command": "get", "targets": ["answer"]})
            run = server.finished(result["run_id"])["run"]
            assert run["status"] == "success", run
            return run["outcome"]["steps"][0]["status"]

        assert answer() == "ran"
        assert answer() == "cached"
        query.write_text("select 43 as answer")
        assert answer() == "ran"
