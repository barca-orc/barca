"""`barca evaluate TARGET... --given NODE=VALUE` (experimental,
`specs/behavior/evaluate.md`): what the targets would be if each given node had the
supplied value. Scratch computations require every external input from the caller
and leave the project's own results unchanged.
"""

import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

from .helpers import barca

PIPELINE = """
from pathlib import Path

from barca import Manual, asset, collect, partitions, sensor, sink, task

CALLS = Path(__file__).parent / "calls"


def _called(name):
    CALLS.mkdir(exist_ok=True)
    with open(CALLS / name, "a") as f:
        f.write("x")


@asset()
def raw_form() -> dict:
    _called("raw_form")
    return {"email": "pipeline@example.com", "age": 40}


@asset()
def applicant() -> dict:
    return {"age": 40}


@asset()
def threshold() -> int:
    _called("threshold")
    return 18


@asset(inputs={"raw_form": raw_form})
def normalised(raw_form: dict) -> dict:
    _called("normalised")
    return {"email": raw_form["email"].strip().lower(), "age": raw_form["age"]}


@asset(inputs={"normalised": normalised, "threshold": threshold})
def validated(normalised: dict, threshold: int) -> dict:
    errors = []
    if "@" not in normalised["email"]:
        errors.append("email")
    if normalised["age"] < threshold:
        errors.append("age")
    return {"ok": not errors, "errors": errors}


@asset(inputs={"normalised": normalised, "applicant": applicant})
def risk_score(normalised: dict, applicant: dict) -> float:
    return 0.1 if normalised["age"] == applicant["age"] else 0.9


@asset(inputs={"raw_form": raw_form})
def strict(raw_form: dict) -> dict:
    if "email" not in raw_form:
        raise ValueError("no email in the form")
    return {"email": raw_form["email"]}


# What an evaluation refuses.
@task(inputs={"raw_form": raw_form})
def notify(raw_form: dict) -> dict:
    return raw_form


@sensor()
def feed() -> dict:
    return {"n": 1}


@asset(inputs={"raw_form": raw_form}, partitions={"k": partitions(["a", "b"])})
def per_key(raw_form: dict, k: str) -> dict:
    return {"k": k, "form": raw_form}


@asset(inputs={"parts": collect(per_key)})
def gathered(parts: dict) -> int:
    return len(parts)


@asset(inputs={"raw_form": raw_form})
def exported(raw_form: dict) -> dict:
    return raw_form
sink("out/form.json", asset=exported)


@asset(inputs={"raw_form": raw_form}, deterministic=False)
def snapshot(raw_form: dict) -> dict:
    return raw_form


@asset(inputs={"raw_form": raw_form}, freshness=Manual)
def by_hand(raw_form: dict) -> dict:
    return raw_form


@asset(inputs={"by_hand": by_hand})
def after_manual(by_hand: dict) -> dict:
    return by_hand


@asset(serializer="pickle")
def pickled() -> dict:
    return {"v": 1}


@asset(inputs={"pickled": pickled})
def reads_pickle(pickled: dict) -> dict:
    return pickled


@asset()
def auto_pickled():
    return {1, 2}


@asset(inputs={"auto_pickled": auto_pickled})
def reads_auto_pickled(auto_pickled) -> int:
    return len(auto_pickled)


@asset()
def never_run() -> int:
    return 1


@asset(inputs={"raw_form": raw_form, "never_run": never_run})
def needs_never_run(raw_form: dict, never_run: int) -> dict:
    return {"n": never_run, "form": raw_form}
"""

TABLES = """
from barca import asset


@asset(serializer="parquet")
def rows():
    import pyarrow as pa

    return pa.table({"amount": [1, 2, 3]})


@asset(inputs={"rows": rows})
def total(rows) -> dict:
    return {"sum": int(sum(rows["amount"])), "rows": len(rows)}


@asset(inputs={"rows": rows}, serializer="parquet")
def doubled(rows):
    import pyarrow as pa

    return pa.table({"amount": [2 * int(v) for v in rows["amount"]]})
"""

FORM = '{"email": " A@Example.com ", "age": 17}'


def _evaluate(project, *args, code=0):
    """The JSON `barca evaluate` printed, and the process."""
    r = barca(project, "evaluate", *args)
    assert r.returncode == code, (r.stdout, r.stderr)
    return (json.loads(r.stdout) if r.stdout.strip() else None), r


def _refused(project, *args):
    """The usage error (exit 2) of an evaluation that must not run: its message."""
    out, r = _evaluate(project, *args, code=2)
    assert out is None, r.stdout
    envelope = json.loads(r.stderr.strip().splitlines()[-1])
    assert envelope["kind"] == "usage", envelope
    assert not list((project / ".barca").glob("evaluate/*/metadata.db")), "nothing may run"
    return envelope["error"] + "\n" + (envelope.get("remediation") or "")


def _calls(project, name):
    path = project / "calls" / name
    return len(path.read_text()) if path.exists() else 0


def _get(project, target):
    r = barca(project, "get", target, "-o", "value")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout)


def _state(project):
    """The project's own state: every row count of its metadata database, and its artifact
    files with their digests."""
    con = sqlite3.connect(f"file:{project / '.barca' / 'metadata.db'}?mode=ro", uri=True)
    try:
        tables = [
            name for (name,) in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        ]
        rows = {t: con.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0] for t in tables}
        newest = con.execute("SELECT max(id) FROM materializations").fetchone()[0]
    finally:
        con.close()
    artifacts = {
        str(p.relative_to(project)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted((project / ".barca" / "artifacts").rglob("*"))
        if p.is_file()
    }
    return rows, newest, artifacts


def test_one_target_is_computed_from_the_given_value(project):
    _get(project, "threshold")
    out, r = _evaluate(
        project, "validated", "--given", "threshold=18", "--given", f"raw_form={FORM}"
    )
    assert out["status"] == "success"
    assert out["values"] == {"validated": {"ok": False, "errors": ["age"]}}
    assert out["targets"] == {"validated": {"status": "success"}}
    assert out["steps_executed"] == 2  # normalised, validated
    assert out["warnings"] == [] and out["run_id"] and out["elapsed_seconds"] >= 0
    # The given node is replaced, not run; the boundary input was supplied, not computed again.
    assert _calls(project, "raw_form") == 0
    assert _calls(project, "threshold") == 1


def test_several_targets_are_one_evaluation_and_a_shared_node_is_computed_once(project):
    _get(project, "threshold")
    _get(project, "applicant")
    out, _ = _evaluate(
        project,
        "validated",
        "risk_score",
        "--given",
        'applicant={"age":40}',
        "--given",
        "threshold=18",
        "--given",
        f"raw_form={FORM}",
    )
    assert list(out["values"]) == ["validated", "risk_score"]
    assert out["values"]["risk_score"] == 0.9
    assert out["steps_executed"] == 3  # normalised once, validated, risk_score
    assert _calls(project, "normalised") == 1
    # Several values, one of them from a file, the targets separated by a comma.
    (project / "a.json").write_text('{"age": 17}')
    out, _ = _evaluate(
        project,
        "risk_score,validated",
        "--given",
        "threshold=18",
        "--given",
        f"raw_form={FORM}",
        "--given",
        "applicant=@a.json",
    )
    assert list(out["values"]) == ["risk_score", "validated"]
    assert out["values"]["risk_score"] == 0.1
    assert out["steps_executed"] == 1  # risk_score only: the rest was computed above


def test_a_boundary_input_is_required_even_when_recorded(project):
    _get(project, "threshold")
    source = project / "pipeline.py"
    # Its code changes after the run: the project's `threshold` is stale now.
    source.write_text(source.read_text().replace("return 18", "return 99"))
    message = _refused(project, "validated", "--given", f"raw_form={FORM}")
    assert "--given threshold=VALUE" in message and "validated" in message
    assert _calls(project, "normalised") == 0
    assert _calls(project, "threshold") == 1, "a boundary input is never computed"


def test_a_boundary_input_that_never_ran_is_a_usage_error(project):
    message = _refused(project, "needs_never_run", "--given", "raw_form={}")
    assert "'never_run'" in message and "is not given" in message
    assert "barca get never_run" in message
    assert _calls(project, "raw_form") == 0


def test_the_same_value_again_is_a_cache_hit(project):
    _get(project, "threshold")
    a = 'raw_form={"email": "a@b", "age": 30}'
    b = 'raw_form={"email": "nobody", "age": 30}'
    first, _ = _evaluate(project, "validated", "--given", "threshold=18", "--given", a)
    second, _ = _evaluate(project, "validated", "--given", "threshold=18", "--given", b)
    third, _ = _evaluate(project, "validated", "--given", "threshold=18", "--given", a)
    assert first["steps_executed"] == 2 and second["steps_executed"] == 2
    assert second["values"]["validated"] == {"ok": False, "errors": ["email"]}
    assert third["steps_executed"] == 0
    assert third["values"] == first["values"] == {"validated": {"ok": True, "errors": []}}
    # The same JSON value written another way is the same value.
    again, _ = _evaluate(
        project,
        "validated",
        "--given",
        "threshold=18",
        "--given",
        'raw_form={"age":30,"email":"a@b"}',
    )
    assert again["steps_executed"] == 0


def _dump(db: Path) -> list[str]:
    """Every statement and row of the database at `db`, as `sqlite3` dumps it."""
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        return list(con.iterdump())
    finally:
        con.close()


def test_the_projects_own_state_is_untouched(project):
    real = _get(project, "validated")
    assert real == {"ok": True, "errors": []}
    _get(project, "risk_score")
    _get(project, "exported")  # a node with a sink, which the pipeline wrote
    database = project / ".barca" / "metadata.db"
    # The database's own journal files are not content: they are folded in by any reader.
    # `calls/` is this pipeline's own count of the steps that ran.
    transient = (".barca/evaluate", ".barca/metadata.db-wal", ".barca/metadata.db-shm", "calls")
    before = _state(project)
    dump = _dump(database)
    files = _digests(project, skip=transient)
    exported, _ = _evaluate(project, "exported", "--given", "raw_form={}")
    assert exported["values"] == {"exported": {}}
    out, _ = _evaluate(
        project,
        "validated",
        "risk_score",
        "--given",
        'applicant={"age":40}',
        "--given",
        "threshold=18",
        "--given",
        f"raw_form={FORM}",
    )
    assert out["values"]["validated"] == {"ok": False, "errors": ["age"]}
    _evaluate(project, "strict", "--given", "raw_form={}", code=1)
    assert _state(project) == before
    # Every row of the project's database, and every file of the project outside the
    # scratch (its sinks and its artifacts included), is as it was: an evaluation on this
    # machine adds nothing to the project and changes nothing in it.
    assert _dump(database) == dump
    assert _digests(project, skip=transient) == files
    # The pipeline's own value is still the pipeline's, and nothing is computed for it.
    calls = _calls(project, "normalised")
    assert _get(project, "validated") == real
    assert _calls(project, "normalised") == calls
    # What the evaluation kept is in its scratch directory.
    (scratch,) = (project / ".barca" / "evaluate").iterdir()
    assert (scratch / "metadata.db").is_file()
    assert any((scratch / "given").iterdir()) and any((scratch / "artifacts").iterdir())


@pytest.mark.parametrize(
    ("args", "named", "rule"),
    [
        # A task or a sensor cannot be between a given value and an asset (a sensor has no
        # inputs and a task feeds no asset), so they are refused as a target or a given node.
        (("notify", "--given", "raw_form={}"), "'notify'", "task"),
        (("per_key", "--given", "raw_form={}"), "'per_key'", "it is partitioned"),
        (("gathered", "--given", "raw_form={}"), "'per_key'", "it is partitioned"),
        (("snapshot", "--given", "raw_form={}"), "'snapshot'", "deterministic=False"),
        (("after_manual", "--given", "raw_form={}"), "'by_hand'", "it is Manual"),
        (("reads_pickle", "--given", "pickled={}"), "'pickled'", "it writes pickle"),
        (("validated", "--given", "feed={}"), "'feed'", "only an unpartitioned asset"),
        (("validated", "--given", "per_key={}"), "'per_key'", "only an unpartitioned asset"),
        (
            ("validated", "--given", "raw_form={}", "--given", "applicant={}"),
            "'applicant'",
            "does not read it",
        ),
        (("validated", "--given", "risk_score=1"), "'risk_score'", "does not read it"),
        (
            ("validated", "threshold", "--given", "raw_form={}"),
            "'threshold'",
            "reads no given node",
        ),
        (("raw_form", "--given", "raw_form={}"), "'raw_form'", "is given"),
        (
            ("validated", "--given", "raw_form={}", "--given", "raw_form={}"),
            "'raw_form'",
            "given twice",
        ),
        (("validated", "--given", "nope={}"), "'nope'", "not found"),
        (("nope", "--given", "raw_form={}"), "'nope'", "not found"),
    ],
)
def test_what_cannot_be_evaluated_is_a_usage_error_naming_the_node(project, args, named, rule):
    message = _refused(project, *args)
    assert named in message and rule in message, message


def test_a_given_value_must_be_json_or_a_data_file(project):
    assert "is not valid JSON" in _refused(project, "validated", "--given", "raw_form=hello")
    assert "is not NODE=VALUE" in _refused(project, "validated", "--given", "raw_form")
    (project / "form.pkl").write_bytes(b"\x80\x05N.")
    message = _refused(project, "validated", "--given", "raw_form=@form.pkl")
    assert ".json, .parquet or .csv" in message
    assert "cannot read" in _refused(project, "validated", "--given", "raw_form=@missing.json")
    # A node that declares no format and has written a pickle is refused.
    assert barca(project, "get", "auto_pickled").returncode == 0
    message = _refused(project, "reads_auto_pickled", "--given", "auto_pickled=[1]")
    assert "'auto_pickled'" in message and "it writes pickle" in message
    # No value at all.
    r = barca(project, "evaluate", "validated")
    assert r.returncode == 2 and "--given" in r.stderr


def test_a_pinned_node_between_the_given_value_and_the_target_is_refused(project):
    _get(project, "validated")
    (project / "n.json").write_text('{"email": "pinned@example.com", "age": 1}')
    assert barca(project, "pin", "normalised", "--from-file", "n.json").returncode == 0
    message = _refused(
        project, "validated", "--given", "threshold=18", "--given", f"raw_form={FORM}"
    )
    assert "'normalised'" in message and "pinned" in message and "barca unpin" in message


def test_a_pinned_boundary_input_must_be_supplied(project):
    _get(project, "threshold")
    (project / "t.json").write_text("50")
    assert barca(project, "pin", "threshold", "--from-file", "t.json").returncode == 0
    assert "is not given" in _refused(project, "validated", "--given", f"raw_form={FORM}")
    out, _ = _evaluate(
        project,
        "validated",
        "--given",
        "threshold=50",
        "--given",
        'raw_form={"email": "a@b", "age": 30}',
    )
    assert out["values"]["validated"] == {"ok": False, "errors": ["age"]}


def test_a_failing_step_exits_1_and_returns_the_targets_that_succeeded(project):
    _get(project, "threshold")
    out, r = _evaluate(
        project,
        "validated",
        "strict",
        "--given",
        "threshold=18",
        "--given",
        '{"age": 30}'.join(["raw_form=", ""]),
        code=1,
    )
    # `normalised` fails for `validated` (no email); `strict` fails on its own.
    assert out["status"] == "failed"
    assert out["values"] == {}
    assert out["targets"]["strict"]["status"] == "failed"
    assert out["targets"]["strict"]["failed_node"].endswith(":strict")
    assert "no email in the form" in out["targets"]["strict"]["error"]
    assert out["targets"]["validated"]["failed_node"].endswith(":normalised")
    envelope = json.loads(next(line for line in r.stderr.splitlines() if line.startswith('{"')))
    assert envelope["kind"] == "step_failed" and envelope["code"] == 1

    # One target fails, the other is returned.
    out, _ = _evaluate(
        project,
        "validated",
        "--given",
        "threshold=18",
        "strict",
        "--given",
        'raw_form={"mail": "a@b", "email": 3, "age": 30}',
        code=1,
    )
    assert out["status"] == "failed"
    assert out["values"] == {"strict": {"email": 3}}
    assert out["targets"]["strict"] == {"status": "success"}
    assert out["targets"]["validated"]["status"] == "failed"

    # A single failing target has the same shape.
    out, _ = _evaluate(project, "strict", "--given", "raw_form={}", code=1)
    assert out["status"] == "failed" and out["values"] == {}
    assert out["targets"]["strict"]["failed_node"].endswith(":strict")


def test_given_files_are_read_where_the_command_is_typed(project):
    _get(project, "threshold")
    (project / "barca.toml").write_text("")
    sub = project / "requests"
    sub.mkdir()
    (sub / "form.json").write_text(FORM)
    r = barca(
        sub, "evaluate", "validated", "--given", "threshold=18", "--given", "raw_form=@form.json"
    )
    assert r.returncode == 0, r.stderr
    assert json.loads(r.stdout)["values"]["validated"] == {"ok": False, "errors": ["age"]}
    # Naming the pipeline file skips discovery and gives the same answer.
    out, _ = _evaluate(
        project,
        "validated",
        "pipeline.py",
        "--given",
        "threshold=18",
        "--given",
        "raw_form=@requests/form.json",
    )
    assert out["steps_executed"] == 0


def test_a_table_is_given_as_rows_or_as_a_file_in_the_nodes_format(tmp_path: Path):
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    (tmp_path / "pipeline.py").write_text(TABLES)
    # JSON rows for a node declared parquet: its reader gets a table.
    out, _ = _evaluate(tmp_path, "total", "--given", 'rows=[{"amount": 10}, {"amount": 5}]')
    assert out["values"] == {"total": {"sum": 15, "rows": 2}}
    # A table read back is a list of row objects.
    out, _ = _evaluate(tmp_path, "doubled", "--given", 'rows=[{"amount": 4}]')
    assert out["values"] == {"doubled": [{"amount": 8}]}
    # The node's own format, as a file.
    pq.write_table(pa.table({"amount": [7, 8]}), tmp_path / "given.parquet")
    out, _ = _evaluate(tmp_path, "total", "--given", "rows=@given.parquet")
    assert out["values"] == {"total": {"sum": 15, "rows": 2}}
    # Not rows, not a table, or another format than the node writes.
    assert "list of row objects" in _refused_any(tmp_path, "total", "--given", "rows=3")
    (tmp_path / "bad.parquet").write_text("not parquet")
    assert "does not load as parquet" in _refused_any(
        tmp_path, "total", "--given", "rows=@bad.parquet"
    )
    (tmp_path / "given.csv").write_text("amount\n1\n")
    assert "writes parquet" in _refused_any(tmp_path, "total", "--given", "rows=@given.csv")


def _refused_any(project, *args):
    """A usage error of an evaluation in a project where others have run."""
    _, r = _evaluate(project, *args, code=2)
    envelope = json.loads(r.stderr.strip().splitlines()[-1])
    assert envelope["kind"] == "usage", envelope
    return envelope["error"] + "\n" + (envelope.get("remediation") or "")


# ─── nothing leaves the scratch ──────────────────────────────────────────────

SIDE = """
import time

from barca import asset, sink


@asset()
def a() -> int:
    return 1


@asset()
def side() -> dict:
    return {"side": time.time()}
sink("out/side.json", asset=side)


@asset()
def table():
    import pyarrow as pa

    return pa.table({"n": [1, 2]})
sink("out/dataset/", asset=table)


@asset(inputs={"a": a, "side": side})
def d(a: int, side: dict) -> dict:
    return {"a": a, "side": side["side"]}


@asset(inputs={"a": a, "table": table})
def rows(a: int, table) -> int:
    return a + len(table)


@asset(inputs={"a": a})
def sunk(a: int) -> dict:
    return {"a": a}
sink("out/slice.json", asset=sunk)


@asset(inputs={"secret": a})
def boom(secret) -> int:
    print(f"printing {secret}")
    raise ValueError(f"bad value {secret}")


@asset(inputs={"a": a})
def echo(a):
    return {"got": a, "type": type(a).__name__}
"""


def _digests(project: Path, *, skip: tuple[str, ...] = ()) -> dict[str, str]:
    """Every file under `project` with its digest, but those under a directory in `skip`
    (relative to the project) and Python's bytecode caches."""
    out = {}
    for path in sorted(project.rglob("*")):
        rel = path.relative_to(project).as_posix()
        if "__pycache__" in rel or any(rel == s or rel.startswith(s + "/") for s in skip):
            continue
        if path.is_file():
            out[rel] = hashlib.sha256(path.read_bytes()).hexdigest()
    return out


def test_a_sink_of_a_given_input_is_never_written(tmp_path: Path):
    pytest.importorskip("pyarrow")
    (tmp_path / "pipeline.py").write_text(SIDE)
    for target in ("d", "rows"):
        assert barca(tmp_path, "get", target, "--sinks", "declared").returncode == 0
    # The sinks are changed by hand after the pipeline wrote them: an evaluation that
    # published a sink again would put the recorded result back.
    file_sink = tmp_path / "out" / "side.json"
    file_sink.write_text('{"tampered": 1}')
    dataset_files = [p for p in (tmp_path / "out" / "dataset").rglob("*") if p.is_file()]
    assert dataset_files, "the pipeline wrote its dataset sink"
    for path in dataset_files:
        path.write_bytes(b"tampered")
    before = _digests(tmp_path, skip=(".barca",))
    for _ in range(2):
        out, r = _evaluate(
            tmp_path,
            "d",
            "rows",
            "--given",
            "a=4",
            "--given",
            'side={"side":1}',
            "--given",
            'table=[{"n":1},{"n":2}]',
        )
        assert out["values"]["d"]["a"] == 4 and out["values"]["rows"] == 6
        assert "sink" not in r.stderr, r.stderr
        assert _digests(tmp_path, skip=(".barca",)) == before
    assert file_sink.read_text() == '{"tampered": 1}'
    for executed in (1, 0):
        out, _ = _evaluate(tmp_path, "sunk", "--given", "a=4")
        assert out["values"] == {"sunk": {"a": 4}}
        assert out["steps_executed"] == executed
    assert not (tmp_path / "out" / "slice.json").exists()
    # The project's next run finds its sinks as an evaluation left them: owed nothing.
    assert _digests(tmp_path, skip=(".barca",)) == before


class _Recorder:
    """An HTTP server that records every request it is sent, of any method."""

    def __init__(self):
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        self.requests: list[tuple[str, str, bytes]] = []
        recorder = self

        class Handler(BaseHTTPRequestHandler):
            def _any(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                recorder.requests.append((self.command, self.path, body))
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            do_GET = do_POST = do_PUT = _any

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def test_an_evaluation_reports_to_no_telemetry_integration(tmp_path: Path):
    from .helpers import clean_env

    (tmp_path / "pipeline.py").write_text(SIDE)
    recorder = _Recorder()
    try:
        env = clean_env(
            "DD_",
            "SLACK_",
            BARCA_SLACK_WEBHOOK_URL=f"{recorder.url}/services/T0/B0/TOKEN",
            BARCA_TEST_SLACK_ALLOW_HTTP="1",
            BARCA_TELEMETRY="datadog",
            DD_TRACE_AGENT_URL=recorder.url,
        )
        given = 'a={"k": "GIVEN-SECRET-VALUE"}'
        failed = barca(tmp_path, "evaluate", "boom", "pipeline.py", "--given", given, env=env)
        assert failed.returncode == 1, failed.stderr
        assert "GIVEN-SECRET-VALUE" in failed.stderr, "the caller still sees its step's error"
        ok = barca(tmp_path, "evaluate", "echo", "--given", "a=5", env=env)
        assert ok.returncode == 0, ok.stderr
        assert recorder.requests == [], [(m, p) for m, p, _ in recorder.requests]
        # The integrations are on for a run of the project: the recorder would have seen one.
        real = barca(tmp_path, "get", "boom", env=env)
        assert real.returncode == 1, real.stderr
        assert recorder.requests, "a real failing run posts"
    finally:
        recorder.close()
    # No notification state and no trace mark in the scratch either.
    (scratch,) = (tmp_path / ".barca" / "evaluate").iterdir()
    con = sqlite3.connect(f"file:{scratch / 'metadata.db'}?mode=ro", uri=True)
    try:
        tables = {n for (n,) in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "notifications" in tables:
            assert con.execute("SELECT count(*) FROM notifications").fetchone()[0] == 0
        assert con.execute("SELECT count(*) FROM runs WHERE trace IS NOT NULL").fetchone()[0] == 0
    finally:
        con.close()


def test_an_explicit_input_is_independent_of_refresh(tmp_path: Path):
    (tmp_path / "pipeline.py").write_text(SIDE)
    assert barca(tmp_path, "get", "d").returncode == 0
    first, _ = _evaluate(tmp_path, "d", "--given", "a=2", "--given", 'side={"side":0}')
    again, _ = _evaluate(tmp_path, "d", "--given", "a=2", "--given", 'side={"side":0}')
    assert again["steps_executed"] == 0 and again["values"] == first["values"]
    # The same code computed again: the result is rewritten under the run hash it had.
    refreshed = barca(tmp_path, "get", "d", "--refresh", "side", "--sinks", "off")
    assert refreshed.returncode == 0, refreshed.stderr
    real = _get(tmp_path, "d")["side"]
    assert real != first["values"]["d"]["side"]
    second, _ = _evaluate(tmp_path, "d", "--given", "a=2", "--given", 'side={"side":0}')
    assert second["values"] == first["values"]
    assert second["steps_executed"] == 0


def test_an_inline_value_is_split_at_the_first_equals_sign_only(tmp_path: Path):
    (tmp_path / "pipeline.py").write_text(SIDE)
    out, _ = _evaluate(tmp_path, "echo", "--given", 'a="k=@v"')
    assert out["values"]["echo"]["got"] == "k=@v"
    out, _ = _evaluate(tmp_path, "echo", "--given", 'a={"x": "=@y", "=@": 1}')
    assert out["values"]["echo"]["got"] == {"x": "=@y", "=@": 1}
    # A file is still a file, read where the command is typed.
    (tmp_path / "v.json").write_text('"from the file"')
    out, _ = _evaluate(tmp_path, "echo", "--given", "a=@v.json")
    assert out["values"]["echo"]["got"] == "from the file"


def test_a_file_store_is_untouched(tmp_path: Path):
    from .helpers import clean_env

    project = tmp_path / "p"
    project.mkdir()
    (project / "pipeline.py").write_text(SIDE)
    store = tmp_path / "store"
    env = clean_env(BARCA_REMOTE_URI=f"file://{store}")
    assert barca(project, "get", "d", "--sinks", "off", env=env).returncode == 0
    before = _digests(store)
    assert before, "the run uploaded its results"
    r = barca(project, "evaluate", "d", "--given", "a=77", "--given", 'side={"side":0}', env=env)
    assert r.returncode == 0, r.stderr
    assert json.loads(r.stdout)["values"]["d"]["a"] == 77
    again = barca(
        project, "evaluate", "d", "--given", "a=77", "--given", 'side={"side":0}', env=env
    )
    assert json.loads(again.stdout)["steps_executed"] == 0
    # Nothing of it in the store or its backups: no object, no backup, no ledger.
    assert _digests(store) == before
    assert not any(b"77" == p.read_bytes().strip() for p in store.rglob("*") if p.is_file())


@pytest.mark.parametrize("big", [2**64, 12345678901234567890123, -(2**63) - 1])
def test_an_integer_json_cannot_keep_exactly_is_refused(tmp_path: Path, big: int):
    (tmp_path / "pipeline.py").write_text(SIDE)
    message = _refused(tmp_path, "echo", "--given", f"a={big}")
    assert "'a'" in message and str(big) in message and "integer" in message
    message = _refused(tmp_path, "echo", "--given", f'a={{"deep": [1, {big}]}}')
    assert "'a'" in message and str(big) in message
    # The largest integers that are kept exactly, and a float, are given as they are.
    for exact in (2**64 - 1, -(2**63)):
        out, _ = _evaluate(tmp_path, "echo", "--given", f"a={exact}")
        assert out["values"]["echo"] == {"got": exact, "type": "int"}
    out, _ = _evaluate(tmp_path, "echo", "--given", "a=1.5e300")
    assert out["values"]["echo"] == {"got": 1.5e300, "type": "float"}
