"""`POST /evaluate`, `barca evaluate --server` and `barca.evaluate(...)` (experimental,
`specs/behavior/evaluate.md`): targets computed on a server from values given in the
request.

An evaluation is a run of the server (queue, slots, cancel), whose given and returned values
are never recorded: the project's own results, `barca get` and the history a user reads are
as they were. A node may be given only when `[server] given` lists it.

Every test runs a real `barca serve`.
"""

import json
import os
import signal
import sqlite3
import textwrap
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

import barca as barca_api

from . import helpers
from .helpers import RUN, clean_env, wait_until
from .served import Serve

PIPELINE = """
import time
from pathlib import Path

from barca import asset

HERE = Path(__file__).parent


@asset()
def raw_form() -> dict:
    return {"email": "pipeline@example.com", "age": 40}


@asset()
def threshold() -> int:
    return 18


@asset(inputs={"raw_form": raw_form})
def normalised(raw_form: dict) -> dict:
    return {"email": raw_form["email"].strip().lower(), "age": raw_form["age"]}


@asset(inputs={"normalised": normalised, "threshold": threshold})
def validated(normalised: dict, threshold: int) -> dict:
    errors = []
    if "@" not in normalised["email"]:
        errors.append("email")
    if normalised["age"] < threshold:
        errors.append("age")
    return {"ok": not errors, "errors": errors}


@asset(inputs={"raw_form": raw_form})
def strict(raw_form: dict) -> str:
    return raw_form["required"]


@asset(inputs={"raw_form": raw_form})
def slow(raw_form: dict) -> str:
    time.sleep(raw_form.get("sleep", 0))
    return "slept"


@asset(inputs={"raw_form": raw_form})
def echoed(raw_form: dict) -> dict:
    return {"marker": "returnedmark-" + raw_form["email"].split("@")[0][-4:]}


@asset(inputs={"raw_form": raw_form})
def held(raw_form: dict) -> str:
    with open(HERE / "held.starts", "a") as f:
        f.write("start\\n")
    deadline = time.time() + 120
    while not (HERE / "release-held").exists() and time.time() < deadline:
        time.sleep(0.05)
    return raw_form["email"]
"""

GIVEN = '[server]\ngiven = ["raw_form", "threshold"]\n'
FORM = {"email": " Ada@Example.com ", "age": 10}
#: What `validated` is for `FORM`, and for the pipeline's own `raw_form`.
REFUSED = {"ok": False, "errors": ["age"]}
REAL = {"ok": True, "errors": []}


@pytest.fixture()
def project(tmp_path) -> Path:
    root = tmp_path / "p"
    root.mkdir()
    (root / "pipeline.py").write_text(textwrap.dedent(PIPELINE))
    (root / "barca.toml").write_text(GIVEN)
    return root


@pytest.fixture()
def serve(project, serve):
    def start(*args: str, env: dict | None = None, **options) -> Serve:
        return serve(
            *args, root=project, env=clean_env(BARCA_POOL_SIZE="2", **(env or {})), **options
        )

    return start


def barca(cwd: Path, *args: str, **env: str):
    return helpers.barca(cwd, *args, env=clean_env(BARCA_POOL_SIZE="2", **env), timeout=RUN)


def real_get(server: Serve, target: str = "validated") -> dict:
    """An ordinary `get` of `target` on the server, waited for: its recorded run."""
    accepted = server.submit(target, "get")
    done = server.finished(accepted["run_id"])
    assert done["run"]["status"] == "success", done
    return done


def evaluate(server: Serve, targets: list[str], given: dict, timeout: float = 60, **more):
    """`POST /evaluate`: the status and the decoded body."""
    body = json.dumps({"targets": targets, "given": given, **more}).encode()
    request = urllib.request.Request(
        f"{server.url}/evaluate",
        data=body,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def post_raw(server: Serve, body: bytes, timeout: float = 60):
    """`POST /evaluate` with `body` as written: the status and the decoded body."""
    request = urllib.request.Request(
        f"{server.url}/evaluate",
        data=body,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def envelope(done) -> dict:
    """The error envelope of a command: the last stderr line that is a JSON object."""
    lines = [line for line in done.stderr.splitlines() if line.startswith("{")]
    assert lines, done.stderr
    return json.loads(lines[-1])


# ─── the route ───────────────────────────────────────────────────────────────


def test_an_evaluation_answers_with_the_targets_for_the_given_values(serve):
    server = serve("--no-schedule")
    assert server.get("/health")["capabilities"]["evaluate"] is True
    real_get(server)

    status, answer = evaluate(server, ["validated"], {"threshold": 18, "raw_form": FORM})
    assert status == 200, answer
    assert answer["status"] == "success"
    assert answer["values"] == {"validated": REFUSED}
    assert answer["targets"] == {"validated": {"status": "success"}}
    assert answer["steps_executed"] == 2  # normalised, validated; threshold is supplied
    assert answer["warnings"] == []
    assert answer["run_id"] and answer["elapsed_seconds"] >= 0

    # Several targets and values, in the order asked for.
    status, answer = evaluate(
        server, ["validated", "normalised"], {"raw_form": FORM, "threshold": 5}
    )
    assert status == 200, answer
    assert list(answer["values"]) == ["validated", "normalised"]
    assert answer["values"]["validated"] == REAL
    assert answer["values"]["normalised"] == {"email": "ada@example.com", "age": 10}

    # The same values again: nothing is computed twice.
    status, again = evaluate(server, ["validated"], {"threshold": 18, "raw_form": FORM})
    assert status == 200 and again["steps_executed"] == 0, again
    assert again["values"] == {"validated": REFUSED}


def test_a_failed_step_is_an_answer_with_status_failed(serve):
    server = serve("--no-schedule")
    status, answer = evaluate(server, ["strict"], {"raw_form": {"email": "a@b"}})
    assert status == 200, answer
    assert answer["status"] == "failed"
    assert answer["values"] == {}
    target = answer["targets"]["strict"]
    assert target["status"] == "failed"
    assert target["failed_node"].endswith(":strict")
    assert "required" in target["error"]
    assert "envelope" not in answer


def test_evaluation_never_publishes_computed_assets(project, serve):
    pipeline = project / "pipeline.py"
    pipeline.write_text(
        """
from barca import asset, sink

@asset()
def raw_form():
    return {"age": 40}

@asset()
def threshold():
    return 18

@asset(inputs={"raw_form": raw_form})
def normalised(raw_form):
    return raw_form["age"]

@asset(inputs={"age": normalised, "threshold": threshold})
def validated(age, threshold):
    return {"ok": age >= threshold, "errors": [] if age >= threshold else ["age"]}

sink("intermediate.json", asset=normalised)
sink("published.json", asset=validated, server_only=True)
"""
    )
    server = serve("--no-schedule")
    for expected_steps in (2, 0):
        status, answer = evaluate(server, ["validated"], {"raw_form": FORM, "threshold": 18})
        assert status == 200, answer
        assert answer["values"] == {"validated": REFUSED}
        assert answer["steps_executed"] == expected_steps
        assert not (project / "intermediate.json").exists()
        assert not (project / "published.json").exists()
    real_get(server)
    assert (project / "intermediate.json").exists()
    assert json.loads((project / "published.json").read_text()) == REAL


def test_what_cannot_be_evaluated_is_refused(serve):
    server = serve("--no-schedule")
    given = {"raw_form": FORM}
    for body, status, says in [
        ({"targets": ["validated"]}, 400, "given"),
        ({"targets": [], "given": given}, 400, "target"),
        ({"targets": ["validated"], "given": {}}, 400, "given"),
        ({"targets": ["validated"], "given": given, "surprise": 1}, 400, "surprise"),
        ({"targets": ["validated"], "given": given, "queue": "last"}, 400, "last"),
        ({"targets": ["validated"], "given": given, "timeout_seconds": -1}, 400, "timeout"),
        ({"targets": ["validated"], "given": given, "timeout_seconds": 1e308}, 400, "1e+308"),
        # Listed under `[server] given` or not given at all.
        ({"targets": ["validated"], "given": {"normalised": {}}}, 403, "[server] given"),
        ({"targets": ["nowhere"], "given": given}, 404, "nowhere"),
        # `threshold` is not given and reads no given node: nothing in this request can
        # change it.
        ({"targets": ["threshold"], "given": given}, 400, "threshold"),
        # `threshold` is outside the slice and must be supplied.
        ({"targets": ["validated"], "given": given}, 400, "threshold"),
    ]:
        code, refused = server.request("POST", "/evaluate", body)
        assert code == status, (body, refused)
        assert refused["kind"] == "usage", refused
        assert says in refused["error"] + (refused.get("remediation") or ""), (body, refused)

    # Queue first is for a server that allows it.
    code, refused = server.request(
        "POST", "/evaluate", {"targets": ["validated"], "given": given, "queue": "first"}
    )
    assert code == 403 and "queue_first" in refused["remediation"], refused

    # A number far out of range is named as it was written, not as its 309 digits.
    code, refused = server.request(
        "POST",
        "/evaluate",
        {"targets": ["validated"], "given": given, "timeout_seconds": 1e308},
    )
    assert code == 400 and len(refused["error"]) < 200, refused

    # One value over 16 MiB.
    big = {"email": "x" * (17 * 1024 * 1024), "age": 1}
    code, refused = evaluate(server, ["validated"], {"threshold": 18, "raw_form": big})
    assert code == 413 and refused["kind"] == "usage", refused


def test_a_node_given_twice_or_an_integer_that_would_be_rounded_is_refused(serve):
    """What a JSON reader would take without a word: the last of two values for one node,
    and an integer outside 64 bits as a rounded float."""
    server = serve("--no-schedule")
    real_get(server)
    twice = b'{"targets": ["normalised"], "given": {"raw_form": {"email": "a@b", "age": 1}, "raw_form": {"email": "c@d", "age": 2}}}'
    code, refused = post_raw(server, twice)
    assert code == 400 and refused["kind"] == "usage", refused
    assert "'raw_form' is given twice" in refused["error"], refused
    rounded = b'{"targets": ["validated"], "given": {"threshold": 12345678901234567890123}}'
    code, refused = post_raw(server, rounded)
    assert code == 400 and refused["kind"] == "usage", refused
    assert "'threshold'" in refused["error"] and "12345678901234567890123" in refused["error"]
    # Nothing ran for either.
    assert server.get("/history?triggered_by=evaluation")["runs"] == []
    # The largest integer that is kept exactly is taken as it is.
    exact = b'{"targets": ["validated"], "given": {"raw_form":{"email":"a@b","age":10},"threshold": 18446744073709551615}}'
    code, answer = post_raw(server, exact)
    assert code == 200 and answer["status"] == "success", answer


@pytest.mark.parametrize(
    ("name", "status"),
    [
        ("raw_form", 200),
        # Its full id names the node the setting lists by its short name.
        ("pipeline.py:raw_form", 200),
        ("Raw_Form", 403),
        (" raw_form", 403),
        ("raw_form ", 403),
        ("./pipeline.py:raw_form", 403),
        ("", 403),
        ("normalised", 403),
    ],
)
def test_the_setting_lists_a_node_by_its_name_or_its_full_id_and_no_other_spelling(
    project, serve, name, status
):
    (project / "barca.toml").write_text('[server]\ngiven = ["raw_form"]\n')
    server = serve("--no-schedule")
    code, answer = evaluate(server, ["normalised"], {name: FORM})
    assert code == status, (name, answer)
    if status == 403:
        assert "[server] given" in answer["error"], answer
        assert server.get("/history?triggered_by=evaluation")["runs"] == []
    else:
        assert answer["values"]["normalised"]["email"] == "ada@example.com"


def test_a_name_that_matches_several_nodes_is_a_conflict(project, serve):
    (project / "other.py").write_text(
        "from barca import asset\n\n\n@asset()\ndef validated() -> dict:\n    return {}\n"
    )
    server = serve("--no-schedule", files=(".",))
    code, refused = server.request(
        "POST", "/evaluate", {"targets": ["validated"], "given": {"raw_form": FORM}}
    )
    assert code == 409 and refused["kind"] == "usage", refused
    assert "pipeline.py:validated" in refused["error"] and "other.py:validated" in refused["error"]
    # Its full id names one.
    real_get(server, "pipeline.py:validated")
    code, answer = server.request(
        "POST",
        "/evaluate",
        {"targets": ["pipeline.py:validated"], "given": {"threshold": 18, "raw_form": FORM}},
    )
    assert code == 200 and answer["values"] == {"pipeline.py:validated": REFUSED}, answer


def test_a_body_over_the_limit_of_the_route_is_refused_whole(serve):
    """More than 64 MiB: refused as a body, whatever it holds. The server may stop reading
    before the client has sent it all, so the client here keeps what it was answered."""
    import socket
    from urllib.parse import urlparse

    server = serve("--no-schedule")
    address = urlparse(server.url)
    length = 65 * 1024 * 1024
    with socket.create_connection((address.hostname, address.port), timeout=RUN) as conn:
        conn.sendall(
            f"POST /evaluate HTTP/1.1\r\nHost: {address.netloc}\r\n"
            f"Content-Type: application/json\r\nContent-Length: {length}\r\n"
            "Connection: close\r\n\r\n".encode()
        )
        chunk = b" " * (1 << 16)
        try:
            for _ in range(length // len(chunk)):
                conn.sendall(chunk)
        except OSError:
            pass
        answer = b""
        try:
            while block := conn.recv(1 << 16):
                answer += block
        except ConnectionResetError:
            # macOS may reset after the early 413. Still require the complete JSON below.
            pass
    head, _, body = answer.partition(b"\r\n\r\n")
    assert head.startswith(b"HTTP/1.1 413"), head
    refused = json.loads(body)
    assert refused["kind"] == "usage" and "request body" in refused["error"], refused
    assert server.get("/history?triggered_by=evaluation")["runs"] == []


def test_a_read_only_server_refuses_an_evaluation(serve):
    server = serve("--no-schedule", "--read-only")
    code, refused = server.request(
        "POST", "/evaluate", {"targets": ["normalised"], "given": {"raw_form": FORM}}
    )
    assert code == 403 and "read-only" in refused["error"], refused
    # Whatever the body is: the server refuses before it reads one (up to 64 MiB).
    for body in (b"not json", b'{"targets": []}', b""):
        code, refused = post_raw(server, body)
        assert code == 403 and "read-only" in refused["error"], (body, refused)


def test_queue_first_is_taken_by_a_server_that_allows_it(project, serve):
    (project / "barca.toml").write_text(GIVEN + "queue_first = true\n")
    server = serve("--no-schedule")
    status, answer = evaluate(server, ["normalised"], {"raw_form": FORM}, queue="first")
    assert status == 200, answer
    assert answer["values"]["normalised"]["email"] == "ada@example.com"


def test_an_entry_of_the_setting_that_cannot_be_given_is_a_load_error(project, serve):
    (project / "barca.toml").write_text('[server]\ngiven = ["raw_form", "nowhere"]\n')
    server = serve("--no-schedule")
    errors = server.get("/health")["load_errors"]
    assert len(errors) == 1, errors
    assert errors[0]["file"] == "barca.toml"
    assert "[server] given" in errors[0]["error"] and "nowhere" in errors[0]["error"]
    # The entries that can be given still are.
    status, answer = evaluate(server, ["normalised"], {"raw_form": FORM})
    assert status == 200, answer


def test_without_wait_the_answer_is_the_run_and_its_result_is_read_from_it(serve):
    server = serve("--no-schedule")
    status, accepted = evaluate(server, ["normalised"], {"raw_form": FORM}, wait=False)
    assert status == 202, accepted
    assert accepted["status"] in ("pending", "running")
    done = server.finished(accepted["run_id"])
    run = done["run"]
    assert run["status"] == "success", done
    assert run["outcome"]["values"] == {"normalised": {"email": "ada@example.com", "age": 10}}
    assert run["command"] == "evaluate" and run["triggered_by"] == "evaluation"


def _run_events(server: Serve, run_id: str) -> str:
    """The run's recorded events, replayed: the text of `GET /runs/{run_id}/events`."""
    with urllib.request.urlopen(f"{server.url}/runs/{run_id}/events", timeout=RUN) as response:
        return response.read().decode()


def test_the_values_of_a_waited_evaluation_are_in_its_answer_and_in_no_view_of_the_run(serve):
    server = serve("--no-schedule")
    given = {"email": "markergiven-9c1d@example.com", "age": 10}
    status, answer = evaluate(server, ["echoed"], {"raw_form": given})
    assert status == 200 and answer["values"] == {"echoed": {"marker": "returnedmark-9c1d"}}
    run_id = answer["run_id"]
    # The caller has them; the run another caller can read has not.
    shown = server.get(f"/runs/{run_id}")
    assert shown["run"]["status"] == "success", shown
    assert "values" not in shown["run"]["outcome"], shown
    assert shown["run"]["outcome"]["targets"] == {"echoed": {"status": "success"}}
    events = _run_events(server, run_id)
    assert "run_finished" in events, events
    for text in (json.dumps(shown), events):
        assert "returnedmark-9c1d" not in text and "markergiven-9c1d" not in text
    # Without a request that waits, the run's outcome is the one place to read them.
    status, accepted = evaluate(server, ["echoed"], {"raw_form": given}, wait=False)
    assert status == 202, accepted
    done = server.finished(accepted["run_id"])
    assert done["run"]["outcome"]["values"] == {"echoed": {"marker": "returnedmark-9c1d"}}
    assert "returnedmark-9c1d" in _run_events(server, accepted["run_id"])


def test_the_given_values_held_for_unfinished_evaluations_are_bounded(project, serve):
    """The values wait in the server's memory with their evaluation, and the queue has no
    bound of its own: together they hold a bounded amount (256 MiB; a few kB here), which an
    evaluation gives back when it ends."""
    server = serve(
        "--no-schedule", "--max-runs", "1", env={"BARCA_TEST_EVALUATE_HELD_BYTES": "3000"}
    )
    real = server.submit("held", "get")
    wait_until(lambda: (project / "held.starts").exists(), "the run's step to start")
    form = {"email": "a@example.com", "age": 1, "pad": "x" * 2000}
    status, first = evaluate(server, ["normalised"], {"raw_form": form}, wait=False)
    assert status == 202 and first["status"] == "pending", first
    status, refused = evaluate(server, ["normalised"], {"raw_form": form}, wait=False)
    assert status == 429, refused
    assert refused["kind"] == "infra" and "given values" in refused["error"], refused
    # Nothing was accepted for it.
    assert len(server.get("/history?triggered_by=evaluation&status=pending")["runs"]) <= 1
    assert len(server.get("/queue")["queued"]) == 1
    # The first one ends (cancelled here): what it held is given back.
    code, _ = server.request("DELETE", f"/runs/{first['run_id']}")
    assert code in (200, 202, 204), code
    status, third = evaluate(server, ["normalised"], {"raw_form": form}, wait=False)
    assert status == 202, third
    (project / "release-held").write_text("")
    assert server.finished(real["run_id"])["run"]["status"] == "success"
    done = server.finished(third["run_id"])
    assert done["run"]["status"] == "success", done
    # Ended: it holds nothing, and the next is taken.
    status, fourth = evaluate(server, ["normalised"], {"raw_form": form})
    assert status == 200, fourth


def test_at_the_timeout_the_evaluation_is_cancelled_and_the_answer_is_504(serve):
    server = serve("--no-schedule")
    began = time.monotonic()
    status, refused = evaluate(server, ["slow"], {"raw_form": {"sleep": 60}}, timeout_seconds=1)
    took = time.monotonic() - began
    assert status == 504, refused
    assert refused["kind"] == "infra" and refused["code"] == 3, refused
    assert "did not finish within 1s" in refused["error"]
    assert took < 20, took
    (row,) = server.get("/history?triggered_by=evaluation")["runs"]
    assert row["run_id"] in refused["error"] + (refused.get("remediation") or "")
    # It was stopped: recorded failed, not left running.
    wait_until(
        lambda: server.get(f"/runs/{row['run_id']}")["run"]["status"] == "failed",
        "the timed-out evaluation to be recorded",
    )
    assert server.get("/queue")["running"] == []


def test_a_client_that_goes_away_cancels_its_evaluation(serve):
    server = serve("--no-schedule")
    # The client's own socket timeout: it hangs up before there is an answer.
    with pytest.raises(OSError):
        evaluate(server, ["slow"], {"raw_form": {"sleep": 60}}, timeout=1.5)
    (row,) = server.get("/history?triggered_by=evaluation")["runs"]
    wait_until(
        lambda: server.get(f"/runs/{row['run_id']}")["run"]["status"] == "cancelled",
        "the abandoned evaluation to be cancelled",
    )
    # What it says to do next is true of an evaluation: no step of it is kept for the
    # project's next run.
    shown = server.get(f"/runs/{row['run_id']}")["run"]["outcome"]["envelope"]
    assert shown["remediation"] == "Run the evaluation again.", shown


# ─── what is recorded ────────────────────────────────────────────────────────


def _materializations(project: Path) -> int:
    with sqlite3.connect(f"file:{project / '.barca/metadata.db'}?mode=ro", uri=True) as db:
        return db.execute("SELECT COUNT(*) FROM materializations").fetchone()[0]


def test_an_evaluation_leaves_the_projects_records_as_they_were(project, serve):
    server = serve("--no-schedule")
    real = real_get(server)
    real_get(server, "echoed")
    before = _materializations(project)

    given = {"email": "markergiven-7f3a@example.com", "age": 10}
    status, answer = evaluate(server, ["validated", "echoed"], {"threshold": 18, "raw_form": given})
    assert status == 200, answer
    assert answer["values"]["echoed"] == {"marker": "returnedmark-7f3a"}
    evaluation = answer["run_id"]

    # The history a user reads leaves evaluations out, unless asked for them.
    listed = [r["run_id"] for r in server.get("/history")["runs"]]
    assert evaluation not in listed and real["run"]["run_id"] in listed
    assert evaluation not in [r["run_id"] for r in server.get("/runs")["runs"]]
    only = server.get("/history?triggered_by=evaluation")["runs"]
    assert [r["run_id"] for r in only] == [evaluation]
    assert only[0]["command"] == "evaluate" and only[0]["status"] == "success"
    # Read the server history explicitly.
    shown = barca(project, "history", "--server=project", "--json")
    assert shown.returncode == 0, shown.stderr
    assert evaluation not in shown.stdout and real["run"]["run_id"] in shown.stdout
    shown = barca(project, "history", "--server=project", "--json", "--triggered-by", "evaluation")
    assert shown.returncode == 0, shown.stderr
    assert evaluation in shown.stdout and real["run"]["run_id"] not in shown.stdout

    # `get` still returns the project's own value, from cache.
    again = real_get(server)
    assert again["run"]["steps_executed"] == 0, again
    value = barca(project, "get", "validated", "-o", "value")
    assert value.returncode == 0, value.stderr
    assert json.loads(value.stdout) == REAL

    assert server.stop() == 0
    # No result of the project was written, and the run's own row is all there is of it.
    assert _materializations(project) == before
    with sqlite3.connect(project / ".barca/metadata.db") as db:
        row = db.execute(
            "SELECT command, triggered_by, status, scope_json, outcome_json FROM runs "
            "WHERE run_id = ?",
            (evaluation,),
        ).fetchone()
    assert row[:4] == ("evaluate", "evaluation", "success", None), row
    assert "values" not in json.loads(row[4])
    # Neither a given nor a returned value is anywhere under `.barca/` but the scratch.
    scratch = project / ".barca" / "evaluate"
    for marker in (b"markergiven-7f3a", b"returnedmark-7f3a"):
        holding = [
            path
            for path in (project / ".barca").rglob("*")
            if path.is_file() and marker in path.read_bytes()
        ]
        assert holding, f"{marker!r} is not even in the scratch"
        outside = [p for p in holding if scratch not in p.parents]
        assert outside == [], (marker, outside)
    logs = server.err + server.stdout
    assert "markergiven-7f3a" not in logs and "returnedmark-7f3a" not in logs


def test_an_evaluation_and_a_run_of_the_same_step_do_not_share_it(project, serve):
    server = serve("--no-schedule")
    real = server.submit("held", "get")
    starts = project / "held.starts"
    wait_until(lambda: starts.exists(), "the run's step to start")
    status, accepted = evaluate(
        server, ["held"], {"raw_form": {"email": "given@example.com"}}, wait=False
    )
    assert status == 202, accepted
    # Both execute the step, each with its own input: neither waits for the other's result.
    wait_until(lambda: len(starts.read_text().split()) == 2, "the evaluation's step to start")
    # Nothing shows the evaluation's node as running: only the real run works on it.
    running = server.get("/runs?status=running")["runs"]
    assert [r["run_id"] for r in running] == [real["run_id"]], running
    (project / "release-held").write_text("")
    evaluated = server.finished(accepted["run_id"])["run"]
    assert evaluated["outcome"]["values"] == {"held": "given@example.com"}
    assert server.finished(real["run_id"])["run"]["status"] == "success"
    value = barca(project, "get", "held", "-o", "value")
    assert value.returncode == 0, value.stderr
    assert json.loads(value.stdout) == "pipeline@example.com"
    assert len(starts.read_text().split()) == 2


def test_an_evaluation_that_waits_is_cancelled_when_the_server_drains(project, serve):
    server = serve("--no-schedule", "--max-runs", "1")
    real = server.submit("held", "get")
    wait_until(lambda: (project / "held.starts").exists(), "the run's step to start")
    status, accepted = evaluate(server, ["normalised"], {"raw_form": FORM}, wait=False)
    assert status == 202 and accepted["status"] == "pending", accepted
    server.send(signal.SIGTERM)
    wait_until(
        lambda: server.run(accepted["run_id"])["run"]["status"] == "cancelled",
        "the waiting evaluation to be cancelled",
    )
    (project / "release-held").write_text("")
    assert server.exited() == 0
    # The next server starts nothing of it: its values went with the server that had them.
    after = serve("--no-schedule", "--max-runs", "1")
    assert after.run(accepted["run_id"])["run"]["status"] == "cancelled"
    assert after.run(real["run_id"])["run"]["status"] == "success"
    assert after.get("/queue")["queued"] == []
    code, refused = after.request("POST", f"/runs/{accepted['run_id']}/replay", {})
    assert code == 409, refused


def test_a_request_that_waits_is_answered_503_when_the_server_drains(project, serve):
    import threading

    server = serve("--no-schedule", "--max-runs", "1")
    real = server.submit("held", "get")
    wait_until(lambda: (project / "held.starts").exists(), "the run's step to start")
    answered: list = []
    waiting = threading.Thread(
        target=lambda: answered.append(evaluate(server, ["normalised"], {"raw_form": FORM})),
        daemon=True,
    )
    waiting.start()
    wait_until(lambda: len(server.get("/queue")["queued"]) == 1, "the evaluation to queue")
    (queued,) = server.get("/queue")["queued"]
    server.send(signal.SIGTERM)
    waiting.join(timeout=RUN)
    assert not waiting.is_alive(), "the waiting request was not answered"
    ((status, refused),) = answered
    assert status == 503, refused
    assert refused["kind"] == "infra" and "shutting down" in refused["error"], refused
    assert "not started again" in refused["error"], refused
    (project / "release-held").write_text("")
    assert server.exited() == 0
    after = serve("--no-schedule", "--max-runs", "1")
    assert after.run(queued["run_id"])["run"]["status"] == "cancelled"
    assert after.run(real["run_id"])["run"]["status"] == "success"


def test_a_server_killed_while_an_evaluation_runs_records_it_failed(project, serve):
    server = serve("--no-schedule")
    status, accepted = evaluate(
        server, ["held"], {"raw_form": {"email": "given@example.com"}}, wait=False
    )
    assert status == 202, accepted
    wait_until(lambda: (project / "held.starts").exists(), "the evaluation's step to start")
    server.kill()
    (project / "release-held").write_text("")
    after = serve("--no-schedule")
    # Every view of it agrees: failed, by the server that stopped.
    shown = after.run(accepted["run_id"])["run"]
    assert shown["status"] == "failed", shown
    assert "evaluation interrupted: the server stopped while it ran" in shown["error"]
    assert shown["outcome"]["envelope"]["kind"] == "infra", shown
    listed = after.get("/history?triggered_by=evaluation")["runs"]
    assert [(r["run_id"], r["status"]) for r in listed] == [(accepted["run_id"], "failed")]
    # It is not started again, and not in the queue.
    assert after.get("/queue")["queued"] == [] and after.get("/queue")["running"] == []
    assert len((project / "held.starts").read_text().split()) == 1


# ─── the command ─────────────────────────────────────────────────────────────


def test_the_command_evaluates_on_a_server_and_prints_as_it_does_here(project, serve, tmp_path):
    server = serve("--no-schedule")
    real_get(server)
    form = tmp_path / "form.json"
    form.write_text(json.dumps(FORM))

    # Named, from anywhere; and found by its socket, in the project.
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    for cwd, where in [(elsewhere, ["--server", server.url]), (project, ["--server=project"])]:
        done = barca(
            cwd,
            "evaluate",
            "validated",
            "normalised",
            "--given",
            "threshold=18",
            "--given",
            f"raw_form=@{form}",
            *where,
        )
        assert done.returncode == 0, done.stderr
        answer = json.loads(done.stdout)
        assert answer["status"] == "success"
        assert list(answer["values"]) == ["validated", "normalised"]
        assert answer["values"]["validated"] == REFUSED
        assert done.stdout.startswith('{\n  "run_id": ')

    # An inline value.
    done = barca(
        project,
        "evaluate",
        "--server=project",
        "validated",
        "--given",
        f"raw_form=@{form}",
        "--given",
        "threshold=5",
    )
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout)["values"] == {"validated": REAL}

    # A failed step: the answer on stdout, the step's error on stderr, exit 1.
    done = barca(
        project, "evaluate", "--server=project", "strict", "--given", 'raw_form={"email": "a@b"}'
    )
    assert done.returncode == 1, (done.stdout, done.stderr)
    assert json.loads(done.stdout)["status"] == "failed"
    assert envelope(done)["kind"] == "step_failed"

    # The server's refusal is the command's error.
    done = barca(project, "evaluate", "--server=project", "validated", "--given", "normalised={}")
    assert done.returncode == 2, (done.stdout, done.stderr)
    assert "[server] given" in envelope(done)["error"]

    # The timeout: exit 3.
    done = barca(
        project,
        "evaluate",
        "--server=project",
        "slow",
        "--given",
        'raw_form={"sleep": 60}',
        "--timeout",
        "1",
    )
    assert done.returncode == 3, (done.stdout, done.stderr)
    assert envelope(done)["kind"] == "infra" and "timeout" in envelope(done)["error"]

    # Refused before anything is sent: a table file, and a place behind the schedule.
    for args, says in [
        (["--given", "raw_form=@rows.parquet"], "JSON"),
        (["--given", "raw_form={}", "--queue", "last"], "--queue last"),
        (["--given", "raw_form={}", "--timeout", "0"], "--timeout"),
    ]:
        done = barca(project, "evaluate", "--server=project", "validated", *args)
        assert done.returncode == 2, (args, done.stdout, done.stderr)
        assert envelope(done)["kind"] == "usage"
        assert says in envelope(done)["error"], envelope(done)
    assert [r["command"] for r in server.get("/history")["runs"]] == ["get"]


def test_local_beside_a_running_server_evaluates_on_this_machine(project, serve, tmp_path):
    """`--local` in a project whose `barca serve` is running: not sent to the server, so it
    is not one of its runs, and `[server] given` (a server's rule) does not apply."""
    server = serve("--no-schedule")
    real_get(server)
    done = barca(
        project,
        "evaluate",
        "--server=project",
        "validated",
        "--given",
        "threshold=18",
        "--given",
        "raw_form=" + json.dumps(FORM),
    )
    assert done.returncode == 0, done.stderr
    assert "serve.sock" in done.stderr, done.stderr
    assert len(server.get("/history?triggered_by=evaluation")["runs"]) == 1

    done = barca(
        project,
        "evaluate",
        "validated",
        "--local",
        "--given",
        "threshold=18",
        "--given",
        'normalised={"email": "a@b", "age": 3}',
    )
    assert done.returncode == 0, done.stderr
    assert "serve.sock" not in done.stderr, done.stderr
    assert json.loads(done.stdout)["values"] == {"validated": REFUSED}
    assert len(server.get("/history?triggered_by=evaluation")["runs"]) == 1
    # The server's own results are as they were.
    assert barca(project, "get", "validated", "-o", "value").stdout.strip() != ""
    assert [r["command"] for r in server.get("/history")["runs"]] == ["get", "get"]


def test_on_this_machine_the_command_has_a_timeout_and_no_queue(project):
    done = barca(
        project,
        "evaluate",
        "slow",
        "pipeline.py",
        "--given",
        'raw_form={"sleep": 60}',
        "--timeout",
        "1",
    )
    assert done.returncode == 3, (done.stdout, done.stderr)
    assert envelope(done)["kind"] == "infra" and "timed out" in envelope(done)["error"]
    done = barca(
        project, "evaluate", "slow", "pipeline.py", "--given", "raw_form={}", "--queue", "first"
    )
    assert done.returncode == 2, (done.stdout, done.stderr)
    assert "--queue" in envelope(done)["error"]


def test_on_a_server_the_command_names_its_own_flags(project, serve):
    """What the server says of the request's fields, the command says of its flags."""
    server = serve("--no-schedule")
    done = barca(project, "evaluate", "slow", "--given", 'raw_form={"sleep": 60}', "--timeout", "1")
    assert done.returncode == 3, (done.stdout, done.stderr)
    said = envelope(done)
    text = said["error"] + (said.get("remediation") or "")
    assert said["kind"] == "infra" and "timed out after 1s (--timeout)" in text, said
    assert "timeout_seconds" not in text, said
    wait_until(lambda: server.get("/queue")["running"] == [], "the evaluation to be stopped")
    # A node given twice is refused here, before a request is sent with the last value only.
    done = barca(
        project, "evaluate", "normalised", "--given", "raw_form={}", "--given", "raw_form=1"
    )
    assert done.returncode == 2, (done.stdout, done.stderr)
    assert "'raw_form' is given twice" in envelope(done)["error"]
    # An integer the JSON would round, too.
    done = barca(project, "evaluate", "validated", "--given", f"threshold={2**70}")
    assert done.returncode == 2, (done.stdout, done.stderr)
    assert "'threshold'" in envelope(done)["error"] and str(2**70) in envelope(done)["error"]
    assert server.get("/history?triggered_by=evaluation")["runs"][1:] == []


def test_a_server_without_the_route_is_refused_before_anything_is_sent(project, tmp_path):
    """A server that reports no `capabilities.evaluate` (an older barca)."""
    import http.server
    import threading

    seen: list[str] = []

    class Old(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.path)
            body = json.dumps(
                {
                    "status": "ok",
                    "version": "0.64.2",
                    "api_version": 1,
                    "env": "default",
                    "capabilities": {"event_resume": 1},
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            seen.append(self.path)
            self.send_response(404)
            self.end_headers()

        def log_message(self, *_):
            pass

    old = http.server.HTTPServer(("127.0.0.1", 0), Old)
    threading.Thread(target=old.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{old.server_port}"
        done = barca(project, "evaluate", "validated", "--given", "raw_form={}", "--server", url)
    finally:
        old.shutdown()
    assert done.returncode == 2, (done.stdout, done.stderr)
    assert "has no `evaluate`" in envelope(done)["error"]
    assert "/evaluate" not in seen


# ─── barca.evaluate ──────────────────────────────────────────────────────────


@pytest.fixture()
def api(project, monkeypatch):
    for name in [n for n in os.environ if n.startswith(helpers.SCRUB)]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("BARCA_POOL_SIZE", "2")
    monkeypatch.chdir(project)
    return barca_api


def test_the_python_function_evaluates_here(project, api):
    assert barca(project, "get", "validated", "pipeline.py").returncode == 0
    given = {"threshold": 18, "raw_form": FORM}
    assert api.evaluate("validated", "pipeline.py", given=given) == REFUSED
    assert api.evaluate(["validated"], "pipeline.py", given=given) == {"validated": REFUSED}
    several = api.evaluate(["normalised", "validated"], "pipeline.py", given=given)
    assert several == {"normalised": {"email": "ada@example.com", "age": 10}, "validated": REFUSED}
    assert api.get("validated", "pipeline.py") == REAL

    with pytest.raises(api.BarcaError) as failed:
        api.evaluate("strict", "pipeline.py", given={"raw_form": {"email": "a@b"}})
    assert failed.value.kind == "step_failed"
    with pytest.raises(api.BarcaError) as refused:
        api.evaluate("threshold", "pipeline.py", given=given)
    assert refused.value.kind == "usage"
    with pytest.raises(api.BarcaError) as late:
        api.evaluate("slow", "pipeline.py", given={"raw_form": {"sleep": 60}}, timeout=1)
    assert late.value.kind == "infra"
    with pytest.raises(ValueError):
        api.evaluate("validated", "pipeline.py", given={"raw_form": float("nan")})
    with pytest.raises(ValueError):
        api.evaluate("validated", "pipeline.py", given={})


def test_configured_evaluation_and_local_override(tmp_path, serve, api, monkeypatch):
    server = serve("--no-schedule")
    client = tmp_path / "client"
    client.mkdir()
    monkeypatch.chdir(client)
    monkeypatch.setenv("BARCA_SERVER", server.url)
    given = {"threshold": 18, "raw_form": FORM}
    assert api.evaluate("validated", given=given) == REFUSED
    (client / "pipeline.py").write_text(
        "from barca import asset\n"
        "@asset\ndef raw_form(): return {}\n"
        "@asset\ndef threshold(): return 0\n"
        "@asset(inputs={'raw_form': raw_form, 'threshold': threshold})\n"
        "def validated(raw_form, threshold): return 'local' if raw_form['age'] < threshold else 'ok'\n"
    )
    assert api.evaluate("validated", given=given, server=False) == "local"
    for flags, deployed in [((), True), (("--local",), False)]:
        listing = barca(client, "list", "--json", *flags, BARCA_SERVER=server.url)
        assert listing.returncode == 0, listing.stderr
        assert ("normalised" in listing.stdout) == deployed
    args = (
        "evaluate",
        "validated",
        "--given",
        "threshold=18",
        "--given",
        f"raw_form={json.dumps(FORM)}",
    )
    for flags, expected in [((), REFUSED), (("--local",), "local")]:
        done = barca(client, *args, *flags, BARCA_SERVER=server.url)
        assert done.returncode == 0, done.stderr
        assert json.loads(done.stdout)["values"]["validated"] == expected


def test_the_python_function_evaluates_on_a_server(project, serve, api, tmp_path):
    server = serve("--no-schedule")
    real_get(server)
    given = {"threshold": 18, "raw_form": FORM}
    assert api.evaluate("validated", given=given, server=server.url) == REFUSED
    assert api.evaluate(["validated"], given=given, server=server.url) == {"validated": REFUSED}
    assert api.evaluate("validated", given={**given, "threshold": 5}, server=server.url) == REAL

    with pytest.raises(api.BarcaError) as failed:
        api.evaluate("strict", given={"raw_form": {"email": "a@b"}}, server=server.url)
    assert failed.value.kind == "step_failed"
    # A node the server does not let a request give.
    with pytest.raises(api.BarcaError) as refused:
        api.evaluate("validated", given={"normalised": {}}, server=server.url)
    assert refused.value.kind == "usage"
    assert "[server] given" in str(refused.value)
    with pytest.raises(api.BarcaError) as first:
        api.evaluate("validated", given=given, server=server.url, queue="first")
    assert first.value.kind == "usage"
