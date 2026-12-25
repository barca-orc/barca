"""`barca.resolutions` in `barca sql`: the result every step and partition key of the runs a
query names resolved to (#1387). Its rows are the `key` lines of `barca history RUN_ID --keys
--json` with the run's id, and only the runs the query writes as strings are loaded."""

import importlib.util
import json
import sqlite3
import subprocess

import pytest
from barca.api import _find_binary

from .helpers import QUICK, RUN, clean_env

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("duckdb") is None, reason="barca sql needs duckdb"
)

PIPELINE = """\
from barca import asset, partitions


@asset()
def upstream():
    return "VERSION"


@asset(partitions={"key": partitions(["k00", "k01", "k02", "k03", "k04", "k05"])}, inputs={"upstream": upstream})
def scored(key, upstream):
    return {"key": key, "from": upstream}
"""

COLUMNS = [
    "run_id",
    "node_id",
    "node",
    "partition",
    "status",
    "run_hash",
    "artifact",
    "format",
    "size_bytes",
    "content_hash",
    "computed_by",
    "computed_at",
    "exact",
]


def write(project, version, pipeline=PIPELINE):
    (project / "pipeline.py").write_text(pipeline.replace("VERSION", version))
    (project / "barca.toml").write_text("")


def barca(project, *args, timeout=RUN, check=True):
    done = subprocess.run(
        [_find_binary(), *args],
        cwd=project,
        env=clean_env(BARCA_POOL_SIZE="2"),
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check:
        assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
    return done


def get(project, *args):
    return json.loads(barca(project, "get", "scored", "pipeline.py", "--json", *args).stdout)


def history(project, run_id):
    """`history RUN_ID --keys --json`: the run line, and the key lines as rows of the table
    (the run's id in place of `type`), in the command's order."""
    out = barca(project, "history", run_id, "--keys", "--json", timeout=QUICK).stdout
    lines = [json.loads(line) for line in out.splitlines()]
    keys = []
    for line in lines:
        if line["type"] == "key":
            del line["type"]
            keys.append({"run_id": run_id, **line})
    return lines[0], keys


def sql(project, query, *args, check=True):
    done = barca(project, "sql", query, "--json", "--all", *args, check=check)
    return (json.loads(done.stdout) if done.returncode == 0 else None), done


def table(project, *run_ids):
    """Every row of `barca.resolutions` for `run_ids`, and the document's notes by run."""
    listed = ", ".join(f"'{run_id}'" for run_id in run_ids)
    doc, done = sql(
        project,
        f"select * from barca.resolutions where run_id in ({listed}) order by run_id, node_id",
    )
    assert doc["columns"] == COLUMNS
    return doc["rows"], {note["run_id"]: note for note in doc["resolution_notes"]}, done.stderr


def ordered(rows):
    return sorted(rows, key=lambda row: (row["run_id"], row["node_id"]))


def execute(project, statement, *values):
    with sqlite3.connect(project / ".barca" / "metadata.db") as conn:
        return conn.execute(statement, values).fetchall()


def test_two_runs_compare_in_sql_by_the_results_each_read(tmp_path):
    """The comparison of #1387: version A, version B, back to A with every key cached. The
    last run and the one before it read different results of every step, which a join of
    `barca.materializations` by run id cannot say (the last run wrote no row)."""
    write(tmp_path, "A")
    first = get(tmp_path)["run_id"]
    write(tmp_path, "B")
    second = get(tmp_path)["run_id"]
    write(tmp_path, "A")
    back = get(tmp_path)
    assert back["steps_executed"] == 0, back
    third = back["run_id"]

    # Each run's rows are its `key` lines, value for value.
    for run_id in (first, second, third):
        run, lines = history(tmp_path, run_id)
        assert run["recorded"] is True and len(lines) == 7
        rows, notes, stderr = table(tmp_path, run_id)
        assert rows == ordered(lines)
        assert notes == {
            run_id: {
                "run_id": run_id,
                "status": "success",
                "recorded": True,
                "reason": None,
                "rows": 7,
                "unknown_keys": 0,
                "inexact_keys": 0,
            }
        }
        assert "barca.resolutions" not in stderr
    # Several runs in one query: the rows of each.
    rows, notes, _ = table(tmp_path, second, third)
    assert rows == ordered(history(tmp_path, second)[1] + history(tmp_path, third)[1])
    assert list(notes) == [second, third]

    # The comparison, in one query.
    doc, _ = sql(
        tmp_path,
        "select node_id, b.status as b_status, a.status as a_status, b.artifact as b_artifact, "
        "a.artifact as a_artifact, a.computed_by from barca.resolutions b join "
        f"barca.resolutions a using (node_id) where b.run_id = '{second}' and "
        f"a.run_id = '{third}' and a.run_hash <> b.run_hash order by node_id",
    )
    assert doc["total"] == 7
    for row in doc["rows"]:
        assert (row["b_status"], row["a_status"]) == ("computed", "cached")
        assert row["computed_by"] == first
        before = json.loads((tmp_path / row["b_artifact"]).read_text())
        after = json.loads((tmp_path / row["a_artifact"]).read_text())
        assert before in ("B", {"key": row["node_id"][-4:-1], "from": "B"})
        assert after in ("A", {"key": row["node_id"][-4:-1], "from": "A"})
    # What the report fell back to: no row of the last run in the results table.
    doc, _ = sql(
        tmp_path, f"select count(*) as n from barca.materializations where run_id = '{third}'"
    )
    assert doc["rows"] == [{"n": 0}] and doc["resolution_notes"] == []
    # A join with the runs table: the run ids are strings of the query all the same.
    doc, _ = sql(
        tmp_path,
        "select r.run_id, r.steps_cached, count(*) as n from barca.runs r join "
        f"barca.resolutions k using (run_id) where r.run_id in ('{first}', '{third}') "
        "group by all order by r.steps_cached",
    )
    assert doc["rows"] == [
        {"run_id": first, "steps_cached": 0, "n": 7},
        {"run_id": third, "steps_cached": 7, "n": 7},
    ]


def test_every_status_is_the_history_line_and_a_run_that_recorded_nothing_has_no_row(tmp_path):
    write(tmp_path, "A")
    first = get(tmp_path)["run_id"]
    warm = get(tmp_path)["run_id"]

    # `unknown`: a key the warm run had whose result is no longer in the history.
    execute(tmp_path, "DELETE FROM materializations WHERE node_id = 'pipeline.py:scored[key=k02]'")
    _, lines = history(tmp_path, warm)
    statuses = {line["node_id"]: line["status"] for line in lines}
    assert statuses["pipeline.py:scored[key=k02]"] == "unknown"
    assert set(statuses.values()) == {"cached", "unknown"}
    rows, notes, stderr = table(tmp_path, warm)
    assert rows == ordered(lines)
    assert (notes[warm]["rows"], notes[warm]["unknown_keys"], notes[warm]["inexact_keys"]) == (
        7,
        1,
        0,
    )
    assert f"of the 7 rows of run {warm}, 1 with status `unknown`" in stderr

    # `exact` false: a run that recorded only how many keys the node had, and another number
    # of keys have a result (a record of a kind runs before the key sets wrote). The first
    # run resolved as the warm one did and shares its record.
    execute(
        tmp_path,
        "UPDATE resolution_sets SET body = ? WHERE digest = "
        "(SELECT resolution_set FROM runs WHERE run_id = ?)",
        json.dumps({"v": 1, "nodes": {"pipeline.py:scored": {"keys": 3}}}),
        warm,
    )
    _, lines = history(tmp_path, warm)
    assert lines and all(line["exact"] is False for line in lines)
    rows, notes, stderr = table(tmp_path, warm)
    assert rows == ordered(lines)
    assert notes[warm]["inexact_keys"] == len(lines) == notes[warm]["rows"]
    assert "with `exact` false" in stderr

    # `computed`, and `skipped` (a task that had no work), as the command lists them.
    (tmp_path / "pipeline.py").write_text(
        PIPELINE.replace("VERSION", "A")
        + "\n\nfrom barca import Skip, task\n\n\n@task()\ndef idle():\n    raise Skip('no work')\n"
    )
    idle = json.loads(barca(tmp_path, "run", "idle", "pipeline.py", "--json").stdout)["run_id"]
    for run_id, status in ((first, "computed"), (idle, "skipped")):
        _, lines = history(tmp_path, run_id)
        assert status in {line["status"] for line in lines}
        rows, notes, _ = table(tmp_path, run_id)
        assert rows == ordered(lines) and notes[run_id]["recorded"] is True

    # `failed`: a run that failed recorded nothing of its cached keys. The command lists the
    # steps it computed; the table has no row for it and says so, on stderr and in the JSON.
    failing = PIPELINE.replace(
        'return {"key": key, "from": upstream}',
        'if key == "k04":\n        raise ValueError("no")\n    return {"key": key}',
    )
    write(tmp_path, "C", failing)
    done = barca(tmp_path, "get", "scored", "pipeline.py", "--json", check=False)
    assert done.returncode == 1, done.stdout[-2000:] + done.stderr[-2000:]
    failed = execute(tmp_path, "SELECT run_id FROM runs ORDER BY id DESC LIMIT 1")[0][0]
    run, lines = history(tmp_path, failed)
    assert run["recorded"] is False and "failed" in {line["status"] for line in lines}
    rows, notes, stderr = table(tmp_path, failed)
    assert rows == []
    assert notes[failed] == {
        "run_id": failed,
        "status": "failed",
        "recorded": False,
        "reason": "run_not_successful",
        "rows": 0,
        "unknown_keys": 0,
        "inexact_keys": 0,
    }
    assert f"barca.resolutions has no row for run {failed} (failed)" in stderr
    # Beside a recorded run: that run's rows, and both runs in the notes.
    rows, notes, _ = table(tmp_path, first, failed)
    assert rows == ordered(history(tmp_path, first)[1]) and rows
    assert (notes[first]["recorded"], notes[failed]["recorded"]) == (True, False)


def test_a_query_that_names_no_run_is_a_usage_error_and_loads_nothing(tmp_path):
    write(tmp_path, "A")
    run_id = get(tmp_path)["run_id"]

    def refused(query, *args):
        doc, done = sql(tmp_path, query, *args, check=False)
        assert done.returncode == 2 and doc is None, done.stdout[-2000:] + done.stderr[-2000:]
        return json.loads(done.stderr.strip().splitlines()[-1])

    for query in (
        "select * from barca.resolutions",
        "select count(*) from barca.resolutions where status = 'cached'",
        "select * from barca.resolutions where run_id = 'nope'",
        "select * from barca.resolutions where run_id in (select run_id from barca.runs)",
    ):
        error = refused(query)
        assert error["kind"] == "usage"
        assert "barca.resolutions holds the runs the query names" in error["error"]
        assert "where run_id in ('<run id>'" in error["error"]
    # With a server the table is not read: said before the server is asked for anything.
    error = refused(
        f"select * from barca.resolutions where run_id = '{run_id}'",
        "--server",
        "http://127.0.0.1:9",
    )
    assert "this machine's metadata database" in error["error"] and "--local" in error["error"]

    # Listing and describing the table read no row, so they name no run.
    doc, _ = sql(tmp_path, "show tables")
    assert {"name": "barca.resolutions"} in doc["rows"] and doc["resolution_notes"] == []
    doc, _ = sql(tmp_path, "describe barca.resolutions")
    assert [row["column_name"] for row in doc["rows"]] == COLUMNS
    # The table is `barca.resolutions`: the bare name is a view's, and there is none.
    error = refused(f"select * from resolutions where run_id = '{run_id}'")
    assert "no view named 'resolutions'" in error["error"]

    # A file of statements: the runs of every statement, noted once for the file.
    (tmp_path / "compare.sql").write_text(
        "select 1 as one;\n"
        f"select count(*) as n from barca.resolutions where run_id = '{run_id}';\n"
    )
    done = barca(tmp_path, "sql", "-f", "compare.sql", "--json")
    doc = json.loads(done.stdout)
    assert doc["statements"][1]["rows"] == [{"n": 7}]
    assert [note["run_id"] for note in doc["resolution_notes"]] == [run_id]


def test_a_node_named_resolutions_is_its_view(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset\n\n\n@asset()\ndef resolutions():\n    return [{'n': 1}]\n"
    )
    run_id = json.loads(barca(tmp_path, "get", "resolutions", "pipeline.py", "--json").stdout)[
        "run_id"
    ]
    doc, _ = sql(tmp_path, "select * from resolutions")
    assert doc["rows"] == [{"n": 1}] and doc["resolution_notes"] == []
    doc, _ = sql(
        tmp_path,
        f"select status, v.n from barca.resolutions, resolutions v where run_id = '{run_id}'",
    )
    assert doc["rows"] == [{"status": "computed", "n": 1}]
