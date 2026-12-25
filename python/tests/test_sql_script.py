"""`barca sql -f FILE`: the statements of a file, in order, in one process and one DuckDB.

One document for the file, one entry per statement that ran; the first statement that fails
ends the command with that query's exit code, after what ran is printed.
"""

import json
import subprocess
import textwrap
from pathlib import Path

import pytest

from .helpers import _find_binary, barca, clean_env

pytest.importorskip("duckdb")

PIPELINE = """
from barca import asset, partitions


@asset
def orders() -> list:
    return [{"region": "amer", "amount": 70}, {"region": "emea", "amount": 12}]


@asset(partitions={"k": partitions(["x", "y"])})
def weekly(k: str) -> list:
    return [{"k": k}]


@asset
def never() -> list:
    return [{"x": 1}]
"""


def cli(root: Path, *args: str, stdin: str | None = None):
    env = clean_env(scrub=("BARCA_", "AWS_", "AZURE_", "GOOGLE_", "FSSPEC_"))
    if stdin is None:
        return barca(root, *args, env=env)
    return subprocess.run(
        [_find_binary(), *args], cwd=root, env=env, input=stdin, capture_output=True, text=True
    )


@pytest.fixture
def proj(tmp_path: Path) -> Path:
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(textwrap.dedent(PIPELINE))
    for target in ("orders", "weekly"):
        done = cli(tmp_path, "get", target, "--json")
        assert done.returncode == 0, done.stderr
    return tmp_path


def script(root: Path, text: str, *args: str):
    (root / "queries.sql").write_text(textwrap.dedent(text))
    return cli(root, "sql", "-f", "queries.sql", "--json", *args)


def envelope(proc) -> dict:
    return json.loads(proc.stderr.strip().splitlines()[-1])


def test_the_statements_run_in_order_in_one_database(proj):
    proc = script(
        proj,
        """
        -- a comment; with a semicolon
        create temp table big as select region from orders where amount > 50;
        select count(*) as n from big;
        select ';' as s, k from weekly order by k;
        set threads = 2;
        """,
    )
    assert proc.returncode == 0, proc.stderr
    doc = json.loads(proc.stdout)
    assert list(doc) == [
        "error",
        "failed",
        "resolution_notes",
        "statements",
        "statements_total",
        "view_notes",
    ]
    assert doc["statements_total"] == 4 and doc["failed"] is None and doc["error"] is None
    made, counted, keys, setting = doc["statements"]
    assert made["statement"].endswith(
        "create temp table big as select region from orders where amount > 50"
    )
    assert counted == {
        "statement": "select count(*) as n from big",
        "columns": ["n"],
        "rows": [{"n": 1}],
        "total": 1,
        "truncated": False,
    }
    assert keys["rows"] == [{"s": ";", "k": "x"}, {"s": ";", "k": "y"}]
    # No rows; DuckDB 2 gives such a statement one column all the same (`Success`).
    assert setting["rows"] == [] and setting["total"] == 0 and not setting["truncated"]


def test_the_first_failing_statement_ends_the_file(proj):
    proc = script(
        proj,
        """
        select count(*) as n from orders;
        select * from nowhere;
        copy (select 1) to 'never-written.csv';
        """,
    )
    assert proc.returncode == 2, proc.stderr
    doc = json.loads(proc.stdout)
    assert doc["statements_total"] == 3 and doc["failed"] == 1
    assert [s["statement"] for s in doc["statements"]] == [
        "select count(*) as n from orders",
        "select * from nowhere",
    ]
    assert doc["statements"][0]["rows"] == [{"n": 2}]
    assert doc["statements"][1]["error"] == doc["error"]
    assert doc["error"].startswith("no view named 'nowhere'")
    # The statement after it did not run.
    assert not (proj / "never-written.csv").exists()
    # stderr carries the same error, as for that query alone.
    failed = envelope(proc)
    assert failed["kind"] == "usage" and failed["code"] == 2
    assert doc["error"] == failed["error"]
    assert failed["error"] == "no view named 'nowhere'"
    alone = cli(proj, "sql", "select * from nowhere", "--json")
    assert envelope(alone) == failed


def test_a_node_without_a_result_fails_its_statement(proj):
    proc = script(proj, "select 1 as one; select * from never; select 2 as two")
    assert proc.returncode == 2
    doc = json.loads(proc.stdout)
    assert doc["failed"] == 1 and len(doc["statements"]) == 2
    assert "'never' has no result yet" in doc["error"]
    assert "barca get never" in envelope(proc)["remediation"]


def test_a_file_that_is_not_sql_runs_nothing(proj):
    proc = script(proj, "copy (select 1) to 'never-written.csv'; selec 2;")
    assert proc.returncode == 2
    doc = json.loads(proc.stdout)
    assert doc["statements"] == [] and doc["statements_total"] == 0 and doc["failed"] is None
    assert "syntax error" in doc["error"].lower()
    assert not (proj / "never-written.csv").exists()


def test_an_empty_file_is_no_statement(proj):
    proc = script(proj, "-- nothing\n")
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == {
        "error": None,
        "failed": None,
        "resolution_notes": [],
        "statements": [],
        "statements_total": 0,
        "view_notes": [],
    }


def test_the_limit_is_per_statement(proj):
    proc = script(proj, "select * from range(5); select * from range(2)", "--limit", "3")
    assert proc.returncode == 0, proc.stderr
    first, second = json.loads(proc.stdout)["statements"]
    assert (first["total"], first["truncated"], len(first["rows"])) == (5, True, 3)
    assert "hint" in first
    assert (second["total"], second["truncated"], len(second["rows"])) == (2, False, 2)


def test_a_listing_statement_gives_the_file_every_view(proj):
    proc = script(proj, "show tables; select count(*) as n from weekly")
    assert proc.returncode == 0, proc.stderr
    shown, counted = json.loads(proc.stdout)["statements"]
    assert {"orders", "weekly"} <= {r["name"] for r in shown["rows"]}
    assert counted["rows"] == [{"n": 2}]


def test_positionals_are_python_files_and_the_file_is_read_where_typed(proj):
    (proj / "sub").mkdir()
    (proj / "sub" / "q.sql").write_text("select count(*) as n from orders")
    proc = cli(proj / "sub", "sql", "-f", "q.sql", "../pipeline.py", "--json")
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["statements"][0]["rows"] == [{"n": 2}]
    # A file that defines no such node: the view does not exist there.
    (proj / "other.py").write_text(
        "from barca import asset\n\n\n@asset\ndef lone() -> int:\n    return 1\n"
    )
    scoped = cli(proj, "sql", "-f", "sub/q.sql", "other.py", "--json")
    assert scoped.returncode == 2
    assert "no view named 'orders'" in scoped.stderr


def test_the_statements_can_come_from_stdin(proj):
    proc = cli(proj, "sql", "-f", "-", "--json", stdin="select 1 as a; select 2 as b")
    assert proc.returncode == 0, proc.stderr
    assert [s["rows"] for s in json.loads(proc.stdout)["statements"]] == [[{"a": 1}], [{"b": 2}]]


def test_a_file_that_cannot_be_read_is_a_usage_error(proj):
    proc = cli(proj, "sql", "-f", "missing.sql", "--json")
    assert proc.returncode == 2
    assert "cannot read the SQL file missing.sql" in envelope(proc)["error"]
    neither = cli(proj, "sql", "--json")
    assert neither.returncode == 2


def test_tables_name_each_statement(proj):
    (proj / "queries.sql").write_text(
        "select count(*) as n from orders;\nselect k from weekly order by k;\nselect * from nowhere;\nselect 1"
    )
    proc = cli(proj, "sql", "-f", "queries.sql", "--pretty")
    assert proc.returncode == 2
    assert proc.stdout.splitlines() == [
        "-- 1/4: select count(*) as n from orders",
        "n",
        "2",
        "",
        "-- 2/4: select k from weekly order by k",
        "k",
        "x",
        "y",
    ]
    assert (
        "barca: statement 3 of 4 failed, and the 1 after it did not run: select * from nowhere"
        in proc.stderr
    )
