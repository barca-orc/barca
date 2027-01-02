"""`sort_by=` on a step without `batch=` (#1294): a returned table is stored sorted by the
declared columns, so the same rows give the same bytes whatever order the step returned them
in. Without it a table is stored as returned. Owner: specs/behavior/execution.md."""

import hashlib
import json
import os
import subprocess
from pathlib import Path

import pytest

from barca.api import _find_binary

KINDS = ["duckdb", "arrow", "polars", "lazy", "pandas"]


def barca(project: Path, *args: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "BARCA_REMOTE": "off"}
    return subprocess.run(
        [_find_binary(), *args], cwd=project, env=env, capture_output=True, text=True
    )


def get(project: Path, *args: str) -> dict:
    proc = barca(project, "get", "pipeline.py", "--sinks", "declared", "--json", *args)
    assert proc.returncode == 0, proc.stderr
    return {**json.loads(proc.stdout), "stderr": proc.stderr}


def step(result: dict, name: str) -> dict:
    return next(s for s in result["steps"] if s["id"] == f"pipeline.py:{name}")


def artifact(project: Path, name: str) -> Path:
    files = [p for p in (project / ".barca/artifacts" / f"pipeline.py--{name}").rglob("*.*")]
    assert len(files) == 1, files
    return files[0]


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# One query, returned as each kind of table barca stores as parquet. `ORDER BY random()` puts
# the rows in another order on every call (the same code and inputs): what a threaded
# aggregate does some of the time happens here every time.
SHUFFLED = '''
import duckdb
import polars as pl
from barca import asset, sink

duckdb.sql("SET threads=4")
ROWS = """
    SELECT g AS id, count(*) AS n, sum(i) AS total, 'r' || g AS label
    FROM (SELECT i, i % 5000 AS g FROM range(200000) t(i)) GROUP BY g ORDER BY random()
"""


def rows(kind):
    relation = duckdb.sql(ROWS)
    if kind == "duckdb":
        return relation
    if kind == "pandas":
        return relation.df()
    table = relation.to_arrow_table()
    if kind == "arrow":
        return table
    frame = pl.from_arrow(table)
    return frame.lazy() if kind == "lazy" else frame

DECLARED
@asset
def unsorted():
    return rows("duckdb")
'''

DECLARED = """
@asset(sort_by=["id"], cutoff=True)
def sorted_KIND():
    return rows("KIND")
sink("out/KIND.parquet", asset=sorted_KIND)


@asset(inputs={"table": sorted_KIND})
def reads_KIND(table: duckdb.DuckDBPyRelation) -> int:
    return table.count("*").fetchall()[0][0]

"""


def test_the_same_rows_in_another_order_give_the_same_bytes_20_times(tmp_path):
    """Every kind of table, shuffled on each of 20 recomputes: with `sort_by=` the artifact,
    its sink and its digest never change, nothing warns, and what reads the `cutoff=True` asset
    stays cached. The same query without `sort_by=` writes other bytes (what every one of
    these steps did before #1294, where the argument was ignored without `batch=`)."""
    import pyarrow.parquet as pq

    (tmp_path / "barca.toml").write_text("")
    declared = "".join(DECLARED.replace("KIND", kind) for kind in KINDS)
    (tmp_path / "pipeline.py").write_text(SHUFFLED.replace("DECLARED", declared))
    first = get(tmp_path)
    assert first["status"] == "success", first
    before = {kind: digest(artifact(tmp_path, f"sorted_{kind}")) for kind in KINDS}
    unsorted = {digest(artifact(tmp_path, "unsorted"))}
    for kind in KINDS:
        ids = pq.read_table(artifact(tmp_path, f"sorted_{kind}")).column("id").to_pylist()
        assert ids == list(range(5000)), kind
        assert digest(tmp_path / f"out/{kind}.parquet") == before[kind], kind
    changed = 0
    producers = ",".join(["unsorted", *(f"sorted_{kind}" for kind in KINDS)])
    for _ in range(20):
        again = get(tmp_path, "--refresh", producers)
        for kind in KINDS:
            produced = step(again, f"sorted_{kind}")
            assert produced["status"] == "ran", produced
            assert "bytes_changed" not in produced, (kind, again["stderr"])
            assert digest(artifact(tmp_path, f"sorted_{kind}")) == before[kind], kind
            assert digest(tmp_path / f"out/{kind}.parquet") == before[kind], kind
            # The producer ran and wrote the bytes it wrote before: its reader is not run.
            assert step(again, f"reads_{kind}")["status"] == "cached", (kind, again)
        unsorted.add(digest(artifact(tmp_path, "unsorted")))
        changed += bool(step(again, "unsorted").get("bytes_changed"))
        assert again["stderr"].count("produced different bytes") == int(
            bool(step(again, "unsorted").get("bytes_changed"))
        ), again["stderr"]
    # The control: the same rows as returned are other bytes on (nearly) every run.
    assert len(unsorted) > 10 and changed > 10, (len(unsorted), changed)


EDGES = '''
import duckdb
import pyarrow as pa
import polars as pl
from barca import asset

duckdb.sql("SET threads=4")
# Nulls, NaN, strings that differ only in case or accents, a list, a struct and repeated rows.
ROWS = """
    SELECT * FROM (
        SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE i % 50 END AS k,
               CASE WHEN i % 11 = 0 THEN 'nan'::DOUBLE WHEN i % 13 = 0 THEN NULL
                    ELSE (i % 97) / 7.0 END AS f,
               CASE i % 5 WHEN 0 THEN 'a' WHEN 1 THEN 'A' WHEN 2 THEN 'é' WHEN 3 THEN 'e'
                    ELSE NULL END || (i % 3)::VARCHAR AS s,
               NESTED
        FROM range(3000) t(i)
        UNION ALL SELECT 1, 1.5, 'dup', DUP FROM range(40)
    ) ORDER BY random()
"""
NESTED = "[i % 4, i % 3] AS l, {'a': i % 6, 'b': 'x' || (i % 2)} AS st"
DUP = "[1, 2], {'a': 1, 'b': 'x'}"


@asset(sort_by=["k", "f", "s", "l", "st"])
def relation():
    return duckdb.sql(ROWS.replace("NESTED", NESTED).replace("DUP", DUP))


@asset(sort_by=["k", "f", "s", "l", "st"], serializer="csv")
def relation_csv():
    return duckdb.sql(ROWS.replace("NESTED", NESTED).replace("DUP", DUP))


def flat():
    return duckdb.sql(ROWS.replace("NESTED", "i % 4 AS l, i % 6 AS st").replace("DUP", "1, 1"))


@asset(sort_by=["k", "f", "s", "l", "st"])
def arrow():
    return flat().to_arrow_table()


@asset(sort_by=["k", "f", "s", "l", "st"])
def polars():
    return pl.from_arrow(flat().to_arrow_table())


@asset(sort_by=["k", "f", "s", "l", "st"])
def pandas():
    return flat().df()
'''


def test_nulls_nan_strings_nested_values_and_repeated_rows_sort_to_the_same_bytes(tmp_path):
    """Sorted by every column, a shuffled table with NULLs, NaN, case and accent variants,
    list and struct columns and 40 identical rows is the same file on every recompute."""
    import pyarrow.parquet as pq

    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(EDGES)
    names = ["relation", "relation_csv", "arrow", "polars", "pandas"]
    assert get(tmp_path)["status"] == "success"
    before = {name: digest(artifact(tmp_path, name)) for name in names}
    for _ in range(5):
        again = get(tmp_path, "--refresh-all")
        assert "produced different bytes" not in again["stderr"], again["stderr"]
        assert {name: digest(artifact(tmp_path, name)) for name in names} == before
    for name in ("relation", "arrow", "polars", "pandas"):
        table = pq.read_table(artifact(tmp_path, name))
        assert table.num_rows == 3040
        k = table.column("k").to_pylist()
        present = [v for v in k if v is not None]
        # Ascending with nulls last, and within one k NaN after every number and NULL last.
        assert present == sorted(present) and k[len(present) :] == [None] * (len(k) - len(present))
        f = [v for kv, v in zip(k, table.column("f").to_pylist()) if kv == 1]
        numbers = [v for v in f if v is not None and v == v]
        nan = [v for v in f if v is not None and v != v]
        assert numbers == sorted(numbers), name
        assert f == [*numbers, *nan, *[None] * (len(f) - len(numbers) - len(nan))], name


ORDERED = """
import duckdb
from barca import asset, partitions, sink

QUERY = "SELECT i AS n, (i * 7) % 10 AS m, 'd' || (i % 3) AS day FROM range(30) t(i)"


@asset
def as_returned():
    return duckdb.sql(QUERY + " ORDER BY m DESC, n DESC")


@asset(sort_by=["m", "n"])
def declared():
    return duckdb.sql(QUERY + " ORDER BY m DESC, n DESC")
sink("out/declared.csv", asset=declared)
sink("out/declared.parquet", asset=declared)
sink("out/by_day/", partition_by=["day"], asset=declared)


@asset(sort_by=["n"])
def a_list():
    return [3, 1, 2]


@asset(sort_by=["n"])
def a_dict():
    return {"n": [3, 1, 2], "b": 1, "a": 2}


@asset(partitions={"day": partitions(["d0", "d1", "d2"])}, sort_by=["m", "n"])
def per_key(day: str):
    return duckdb.sql(QUERY + " ORDER BY random()").filter(f"day = '{day}'")


@asset(inputs={"declared": declared, "as_returned": as_returned})
def reader(declared: duckdb.DuckDBPyRelation, as_returned: duckdb.DuckDBPyRelation) -> dict:
    return {"declared": declared.fetchall()[:3], "as_returned": as_returned.fetchall()[:3]}
"""


def test_sort_by_orders_the_table_and_nothing_else(tmp_path):
    """The declared order replaces the step's own; a step that declares none keeps the order
    it returned (an `ORDER BY ... DESC` is stored descending); a list and a dict are stored as
    returned; each key of a partitioned step is sorted; the sinks hold the sorted rows; and
    a step that reads the artifact as a relation gets the rows in the stored order."""
    import pyarrow.parquet as pq

    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(ORDERED)
    result = get(tmp_path)
    assert result["status"] == "success", result

    def pairs(path: Path) -> list:
        table = pq.read_table(path)
        return list(zip(table.column("m").to_pylist(), table.column("n").to_pylist()))

    returned = pairs(artifact(tmp_path, "as_returned"))
    assert returned == sorted(returned, reverse=True) and len(returned) == 30
    declared = pairs(artifact(tmp_path, "declared"))
    assert declared == sorted(returned)
    assert (tmp_path / "out/declared.parquet").read_bytes() == artifact(
        tmp_path, "declared"
    ).read_bytes()
    lines = (tmp_path / "out/declared.csv").read_text().splitlines()
    assert lines[0] == "n,m,day"
    assert [(int(m), int(n)) for n, m, _ in (line.split(",") for line in lines[1:])] == declared
    by_day = sorted((tmp_path / "out/by_day").rglob("*.parquet"))
    assert len(by_day) == 3 and sum(pq.read_table(p).num_rows for p in by_day) == 30

    assert json.loads(artifact(tmp_path, "a_list").read_text()) == [3, 1, 2]
    assert list(json.loads(artifact(tmp_path, "a_dict").read_text())) == ["n", "b", "a"]

    keys = sorted((tmp_path / ".barca/artifacts/pipeline.py--per_key").rglob("*.parquet"))
    assert len(keys) == 3
    for path in keys:
        rows = pairs(path)
        assert rows == sorted(rows) and len(rows) == 10

    read = json.loads(artifact(tmp_path, "reader").read_text())
    assert [tuple(row[1::-1]) for row in read["declared"]] == declared[:3]
    assert [tuple(row[1::-1]) for row in read["as_returned"]] == returned[:3]

    # `sort_by=` is part of the run hash: changing it runs the step again, once.
    edited = ORDERED.replace('sort_by=["m", "n"])\ndef dec', 'sort_by=["n"])\ndef dec')
    assert edited != ORDERED
    (tmp_path / "pipeline.py").write_text(edited)
    again = get(tmp_path)
    assert step(again, "declared")["status"] == "ran", again
    assert step(again, "as_returned")["status"] == "cached", again
    # Its file sink is a copy of the new artifact (the old run hash's file is still on disk).
    assert [n for _, n in pairs(tmp_path / "out/declared.parquet")] == list(range(30))
    assert step(get(tmp_path), "declared")["status"] == "cached"


@pytest.mark.parametrize(
    ("returns", "said"),
    [
        ('duckdb.sql("SELECT 1 AS a")', "sort_by= names the column nope"),
        ('duckdb.sql("SELECT 1 AS a").to_arrow_table()', "sort_by= names the column nope"),
        ('duckdb.sql("SELECT 1 AS a").df()', "sort_by= names the column nope"),
    ],
)
def test_a_column_the_table_does_not_have_fails_the_step(tmp_path, returns, said):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(
        "import duckdb\nfrom barca import asset\n\n\n"
        f'@asset(sort_by=["nope"])\ndef rows():\n    return {returns}\n'
    )
    proc = barca(tmp_path, "get", "pipeline.py", "--sinks", "declared", "--json")
    assert proc.returncode == 1, proc.stderr
    assert said in proc.stderr and "(its columns: a)" in proc.stderr, proc.stderr
    assert not list((tmp_path / ".barca/artifacts").rglob("*.parquet"))


def test_an_arrow_column_arrow_cannot_sort_fails_the_step_and_says_which(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(
        "import pyarrow as pa\nfrom barca import asset\n\n\n"
        '@asset(sort_by=["l"])\ndef rows():\n    return pa.table({"l": [[2], [1]]})\n'
    )
    proc = barca(tmp_path, "get", "pipeline.py", "--sinks", "declared", "--json")
    assert proc.returncode == 1, proc.stderr
    assert "sort_by= cannot sort this pyarrow table by l" in proc.stderr, proc.stderr
