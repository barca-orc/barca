"""`barca sql` decides and opens only the views a query names (#1220).

A query that names its views is answered from the status of those nodes' upstream cones and
a DuckDB that holds those views alone; a query that can list the views (`show tables`, the
catalog), reads `barca.nodes`, or fails, is answered over every node as before. Both must
say the same thing, in every state of the project, and nothing is remembered between two
calls: each one reads the files, the metadata DB and the artifacts as they are.

`/* show */` in a query forces the every-view path (the word is enough,
`barca_service::sql::lists_views`), which is how these tests compare the two.
"""

import json
import textwrap
from pathlib import Path

import pytest

from .helpers import barca, clean_env

pytest.importorskip("duckdb")

PIPELINE = """
from barca import Manual, asset, collect, partitions, partitions_from, sensor, task


@asset
def plain() -> list:
    return [{"x": 1}, {"x": 2}]


@asset(inputs={"p": plain})
def down(p: list) -> list:
    return [{"n": len(p)}]


@asset
def names() -> list:
    return ["a", "b", "c"]


@asset(partitions={"k": partitions_from(names)})
def part(k: str) -> list:
    return [{"k": k}]


@asset(inputs={"up": part}, partitions={"k": partitions_from(part)})
def part2(k: str, up: list) -> list:
    return [{"k": k, "n": len(up)}]


@asset(inputs={"xs": collect(part2)})
def total(xs: list) -> list:
    return [{"n": len(xs)}]


@asset(partitions={"k": partitions(["x", "y"])})
def lit(k: str) -> list:
    return [{"k": k}]


@asset
def blob() -> set:
    return {1}


@asset
def never() -> list:
    return [{"x": 1}]


@asset(inputs={"p": plain}, freshness=Manual)
def held(p: list) -> list:
    return [{"n": len(p)}]


@asset(inputs={"h": held})
def below(h: list) -> list:
    return [{"n": h[0]["n"]}]


@sensor
def tick() -> list:
    return [{"v": 1}]


@task(inputs={"t": total})
def check(t: list) -> dict:
    return {"ok": bool(t)}
"""

# Every view, a join, barca's tables, and each way a query fails.
QUERIES = [
    "select * from plain order by x",
    "select * from down",
    "select * from names",
    "select partition, k from part order by k",
    "select partition, k, n from part2 order by k",
    "select * from total",
    "select partition, k from lit order by k",
    "select * from held",
    "select * from below",
    "select * from tick",
    "select * from check",
    "select p.x, d.n from plain p cross join down d order by p.x",
    "select count(*) as n from PLAIN",
    "select 1 as one",
    "select count(*) as n from barca.materializations where status = 'success'",
    "select * from blob",
    "select * from never",
    "select * from nowhere",
    "select * from plian",
    "select nope from plain",
    "selec 1",
]


def cli(root: Path, *args: str, trace: bool = False):
    env = clean_env(scrub=("BARCA_", "AWS_", "AZURE_", "GOOGLE_", "FSSPEC_"))
    if trace:
        env["BARCA_TRACE_TIMING"] = "1"
    return barca(root, *args, "--json", env=env)


def sql(root: Path, query: str, *, trace: bool = False):
    return cli(root, "sql", query, trace=trace)


def said(proc) -> tuple[int, str, str]:
    """What a call answered: its exit code, its document and what stderr said."""
    return proc.returncode, proc.stdout, proc.stderr


def same(root: Path, query: str):
    """Run `query` over the views it names and over every view: one answer. Returns it."""
    named = sql(root, query)
    every = sql(root, f"/* show */ {query}")
    assert said(named) == said(every), query
    return named


def rows(proc) -> list:
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)["rows"]


def write(root: Path, source: str = PIPELINE) -> None:
    (root / "barca.toml").touch()
    (root / "pipeline.py").write_text(textwrap.dedent(source))


def get(root: Path, *targets: str) -> None:
    for target in targets:
        done = cli(root, "get", target)
        assert done.returncode == 0, done.stderr


@pytest.fixture
def proj(tmp_path: Path) -> Path:
    write(tmp_path)
    get(tmp_path, "down", "total", "lit", "blob", "tick")
    first = cli(tmp_path, "get", "held", "--refresh", "held")
    assert first.returncode == 0, first.stderr
    get(tmp_path, "below")
    done = cli(tmp_path, "run", "check")
    assert done.returncode == 0, done.stderr
    return tmp_path


def test_the_named_views_and_every_view_answer_alike_in_every_state(proj):
    for query in QUERIES:
        same(proj, query)

    # A changed file: `plain` and what reads it are stale, `held` is read as it is.
    write(proj, PIPELINE.replace('[{"x": 1}, {"x": 2}]', '[{"x": 1}, {"x": 2}, {"x": 3}]'))
    for query in QUERIES:
        same(proj, query)

    # A changed key source: the keys of `part` and `part2` are not known until it runs.
    write(proj, PIPELINE.replace('["a", "b", "c"]', '["a", "c", "d"]'))
    for query in QUERIES:
        same(proj, query)

    # New results.
    get(proj, "down", "total")
    for query in QUERIES:
        same(proj, query)

    # Artifacts that are gone from the disk.
    for name in ("plain", "part"):
        gone = next((proj / ".barca").rglob(f"*{name}*/**/*.json"))
        gone.unlink()
    for query in QUERIES:
        same(proj, query)


def test_a_changed_file_is_seen_by_the_next_call(proj):
    assert rows(same(proj, "select * from plain order by x")) == [{"x": 1}, {"x": 2}]
    write(proj, PIPELINE.replace('[{"x": 1}, {"x": 2}]', '[{"x": 9}]'))
    stale = same(proj, "select * from plain order by x")
    assert rows(stale) == [{"x": 1}, {"x": 2}]
    assert "'plain' is stale" in stale.stderr
    # What reads it is stale with it.
    assert "'down' is stale" in same(proj, "select * from down").stderr
    # Back as it was: current again, and no note.
    write(proj)
    assert "stale" not in same(proj, "select * from plain").stderr


def test_a_new_result_is_seen_by_the_next_call(proj):
    assert rows(sql(proj, "select * from down")) == [{"n": 2}]
    write(proj, PIPELINE.replace('[{"x": 1}, {"x": 2}]', '[{"x": 9}]'))
    get(proj, "down")
    fresh = same(proj, "select * from plain")
    assert rows(fresh) == [{"x": 9}] and "stale" not in fresh.stderr
    assert rows(same(proj, "select * from down")) == [{"n": 1}]


def test_a_changed_key_source_is_seen_by_the_next_call(proj):
    query = "select k from part2 order by k"
    assert rows(same(proj, query)) == [{"k": "a"}, {"k": "b"}, {"k": "c"}]
    write(proj, PIPELINE.replace('["a", "b", "c"]', '["a", "c", "d"]'))
    # The source must run before the current keys are known: no view, not the old keys.
    refused = same(proj, query)
    assert refused.returncode == 2, refused.stdout
    assert "has no current partition view" in refused.stderr
    assert "names" in refused.stderr
    # A view with literal keys is not held back by it.
    assert rows(same(proj, "select k from lit order by k")) == [{"k": "x"}, {"k": "y"}]
    # Once the source ran, the removed key is out and the new one has no row until it runs.
    get(proj, "names")
    assert rows(same(proj, query)) == [{"k": "a"}, {"k": "c"}]
    get(proj, "part2")
    assert rows(same(proj, query)) == [{"k": "a"}, {"k": "c"}, {"k": "d"}]


def test_an_artifact_gone_from_the_disk_is_seen_by_the_next_call(proj):
    assert rows(sql(proj, "select * from plain order by x")) == [{"x": 1}, {"x": 2}]
    artifact = next((proj / ".barca").rglob("*plain*/**/*.json"))
    artifact.unlink()
    # The old rows are not answered from anywhere: the file is read by every call.
    gone = same(proj, "select * from plain")
    assert gone.returncode == 2, gone.stdout
    assert "'plain' cannot be queried" in gone.stderr
    # Computed again, it is a view again.
    get(proj, "plain")
    assert rows(same(proj, "select * from plain order by x")) == [{"x": 1}, {"x": 2}]
    # One key of a partitioned asset.
    key = next(p for p in (proj / ".barca").rglob("*lit*/**/*.json"))
    key.unlink()
    assert same(proj, "select k from lit").returncode == 2


def test_a_query_over_named_views_decides_only_those(proj):
    """The trace of a call says which path answered it."""

    def every(query: str) -> bool:
        return "sql: every view" in sql(proj, query, trace=True).stderr

    assert not every("select * from plain")
    assert not every("select * from part2 p join lit l using (k)")
    assert not every("select 1")
    assert not every("select count(*) from barca.runs")
    assert not every("describe plain")
    # A named node without a result is an error that reads no other view.
    assert not every("select * from never")
    # What lists the views, or reads every node's status, is given every view.
    assert every("show tables")
    assert every("describe")
    assert every("select table_name from information_schema.tables")
    assert every("select view_name from duckdb_views()")
    assert every("select name, state from barca.nodes")
    # An error lists the views there are.
    assert every("select * from nowhere")
    assert every("select nope from plain")


def test_listing_queries_see_every_view(proj):
    shown = {r["name"] for r in rows(sql(proj, "show tables"))}
    # `blob` is a pickle and `never` has no result: neither is a view.
    views = {"plain", "down", "names", "part", "part2", "total", "lit", "held", "below", "tick"}
    assert views | {"check"} <= shown
    assert not {"blob", "never"} & shown
    listed = rows(
        sql(proj, "select table_name from information_schema.tables where table_schema = 'main'")
    )
    assert views <= {r["table_name"] for r in listed}
    unknown = sql(proj, "select * from nowhere")
    assert unknown.returncode == 2
    for name in views:
        assert name in unknown.stderr


def test_views_named_by_id_when_two_nodes_share_a_name(tmp_path):
    write(tmp_path)
    (tmp_path / "other.py").write_text(
        textwrap.dedent(
            """
            from barca import asset


            @asset
            def plain() -> list:
                return [{"y": 5}]
            """
        )
    )
    get(tmp_path, "pipeline.py:plain", "other.py:plain")
    for query in (
        'select * from "pipeline.py:plain" order by x',
        'select * from "other.py:plain"',
        "select * from plain",
        "select 1 as one",
    ):
        same(tmp_path, query)
    by_id = sql(tmp_path, 'select * from "other.py:plain"')
    assert rows(by_id) == [{"y": 5}]
    assert "several nodes are named 'plain'" in by_id.stderr
