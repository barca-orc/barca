"""A view reads the result for the current code and inputs, not the newest one (#1388).

`barca sql` resolves each current key of a partitioned asset at the run hash the cache-aware
prediction gives it (the result `barca get` reuses), and falls back to the key's latest
successful result only when it has none there, saying how many keys on stderr. An
unpartitioned asset is read the same way, and so is a view resolved by a server
(`GET /sql/views`). `POST /sql/query` reads no result view: barca's tables are history.
"""

import json
import subprocess
import sys

import pytest

from .helpers import barca, clean_env
from .test_server_ledger import Team, get

pytest.importorskip("duckdb")

SOURCE = """from barca import asset, partitions


@asset(cutoff=False)
def scale() -> dict:
    return {"by": BY}


@asset(inputs={"scale": scale})
def total(scale: dict) -> list[dict]:
    return [{"x": scale["by"]}]


@asset(inputs={"scale": scale}, partitions={"k": partitions(KEYS)})
def part(scale: dict, k: str) -> list[dict]:
    return [{"k": k, "x": scale["by"]}]
"""

KEYS = ["k1", "k2", "k3"]
SUM = "select sum(x) as s, count(*) as n from part"


def source(by, keys=KEYS, template=SOURCE):
    return template.replace("BY", str(by)).replace("KEYS", repr(keys))


def write(root, by, keys=KEYS, file="pipeline.py"):
    (root / file).write_text(source(by, keys))


def ENV():
    return clean_env(scrub=("BARCA_", "AWS_", "AZURE_", "GOOGLE_", "FSSPEC_"))


def cli(root, *args, window=None):
    env = ENV()
    if window is not None:
        env["BARCA_TEST_PREDICT_WINDOW"] = window
    return barca(root, *args, "--json", env=env)


def ok(proc):
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def notes(proc):
    return [line for line in proc.stderr.splitlines() if line.startswith("barca: ")]


@pytest.fixture()
def proj(tmp_path):
    (tmp_path / "barca.toml").touch()
    return tmp_path


def test_a_view_follows_the_code_back_to_results_that_are_cached(proj):
    """The issue's outline: A, B, back to A. `get` reports every key cached, and SQL shows
    A's results, though B's are the newest."""
    write(proj, 1)
    assert ok(cli(proj, "get", "part"))["steps_executed"] == 4
    assert ok(cli(proj, "sql", SUM))["rows"] == [{"s": 3, "n": 3}]
    write(proj, 10)
    assert ok(cli(proj, "get", "part"))["steps_executed"] == 4
    assert ok(cli(proj, "sql", SUM))["rows"] == [{"s": 30, "n": 3}]

    write(proj, 1)
    assert ok(cli(proj, "get", "part"))["steps_executed"] == 0
    back = cli(proj, "sql", SUM)
    assert ok(back)["rows"] == [{"s": 3, "n": 3}]
    assert notes(back) == []
    # Every statement of a file, and a query that lists the views, read the same results.
    (proj / "q.sql").write_text(f"{SUM};\nselect x from part order by k;\n")
    script = ok(cli(proj, "sql", "-f", "q.sql"))
    assert script["statements"][0]["rows"] == [{"s": 3, "n": 3}]
    assert script["statements"][1]["rows"] == [{"x": 1}] * 3
    listing = "select (select sum(x) from part) as s, count(*) as views from (show tables)"
    assert ok(cli(proj, "sql", listing))["rows"][0]["s"] == 3
    # And back again.
    write(proj, 10)
    assert ok(cli(proj, "sql", SUM))["rows"] == [{"s": 30, "n": 3}]


def test_keys_with_no_result_for_the_current_code_fall_back_with_one_count(proj):
    write(proj, 1)
    ok(cli(proj, "get", "part"))
    # Version B computed for one key only.
    write(proj, 10)
    assert ok(cli(proj, "get", "part", "--partition", "k=k2"))["steps_executed"] == 2
    mixed = cli(proj, "sql", "select k, x from part order by k")
    assert ok(mixed)["rows"] == [{"k": "k1", "x": 1}, {"k": "k2", "x": 10}, {"k": "k3", "x": 1}]
    assert notes(mixed) == [
        "barca: 'part': 2 of the 3 keys in the view have no result for the current code and "
        "inputs (stale): the view shows the latest successful result of each. Run `barca get "
        "part` to refresh them."
    ]

    # Code no result was computed with: every key falls back to its latest success, which is
    # B's for k2 and A's for the others. One line, whatever the number of keys.
    write(proj, 100)
    none = cli(proj, "sql", "select k, x from part order by k")
    assert ok(none)["rows"] == ok(mixed)["rows"]
    assert len(notes(none)) == 1 and "'part': 3 of the 3 keys in the view have no" in none.stderr

    # A current key that never ran has no row; the keys beside it are B's again.
    write(proj, 10, keys=[*KEYS, "k4"])
    added = cli(proj, "sql", "select k, x from part order by k")
    assert ok(added)["rows"] == ok(mixed)["rows"]
    assert notes(added) == [
        "barca: 'part': 2 of the 3 keys in the view have no result for the current code and "
        "inputs (stale): the view shows the latest successful result of each. Run `barca get "
        "part` to refresh them.",
        "barca: 'part': 1 of its 4 current keys has no result and is not in the view. Run "
        "`barca get part` to compute them.",
    ]
    ok(cli(proj, "get", "part"))
    fresh = cli(proj, "sql", SUM)
    assert ok(fresh)["rows"] == [{"s": 40, "n": 4}] and notes(fresh) == []


DERIVED = """from barca import asset, partitions_from


@asset(cutoff=False)
def scale() -> dict:
    return {"by": BY}


@asset
def names() -> list:
    return ["k1", "k2", "k3", "k4", "k5"]


@asset(cutoff=False, inputs={"scale": scale}, partitions={"k": partitions_from(names)})
def part(scale: dict, k: str) -> list[dict]:
    return [{"k": k, "x": scale["by"]}]


@asset(inputs={"part": part}, partitions={"k": partitions_from(names)})
def twice(part: list[dict], k: str) -> list[dict]:
    return [{"k": k, "x": 2 * part[0]["x"]}]
"""


@pytest.mark.parametrize("window", ["0", "2", None])
def test_keys_read_from_a_source_are_read_by_run_hash_held_or_by_window(proj, window):
    """`partitions_from` keys are decided a window at a time, or every key held (`0`): the
    run hashes SQL reads the keys at are the same, down a chain of partitioned assets."""
    both = "select (select sum(x) from part) as part, (select sum(x) from twice) as twice"

    def sql(query=both):
        return cli(proj, "sql", query, window=window)

    (proj / "pipeline.py").write_text(DERIVED.replace("BY", "1"))
    ok(cli(proj, "get", "twice"))
    (proj / "pipeline.py").write_text(DERIVED.replace("BY", "10"))
    ok(cli(proj, "get", "twice"))
    assert ok(sql())["rows"] == [{"part": 50, "twice": 100}]
    (proj / "pipeline.py").write_text(DERIVED.replace("BY", "1"))
    back = sql()
    assert ok(back)["rows"] == [{"part": 5, "twice": 10}]
    assert notes(back) == []
    # A third version computed for one key: that key is its own, the others fall back.
    (proj / "pipeline.py").write_text(DERIVED.replace("BY", "100"))
    ok(cli(proj, "get", "twice", "--partition", "k=k3"))
    mixed = sql("select k, x from twice order by k")
    assert [row["x"] for row in ok(mixed)["rows"]] == [20, 20, 200, 20, 20]
    assert len(notes(mixed)) == 1
    assert "'twice': 4 of the 5 keys in the view have no result" in mixed.stderr


def test_a_refreshed_key_is_read_at_its_new_result(proj):
    """A refresh invalidates the result it replaces at the same run hash, as for `get`."""
    timed = "import time\n" + SOURCE.replace('"x": scale["by"]}]\n', '"x": time.time_ns()}]\n')
    assert "time.time_ns()" in timed
    (proj / "pipeline.py").write_text(source(1, template=timed))
    ok(cli(proj, "get", "part"))
    query = "select k, x from part order by k"
    before = ok(cli(proj, "sql", query))["rows"]
    ok(cli(proj, "get", "part", "--refresh", "part[k=k1]"))
    refreshed = cli(proj, "sql", query)
    after = ok(refreshed)["rows"]
    assert after[0]["x"] > before[0]["x"] and after[1:] == before[1:]
    assert notes(refreshed) == []


def test_an_unpartitioned_asset_is_read_at_the_current_code_too(proj):
    write(proj, 1)
    ok(cli(proj, "get", "total"))
    write(proj, 10)
    ok(cli(proj, "get", "total"))
    write(proj, 1)
    back = cli(proj, "sql", "select x from total")
    assert ok(back)["rows"] == [{"x": 1}] and notes(back) == []
    # No result for this code: the last one, with the stale note.
    write(proj, 100)
    stale = cli(proj, "sql", "select x from total")
    assert ok(stale)["rows"] == [{"x": 10}]
    assert len(notes(stale)) == 1 and "barca: 'total' is stale" in stale.stderr


def test_a_partitioned_task_is_read_at_its_latest_successful_results(proj):
    """A task always runs: its view is what it last returned, for each key too."""
    task = SOURCE.replace('@asset(inputs={"scale": scale}, partitions', "@task(partitions")
    task = task.replace("def part(scale: dict, k: str)", "def part(k: str)")
    task = task.replace('"k": k, "x": scale["by"]}]\n', '"k": k, "x": BY}]\n')
    task = task.replace("import asset, partitions", "import asset, partitions, task")
    assert "@task(partitions" in task and "def part(k: str)" in task and '"x": BY}' in task
    for by in (1, 10):
        (proj / "pipeline.py").write_text(source(by, template=task))
        ok(cli(proj, "run", "part"))
    (proj / "pipeline.py").write_text(source(1, template=task))
    back = cli(proj, "sql", SUM)
    assert ok(back)["rows"] == [{"s": 30, "n": 3}]
    assert "no result for the current code" not in back.stderr


def test_views_resolved_by_a_server_follow_its_deployed_code(tmp_path):
    """`GET /sql/views`: the server reads each key at the run hash its deployed code gives it.
    `POST /sql/query` answers over barca's tables only, which hold every result of both
    versions; it reads no result view."""
    team = Team(tmp_path)
    try:

        def deploy(by):
            team.server.stop()
            for root in (team.server_root, team.a, team.b):
                write(root, by)
            team.start()

        deploy(1)
        get(team.a, "part")
        deploy(10)
        get(team.a, "part")
        assert ok(cli(team.b, "sql", SUM))["rows"] == [{"s": 30, "n": 3}]

        deploy(1)
        back = cli(team.b, "sql", SUM)
        assert ok(back)["rows"] == [{"s": 3, "n": 3}]
        assert notes(back) == []
        # The laptop that computed both reads the same from its own records.
        assert ok(cli(team.a, "sql", SUM, "--local"))["rows"] == [{"s": 3, "n": 3}]

        # barca's tables, answered by the server: every recorded result, not a view of them.
        history = cli(
            team.b,
            "sql",
            "select count(*) as results, count(distinct run_hash) as hashes "
            "from barca.materializations where node_id like '%:part[%'",
        )
        assert ok(history)["rows"] == [{"results": 6, "hashes": 6}]

        # Code the server has no result for: the latest of each key, and one count.
        deploy(100)
        none = cli(team.b, "sql", SUM)
        assert ok(none)["rows"] == [{"s": 30, "n": 3}]
        assert ok(none)["view_notes"] == [note("part", 3, 0, 3)]
        assert [n for n in notes(none) if "'part'" in n] == [
            "barca: 'part': 3 of the 3 keys in the view have no result for the current code "
            "and inputs (stale): the view shows the latest successful result of each. Run "
            "`barca get part` to refresh them."
        ]
    finally:
        team.stop()


def note(view, fallback, absent, current):
    return {"view": view, "fallback_keys": fallback, "absent_keys": absent, "current_keys": current}


def test_the_json_document_says_which_views_fell_back(proj):
    """stderr is not what a script reads (`barca.sql()` drops it): `view_notes` has the counts."""
    write(proj, 1)
    ok(cli(proj, "get", "part", "total"))
    assert ok(cli(proj, "sql", SUM))["view_notes"] == []
    write(proj, 10, keys=[*KEYS, "k4"])
    ok(cli(proj, "get", "part", "--partition", "k=k2"))
    mixed = ok(cli(proj, "sql", SUM))
    assert mixed["rows"] == [{"s": 12, "n": 3}]
    assert mixed["view_notes"] == [note("part", 2, 1, 4)]
    # A query that names no partitioned asset says nothing, and a stale unpartitioned asset
    # is on stderr only.
    assert ok(cli(proj, "sql", "select 1 as one"))["view_notes"] == []
    stale = cli(proj, "sql", "select x from total")
    assert ok(stale)["view_notes"] == [] and "barca: 'total' is stale" in stale.stderr
    # A file of statements has them once, for the whole file.
    (proj / "q.sql").write_text(f"{SUM};\nselect 1 as one;\n")
    script = ok(cli(proj, "sql", "-f", "q.sql"))
    assert script["view_notes"] == [note("part", 2, 1, 4)]
    assert all("view_notes" not in statement for statement in script["statements"])
    # The Python API returns the document, `view_notes` included.
    code = f"import barca, json; print(json.dumps(barca.sql({SUM!r})['view_notes']))"
    out = subprocess.run(
        [sys.executable, "-c", code], cwd=proj, env=ENV(), capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout) == [note("part", 2, 1, 4)]


def dry_run(root, target="part"):
    plan = ok(cli(root, "get", target, "--dry-run"))
    return {step["id"].split(":")[-1]: step for step in plan["steps"]}


def test_a_result_gc_evicted_is_not_what_a_key_is_read_at(proj):
    """A, B, `barca gc`, back to A: A's results are recorded at the current run hashes and
    their files are gone. The keys fall back to B's, as they did when a view read the newest
    result (0.63.9); the view read A's and the query failed on the missing pack."""
    write(proj, 1)
    ok(cli(proj, "get", "part"))
    write(proj, 10)
    ok(cli(proj, "get", "part"))
    ok(cli(proj, "gc", "--max-size", "off"))
    # B's results are packed and not evicted: read at their run hashes, with no note.
    kept = cli(proj, "sql", SUM)
    assert ok(kept)["rows"] == [{"s": 30, "n": 3}]
    assert ok(kept)["view_notes"] == [] and notes(kept) == []
    write(proj, 1)
    step = dry_run(proj)["part"]
    assert (step["reason"], step["partitions"]["will_run"]) == ("evicted", 3)
    back = cli(proj, "sql", "select k, x from part order by k")
    assert [row["x"] for row in ok(back)["rows"]] == [10, 10, 10]
    assert ok(back)["view_notes"] == [note("part", 3, 0, 3)]
    assert notes(back) == [
        "barca: 'part': 3 of the 3 keys in the view have no result for the current code and "
        "inputs (stale): the view shows the latest successful result of each. Run `barca get "
        "part` to refresh them."
    ]
    # A query that lists the views reads the same.
    listing = "select (select sum(x) from part) as s, count(*) as views from (show tables)"
    assert ok(cli(proj, "sql", listing))["rows"][0]["s"] == 30
    # Recomputed, the keys are A's again.
    ok(cli(proj, "get", "part"))
    fresh = cli(proj, "sql", SUM)
    assert ok(fresh)["rows"] == [{"s": 3, "n": 3}] and ok(fresh)["view_notes"] == []


def test_a_key_whose_results_were_all_evicted_has_no_row(proj):
    """Without an artifact store nothing brings an evicted result back: the key is counted
    with those that have no result, and a node with no key left has no view."""
    write(proj, 1)
    ok(cli(proj, "get", "part"))
    ok(cli(proj, "gc", "--max-size", "1B"))
    gone = cli(proj, "sql", SUM)
    assert gone.returncode == 2 and "'part' has no result yet" in gone.stderr
    ok(cli(proj, "get", "part", "--partition", "k=k2"))
    one = cli(proj, "sql", SUM)
    assert ok(one)["rows"] == [{"s": 1, "n": 1}]
    assert ok(one)["view_notes"] == [note("part", 0, 2, 3)]
    assert notes(one) == [
        "barca: 'part': 2 of its 3 current keys have no result and are not in the view. Run "
        "`barca get part` to compute them."
    ]


@pytest.mark.parametrize("listing", [False, True])
def test_a_result_whose_file_is_gone_is_not_what_a_key_is_read_at(proj, listing):
    """A, B, back to A, and the file of one of A's results deleted: the dry run says that key
    runs (`artifact_missing`), and the view reads its latest result, B's. A query that lists
    the views looks for the files of the views it names too."""
    write(proj, 1)
    ok(cli(proj, "get", "part"))
    write(proj, 10)
    ok(cli(proj, "get", "part"))
    write(proj, 1)
    path = barca(proj, "get", "part", "--partition", "k=k1", "-o", "path", env=ENV())
    assert path.returncode == 0, path.stderr
    (proj / path.stdout.strip()).unlink()
    step = dry_run(proj)["part"]
    assert (step["reason"], step["partitions"]["will_run"]) == ("artifact_missing", 1)
    query = "select k, x from part order by k"
    if listing:
        query = "select k, x from part where (select count(*) from (show tables)) > 0 order by k"
    back = cli(proj, "sql", query)
    assert [row["x"] for row in ok(back)["rows"]] == [10, 1, 1]
    assert ok(back)["view_notes"] == [note("part", 1, 0, 3)]
    assert len(notes(back)) == 1
    assert "'part': 1 of the 3 keys in the view has no result" in back.stderr


@pytest.mark.parametrize("window", ["0", "2", None])
def test_keys_read_from_a_source_fall_back_when_their_file_is_gone(proj, window):
    """The same for `partitions_from` keys, every key held or decided by window."""
    for by in (1, 10, 1):
        (proj / "pipeline.py").write_text(DERIVED.replace("BY", str(by)))
        if by != 1 or not (proj / ".barca").exists():
            ok(cli(proj, "get", "twice"))
    for key in ("k2", "k4"):
        path = barca(proj, "get", "twice", "--partition", f"k={key}", "-o", "path", env=ENV())
        assert path.returncode == 0, path.stderr
        (proj / path.stdout.strip()).unlink()
    back = cli(proj, "sql", "select k, x from twice order by k", window=window)
    assert [row["x"] for row in ok(back)["rows"]] == [2, 20, 2, 20, 2]
    assert ok(back)["view_notes"] == [note("twice", 2, 0, 5)]


SENSED = """from barca import partitions, sensor


@sensor(partitions={"k": partitions(["k1", "k2"])})
def feed(k: str) -> list[dict]:
    return [{"k": k, "x": BY}]
"""


def test_a_partitioned_sensor_is_read_at_its_latest_results(proj):
    """A sensor's keys are not read by run hash: the view is their latest results. A sensor
    always runs, so the view always has the stale line, and never a count."""
    stale = ["barca: 'feed' is stale (its code or inputs changed since it ran): the view shows "
             "its last result. Run `barca get feed` to refresh it."]  # fmt: skip
    for by in (1, 10):
        (proj / "pipeline.py").write_text(SENSED.replace("BY", str(by)))
        ok(cli(proj, "get", "feed"))
    same = cli(proj, "sql", "select sum(x) as s from feed")
    assert ok(same)["rows"] == [{"s": 20}] and notes(same) == stale
    (proj / "pipeline.py").write_text(SENSED.replace("BY", "1"))
    back = cli(proj, "sql", "select sum(x) as s from feed")
    assert ok(back)["rows"] == [{"s": 20}] and ok(back)["view_notes"] == []
    assert notes(back) == stale
