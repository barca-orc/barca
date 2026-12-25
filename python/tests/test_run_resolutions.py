"""`barca history RUN_ID --keys`: which stored result each step and partition key of a run
resolved to, computed or cached (#1387), without a row per cache hit."""

import gzip
import importlib.util
import json
import sqlite3
import subprocess

from barca.api import _find_binary

from .helpers import QUICK, RUN, clean_env

PIPELINE = """\
from barca import asset, partitions


@asset()
def upstream():
    return "VERSION"


@asset(partitions={"key": partitions(["k00", "k01", "k02", "k03", "k04", "k05", "k06", "k07", "k08", "k09", "k10", "k11"])}, inputs={"upstream": upstream})
def scored(key, upstream):
    return {"key": key, "from": upstream}
"""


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


def keys(project, run_id, *args):
    """The lines of `history RUN_ID --keys --json`: the run's, the keys' and the nodes'."""
    out = barca(project, "history", run_id, "--keys", "--json", *args, timeout=QUICK).stdout
    lines = [json.loads(line) for line in out.splitlines()]
    assert lines[0]["type"] == "run" and lines[0]["run_id"] == run_id
    return (
        lines[0],
        {line["node_id"]: line for line in lines if line["type"] == "key"},
        {line["node"]: line for line in lines if line["type"] == "node"},
    )


def rows(project, sql):
    with sqlite3.connect(project / ".barca" / "metadata.db") as conn:
        return conn.execute(sql).fetchall()


def test_a_run_back_on_earlier_code_lists_the_results_it_read_not_the_newest(tmp_path):
    """The comparison of #1387: version A, version B, back to A with every key cached. The
    last run resolved to A's results, and the newest result of every key is B's."""
    write(tmp_path, "A")
    first = get(tmp_path)
    assert first["steps_executed"] == 13
    write(tmp_path, "B")
    second = get(tmp_path)
    assert second["steps_executed"] == 13
    write(tmp_path, "A")
    third = get(tmp_path)
    assert third["steps_executed"] == 0, third

    _, a, a_nodes = keys(tmp_path, first["run_id"])
    _, b, _ = keys(tmp_path, second["run_id"])
    run, back, nodes = keys(tmp_path, third["run_id"])
    assert run["recorded"] is True
    assert len(back) == 13 and set(back) == set(a) == set(b)
    for step, line in back.items():
        assert a[step]["status"] == b[step]["status"] == "computed"
        assert line["status"] == "cached", line
        assert line["computed_by"] == first["run_id"]
        assert (line["run_hash"], line["artifact"]) == (a[step]["run_hash"], a[step]["artifact"])
        assert line["artifact"] != b[step]["artifact"]
        value = json.loads((tmp_path / line["artifact"]).read_text())
        assert value in ("A", {"key": (line["partition"] or "").removeprefix("key="), "from": "A"})
    assert nodes["pipeline.py:scored"] == {
        "type": "node",
        "node": "pipeline.py:scored",
        "partitioned": True,
        "keys": "recorded",
        "expected": 12,
        "listed": 12,
        "computed": 0,
        "cached": 12,
        "skipped": 0,
        "failed": 0,
        "unknown": 0,
        "exact": True,
    }
    assert all(line["exact"] is True for line in back.values())
    assert a_nodes["pipeline.py:scored"]["computed"] == 12
    assert nodes["pipeline.py:upstream"]["keys"] == "single"

    # The fallback the report describes: the newest result of each key is B's.
    newest = dict(
        rows(
            tmp_path,
            "SELECT node_id, artifact_path FROM materializations WHERE id IN "
            "(SELECT MAX(id) FROM materializations WHERE status = 'success' GROUP BY node_id)",
        )
    )
    assert all(newest[step] == b[step]["artifact"] for step in back)

    # A fourth run, proven fresh without deciding a key, resolved alike: it adds no row of
    # its own, and shares the third run's set.
    before = rows(tmp_path, "SELECT count(*) FROM materializations")
    fourth = get(tmp_path)
    assert fourth["steps_executed"] == 0
    _, again, again_nodes = keys(tmp_path, fourth["run_id"])
    assert {s: (line["status"], line["artifact"]) for s, line in again.items()} == {
        s: (line["status"], line["artifact"]) for s, line in back.items()
    }
    assert again_nodes["pipeline.py:scored"]["exact"] is True
    assert rows(tmp_path, "SELECT count(*) FROM materializations") == before
    sets = rows(
        tmp_path,
        "SELECT resolution_set FROM runs WHERE run_id IN "
        f"('{third['run_id']}', '{fourth['run_id']}')",
    )
    assert len(sets) == 2 and len(set(sets)) == 1 and sets[0][0]

    # The manual's comparison (`barca docs cache`): two runs' lines, joined in `barca sql`.
    if importlib.util.find_spec("duckdb") is None:
        return
    for name, run_id in (("a", second["run_id"]), ("b", third["run_id"])):
        out = barca(tmp_path, "history", run_id, "--keys", "--json", timeout=QUICK).stdout
        (tmp_path / f"{name}.ndjson.gz").write_bytes(gzip.compress(out.encode()))
    joined = json.loads(
        barca(
            tmp_path,
            "sql",
            "select node_id, a.status as was, b.status as now, a.artifact <> b.artifact as differs "
            "from read_json_auto('a.ndjson.gz') a join read_json_auto('b.ndjson.gz') b "
            "using (node_id) where a.type = 'key' order by node_id",
            "pipeline.py",
            "--json",
        ).stdout
    )
    assert [(r["was"], r["now"], r["differs"]) for r in joined["rows"]] == [
        ("computed", "cached", True)
    ] * 13, joined


def test_a_warm_run_lists_the_key_it_computed_and_the_keys_it_did_not(tmp_path):
    pipeline = """\
import json
from pathlib import Path
from barca import asset, partitions_from, sensor


@sensor()
def source():
    return json.loads(Path("values.json").read_text())


@asset(partitions={"key": partitions_from(source)})
def doubled(key, source):
    return source * 2
"""
    (tmp_path / "pipeline.py").write_text(pipeline)
    (tmp_path / "barca.toml").write_text("")
    values = {f"k{i}": i for i in range(8)}
    (tmp_path / "values.json").write_text(json.dumps(values))
    target = ("get", "doubled", "pipeline.py", "--json")
    first = json.loads(barca(tmp_path, *target).stdout)
    values["k3"] = 30
    (tmp_path / "values.json").write_text(json.dumps(values))
    second = json.loads(barca(tmp_path, *target).stdout)

    run, lines, nodes = keys(tmp_path, second["run_id"], "--node", "doubled")
    assert run["recorded"] is True
    assert {line["partition"]: line["status"] for line in lines.values()} == {
        f"key={key}": "computed" if key == "k3" else "cached" for key in values
    }
    assert all(
        line["computed_by"] == (second if line["partition"] == "key=k3" else first)["run_id"]
        for line in lines.values()
    )
    changed = lines["pipeline.py:doubled[key=k3]"]["artifact"]
    assert json.loads((tmp_path / changed).read_text()) == 60
    assert list(nodes) == ["pipeline.py:doubled"]
    assert nodes["pipeline.py:doubled"]["exact"] is True
    # One row for the key computed and one for the sensor: none for the seven cache hits.
    assert rows(
        tmp_path, f"SELECT count(*) FROM materializations WHERE run_id = '{second['run_id']}'"
    ) == [(2,)]

    # A key that has left the partitions keeps its last result in the history. The run that
    # follows recorded the seven keys it had: they are what is listed, exactly.
    del values["k5"]
    (tmp_path / "values.json").write_text(json.dumps(values))
    third = json.loads(barca(tmp_path, *target).stdout)
    _, lines, nodes = keys(tmp_path, third["run_id"], "--node", "pipeline.py:doubled")
    assert {line["partition"] for line in lines.values()} == {f"key={key}" for key in values}
    assert {line["status"] for line in lines.values()} == {"cached"}
    node = nodes["pipeline.py:doubled"]
    assert (node["keys"], node["expected"], node["listed"], node["exact"]) == (
        "recorded",
        7,
        7,
        True,
    )
    # The run before it is still listed with the key it had.
    _, lines, nodes = keys(tmp_path, second["run_id"], "--node", "doubled")
    assert "pipeline.py:doubled[key=k5]" in lines and nodes["pipeline.py:doubled"]["listed"] == 8
    # The keys are stored once for the runs that had the same ones: two sets for three runs.
    assert rows(tmp_path, "SELECT count(*) FROM key_sets") == [(2,)]


NONDETERMINISTIC = """\
import time

from barca import asset, partitions


@asset()
def upstream():
    return "VERSION"


@asset(partitions={"key": partitions([KEYS])}, inputs={"upstream": upstream})
def scored(key, upstream):
    return {"key": key, "from": upstream, "at": time.time_ns()}
"""


def nondeterministic(project, version, *names):
    listed = ", ".join(f'"{name}"' for name in names)
    write(project, version, NONDETERMINISTIC.replace("KEYS", listed))


def test_a_later_refresh_does_not_change_what_an_earlier_run_is_listed_with(tmp_path):
    """A step whose output differs every time it runs. A run back on earlier code reads the
    first run's results; a refresh then computes the same run hashes again, with other bytes.
    The earlier run is still listed with what it read (#1402, review)."""
    names = ("k0", "k1", "k2")
    nondeterministic(tmp_path, "A", *names)
    first = get(tmp_path)
    nondeterministic(tmp_path, "B", *names)
    get(tmp_path)
    nondeterministic(tmp_path, "A", *names)
    back = get(tmp_path)
    assert back["steps_executed"] == 0
    before = barca(tmp_path, "history", back["run_id"], "--keys", "--json", timeout=QUICK).stdout
    _, lines, _ = keys(tmp_path, back["run_id"], "--node", "scored")
    assert {line["computed_by"] for line in lines.values()} == {first["run_id"]}

    refresh = get(tmp_path, "--refresh", "scored")
    assert refresh["steps_executed"] == 3
    after = barca(tmp_path, "history", back["run_id"], "--keys", "--json", timeout=QUICK).stdout
    assert after == before
    # The refresh computed the same run hashes, with other bytes, and a run after it reads
    # those.
    _, refreshed, _ = keys(tmp_path, refresh["run_id"], "--node", "scored")
    for step, line in refreshed.items():
        assert line["status"] == "computed"
        assert line["run_hash"] == lines[step]["run_hash"]
        assert line["content_hash"] != lines[step]["content_hash"]
    warm = get(tmp_path)
    assert warm["steps_executed"] == 0
    _, now, _ = keys(tmp_path, warm["run_id"], "--node", "scored")
    assert {line["computed_by"] for line in now.values()} == {refresh["run_id"]}
    assert {s: line["content_hash"] for s, line in now.items()} == {
        s: line["content_hash"] for s, line in refreshed.items()
    }
    # And the first of them all is listed with its own results, which the refresh set aside.
    _, own, _ = keys(tmp_path, first["run_id"], "--node", "scored")
    assert {s: line["content_hash"] for s, line in own.items()} == {
        s: line["content_hash"] for s, line in lines.items()
    }


def test_a_key_that_left_the_node_is_not_listed(tmp_path):
    """Declared keys k0..k3, then k3 replaced by k4: the second run had k0, k1, k2 and k4, and
    that is what is listed (#1402, review: k3 was listed as `cached` beside them)."""
    nondeterministic(tmp_path, "A", "k0", "k1", "k2", "k3")
    first = get(tmp_path)
    nondeterministic(tmp_path, "A", "k0", "k1", "k2", "k4")
    second = get(tmp_path)
    assert second["steps_executed"] == 1
    _, lines, nodes = keys(tmp_path, second["run_id"], "--node", "scored")
    assert {line["partition"]: line["status"] for line in lines.values()} == {
        "key=k0": "cached",
        "key=k1": "cached",
        "key=k2": "cached",
        "key=k4": "computed",
    }
    assert nodes["pipeline.py:scored"] == {
        "type": "node",
        "node": "pipeline.py:scored",
        "partitioned": True,
        "keys": "recorded",
        "expected": 4,
        "listed": 4,
        "computed": 1,
        "cached": 3,
        "skipped": 0,
        "failed": 0,
        "unknown": 0,
        "exact": True,
    }
    _, lines, _ = keys(tmp_path, first["run_id"], "--node", "scored")
    assert sorted(line["partition"] for line in lines.values()) == [
        "key=k0",
        "key=k1",
        "key=k2",
        "key=k3",
    ]
    # A warm run after it names the same keys: nothing is written for them again.
    stored = rows(tmp_path, "SELECT name FROM key_sets ORDER BY name")
    assert len(stored) == 2
    get(tmp_path)
    assert rows(tmp_path, "SELECT name FROM key_sets ORDER BY name") == stored


def test_a_skipped_task_is_counted_as_skipped_not_computed(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "pipeline.py").write_text(
        "from barca import Skip, task\n\n\n@task()\ndef idle():\n    raise Skip('no work')\n"
    )
    done = json.loads(barca(tmp_path, "run", "idle", "pipeline.py", "--json").stdout)
    assert done["status"] == "skipped"
    run, lines, nodes = keys(tmp_path, done["run_id"])
    assert run["recorded"] is True
    assert lines["pipeline.py:idle"]["status"] == "skipped"
    node = nodes["pipeline.py:idle"]
    assert (node["computed"], node["skipped"], node["listed"], node["exact"]) == (0, 1, 1, True)


def test_a_selection_lists_the_keys_it_decided(tmp_path):
    write(tmp_path, "A")
    get(tmp_path)
    selected = get(tmp_path, "--partition", "key=k01,k07")
    run, lines, nodes = keys(tmp_path, selected["run_id"], "--node", "scored")
    assert run["recorded"] is True
    assert {line["partition"]: line["status"] for line in lines.values()} == {
        "key=k01": "cached",
        "key=k07": "cached",
    }
    assert nodes["pipeline.py:scored"]["keys"] == "listed"
    assert nodes["pipeline.py:scored"]["exact"] is True


def test_a_failed_run_lists_what_it_computed_and_says_the_rest_is_not_recorded(tmp_path):
    failing = PIPELINE.replace(
        'return {"key": key, "from": upstream}',
        'if key == "k04":\n        raise ValueError("no")\n    return {"key": key}',
    )
    write(tmp_path, "A", failing)
    done = barca(tmp_path, "get", "scored", "pipeline.py", "--json", check=False)
    assert done.returncode == 1, done.stdout[-2000:] + done.stderr[-2000:]
    run_id = rows(tmp_path, "SELECT run_id FROM runs ORDER BY id DESC LIMIT 1")[0][0]
    run, lines, nodes = keys(tmp_path, run_id)
    assert run["recorded"] is False and run["reason"] == "run_not_successful"
    assert lines["pipeline.py:scored[key=k04]"]["status"] == "failed"
    assert lines["pipeline.py:upstream"]["status"] == "computed"
    assert {line["status"] for line in lines.values()} <= {"computed", "failed"}
    assert nodes == {}
    # A run that is not recorded did not record its nodes: a name that matches none of the
    # steps it computed is not an error, and lists nothing.
    none = barca(
        tmp_path, "history", run_id, "--keys", "--json", "--node", "nope", timeout=QUICK
    ).stdout
    assert [json.loads(line)["type"] for line in none.splitlines()] == ["run"]


def test_usage_errors(tmp_path):
    write(tmp_path, "A")
    run_id = get(tmp_path)["run_id"]
    missing = barca(tmp_path, "history", "nope", "--keys", "--json", timeout=QUICK, check=False)
    assert missing.returncode == 2 and "was not found" in missing.stderr
    node = barca(
        tmp_path, "history", run_id, "--keys", "--node", "nope", timeout=QUICK, check=False
    )
    assert node.returncode == 2 and "had no node 'nope'" in node.stderr
    alone = barca(tmp_path, "history", "--keys", timeout=QUICK, check=False)
    assert alone.returncode == 2
    # Text output: one line per key, the node's summary on stderr.
    text = barca(
        tmp_path, "history", run_id, "--keys", "--node", "scored", "--pretty", timeout=QUICK
    )
    assert len(text.stdout.splitlines()) == 12
    assert text.stdout.splitlines()[0].split()[:2] == ["pipeline.py:scored[key=k00]", "computed"]
