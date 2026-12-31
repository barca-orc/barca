"""`collect(upstream)` is the list of every key's value, whatever the reader's keys (#1411).

Up to 0.63.9 a step partitioned on the dimensions of what it collects found its own key in
it, as an ordinary input does, and was called with that key's value: `score(k)` with
`inputs={"allraw": collect(raw)}` stored `"a:97"` for the key `a` where an unpartitioned
reader, or one on another dimension, received `[97, 98, 99]`. Its run hash covered that key
alone, so a change of another key of `raw` left it cached.

The shapes below are those of the issue: (a) the same dimension and keys, (b) the same
dimension and other keys, (c) another dimension, (d) an unpartitioned reader, (e) two
dimensions collected by one and one by two, (f) `collect()` beside a key-for-key input of the
same upstream, (g) under `batch=`. Each at pool sizes 1, 2, 3 and 8, cold and with the
upstream cached.
"""

import json

import pytest

from .helpers import QUICK, barca, clean_env, key_artifacts

POOLS = ("1", "2", "3", "8")

PIPELINE = """
from barca import asset, collect, partitions

KEYS = ["a", "b", "c"]
DAYS = ["x", "y"]


@asset(cutoff=False, partitions={"k": partitions(KEYS)})
def raw(k: str) -> int:
    return ord(k)


@asset(cutoff=False, partitions={"k": partitions(KEYS), "d": partitions(DAYS)})
def grid(k: str, d: str) -> str:
    return k + d


# (a) the same dimension, the same keys
@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"k": partitions(KEYS)})
def same_keys(k: str, allraw: list) -> list:
    return [k, allraw]


# (b) the same dimension, other keys: one that raw has and one that it lacks, then none it has
@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"k": partitions(["a", "q"])})
def other_keys(k: str, allraw: list) -> list:
    return [k, allraw]


@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"k": partitions(["p", "q"])})
def no_shared_key(k: str, allraw: list) -> list:
    return [k, allraw]


# (c) another dimension
@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"d": partitions(DAYS)})
def other_dimension(d: str, allraw: list) -> list:
    return [d, allraw]


# (d) an unpartitioned reader
@asset(cutoff=False, inputs={"allraw": collect(raw)})
def unpartitioned(allraw: list) -> list:
    return allraw


# (e) two dimensions collected by one, and one by two
@asset(cutoff=False, inputs={"allgrid": collect(grid)}, partitions={"k": partitions(KEYS)})
def two_by_one(k: str, allgrid: list) -> list:
    return [k, allgrid]


@asset(cutoff=False,
    inputs={"allraw": collect(raw)},
    partitions={"k": partitions(KEYS), "d": partitions(DAYS)},
)
def one_by_two(k: str, d: str, allraw: list) -> list:
    return [k + d, allraw]


# (f) collect() beside a key-for-key input of the same upstream
@asset(cutoff=False, inputs={"own": raw, "allraw": collect(raw)}, partitions={"k": partitions(KEYS)})
def both(k: str, own: int, allraw: list) -> list:
    return [k, own, allraw]


# (g) under batch=: the list once per call, not a dict of the call's keys
@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"k": partitions(KEYS)}, batch=2)
def batched(k: list, allraw: list) -> dict:
    return {key: [key, allraw] for key in k}


@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"k": partitions(KEYS)}, batch="all")
def batched_all(k: list, allraw: list) -> dict:
    return {key: [key, allraw] for key in k}


@asset(cutoff=False, inputs={"own": raw, "allraw": collect(raw)}, partitions={"k": partitions(KEYS)}, batch=2)
def batched_both(k: list, own: dict, allraw: list) -> dict:
    return {key: [key, own[key], allraw] for key in k}
"""

RAW = [97, 98, 99]
# Sorted by key as text: `d=x,k=a` before `d=y,k=a`.
GRID = ["ax", "bx", "cx", "ay", "by", "cy"]
EXPECTED = {
    "same_keys": {f"k={k}": [k, RAW] for k in "abc"},
    "other_keys": {f"k={k}": [k, RAW] for k in "aq"},
    "no_shared_key": {f"k={k}": [k, RAW] for k in "pq"},
    "other_dimension": {f"d={d}": [d, RAW] for d in "xy"},
    "two_by_one": {f"k={k}": [k, GRID] for k in "abc"},
    "one_by_two": {f"d={d},k={k}": [k + d, RAW] for k in "abc" for d in "xy"},
    "both": {f"k={k}": [k, ord(k), RAW] for k in "abc"},
    "batched": {f"k={k}": [k, RAW] for k in "abc"},
    "batched_all": {f"k={k}": [k, RAW] for k in "abc"},
    "batched_both": {f"k={k}": [k, ord(k), RAW] for k in "abc"},
}
STEPS = 3 + 6 + 1 + sum(len(keys) for keys in EXPECTED.values())


def run(project, pool, *args, env=None):
    proc = barca(project, *args, "--json", env=clean_env(BARCA_POOL_SIZE=pool, **(env or {})))
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


def values(project, node):
    return {key: json.loads(path.read_text()) for key, path in key_artifacts(project, node).items()}


def output(project, document):
    """A run's final output: the value, read from its artifact when the document names one."""
    final = document["final_output"]
    if isinstance(final, dict) and "_barca_artifact" in final:
        return json.loads((project / final["_barca_artifact"]["path"]).read_text())
    return final


def will_run(document):
    """Node (short name) to the keys a prediction says run, or `True` for an unpartitioned one."""
    out = {}
    for step in document["steps"]:
        if step.get("action", step.get("status")) == "cached":
            continue
        keys = (step.get("partitions") or {}).get("will_run_keys")
        out[step["id"].split(":")[-1]] = sorted(keys) if keys is not None else True
    return out


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize("upstream", ["cold", "cached"])
def test_every_reader_is_called_with_the_whole_list(project, pool, upstream):
    executed = STEPS
    if upstream == "cached":
        assert run(project, pool, "get", "raw", "pipeline.py")["steps_executed"] == 3
        assert run(project, pool, "get", "grid", "pipeline.py")["steps_executed"] == 6
        executed -= 9
    done = run(project, pool, "get", "pipeline.py")
    assert done["status"] == "success"
    assert done["steps_executed"] == executed
    for node, expected in EXPECTED.items():
        assert values(project, node) == expected, node
    assert output(project, run(project, pool, "get", "unpartitioned", "pipeline.py")) == RAW
    # Nothing is left to run, and the prediction says so.
    assert run(project, pool, "get", "pipeline.py")["steps_executed"] == 0
    assert will_run(run(project, pool, "get", "pipeline.py", "--dry-run")) == {}


def test_the_values_do_not_depend_on_the_pool_size(tmp_path):
    """The run hashes do not either: a project computed at one pool size is cached at another."""
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    assert run(tmp_path, "1", "get", "pipeline.py")["steps_executed"] == STEPS
    for pool in POOLS:
        assert run(tmp_path, pool, "get", "pipeline.py")["steps_executed"] == 0, pool


KEYED = """
import json
import pathlib

from barca import asset, collect, partitions_from, sensor

VERSIONS = pathlib.Path(__file__).with_name("versions.json")


@sensor()
def versions() -> tuple[bool, dict]:
    return True, json.loads(VERSIONS.read_text())


@asset(cutoff=False, partitions={"k": partitions_from(versions)})
def raw(k: str, versions: int) -> str:
    return f"{k}{versions}"


@asset(cutoff=False, inputs={"own": raw}, partitions={"k": partitions_from(versions)})
def each(k: str, own: str) -> str:
    return own


@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"k": partitions_from(versions)})
def whole(k: str, allraw: list) -> list:
    return [k, allraw]


@asset(cutoff=False, inputs={"own": raw, "allraw": collect(raw)}, partitions={"k": partitions_from(versions)})
def both(k: str, own: str, allraw: list) -> list:
    return [own, allraw]


# Its keys are those of what it collects: `partitions_from(raw)` passes the key's own value
# as `raw`, and the collect() beside it is still the list.
@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"k": partitions_from(raw)})
def mirrored(k: str, raw: str, allraw: list) -> list:
    return [raw, allraw]
"""


def keyed(tmp_path, pool):
    (tmp_path / "pipeline.py").write_text(KEYED)
    (tmp_path / "versions.json").write_text(json.dumps({"a": 1, "b": 1, "c": 1}))
    # Twice: the second run publishes what a later one is decided from without hashing.
    assert run(tmp_path, pool, "get", "pipeline.py")["steps_executed"] == 1 + 5 * 3
    assert run(tmp_path, pool, "get", "pipeline.py")["steps_executed"] == 1
    assert values(tmp_path, "whole") == {f"k={k}": [k, ["a1", "b1", "c1"]] for k in "abc"}


@pytest.mark.parametrize("pool", POOLS)
def test_a_change_of_one_upstream_key_reruns_every_key_that_collects_it(tmp_path, pool):
    """Every key of what a `collect()` reads is part of the run hash of each key that reads
    it. `--dry-run`, decided holding every key and in windows of two, says what the run does."""
    keyed(tmp_path, pool)
    (tmp_path / "versions.json").write_text(json.dumps({"a": 1, "b": 2, "c": 1}))
    every = ["k=a", "k=b", "k=c"]
    expected = {
        "versions": True,
        "raw": ["k=b"],
        "each": ["k=b"],
        "whole": every,
        "both": every,
        "mirrored": every,
    }
    for window in ("0", "2"):
        predicted = run(
            tmp_path,
            pool,
            "get",
            "pipeline.py",
            "--dry-run",
            "--poll-sensors",
            env={"BARCA_TEST_PREDICT_WINDOW": window},
        )
        assert will_run(predicted) == expected, f"window {window}"
    done = run(tmp_path, pool, "get", "pipeline.py")
    assert will_run(done) == expected
    assert done["steps_executed"] == 1 + 1 + 1 + 3 + 3 + 3
    lists = ["a1", "b2", "c1"]
    assert values(tmp_path, "whole") == {f"k={k}": [k, lists] for k in "abc"}
    assert values(tmp_path, "mirrored") == values(tmp_path, "both")
    assert values(tmp_path, "both") == {
        "k=a": ["a1", lists],
        "k=b": ["b2", lists],
        "k=c": ["c1", lists],
    }
    assert values(tmp_path, "each") == {"k=a": "a1", "k=b": "b2", "k=c": "c1"}
    assert run(tmp_path, pool, "get", "pipeline.py")["steps_executed"] == 1

    # A key added to what is collected is a change of every key's list too.
    (tmp_path / "versions.json").write_text(json.dumps({"a": 1, "b": 2, "c": 1, "d": 1}))
    done = run(tmp_path, pool, "get", "pipeline.py")
    assert done["steps_executed"] == 1 + 1 + 1 + 4 + 4 + 4
    lists = ["a1", "b2", "c1", "d1"]
    assert values(tmp_path, "whole") == {f"k={k}": [k, lists] for k in "abcd"}
    assert values(tmp_path, "mirrored") == values(tmp_path, "both")
    assert values(tmp_path, "both")["k=d"] == ["d1", lists]


@pytest.mark.parametrize("pool", POOLS)
def test_a_refresh_of_one_upstream_key_cascades_to_every_key_that_collects_it(project, pool):
    assert run(project, pool, "get", "pipeline.py")["steps_executed"] == STEPS
    every = ["k=a", "k=b", "k=c"]
    expected = {
        "raw": ["k=b"],
        "same_keys": every,
        "other_keys": ["k=a", "k=q"],
        "no_shared_key": ["k=p", "k=q"],
        "other_dimension": ["d=x", "d=y"],
        "unpartitioned": True,
        "one_by_two": sorted(EXPECTED["one_by_two"]),
        "both": every,
        "batched": every,
        "batched_all": every,
        "batched_both": every,
    }
    refresh = ("get", "pipeline.py", "--refresh", "raw[k=b]")
    assert will_run(run(project, pool, *refresh, "--dry-run")) == expected
    done = run(project, pool, *refresh)
    assert will_run(done) == expected
    assert done["steps_executed"] == sum(
        1 if keys is True else len(keys) for keys in expected.values()
    )
    for node, values_of in EXPECTED.items():
        assert values(project, node) == values_of, node


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize("node", ["same_keys", "both", "batched"])
def test_a_selected_key_needs_every_key_of_what_it_collects(project, pool, node):
    """`--partition` on such a reader follows the rule for any target that reads a fan-in:
    every key of the upstream is cached, or computed with `--with-upstream`, or the command
    is a usage error that counts what it would run."""
    env = clean_env(BARCA_POOL_SIZE=pool)
    select = ("get", node, "pipeline.py", "--partition", "k=a")
    refused = barca(project, *select, "--json", env=env, timeout=QUICK)
    assert refused.returncode == 2, refused.stderr
    assert "the selected keys read 'raw' whole" in refused.stderr
    assert "(raw: 2 keys)" in refused.stderr
    assert "--with-upstream" in refused.stderr
    assert not (project / ".barca" / "artifacts").exists()

    done = run(project, pool, *select, "--with-upstream")
    assert done["steps_executed"] == 3 + 1
    assert values(project, node) == {"k=a": EXPECTED[node]["k=a"]}
    # With every key of `raw` cached the selected key runs alone, with the whole list.
    done = run(project, pool, "get", node, "pipeline.py", "--partition", "k=b")
    assert done["steps_executed"] == 1
    assert values(project, node)["k=b"] == EXPECTED[node]["k=b"]
    # Under the run hashes a full run gives them: it computes the one key left.
    done = run(project, pool, "get", node, "pipeline.py")
    assert done["steps_executed"] == 1
    assert values(project, node) == EXPECTED[node]


ADDED = """
from barca import asset, collect, partitions


@asset(cutoff=False, partitions={"k": partitions(["a", "b", "c"])})
def raw(k: str) -> int:
    return ord(k)


@asset(cutoff=False, inputs={"own": raw}, partitions={"k": partitions(["a", "b", "c"])})
def each(k: str, own: int) -> int:
    return own


@asset(cutoff=False, inputs={"allraw": collect(raw)}, partitions={"k": partitions(["a", "b", "c"])})
def whole(k: str, allraw: list) -> list:
    return [k, allraw]
"""


@pytest.mark.parametrize("pool", POOLS)
def test_status_the_dry_run_and_the_run_agree_when_what_is_collected_gains_a_key(tmp_path, pool):
    """`raw` gains the key `d`, which neither reader has: every key of the reader that
    collects `raw` is stale, and the reader that reads key for key stays cached."""
    (tmp_path / "pipeline.py").write_text(ADDED)
    assert run(tmp_path, pool, "get", "pipeline.py")["steps_executed"] == 9
    assert run(tmp_path, pool, "get", "pipeline.py")["steps_executed"] == 0
    (tmp_path / "pipeline.py").write_text(
        ADDED.replace('["a", "b", "c"]', '["a", "b", "c", "d"]', 1)
    )
    every = ["k=a", "k=b", "k=c"]

    proc = barca(tmp_path, "status", "pipeline.py", "--json", env=clean_env(BARCA_POOL_SIZE=pool))
    assert proc.returncode == 0, proc.stderr
    nodes = {node["id"].split(":")[-1]: node for node in json.loads(proc.stdout)["nodes"]}
    assert nodes["raw"]["partitions"]["missing_keys"] == ["k=d"]
    assert nodes["whole"]["cache"]["state"] == "stale"
    assert nodes["whole"]["partitions"]["missing_keys"] == every
    assert nodes["each"]["cache"]["state"] == "cached"

    expected = {"raw": ["k=d"], "whole": every}
    assert will_run(run(tmp_path, pool, "get", "pipeline.py", "--dry-run")) == expected
    done = run(tmp_path, pool, "get", "pipeline.py")
    assert will_run(done) == expected
    assert done["steps_executed"] == 4
    assert values(tmp_path, "whole") == {f"k={k}": [k, [97, 98, 99, 100]] for k in "abc"}
    assert run(tmp_path, pool, "get", "pipeline.py")["steps_executed"] == 0
