"""What reads a partitioned upstream whole follows every change of that upstream (#1410).

`same` has the keys `a` and `d` and reads `up`, whose keys come from a sensor: `same[k=a]`
reads `up[k=a]`, and `same[k=d]`, a key `up` does not have, reads every key of `up`. A run
that recomputed one key of `up` passed only that key down, so `same[k=d]` was proven fresh
and kept a list of the old values, where a run from nothing gives the new one. The same
happened when `up` gained or lost a key. A `collect()` over `up` was decided again, but when
`up` only lost keys it was hashed as if `up` had none: its result was recorded under the run
hash of an empty `up` and served once `up` was empty, or after the next removal.

Every test edits what the pipeline reads, runs, and compares each result and its run hash
with a run from nothing over the same files, at `BARCA_POOL_SIZE` 1, 2, 3 and 8. Nothing
depends on timing.
"""

import json
import shutil
from pathlib import Path

import pytest

from .helpers import barca, clean_env

POOLS = ["1", "2", "3", "8"]

HEAD = """
import json
from pathlib import Path
from barca import asset, collect, partitions, partitions_from, sensor
@sensor
def src() -> dict:
    return json.loads(Path("data.json").read_text())
"""

WHOLE = """
def whole(value):
    return sorted(value) if isinstance(value, list) else value
"""

# `same` (a, d) reads `up` (the keys of `src`); `down` (a, d, z) reads `same`; `total` all.
ISSUE = (
    HEAD
    + WHOLE
    + """
@asset(cutoff=True, inputs={"s": src}, partitions={"k": partitions_from(src)})
def up(k: str, s: int) -> int:
    return s * 10
@asset(cutoff=True, inputs={"u": up}, partitions={"k": partitions(["a", "d"])})
def same(k: str, u):
    return whole(u)
@asset(cutoff=True, inputs={"s": same}, partitions={"k": partitions(["a", "d", "z"])})
def down(k: str, s):
    return s
@asset(cutoff=True, inputs={"values": collect(down)})
def total(values: list) -> list:
    return values
"""
)

# The upstream of `same` has keys written in the file; one key's input changes.
STATIC_UPSTREAM = (
    HEAD
    + WHOLE
    + """
@asset(cutoff=True, inputs={"s": src}, partitions={"k": partitions_from(src)})
def mid(k: str, s: int) -> int:
    return s * 10
@asset(cutoff=True, inputs={"m": mid}, partitions={"k": partitions(["a", "b", "c"])})
def up(k: str, m: int) -> int:
    return m + 1
@asset(cutoff=True, inputs={"u": up}, partitions={"k": partitions(["a", "d"])})
def same(k: str, u):
    return whole(u)
@asset(cutoff=True, inputs={"values": collect(same)})
def total(values: list) -> list:
    return values
"""
)

# `same` takes its keys from another sensor than `up` does.
DERIVED_READER = (
    HEAD
    + WHOLE
    + """
@sensor
def other() -> list:
    return json.loads(Path("other.json").read_text())
@asset(cutoff=True, inputs={"s": src}, partitions={"k": partitions_from(src)})
def up(k: str, s: int) -> int:
    return s * 10
@asset(cutoff=True, inputs={"u": up}, partitions={"k": partitions_from(other)})
def same(k: str, u):
    return whole(u)
@asset(cutoff=True, inputs={"values": collect(same)})
def total(values: list) -> list:
    return values
"""
)

TWO_DIMENSIONS = (
    HEAD
    + WHOLE
    + """
@asset(cutoff=True, inputs={"s": src}, partitions={"k": partitions_from(src)})
def up(k: str, s: int) -> int:
    return s * 10
@asset(cutoff=True, inputs={"u": up}, partitions={"k": partitions(["a", "d"]), "m": partitions(["x", "y"])})
def same(k: str, m: str, u):
    return [m, whole(u)]
@asset(cutoff=True, inputs={"values": collect(same)})
def total(values: list) -> list:
    return values
"""
)

BATCHED = (
    HEAD
    + WHOLE
    + """
@asset(cutoff=True, inputs={"s": src}, partitions={"k": partitions_from(src)})
def up(k: str, s: int) -> int:
    return s * 10
@asset(cutoff=True, inputs={"u": up}, partitions={"k": partitions(["a", "d", "e", "b"])}, batch=3)
def same(k: list, u: dict) -> dict:
    return {key: whole(u[key]) for key in k}
@asset(cutoff=True, inputs={"values": collect(same)})
def total(values: list) -> list:
    return values
"""
)

COLLECT = (
    HEAD
    + """
@asset(cutoff=True, inputs={"s": src}, partitions={"k": partitions_from(src)})
def up(k: str, s: int) -> int:
    return s * 10
@asset(cutoff=True, inputs={"values": collect(up)})
def total(values: list) -> list:
    return values
"""
)

# Every node has the keys of `src`: each key reads its own key of the node before it.
ALIGNED = (
    HEAD
    + """
@asset(cutoff=True, inputs={"s": src}, partitions={"k": partitions_from(src)})
def up(k: str, s: int) -> int:
    return s * 10
@asset(cutoff=True, inputs={"u": up}, partitions={"k": partitions_from(src)})
def same(k: str, u: int) -> int:
    return u + 1
@asset(cutoff=True, inputs={"s": same}, partitions={"k": partitions_from(same)})
def down(k: str, s: int) -> int:
    return s + 1
@asset(cutoff=True, inputs={"values": collect(down)})
def total(values: list) -> list:
    return values
"""
)


def write(project: Path, pipeline: str, **files) -> None:
    project.mkdir(parents=True, exist_ok=True)
    (project / "barca.toml").touch()
    (project / "pipeline.py").write_text(pipeline)
    for name, content in files.items():
        (project / name.replace("_json", ".json")).write_text(json.dumps(content))


def get(project: Path, target: str, *args: str, pool: str) -> dict:
    proc = barca(
        project, "get", target, "pipeline.py", "--json", *args, env=clean_env(BARCA_POOL_SIZE=pool)
    )
    assert proc.returncode == 0, proc.stdout[-2000:] + proc.stderr[-4000:]
    return json.loads(proc.stdout)


def work(report: dict, action: str = "status") -> dict:
    """What a run did, or a dry run predicts, per step: the keys computed of a partitioned
    step, or whether an unpartitioned step is computed."""
    found = {}
    for step in report["steps"]:
        name = step["id"].split(":")[-1]
        if step.get("partitions") is not None:
            found[name] = sorted(step["partitions"]["will_run_keys"])
        else:
            found[name] = step[action] in ("ran", "run")
    return found


def resolved(project: Path, node: str, pool: str) -> dict:
    """The result of `node` a run resolves to, per key: its run hash (a result file is named
    by it) and the value in that file. The run that reads them computes nothing: a result
    recorded under the run hash of other inputs is found here, in the file of that hash."""
    report = get(project, node, pool=pool)
    computed = {name: keys for name, keys in work(report).items() if keys and name != "src"}
    computed.pop("other", None)
    assert not computed, f"a second run computed {computed}"
    output = report["final_output"]

    def one(reference: dict) -> tuple[str, object]:
        path = project / reference["_barca_artifact"]["path"]
        return path.stem, json.loads(path.read_text())

    if "_barca_artifact" in output:
        return {"": one(output)}
    return {key: one(reference) for key, reference in output.items()}


def step(project: Path, cold: Path, pipeline: str, nodes: list[str], pool: str, **files) -> dict:
    """Edit `files`, predict, run, and compare every node of `nodes` with a run from nothing.
    Returns what the run computed."""
    write(project, pipeline, **files)
    predicted = get(project, nodes[-1], "--dry-run", "--poll-sensors", pool=pool)
    report = get(project, nodes[-1], pool=pool)
    assert report["status"] == "success", report
    # The prediction with the sensors' current values is the run's own work.
    actual = work(report)
    for entry in predicted["steps"]:
        name = entry["id"].split(":")[-1]
        if entry["action"] == "unknown":
            assert entry["reason"] == "cutoff_pending"
        else:
            assert work(predicted, "action")[name] == actual[name], files
    if cold.exists():
        shutil.rmtree(cold)
    shutil.copytree(project, cold, ignore=shutil.ignore_patterns(".barca", "__pycache__"))
    get(cold, nodes[-1], pool=pool)
    for node in nodes:
        assert resolved(project, node, pool) == resolved(cold, node, pool), (node, files)
    return work(report)


@pytest.mark.parametrize("pool", POOLS)
def test_a_key_that_reads_the_whole_upstream_is_computed_again_when_one_key_changes(tmp_path, pool):
    # `total` reads every key of `down`: its value and run hash cover them.
    project, cold, nodes = tmp_path / "p", tmp_path / "c", ["same", "total"]
    step(project, cold, ISSUE, nodes, pool, data_json={"a": 1, "b": 2, "c": 3})
    assert resolved(project, "same", pool)["k=d"][1] == [10, 20, 30]

    # The issue: one value changes. `same[k=d]` read it; `same[k=a]` did not.
    ran = step(project, cold, ISSUE, nodes, pool, data_json={"a": 1, "b": 99, "c": 3})
    assert ran == {
        "src": True,
        "up": ["k=b"],
        "same": ["k=d"],
        "down": ["k=d", "k=z"],
        "total": True,
    }
    assert resolved(project, "same", pool) == resolved(cold, "same", pool)
    assert {key: value for key, (_, value) in resolved(project, "same", pool).items()} == {
        "k=a": 10,
        "k=d": [10, 30, 990],
    }

    # Nothing changes: nothing but the sensor runs.
    ran = step(project, cold, ISSUE, nodes, pool, data_json={"a": 1, "b": 99, "c": 3})
    assert ran == {"src": True, "up": [], "same": [], "down": [], "total": False}

    # A key removed, with nothing of `up` to compute.
    ran = step(project, cold, ISSUE, nodes, pool, data_json={"a": 1, "b": 99})
    assert ran["up"] == [] and ran["same"] == ["k=d"], ran
    assert resolved(project, "same", pool)["k=d"][1] == [10, 990]

    # A key added that `same` does not have.
    ran = step(project, cold, ISSUE, nodes, pool, data_json={"a": 1, "b": 99, "e": 5})
    assert ran["up"] == ["k=e"] and ran["same"] == ["k=d"], ran

    # `up` loses `a`: `same[k=a]` reads the whole of it from now on.
    ran = step(project, cold, ISSUE, nodes, pool, data_json={"b": 99, "e": 5})
    assert ran["up"] == [] and ran["same"] == ["k=a", "k=d"], ran
    assert resolved(project, "same", pool)["k=a"][1] == [50, 990]

    # `up` gains `d`: `same[k=d]` reads that key, and `same[k=a]` a longer list.
    ran = step(project, cold, ISSUE, nodes, pool, data_json={"b": 99, "e": 5, "d": 7})
    assert ran["same"] == ["k=a", "k=d"], ran
    assert resolved(project, "same", pool)["k=d"][1] == 70

    # `up` gains `a` again: `same[k=d]` reads `up[k=d]` alone and stays cached.
    ran = step(project, cold, ISSUE, nodes, pool, data_json={"b": 99, "e": 5, "d": 7, "a": 2})
    assert ran["up"] == ["k=a"] and ran["same"] == ["k=a"], ran

    # Keys removed, then every key, and back.
    step(project, cold, ISSUE, nodes, pool, data_json={"b": 99})
    step(project, cold, ISSUE, nodes, pool, data_json={})
    assert resolved(project, "same", pool)["k=d"][1] == []
    step(project, cold, ISSUE, nodes, pool, data_json={"a": 1, "b": 2, "c": 3})
    assert resolved(project, "same", pool)["k=d"][1] == [10, 20, 30]


@pytest.mark.parametrize("pool", POOLS)
def test_a_collect_follows_the_keys_removed_from_its_upstream(tmp_path, pool):
    """With only removed keys to decide, `up` was decided as a node with no key, and `total`
    was hashed from that: after `c` and then `b` were removed it was served `[10, 20]`."""
    project, cold = tmp_path / "p", tmp_path / "c"
    for data, expected in [
        ({"a": 1, "b": 2, "c": 3}, [10, 20, 30]),
        ({"a": 1, "b": 2}, [10, 20]),
        ({"a": 1}, [10]),
        ({"a": 1, "q": 4}, [10, 40]),
        ({"a": 1}, [10]),
        ({}, []),
        ({"a": 1}, [10]),
        ({"a": 1, "b": 2, "c": 3}, [10, 20, 30]),
        ({"b": 5}, [50]),
    ]:
        step(project, cold, COLLECT, ["total"], pool, data_json=data)
        assert resolved(project, "total", pool)[""][1] == expected, data


SIBLINGS = {
    "static-upstream": (
        STATIC_UPSTREAM,
        [
            {"data_json": {"a": 1, "b": 2, "c": 3}},
            {"data_json": {"a": 1, "b": 99, "c": 3}},
            {"data_json": {"a": 5, "b": 99, "c": 3}},
            {"data_json": {"a": 5, "b": 99, "c": 3, "z": 1}},
        ],
    ),
    "derived-reader": (
        DERIVED_READER,
        [
            {"data_json": {"a": 1, "b": 2, "c": 3}, "other_json": ["a", "d"]},
            {"data_json": {"a": 1, "b": 99, "c": 3}},
            {"data_json": {"a": 1, "b": 99}},
            {"data_json": {"b": 99}},
            {"data_json": {"b": 99}, "other_json": ["a", "d", "e", "b"]},
            {"data_json": {"b": 5}},
            {"data_json": {"b": 5}, "other_json": ["a", "e", "b"]},
            {"data_json": {"b": 5, "e": 1}},
        ],
    ),
    "two-dimensions": (
        TWO_DIMENSIONS,
        [
            {"data_json": {"a": 1, "b": 2, "c": 3}},
            {"data_json": {"a": 1, "b": 99, "c": 3}},
            {"data_json": {"a": 1, "b": 99}},
        ],
    ),
    "batched": (
        BATCHED,
        [
            {"data_json": {"a": 1, "b": 2, "c": 3}},
            {"data_json": {"a": 1, "b": 2, "c": 99}},
            {"data_json": {"a": 1, "b": 2}},
            {"data_json": {"a": 1, "b": 7}},
            {"data_json": {"a": 1, "b": 7, "e": 3}},
        ],
    ),
}


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize("shape", list(SIBLINGS))
def test_every_shape_of_reader_matches_a_run_from_nothing_after_each_edit(tmp_path, shape, pool):
    pipeline, edits = SIBLINGS[shape]
    project, cold = tmp_path / "p", tmp_path / "c"
    for files in edits:
        step(project, cold, pipeline, ["same", "total"], pool, **files)


@pytest.mark.parametrize("pool", POOLS)
def test_a_key_that_reads_its_own_key_stays_cached_when_another_key_changes(tmp_path, pool):
    """Nodes with the same keys pay nothing for this: one changed key is one key computed in
    each of them, and a removed key computes no key at all."""
    project, cold, nodes = tmp_path / "p", tmp_path / "c", ["up", "same", "down", "total"]
    step(project, cold, ALIGNED, nodes[1:], pool, data_json={"a": 1, "b": 2, "c": 3})
    report = get(project, "total", pool=pool)
    assert report["steps_executed"] == 1, report

    write(project, ALIGNED, data_json={"a": 1, "b": 99, "c": 3})
    report = get(project, "total", pool=pool)
    one = {"src": True, "up": ["k=b"], "same": ["k=b"], "down": ["k=b"], "total": True}
    assert work(report) == one
    # The sensor, one key of each of three nodes, and the fan-in.
    assert report["steps_executed"] == 5, report
    assert resolved(project, "total", pool)[""][1] == [12, 992, 32]

    write(project, ALIGNED, data_json={"a": 1, "b": 99})
    report = get(project, "total", pool=pool)
    assert work(report) == {"src": True, "up": [], "same": [], "down": [], "total": True}
    assert report["steps_executed"] == 2, report
    assert resolved(project, "total", pool)[""][1] == [12, 992]


REFRESHED = (
    HEAD
    + WHOLE
    + """
@asset(cutoff=True, inputs={"s": src}, partitions={"k": partitions_from(src)})
def up(k: str, s: int) -> int:
    return s * 10 + int(Path("bump.txt").read_text())
@asset(cutoff=True, inputs={"u": up}, partitions={"k": partitions(["a", "d"])})
def same(k: str, u):
    return whole(u)
"""
)


@pytest.mark.parametrize("pool", POOLS)
def test_a_refresh_of_one_upstream_key_recomputes_the_key_that_reads_it_whole(tmp_path, pool):
    write(tmp_path, REFRESHED, data_json={"a": 1, "b": 2, "c": 3})
    (tmp_path / "bump.txt").write_text("0")
    get(tmp_path, "same", pool=pool)
    (tmp_path / "bump.txt").write_text("5")

    predicted = get(tmp_path, "same", "--dry-run", "--refresh", "up[k=b]", pool=pool)
    report = get(tmp_path, "same", "--refresh", "up[k=b]", pool=pool)
    assert work(report) == {"src": True, "up": ["k=b"], "same": ["k=d"]}
    assert work(predicted, "action")["up"] == work(report)["up"]
    assert predicted["steps"][-1]["reason"] == "cutoff_pending"
    values = {key: value for key, (_, value) in resolved(tmp_path, "same", pool).items()}
    assert values == {"k=a": 10, "k=d": [10, 25, 30]}

    # A key `same` has too: both of its keys read the refreshed value.
    (tmp_path / "bump.txt").write_text("7")
    predicted = get(tmp_path, "same", "--dry-run", "--refresh", "up[k=a]", pool=pool)
    report = get(tmp_path, "same", "--refresh", "up[k=a]", pool=pool)
    assert work(report) == {"src": True, "up": ["k=a"], "same": ["k=a", "k=d"]}
    assert work(predicted, "action")["up"] == work(report)["up"]
    assert predicted["steps"][-1]["reason"] == "cutoff_pending"
    values = {key: value for key, (_, value) in resolved(tmp_path, "same", pool).items()}
    assert values == {"k=a": 17, "k=d": [17, 25, 30]}


@pytest.mark.parametrize("pool", POOLS)
def test_a_run_of_selected_keys_leaves_the_key_that_reads_the_whole_to_the_next_run(tmp_path, pool):
    """`--partition k=a` computes `same[k=a]` and records no proof (which keys of `up` it
    brings up to date is the selection's business, #1403). The run of everything that
    follows computes the key that reads every key of `up`."""
    project, cold = tmp_path / "p", tmp_path / "c"
    step(project, cold, ISSUE, ["same", "total"], pool, data_json={"a": 1, "b": 2, "c": 3})
    write(project, ISSUE, data_json={"a": 7, "b": 99, "c": 3})
    report = get(project, "same", "--partition", "k=a", pool=pool)
    assert work(report)["same"] == ["k=a"], report
    assert "k=a" in work(report)["up"], report

    ran = step(project, cold, ISSUE, ["same", "total"], pool, data_json={"a": 7, "b": 99, "c": 3})
    assert ran["same"] == ["k=d"], ran
    values = {key: value for key, (_, value) in resolved(project, "same", pool).items()}
    assert values == {"k=a": 70, "k=d": [30, 70, 990]}
