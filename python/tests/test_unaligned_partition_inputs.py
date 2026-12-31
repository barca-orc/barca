"""A key of a partitioned step whose upstream has no such key reads every key of it (#1386).

`second` takes its keys from `right` and reads `first`, which is partitioned on the same
dimension with other keys. A key both have reads its own key of `first`; a key `first` does
not have reads the list of every key's value. That list was decided per chunk of `second`'s
keys (the keys are cut into chunks by pool size) instead of per key: when every chunk held a
key `first` has, the others were handed nothing and `second` was called without `value`
(`TypeError: second() missing 1 required positional argument: 'value'`). With `first`
already cached, the list held only the keys `second` also has, under another run hash.

Nothing here depends on timing: `first` is cached before `second` is prepared, or the key
source sleeps so that `first` is over before it.
"""

import json
from pathlib import Path

import pytest

from .helpers import barca, clean_env

FIRST = ["z", "a", "m", "b", "x]", "x"]
FIVE = ["q", "a", "x", "z", "y"]
SIX = ["q", "a", "x", "z", "y", "b"]
POOLS = ["1", "2", "3", "8"]


def write(project: Path, right: list[str], sleep: float = 0.0) -> None:
    project.mkdir(parents=True, exist_ok=True)
    (project / "barca.toml").touch()
    (project / "pipeline.py").write_text(f"""
import time
from barca import asset, collect, partitions, partitions_from
@asset(cutoff=False)
def right() -> list:
    time.sleep({sleep!r})
    return {right!r}
@asset(cutoff=False, partitions={{"k": partitions({FIRST!r})}})
def first(k: str) -> str:
    return k + "!"
@asset(cutoff=False, partitions={{"k": partitions_from(right)}}, inputs={{"value": first}})
def second(k: str, value) -> list:
    return value if isinstance(value, list) else [value]
@asset(cutoff=False, inputs={{"values": collect(second)}})
def total(values: list) -> int:
    return sum(len(value) for value in values)
""")


def run(project: Path, *args: str, pool: str = "2") -> dict:
    proc = barca(project, "get", *args, "--json", env=clean_env(BARCA_POOL_SIZE=pool))
    assert proc.returncode == 0, proc.stdout[-2000:] + proc.stderr[-4000:]
    return json.loads(proc.stdout)


def values(project: Path, node: str):
    proc = barca(project, "get", node, "pipeline.py", "-o", "value")
    assert proc.returncode == 0, proc.stdout[-2000:] + proc.stderr[-4000:]
    return json.loads(proc.stdout)


def expected(right: list[str]) -> dict:
    """What each key of `second` returns: its own key of `first`, or every key of it in the
    order a `collect()` reads them."""
    whole = sorted(key + "!" for key in FIRST)
    return {f"k={key}": [key + "!"] if key in FIRST else whole for key in right}


def artifacts(project: Path, node: str) -> set[str]:
    """The result files of `node`: a file is named by its run hash."""
    return {
        path.name
        for path in (project / ".barca" / "artifacts").glob(f"*{node}/*/*")
        if path.is_file()
    }


@pytest.fixture(scope="module")
def cold(tmp_path_factory) -> dict[int, set[str]]:
    """The result files of `second` after one run of everything from nothing, per key list."""
    root = tmp_path_factory.mktemp("unaligned-cold")
    found = {}
    for right in (FIVE, SIX):
        project = root / str(len(right))
        write(project, right)
        run(project, "total", "pipeline.py", pool="8")
        found[len(right)] = artifacts(project, "second")
    return found


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize("right", [FIVE, SIX], ids=["five", "six"])
def test_every_key_gets_its_input_with_the_upstream_cached(tmp_path, cold, right, pool):
    write(tmp_path, right)
    run(tmp_path, "first", "pipeline.py")
    report = run(tmp_path, "total", "pipeline.py", pool=pool)
    assert report["status"] == "success", report
    got = values(tmp_path, "second")
    assert {key: sorted(value) for key, value in got.items()} == expected(right)
    unaligned = [key for key in right if key not in FIRST]
    assert values(tmp_path, "total") == len(right) - len(unaligned) + len(unaligned) * len(FIRST)
    # The same inputs as a run from nothing, so the same run hashes: a result is never
    # computed from some of the upstream's keys under the hash of all of them, or the reverse.
    assert artifacts(tmp_path, "second") == cold[len(right)]
    again = run(tmp_path, "total", "pipeline.py", pool=pool)
    assert again["steps_executed"] == 0, again


@pytest.mark.parametrize("pool", POOLS)
def test_every_key_gets_its_input_when_the_keys_arrive_after_the_upstream(tmp_path, cold, pool):
    """A run from nothing in which `right` ends after every key of `first`, so `second`'s keys
    are all prepared at once (as with `first` cached), not key by key behind `first`."""
    write(tmp_path, FIVE, sleep=0.5)
    report = run(tmp_path, "total", "pipeline.py", pool=pool)
    assert report["status"] == "success", report
    got = values(tmp_path, "second")
    assert {key: sorted(value) for key, value in got.items()} == expected(FIVE)
    assert values(tmp_path, "total") == 3 + 2 * len(FIRST)


def write_empty(project: Path, source: list[str], signature: str = "k: str, value") -> None:
    """`up` takes its keys from `source`; `mid` has two keys of its own."""
    project.mkdir(parents=True, exist_ok=True)
    (project / "barca.toml").touch()
    (project / "pipeline.py").write_text(f"""
from barca import asset, collect, partitions, partitions_from
@asset(cutoff=False)
def source() -> list:
    return {source!r}
@asset(cutoff=False, partitions={{"k": partitions_from(source)}})
def up(k: str) -> str:
    return k + "!"
@asset(cutoff=False, partitions={{"k": partitions(["q", "a"])}}, inputs={{"value": up}})
def mid({signature}):
    return value
@asset(cutoff=False, inputs={{"values": collect(mid)}})
def out(values: list) -> list:
    return values
""")


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize(
    "signature", ["k: str, value", "k: str, value=None"], ids=["required", "default"]
)
@pytest.mark.parametrize("cached", [False, True], ids=["cold", "upstream-cached"])
def test_an_upstream_with_no_key_is_an_empty_list(tmp_path, signature, cached, pool):
    """Each key of the reader is a key the upstream lacks, so each reads every key's value:
    none. The reader runs, with or without a default for the parameter (a default is not
    used: the argument is passed), and a second run executes nothing."""
    write_empty(tmp_path, [], signature)
    if cached:
        run(tmp_path, "up", "pipeline.py")
    report = run(tmp_path, "out", "pipeline.py", pool=pool)
    assert report["status"] == "success", report
    assert values(tmp_path, "mid") == {"k=q": [], "k=a": []}
    assert values(tmp_path, "out") == [[], []]
    again = run(tmp_path, "out", "pipeline.py", pool=pool)
    assert again["steps_executed"] == 0, again


def test_the_run_hash_of_an_empty_upstream_is_stable_and_changes_with_a_key(tmp_path):
    hashes = set()
    for pool in POOLS:
        for cached in (False, True):
            project = tmp_path / f"{pool}-{cached}"
            write_empty(project, [])
            if cached:
                run(project, "up", "pipeline.py")
            run(project, "out", "pipeline.py", pool=pool)
            hashes.add(frozenset(artifacts(project, "mid")))
    assert len(hashes) == 1, hashes
    (empty,) = hashes
    assert len(empty) == 2

    # The upstream gains a key the reader does not have: both keys read it, under new hashes.
    project = tmp_path / "1-False"
    write_empty(project, ["x"])
    report = run(project, "out", "pipeline.py")
    assert report["status"] == "success", report
    assert values(project, "mid") == {"k=q": ["x!"], "k=a": ["x!"]}
    assert not (artifacts(project, "mid") - empty) == set()
    assert len(artifacts(project, "mid") - empty) == 2

    # It gains the reader's own key: that key reads its own value, the other every value.
    write_empty(project, ["x", "a"])
    run(project, "out", "pipeline.py")
    assert values(project, "mid") == {"k=q": ["a!", "x!"], "k=a": "a!"}


UP = ["a", "b", "c"]
MID = ["q", "a", "b", "y"]
BATCHES = {
    "two": "2",
    "all": '"all"',
    "by": "batches_by(label)",
    "groups": 'batches([["q", "a"], ["b", "y"]])',
}


def write_batched(project: Path, batch: str, late: str = "") -> None:
    """`mid` is batched and reads `up` key for key; `q` and `y` are keys `up` does not have.
    `late` names the node whose keys come from a source: none, `up` or `mid`."""
    keys = {
        name: f"partitions_from({name}_keys)" if late == name else f"partitions({literal!r})"
        for name, literal in (("up", UP), ("mid", MID))
    }
    project.mkdir(parents=True, exist_ok=True)
    (project / "barca.toml").touch()
    (project / "pipeline.py").write_text(f"""
from barca import asset, batches, batches_by, collect, partitions, partitions_from
def label(k: str) -> str:
    return "one" if k in ("q", "a") else "two"
@asset(cutoff=False)
def up_keys() -> list:
    return {UP!r}
@asset(cutoff=False)
def mid_keys() -> list:
    return {MID!r}
@asset(cutoff=False, partitions={{"k": {keys["up"]}}})
def up(k: str) -> str:
    return k + "!"
@asset(cutoff=False, partitions={{"k": {keys["mid"]}}}, inputs={{"value": up}}, batch={batch})
def mid(k: list, value) -> dict:
    assert isinstance(value, dict) and list(value) == k, (k, value)
    return {{key: value[key] for key in k}}
@asset(cutoff=False, inputs={{"values": collect(mid)}})
def out(values: list) -> list:
    return values
""")


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize("late", ["", "up", "mid"], ids=["literal", "late-up", "late-mid"])
@pytest.mark.parametrize("batch", list(BATCHES))
def test_a_batched_call_gives_each_key_its_own_input(tmp_path, batch, late, pool):
    """In a batched call an input read key for key is a dict of the call's keys, whatever the
    keys of the call: a key the upstream has with its value, a key it lacks with the list of
    every value. Not one list for the whole call, by which key came first or how the keys
    were grouped; and no panic (`key_prep.rs`, "no entry found for key") or "never prepared"
    with two or more workers."""
    write_batched(tmp_path, BATCHES[batch], late)
    run(tmp_path, "up", "pipeline.py")
    report = run(tmp_path, "out", "pipeline.py", pool=pool)
    assert report["status"] == "success", report
    whole = sorted(key + "!" for key in UP)
    assert values(tmp_path, "mid") == {f"k={key}": key + "!" if key in UP else whole for key in MID}
    again = run(tmp_path, "out", "pipeline.py", pool=pool)
    assert again["steps_executed"] == 0, again


@pytest.mark.parametrize("pool", POOLS)
def test_a_batched_call_from_nothing_gives_each_key_its_own_input(tmp_path, pool):
    write_batched(tmp_path, "2")
    report = run(tmp_path, "out", "pipeline.py", pool=pool)
    assert report["status"] == "success", report
    whole = sorted(key + "!" for key in UP)
    assert values(tmp_path, "mid") == {f"k={key}": key + "!" if key in UP else whole for key in MID}


@pytest.mark.parametrize("pool", POOLS)
def test_a_lazy_table_over_a_key_the_upstream_lacks_is_an_error_naming_it(tmp_path, pool):
    """One lazy table has an artifact per key of the call: a key that reads every key's value
    has no place in it. The step fails saying so; it is not handed some other value."""
    pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")
    tmp_path.mkdir(parents=True, exist_ok=True)
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(f"""
import duckdb
import pyarrow as pa
from barca import asset, partitions
@asset(cutoff=False, partitions={{"k": partitions({UP!r})}})
def up(k: str) -> pa.Table:
    return pa.table({{"n": [1]}})
@asset(cutoff=False, partitions={{"k": partitions({MID!r})}}, inputs={{"value": up}}, batch="all")
def mid(k: list, value: duckdb.DuckDBPyRelation) -> dict:
    return {{key: 1 for key in k}}
""")
    proc = barca(tmp_path, "get", "mid", "pipeline.py", env=clean_env(BARCA_POOL_SIZE=pool))
    assert proc.returncode == 1, proc.stdout[-2000:] + proc.stderr[-4000:]
    assert "the upstream has no key" in proc.stderr, proc.stderr[-4000:]
    assert "k=q" in proc.stderr and "panicked" not in proc.stderr, proc.stderr[-4000:]


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize("cached", [False, True], ids=["cold", "upstream-cached"])
def test_an_ordering_only_input_of_a_partitioned_step_is_none(tmp_path, cached, pool):
    """`inputs={"_name": up}` orders the step and loads nothing: the parameter is `None`. A
    key of a partitioned step was called without it (`TypeError: mid() missing 2 required
    positional arguments: '_value' and '_lone'`), for a partitioned upstream and for an
    unpartitioned one."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, collect, partitions
@asset(cutoff=False, partitions={"k": partitions(["a", "b"])})
def up(k: str) -> str:
    return k + "!"
@asset(cutoff=False)
def lone() -> int:
    return 1
@asset(cutoff=False, partitions={"k": partitions(["q", "a"])}, inputs={"_value": up, "_lone": lone})
def mid(k: str, _value, _lone) -> list:
    return [k, _value, _lone]
@asset(cutoff=False, inputs={"values": collect(mid)})
def out(values: list) -> list:
    return values
""")
    if cached:
        run(tmp_path, "up", "pipeline.py")
        run(tmp_path, "lone", "pipeline.py")
    report = run(tmp_path, "out", "pipeline.py", pool=pool)
    assert report["status"] == "success", report
    assert values(tmp_path, "mid") == {"k=q": ["q", None, None], "k=a": ["a", None, None]}


@pytest.mark.parametrize("pool", POOLS)
def test_a_dry_run_counts_each_key_once(tmp_path, pool):
    """A step with another number of keys than the partitioned step it reads was planned
    whole in every chunk of that step's keys, so a dry run counted each of its keys once per
    chunk: 5, 10 and 15 keys to run at pool 1, 2 and 3 (#1391)."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(f"""
from barca import asset, collect, partitions
@asset(cutoff=False, partitions={{"k": partitions({FIRST!r})}})
def first(k: str) -> str:
    return k + "!"
@asset(cutoff=False, partitions={{"k": partitions({FIVE!r})}}, inputs={{"value": first}})
def second(k: str, value) -> list:
    return value if isinstance(value, list) else [value]
@asset(cutoff=False, inputs={{"values": collect(second)}})
def total(values: list) -> int:
    return sum(len(value) for value in values)
""")
    report = run(tmp_path, "total", "pipeline.py", "--dry-run", pool=pool)
    second = next(step for step in report["steps"] if step["id"] == "pipeline.py:second")
    assert second["partitions"]["will_run"] == len(FIVE), second
    done = run(tmp_path, "total", "pipeline.py", pool=pool)
    assert done["steps_executed"] == len(FIRST) + len(FIVE) + 1, done
    assert values(tmp_path, "total") == 3 + 2 * len(FIRST)
