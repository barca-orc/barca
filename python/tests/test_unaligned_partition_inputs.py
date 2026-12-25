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
@asset
def right() -> list:
    time.sleep({sleep!r})
    return {right!r}
@asset(partitions={{"k": partitions({FIRST!r})}})
def first(k: str) -> str:
    return k + "!"
@asset(partitions={{"k": partitions_from(right)}}, inputs={{"value": first}})
def second(k: str, value) -> list:
    return value if isinstance(value, list) else [value]
@asset(inputs={{"values": collect(second)}})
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
