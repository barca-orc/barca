"""A cached run of a partitioned step that reads a step partitioned otherwise (#1405).

`detail(k, day)` reads `base(k)`: no key of `detail` is a key of `base`, so each reads the
whole of `base`. After a first run `base` is proven fresh and left out of the next run's plan,
which then loads only the keys of `base` its readers ask for, and it asked for `detail`'s own
keys (`base[day=d1,k=a]`), which `base` does not have. Nothing of `base` was loaded, and the
run stopped with "upstream 'pipeline.py:base' has no registered expanded steps" (exit 3), at
every pool size and on every later run of the project."""

import json
import os
import subprocess
from collections import Counter
from pathlib import Path

import pytest

from .helpers import RUN
from .helpers import barca as run_barca

POOLS = [1, 2, 3, 8]
KEYS = ["a", "b", "c"]

HEAD = """
import os
from barca import asset, partitions

KEYS = ["a", "b", "c"]


def _called(name, key):
    with open(os.environ["CALLS"], "a") as f:
        f.write(f"{name}[{key}]\\n")


@asset(partitions={"k": partitions(KEYS)})
def base(k: str) -> int:
    _called("base", f"k={k}")
    return ord(k)
"""

# More dimensions than `base`.
WIDER = (
    HEAD
    + """

@asset(inputs={"b": base}, partitions={"k": partitions(KEYS), "day": partitions(["d1", "d2"])})
def detail(k: str, day: str, b: list) -> str:
    _called("detail", f"day={day},k={k}")
    return f"v1 {k}/{day}: {sorted(b)}"
"""
)

# One dimension, not the one `base` has.
OTHER = (
    HEAD
    + """

@asset(inputs={"b": base}, partitions={"day": partitions(["d1", "d2"])})
def detail(day: str, b: list) -> str:
    _called("detail", f"day={day}")
    return f"v1 {day}: {sorted(b)}"
"""
)

BASE = Counter(f"base[k={k}]" for k in KEYS)
WIDER_KEYS = [f"day={day},k={k}" for day in ("d1", "d2") for k in KEYS]
OTHER_KEYS = ["day=d1", "day=d2"]


def make(root: Path, source: str) -> Path:
    root.mkdir()
    (root / "pipeline.py").write_text(source)
    (root / "barca.toml").write_text("")
    return root


def run(project: Path, pool: int, *args: str) -> subprocess.CompletedProcess:
    env = {
        **os.environ,
        "BARCA_REMOTE": "off",
        "BARCA_POOL_SIZE": str(pool),
        "CALLS": str(project / "calls.txt"),
    }
    for key in ("BARCA_OUTPUT", "BARCA_SERVER"):
        env.pop(key, None)
    return run_barca(project, *args, "--json", env=env, timeout=RUN)


def cli(project: Path, pool: int, *args: str) -> dict:
    proc = run(project, pool, *args)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


def calls(project: Path) -> Counter:
    path = project / "calls.txt"
    return Counter(path.read_text().splitlines()) if path.exists() else Counter()


def values(project: Path, d: dict) -> dict:
    return {
        key: json.loads((project / ref["_barca_artifact"]["path"]).read_text())
        for key, ref in d["final_output"].items()
    }


def wider(version: str = "v1") -> dict:
    return {
        f"day={day},k={k}": f"{version} {k}/{day}: [97, 98, 99]"
        for day in ("d1", "d2")
        for k in KEYS
    }


def other(version: str = "v1") -> dict:
    return {f"day={day}": f"{version} {day}: [97, 98, 99]" for day in ("d1", "d2")}


def edit(project: Path) -> None:
    path = project / "pipeline.py"
    path.write_text(path.read_text().replace('f"v1 ', 'f"v2 '))


@pytest.mark.parametrize("target", [("detail",), ()])
@pytest.mark.parametrize("pool", POOLS)
def test_a_second_run_is_a_cache_hit(tmp_path, pool, target):
    project = make(tmp_path / "p", WIDER)
    first = cli(project, pool, "get", *target, "pipeline.py")
    assert first["steps_executed"] == 9
    ran = BASE + Counter(f"detail[{key}]" for key in WIDER_KEYS)
    assert calls(project) == ran

    dry = cli(project, pool, "get", *target, "pipeline.py", "--dry-run")
    assert dry["summary"]["will_run"] == 0
    for _ in range(2):
        again = cli(project, pool, "get", *target, "pipeline.py")
        assert again["status"] == "success"
        assert again["steps_executed"] == 0
        assert calls(project) == ran
    d = cli(project, pool, "get", "detail", "pipeline.py")
    assert values(project, d) == wider()


@pytest.mark.parametrize("pool", POOLS)
def test_a_reader_run_after_its_upstream_reads_every_key_of_it(tmp_path, pool):
    # Partly cached: `base` from an earlier run, `detail` never run.
    project = make(tmp_path / "p", WIDER)
    assert cli(project, pool, "get", "base", "pipeline.py")["steps_executed"] == 3
    dry = cli(project, pool, "get", "detail", "pipeline.py", "--dry-run")
    assert dry["summary"]["will_run"] == 6

    d = cli(project, pool, "get", "detail", "pipeline.py")
    assert d["steps_executed"] == 6
    assert calls(project) == BASE + Counter(f"detail[{key}]" for key in WIDER_KEYS)
    assert values(project, d) == wider()
    assert cli(project, pool, "get", "detail", "pipeline.py")["steps_executed"] == 0


@pytest.mark.parametrize(
    ("source", "keys", "expected"),
    [(WIDER, WIDER_KEYS, wider), (OTHER, OTHER_KEYS, other)],
    ids=["more-dimensions", "another-dimension"],
)
@pytest.mark.parametrize("pool", POOLS)
def test_an_edited_reader_runs_again_over_its_cached_upstream(
    tmp_path, pool, source, keys, expected
):
    project = make(tmp_path / "p", source)
    first = cli(project, pool, "get", "detail", "pipeline.py")
    assert first["steps_executed"] == 3 + len(keys)
    assert values(project, first) == expected()
    assert cli(project, pool, "get", "detail", "pipeline.py")["steps_executed"] == 0

    edit(project)
    dry = cli(project, pool, "get", "detail", "pipeline.py", "--dry-run")
    assert dry["summary"]["will_run"] == len(keys)
    d = cli(project, pool, "get", "detail", "pipeline.py")
    assert d["steps_executed"] == len(keys)
    # `base` ran once, in the first run; every key of `detail` twice, each time with all of it.
    assert calls(project) == BASE + Counter({f"detail[{key}]": 2 for key in keys})
    assert values(project, d) == expected("v2")
    assert cli(project, pool, "get", "detail", "pipeline.py")["steps_executed"] == 0


@pytest.mark.parametrize("pool", POOLS)
def test_selected_keys_of_a_cached_reader_are_a_cache_hit(tmp_path, pool):
    project = make(tmp_path / "p", WIDER)
    assert cli(project, pool, "get", "detail", "pipeline.py")["steps_executed"] == 9
    ran = calls(project)
    select = ("get", "detail", "pipeline.py", "--partition", "k=a")
    assert cli(project, pool, *select, "--dry-run")["summary"]["will_run"] == 0
    d = cli(project, pool, *select)
    assert d["steps_executed"] == 0
    assert calls(project) == ran
    assert values(project, d) == {k: v for k, v in wider().items() if k.endswith("k=a")}

    # Edited: the selected keys run again, reading the cached upstream whole.
    edit(project)
    assert cli(project, pool, *select, "--dry-run")["summary"]["will_run"] == 2
    d = cli(project, pool, *select)
    assert d["steps_executed"] == 2
    assert values(project, d) == {k: v for k, v in wider("v2").items() if k.endswith("k=a")}
