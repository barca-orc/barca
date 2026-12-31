"""A step that reads a node and a fan-in below that node is planned and run (#1404).

`base(k)`; `total = collect(base)`; `by_other(other)` reading `total`; `outk(k)` reading
`collect(by_other)` and `base`. `outk` is the only step that reads `base` key for key, so the
planner fused the two into one chain, and that chain then depended on `by_other`, which
depends on `total`, which depends on the chain. No chain of a cycle is given a phase: the plan
had no step, and `barca get` exited 0 with `status: success` and nothing computed.

Two chains that read each other through fan-ins (`MUTUAL`) had the same cause: beside an
unrelated chain the run exited 0 having run only that chain."""

import json
import subprocess
from collections import Counter
from pathlib import Path

import pytest

from .helpers import RUN, clean_env
from .helpers import barca as run_barca

POOLS = [1, 2, 3, 8]
KEYS = ["k0", "k1", "k2"]

PIPELINE = """
import os
from barca import asset, collect, partitions

KEYS = ["k0", "k1", "k2"]


def _called(name, key):
    with open(os.environ["CALLS"], "a") as f:
        f.write(f"{name}[{key}]\\n")


@asset(cutoff=False, partitions={"k": partitions(KEYS)})
def base(k: str) -> int:
    _called("base", f"k={k}")
    return 10 + int(k[1:])


@asset(cutoff=False, inputs={"values": collect(base)})
def total(values: list) -> int:
    _called("total", len(values))
    return sum(values)


@asset(cutoff=False, inputs={"s": total}, partitions={"other": partitions(["x", "y"])})
def by_other(other: str, s: int) -> str:
    _called("by_other", f"other={other}")
    return f"{other}{s}"


@asset(cutoff=False, inputs={"o": collect(by_other), "b": base}, partitions={"k": partitions(KEYS)})
def outk(k: str, o: list, b: int) -> str:
    _called("outk", f"k={k}")
    return f"{k} {b} {sorted(o)}"
"""

ALL = Counter(
    [f"base[k={k}]" for k in KEYS]
    + ["total[3]", "by_other[other=x]", "by_other[other=y]"]
    + [f"outk[k={k}]" for k in KEYS]
)


def make(root: Path, source: str = PIPELINE) -> Path:
    root.mkdir()
    (root / "pipeline.py").write_text(source)
    (root / "barca.toml").write_text("")
    return root


def cli(project: Path, pool: int, *args: str) -> dict:
    env = clean_env(BARCA_REMOTE="off", BARCA_POOL_SIZE=str(pool), CALLS=str(project / "calls.txt"))
    proc: subprocess.CompletedProcess = run_barca(project, *args, "--json", env=env, timeout=RUN)
    assert proc.returncode == 0, proc.stderr
    out = proc.stdout.strip()
    # `barca plan` prints an indented document, a run one line.
    return json.loads(out if out.startswith("{\n") else out.splitlines()[-1])


def calls(project: Path) -> Counter:
    path = project / "calls.txt"
    return Counter(path.read_text().splitlines()) if path.exists() else Counter()


def values(project: Path, d: dict) -> dict:
    """The value of each key of the run's partitioned target."""
    return {
        key: json.loads((project / ref["_barca_artifact"]["path"]).read_text())
        for key, ref in d["final_output"].items()
    }


def outk(k: str) -> str:
    return f"{k} {10 + int(k[1:])} ['x33', 'y33']"


@pytest.mark.parametrize("pool", POOLS)
def test_every_step_is_planned_and_runs_once_with_its_inputs(tmp_path, pool):
    project = make(tmp_path / "p")
    plan = cli(project, pool, "plan", "pipeline.py")
    assert plan["total_steps"] == 9
    dry = cli(project, pool, "get", "pipeline.py", "--dry-run")
    assert dry["summary"]["will_run"] == 9
    assert not calls(project)

    d = cli(project, pool, "get", "outk", "pipeline.py")
    assert d["status"] == "success"
    assert d["steps_executed"] == 9
    assert calls(project) == ALL
    assert values(project, d) == {f"k={k}": outk(k) for k in KEYS}

    # And again, from cache: nothing runs, the same values.
    again = cli(project, pool, "get", "outk", "pipeline.py")
    assert again["status"] == "success"
    assert again["steps_executed"] == 0
    assert calls(project) == ALL
    assert values(project, again) == {f"k={k}": outk(k) for k in KEYS}
    assert cli(project, pool, "get", "pipeline.py", "--dry-run")["summary"]["will_run"] == 0


@pytest.mark.parametrize("pool", POOLS)
def test_a_run_of_the_whole_file_runs_every_step(tmp_path, pool):
    project = make(tmp_path / "p")
    d = cli(project, pool, "get", "pipeline.py")
    assert d["status"] == "success"
    assert d["steps_executed"] == 9
    assert calls(project) == ALL
    assert cli(project, pool, "get", "pipeline.py")["steps_executed"] == 0
    assert calls(project) == ALL


@pytest.mark.parametrize("pool", POOLS)
def test_with_the_fan_in_cached_only_what_is_below_it_runs(tmp_path, pool):
    project = make(tmp_path / "p")
    first = cli(project, pool, "get", "total", "pipeline.py")
    assert first["steps_executed"] == 4
    dry = cli(project, pool, "get", "outk", "pipeline.py", "--dry-run")
    assert dry["summary"]["will_run"] == 5

    d = cli(project, pool, "get", "outk", "pipeline.py")
    assert d["steps_executed"] == 5
    assert calls(project) == ALL
    assert values(project, d) == {f"k={k}": outk(k) for k in KEYS}


@pytest.mark.parametrize("pool", POOLS)
def test_one_selected_key_runs_once_with_everything_it_reads(tmp_path, pool):
    # `total` reads `base` whole, so `base` keeps its three keys; `outk` has the selected one.
    project = make(tmp_path / "p")
    select = ("get", "outk", "pipeline.py", "--partition", "k=k1", "--with-upstream")
    dry = cli(project, pool, *select, "--dry-run")
    assert dry["summary"]["will_run"] == 7
    assert not calls(project)

    d = cli(project, pool, *select)
    assert d["status"] == "success"
    assert d["steps_executed"] == 7
    assert calls(project) == ALL - Counter(["outk[k=k0]", "outk[k=k2]"])
    assert values(project, d) == {"k=k1": outk("k1")}

    # The other keys afterwards: only they run.
    rest = cli(project, pool, "get", "outk", "pipeline.py")
    assert rest["steps_executed"] == 2
    assert calls(project) == ALL
    assert values(project, rest) == {f"k={k}": outk(k) for k in KEYS}


# Two chains, each reading the other through a fan-in: `a(k)` then `b(k)`, `x(d)` then `y(d)`,
# where `b` collects `x` and `y` collects `a`. `p(k)` then `q(k)` is unrelated to them.
MUTUAL = """
import os
from barca import asset, collect, partitions

K = ["k0", "k1", "k2"]
D = ["d0", "d1"]


def _called(name, key):
    with open(os.environ["CALLS"], "a") as f:
        f.write(f"{name}[{key}]\\n")


@asset(cutoff=False, partitions={"k": partitions(K)})
def a(k: str) -> int:
    _called("a", k)
    return 1 + int(k[1:])


@asset(cutoff=False, partitions={"d": partitions(D)})
def x(d: str) -> int:
    _called("x", d)
    return 100 * (1 + int(d[1:]))


@asset(cutoff=False, inputs={"own": a, "allx": collect(x)}, partitions={"k": partitions(K)})
def b(k: str, own: int, allx: list) -> str:
    _called("b", k)
    return f"{k} {own} {sorted(allx)}"


@asset(cutoff=False, inputs={"own": x, "alla": collect(a)}, partitions={"d": partitions(D)})
def y(d: str, own: int, alla: list) -> str:
    _called("y", d)
    return f"{d} {own} {sorted(alla)}"


@asset(cutoff=False, partitions={"k": partitions(K)})
def p(k: str) -> str:
    _called("p", k)
    return k


@asset(cutoff=False, inputs={"own": p}, partitions={"k": partitions(K)})
def q(k: str, own: str) -> str:
    _called("q", k)
    return own + own
"""

MUTUAL_ALL = Counter(
    [f"{name}[{k}]" for name in "abpq" for k in KEYS]
    + [f"{name}[{d}]" for name in "xy" for d in ("d0", "d1")]
)


def value(project: Path, pool: int, node: str) -> dict:
    return values(project, cli(project, pool, "get", node, "pipeline.py"))


@pytest.mark.parametrize("pool", POOLS)
def test_two_chains_that_collect_each_other_run_every_step(tmp_path, pool):
    project = make(tmp_path / "p", MUTUAL)
    assert cli(project, pool, "plan", "pipeline.py")["total_steps"] == 16
    assert cli(project, pool, "get", "pipeline.py", "--dry-run")["summary"]["will_run"] == 16
    assert not calls(project)

    d = cli(project, pool, "get", "pipeline.py")
    assert d["status"] == "success"
    assert d["steps_executed"] == 16
    assert calls(project) == MUTUAL_ALL

    # The second run: nothing runs, and the values are those of the first.
    again = cli(project, pool, "get", "pipeline.py")
    assert again["status"] == "success"
    assert again["steps_executed"] == 0
    assert cli(project, pool, "get", "pipeline.py", "--dry-run")["summary"]["will_run"] == 0
    assert value(project, pool, "b") == {f"k={k}": f"{k} {1 + int(k[1:])} [100, 200]" for k in KEYS}
    assert value(project, pool, "y") == {
        "d=d0": "d0 100 [1, 2, 3]",
        "d=d1": "d1 200 [1, 2, 3]",
    }
    assert value(project, pool, "q") == {f"k={k}": k + k for k in KEYS}
    assert calls(project) == MUTUAL_ALL
