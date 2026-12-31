"""Every key of a partitioned step runs exactly once, at every pool size (#1391).

A step chained under one with another number of keys (`detail(k, day)` as the only consumer of
`base(k)`, or the one node of a chain that `--partition` narrowed, #1390) was planned once for
each chunk of the first step's keys, and the keys are cut into chunks by the pool size. So each
of its keys ran once per chunk: 15 steps for 9 at pool 2, 21 at pool 3, where a worker handed
the same key twice in one batch was dropped and the run failed with "worker for ... exited
with code 0". The dry run listed such a key once per chunk too."""

import json
import os
import subprocess
from collections import Counter
from pathlib import Path

import pytest

from .helpers import RUN
from .helpers import barca as run_barca

POOLS = [1, 2, 3, 8]

WIDER = """
import os
import time
from barca import asset, partitions

KEYS = {keys!r}


def _called(name, key):
    with open(os.environ["CALLS"], "a") as f:
        f.write(f"{{name}}[{{key}}]\\n")


@asset(cutoff=False, partitions={{"k": partitions(KEYS)}})
def base(k: str) -> int:
    _called("base", f"k={{k}}")
    return len(k)


@asset(cutoff=False,
    inputs={{"b": base}},
    partitions={{"k": partitions(KEYS), "day": partitions(["d1", "d2"])}},
)
def detail(k: str, day: str, b: list) -> str:
    _called("detail", f"day={{day}},k={{k}}")
    # Two executions of one key would write different bytes under the same run hash.
    return f"{{k}}/{{day}}: {{sorted(b)}} {{time.time_ns()}}"
"""

DIAMOND = """
import os
from barca import asset, collect, partitions

KEYS = {keys!r}


def _called(name, key):
    with open(os.environ["CALLS"], "a") as f:
        f.write(f"{{name}}[{{key}}]\\n")


@asset(cutoff=False, partitions={{"k": partitions(KEYS)}})
def base(k: str) -> int:
    _called("base", f"k={{k}}")
    return int(k[1:])


@asset(cutoff=False, inputs={{"b": base}}, partitions={{"k": partitions(KEYS)}})
def mid(k: str, b: int) -> int:
    _called("mid", f"k={{k}}")
    return b + 1000


@asset(cutoff=False, inputs={{"values": collect(base)}})
def total(values: list) -> int:
    _called("total", len(values))
    return sum(values)


@asset(cutoff=False, inputs={{"m": mid, "t": total}}, partitions={{"k": partitions(KEYS)}})
def join(k: str, m: int, t: int) -> str:
    _called("join", f"k={{k}}")
    return f"{{k}} {{m}} {{t}}"
"""


def make(root: Path, source: str, keys: int) -> Path:
    root.mkdir()
    (root / "pipeline.py").write_text(source.format(keys=[f"k{i}" for i in range(keys)]))
    (root / "barca.toml").write_text("")
    return root


def cli(project: Path, pool: int, *args: str) -> subprocess.CompletedProcess:
    env = {
        **os.environ,
        "BARCA_REMOTE": "off",
        "BARCA_POOL_SIZE": str(pool),
        "CALLS": str(project / "calls.txt"),
    }
    for key in ("BARCA_OUTPUT", "BARCA_SERVER"):
        env.pop(key, None)
    proc = run_barca(project, *args, "--json", env=env, timeout=RUN)
    assert proc.returncode == 0, proc.stderr
    return proc


def doc(proc: subprocess.CompletedProcess) -> dict:
    return json.loads(proc.stdout.strip().splitlines()[-1])


def calls(project: Path) -> Counter:
    path = project / "calls.txt"
    return Counter(path.read_text().splitlines()) if path.exists() else Counter()


def selected(d: dict, name: str) -> int:
    """How many keys of `name` the run reports selected (`partition_selection.nodes`)."""
    nodes = d["partition_selection"]["nodes"]
    return next(n["selected"] for n in nodes if n["id"] == f"pipeline.py:{name}")


def node(d: dict, name: str) -> dict:
    return next(s for s in d["steps"] if s["id"].endswith(f":{name}"))


@pytest.mark.parametrize("keys", [3, 8])
@pytest.mark.parametrize("pool", POOLS)
def test_a_step_with_more_dimensions_than_its_only_upstream_runs_each_key_once(
    tmp_path, pool, keys
):
    project = make(tmp_path / "p", WIDER, keys)
    d = doc(cli(project, pool, "get", "detail", "pipeline.py"))
    names = [f"k{i}" for i in range(keys)]
    assert calls(project) == Counter(
        [f"base[k={k}]" for k in names]
        + [f"detail[day={day},k={k}]" for k in names for day in ("d1", "d2")]
    )
    assert d["steps_executed"] == keys * 3
    assert d["status"] == "success"
    # One result file for each key (a second execution would write the same path again).
    results = [f for f in (project / ".barca" / "artifacts").rglob("*") if f.is_file()]
    assert len([f for f in results if "detail" in f.parent.parent.name]) == keys * 2


@pytest.mark.parametrize("pool", POOLS)
def test_selected_keys_of_a_wider_target_run_once_beside_an_upstream_kept_whole(tmp_path, pool):
    # `detail` reads `base` whole (its keys differ), so `base` keeps every key and `detail`
    # is the one node of the chain that is narrowed.
    project = make(tmp_path / "p", WIDER, 8)
    select = ("get", "detail", "pipeline.py", "--partition", "k=k0", "--with-upstream")
    dry = doc(cli(project, pool, *select, "--dry-run"))
    assert sorted(node(dry, "detail")["partitions"]["will_run_keys"]) == [
        "day=d1,k=k0",
        "day=d2,k=k0",
    ]
    assert dry["summary"]["will_run"] == 10
    assert not calls(project)

    d = doc(cli(project, pool, *select))
    assert calls(project) == Counter(
        [f"base[k=k{i}]" for i in range(8)] + ["detail[day=d1,k=k0]", "detail[day=d2,k=k0]"]
    )
    assert d["steps_executed"] == 10
    assert selected(d, "detail") == 2
    assert d["partition_selection"]["upstream_nodes"] == ["pipeline.py:base"]


@pytest.mark.parametrize("pool", POOLS)
def test_a_narrowed_node_chained_under_one_kept_whole_is_predicted_and_run_once(tmp_path, pool):
    # base(k) -> mid(k) -> join(k), and total = collect(base) -> join: `base` is read whole by
    # `total`, so it keeps its 8 keys, and `mid`, chained under it, has the selected one.
    project = make(tmp_path / "p", DIAMOND, 8)
    select = ("get", "join", "pipeline.py", "--partition", "k=k0", "--with-upstream")
    dry = doc(cli(project, pool, *select, "--dry-run"))
    assert node(dry, "mid")["partitions"]["will_run_keys"] == ["k=k0"]
    assert node(dry, "join")["partitions"]["will_run_keys"] == ["k=k0"]
    assert node(dry, "base")["partitions"]["will_run"] == 8
    assert dry["summary"]["will_run"] == 11
    assert not calls(project)

    d = doc(cli(project, pool, *select))
    assert calls(project) == Counter(
        [f"base[k=k{i}]" for i in range(8)] + ["total[8]", "mid[k=k0]", "join[k=k0]"]
    )
    # The run is what the dry run said.
    assert d["steps_executed"] == dry["summary"]["will_run"]
    assert selected(d, "mid") == 1
    assert selected(d, "join") == 1
    assert sorted(d["partition_selection"]["upstream_nodes"]) == [
        "pipeline.py:base",
        "pipeline.py:total",
    ]
