"""`--partition` on a key its same-named upstream lacks computes it as a full build does (#1403).

`second` and `first` have the same dimension and other keys. A key of `second` that `first`
has reads its own key of `first`; a key `first` lacks reads every key of it (#1386). Up to
0.63.9 `--partition` decided "key for key" from the dimension names, narrowed `first` to
the selected values it has, and so computed such a key from part of `first` (exit 0, under
a run hash of its own), or never prepared it (exit 3) when `first` had none of them.

Now a selected key `first` lacks makes `first` an upstream read whole, as a fan-in above the
target is (#1390): every key of it is a cache hit, or runs with `--with-upstream`, or the
command is a usage error that counts the steps. Each test compares every artifact (its
name is its run hash) and its bytes with a full build's.
"""

import json
from pathlib import Path

import pytest

from .helpers import barca, clean_env

POOLS = ["1", "2", "3", "8"]

HEAD = "from barca import asset, partitions, partitions_from\n"

# The pipeline of the issue.
STATIC = (
    HEAD
    + """
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c"])})
def first(k: str) -> str:
    return k + "!"
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c", "x", "y"])}, inputs={"value": first})
def second(k: str, value) -> list:
    return value if isinstance(value, list) else [value]
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c", "x", "y"])}, inputs={"s": second})
def third(k: str, s: list) -> str:
    return f"{k}: {sorted(s)}"
"""
)

# The same keys through `partitions_from` chains of partitioned nodes: known before the run.
CHAINED = (
    HEAD
    + """
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c"])})
def base(k: str) -> str:
    return k + "!"
@asset(cutoff=True, partitions={"k": partitions_from(base)})
def first(k: str, base: str) -> str:
    return base
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c", "x", "y"])}, inputs={"value": first})
def second(k: str, value) -> list:
    return value if isinstance(value, list) else [value]
@asset(cutoff=True, partitions={"k": partitions_from(second)})
def third(k: str, second: list) -> str:
    return f"{k}: {sorted(second)}"
"""
)

# Two dimensions: `first` lacks every key with k=x, whatever its day.
TWO_DIMS = (
    HEAD
    + """
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c"]), "day": partitions(["d1", "d2"])})
def first(k: str, day: str) -> str:
    return k + day + "!"
@asset(cutoff=True,
    partitions={"k": partitions(["a", "b", "c", "x", "y"]), "day": partitions(["d1", "d2"])},
    inputs={"value": first},
)
def second(k: str, day: str, value) -> list:
    return value if isinstance(value, list) else [value]
@asset(cutoff=True,
    partitions={"k": partitions(["a", "b", "c", "x", "y"]), "day": partitions(["d1", "d2"])},
    inputs={"s": second},
)
def third(k: str, day: str, s: list) -> str:
    return f"{k}/{day}: {sorted(s)}"
"""
)

# The keys of `second` are a list known only once `keys` ran. The selected values are known:
# `first` is read whole when it lacks one of them.
LATE = (
    HEAD
    + """
@asset(cutoff=True)
def keys() -> list:
    return ["a", "b", "c", "x", "y"]
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c"])})
def first(k: str) -> str:
    return k + "!"
@asset(cutoff=True, partitions={"k": partitions_from(keys)}, inputs={"value": first})
def second(k: str, value) -> list:
    return value if isinstance(value, list) else [value]
@asset(cutoff=True, partitions={"k": partitions_from(second)})
def third(k: str, second: list) -> str:
    return f"{k}: {sorted(second)}"
"""
)

# The keys of `first` are known only once `keys` ran: whether it has a selected key cannot
# be decided before the run, so it is read whole for any selection.
LATE_UPSTREAM = (
    HEAD
    + """
@asset(cutoff=True)
def keys() -> list:
    return ["a", "b", "c"]
@asset(cutoff=True, partitions={"k": partitions_from(keys)})
def first(k: str) -> str:
    return k + "!"
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c", "x", "y"])}, inputs={"value": first})
def second(k: str, value) -> list:
    return value if isinstance(value, list) else [value]
@asset(cutoff=True, partitions={"k": partitions_from(second)})
def third(k: str, second: list) -> str:
    return f"{k}: {sorted(second)}"
"""
)

# One call for the selected keys of `second`: a dict with the value of a key `first` has
# and the list for a key it lacks.
BATCHED = (
    HEAD
    + """
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c"])})
def first(k: str) -> str:
    return k + "!"
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c", "x", "y"])}, inputs={"value": first}, batch="all")
def second(k: list, value: dict) -> dict:
    return {key: v if isinstance(v, list) else [v] for key, v in value.items()}
@asset(cutoff=True, partitions={"k": partitions(["a", "b", "c", "x", "y"])}, inputs={"s": second})
def third(k: str, s: list) -> str:
    return f"{k}: {sorted(s)}"
"""
)

SOURCES = {
    "static": STATIC,
    "chained": CHAINED,
    "two_dims": TWO_DIMS,
    "late": LATE,
    "late_upstream": LATE_UPSTREAM,
    "batched": BATCHED,
}

# (pipeline, --partition, the nodes read whole, what the usage error of a run from nothing
# counts, how many steps it counts once `--partition <aligned>` of the target was computed:
# `None` when that run already computed the upstream whole).
ALIGNED = {
    "static": "k=a",
    "chained": "k=a",
    "two_dims": '{"k": "a", "day": "d1"}',
    "late": "k=a",
    "late_upstream": "k=a",
    "batched": "k=a",
}
CASES = [
    ("static", "k=a,x", ["first"], "2 steps outside the selection (first: 2 keys)", 2),
    ("static", "k=x", ["first"], "3 steps outside the selection (first: 3 keys)", 2),
    ("chained", "k=a,x", ["base", "first"], "2 steps outside the selection", 2),
    ("chained", "k=y", ["base", "first"], "3 steps outside the selection", 2),
    ("two_dims", "k=x", ["first"], "6 steps outside the selection (first: 6 keys)", 5),
    (
        "two_dims",
        '[{"k": "x", "day": "d1"}, {"k": "a", "day": "d2"}]',
        ["first"],
        "5 steps outside the selection (first: 5 keys)",
        4,
    ),
    ("late", "k=x", ["first"], "3 steps outside the selection (first: 3 keys)", 2),
    ("late", "k=a,x", ["first"], "2 steps outside the selection (first: 2 keys)", 2),
    ("late_upstream", "k=x", ["first"], "outside the selection", None),
    ("late_upstream", "k=a", ["first"], "outside the selection", None),
    ("batched", "k=a,x", ["first"], "2 steps outside the selection (first: 2 keys)", 2),
]
IDS = [f"{name}:{selection}" for name, selection, *_ in CASES]


def write(project: Path, name: str) -> Path:
    project.mkdir(parents=True, exist_ok=True)
    (project / "barca.toml").touch()
    (project / "pipeline.py").write_text(SOURCES[name])
    return project


def get(project: Path, *args: str, pool: str = "2"):
    return barca(
        project, "get", *args, "pipeline.py", "--json", env=clean_env(BARCA_POOL_SIZE=pool)
    )


def ok(project: Path, *args: str, pool: str = "2") -> dict:
    proc = get(project, *args, pool=pool)
    assert proc.returncode == 0, proc.stdout[-2000:] + proc.stderr[-4000:]
    return json.loads(proc.stdout)


def artifacts(project: Path) -> dict[str, bytes]:
    """Every result file of the project, by node directory and file name (the run hash)."""
    root = project / ".barca" / "artifacts"
    return {
        f"{path.parent.parent.name}/{path.name}": path.read_bytes()
        for path in root.glob("*/*/*")
        if path.is_file()
    }


def returned(report: dict) -> dict[str, str]:
    """Each returned key of the target and its artifact file name."""
    return {
        key: Path(value["_barca_artifact"]["path"]).name
        for key, value in report["final_output"].items()
    }


def will_run(report: dict) -> dict[str, list[str]]:
    """The keys of each node a run executed, or a dry run says it would."""
    return {
        step["id"]: sorted(step["partitions"]["will_run_keys"])
        for step in report["steps"]
        if step.get("partitions")
    }


@pytest.fixture(scope="module")
def full(tmp_path_factory) -> dict[str, tuple[dict[str, bytes], dict[str, str]]]:
    """A full build of each pipeline from nothing: its artifacts and the target's keys."""
    root = tmp_path_factory.mktemp("full")
    built = {}
    for name in SOURCES:
        project = write(root / name, name)
        report = ok(project, "third", pool="8")
        built[name] = (artifacts(project), returned(report))
    return built


def check_selected(project: Path, report: dict, reference, whole: list[str]) -> None:
    """The run returned the full build's artifact of each selected key, computed nothing a
    full build does not have, and read `whole` over every key."""
    everything, keys = reference
    got = returned(report)
    assert got, report
    assert got == {key: keys[key] for key in got}, "another run hash than a full build's"
    here = artifacts(project)
    assert set(here) <= set(everything), sorted(set(here) - set(everything))
    assert all(everything[name] == content for name, content in here.items())
    for node in whole:
        want = {name for name in everything if name.startswith(f"pipeline.py--{node}/")}
        assert want <= set(here), f"{node} was not computed over every key"
    assert report["partition_selection"]["upstream_nodes"] == [f"pipeline.py:{n}" for n in whole]


def refused(project: Path, *args: str, pool: str) -> str:
    """The usage error of a run that would execute steps outside the selection; nothing ran."""
    before = artifacts(project) if (project / ".barca" / "artifacts").exists() else {}
    proc = get(project, *args, pool=pool)
    assert proc.returncode == 2, proc.stdout[-2000:] + proc.stderr[-4000:]
    error = json.loads(proc.stderr.strip().splitlines()[-1])
    assert error["kind"] == "usage" and "--with-upstream" in error["remediation"], error
    after = artifacts(project) if (project / ".barca" / "artifacts").exists() else {}
    assert after == before
    return error["error"]


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize(("name", "selection", "whole", "cold", "partly"), CASES, ids=IDS)
def test_a_key_the_upstream_lacks_is_computed_as_a_full_build_computes_it(
    tmp_path, full, name, selection, whole, cold, partly, pool
):
    select = ("third", "--partition", selection)

    # From nothing: the other keys of the upstream would run, so the flag is required, by
    # the dry run and by the run alike.
    project = write(tmp_path / "cold", name)
    for extra in ([], ["--dry-run"]):
        assert cold in refused(project, *select, *extra, pool=pool)
    predicted = ok(project, *select, "--dry-run", "--with-upstream", pool=pool)
    report = ok(project, *select, "--with-upstream", pool=pool)
    assert report["status"] == "success", report
    check_selected(project, report, full[name], whole)
    if "late" not in name:  # a dry run cannot list keys that are known late
        planned = will_run(predicted)
        assert planned
        assert planned == {key: will_run(report)[key] for key in planned}
        assert {s["id"] for s in predicted["steps"] if s["action"] == "unknown"} == set(
            will_run(report)
        ) - set(planned)
    # Nothing is left to compute for those keys, and a full build computes only the rest.
    again = ok(project, *select, pool=pool)
    assert again["steps_executed"] == 0, again
    assert returned(again) == returned(report)
    computed = len(artifacts(project))
    rest = ok(project, "third", pool=pool)
    assert rest["steps_executed"] == len(full[name][0]) - computed, rest
    assert artifacts(project) == full[name][0]

    # With the upstream cached no flag is needed, and the dry run says the same.
    project = write(tmp_path / "cached", name)
    ok(project, "first", pool=pool)
    predicted = ok(project, *select, "--dry-run", pool=pool)
    report = ok(project, *select, pool=pool)
    check_selected(project, report, full[name], whole)
    ran = will_run(report)
    assert not ran["pipeline.py:first"] and not ran.get("pipeline.py:base"), ran
    if "late" not in name:
        planned = will_run(predicted)
        assert planned
        assert planned == {key: will_run(report)[key] for key in planned}
        assert {s["id"] for s in predicted["steps"] if s["action"] == "unknown"} == set(
            will_run(report)
        ) - set(planned)

    # With some of it cached, the rest is counted, then run.
    project = write(tmp_path / "partly", name)
    ok(project, "third", "--partition", ALIGNED[name], "--with-upstream", pool=pool)
    if partly is None:
        report = ok(project, *select, pool=pool)
    else:
        message = refused(project, *select, pool=pool)
        assert f"{partly} step" in message, message
        report = ok(project, *select, "--with-upstream", pool=pool)
    check_selected(project, report, full[name], whole)


@pytest.mark.parametrize("pool", POOLS)
@pytest.mark.parametrize("name", ["static", "chained", "two_dims", "late", "batched"])
def test_a_selection_of_keys_the_upstream_has_narrows_it_as_before(tmp_path, full, name, pool):
    """Every selected key reads its own key of `first`: only that key of it runs, with no
    flag, and nothing is reported as read whole."""
    project = write(tmp_path, name)
    select = ("third", "--partition", ALIGNED[name])
    predicted = ok(project, *select, "--dry-run", pool=pool)
    report = ok(project, *select, pool=pool)
    for result in (predicted, report):
        assert "upstream_nodes" not in result["partition_selection"], result
        assert result["partition_selection"]["skipped_nodes"] == []
    everything, keys = full[name]
    got = returned(report)
    assert len(got) == 1 and got == {key: keys[key] for key in got}
    here = artifacts(project)
    assert all(everything[path] == content for path, content in here.items())
    # One key of each partitioned node, and the list of keys where there is one.
    assert len(here) == len({path.split("/")[0] for path in everything}), sorted(here)


@pytest.mark.parametrize("pool", POOLS)
def test_the_reader_named_as_the_target_is_computed_from_the_whole_upstream(tmp_path, pool):
    """The reader itself as the target, with a key the upstream has and one it lacks."""
    project = write(tmp_path, "static")
    proc = get(project, "second", "--partition", "k=x,a", "--with-upstream", pool=pool)
    assert proc.returncode == 0, proc.stdout[-2000:] + proc.stderr[-4000:]
    proc = barca(project, "get", "second", "pipeline.py", "--partition", "k=x,a", "-o", "value")
    assert proc.returncode == 0, proc.stderr[-4000:]
    assert json.loads(proc.stdout) == {"k=a": ["a!"], "k=x": ["a!", "b!", "c!"]}
    alone = write(tmp_path / "alone", "static")
    proc = barca(
        alone,
        *("get", "second", "pipeline.py", "--partition", "k=y", "--with-upstream", "-o", "value"),
        env=clean_env(BARCA_POOL_SIZE=pool),
    )
    assert proc.returncode == 0, proc.stderr[-4000:]
    assert json.loads(proc.stdout) == {"k=y": ["a!", "b!", "c!"]}


def test_with_no_target_a_reader_with_a_selected_key_its_upstream_lacks_is_skipped(tmp_path):
    """No target has selected keys, so nothing says which nodes to bring up to date whole:
    the reader is skipped like a fan-in, with what is below it, and never computed from the
    selected keys of its upstream."""
    project = write(tmp_path, "static")
    skipped = ["pipeline.py:second", "pipeline.py:third"]
    for extra in (["--dry-run"], []):
        report = ok(project, "--partition", "k=a,x", *extra)
        selection = report["partition_selection"]
        assert selection["skipped_nodes"] == skipped, report
        assert [node["id"] for node in selection["nodes"]] == ["pipeline.py:first"]
        details = {step["id"]: step.get("detail", "") for step in report["steps"]}
        assert details["pipeline.py:second"].startswith(
            "reads every key of 'first' for a selected key that 'first' does not have"
        ), details
    assert {path.split("/")[0] for path in artifacts(project)} == {"pipeline.py--first"}
    proc = barca(project, "plan", "pipeline.py", "--partition", "k=x")
    assert proc.returncode == 0, proc.stderr[-4000:]
    assert json.loads(proc.stdout)["partition_selection"]["skipped_nodes"] == skipped
    assert "--partition skips a fan-in that reads every key: second" in proc.stderr
    # With keys the upstream has, nothing is skipped.
    report = ok(project, "--partition", "k=a,b")
    assert report["partition_selection"]["skipped_nodes"] == []
    assert sorted(returned(report)) == ["k=a", "k=b"]
