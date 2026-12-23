"""A prediction whose caller is handed the keys decides them by window too (#656).

A node's key views (`barca status NODE --grid`, `--keys`, `--overview`, `--key`, and the
server's `/assets/{name}/partitions/...`) and `barca sql`'s views read every key of a
partitioned node, and which of them would run, from the prediction. It held every key for
them. It now decides the keys by window and lists the ids afterwards. Nothing printed may
differ: these tests run each read holding every key (`BARCA_TEST_PREDICT_WINDOW=0`) and in
windows of a few keys, and compare the documents after each change a prediction has to see.

Contract: specs/behavior/performance.md ("Predictions over many keys").
"""

import json
import re
import shutil
from pathlib import Path

import pytest

from .helpers import barca, clean_env
from .served import Serve
from .test_predict_windows import PIPELINE, STATE, edit, get, lose, scrub, write

# (pool size, keys per window). A window of 0 holds every key.
WINDOWS = {"1": ("1", "4096"), "3": ("2", "7")}
GRIDS = tuple(
    ("status", node, "pipeline.py", "--grid", "--json")
    for node in ("cleaned", "scored", "ranked", "named", "shipped", "listed")
)
VIEWS = (
    *GRIDS,
    ("status", "ranked", "pipeline.py", "--keys", "--json"),
    ("status", "ranked", "pipeline.py", "--keys", "--needs-run", "--json"),
    ("status", "scored", "pipeline.py", "--keys", "--state", "failed,blocked,stale", "--json"),
    ("status", "scored", "pipeline.py", "--overview", "--json"),
    ("status", "ranked", "pipeline.py", "--key", "retailer=r12", "--json"),
    ("status", "cleaned", "pipeline.py", "--key", "retailer=r07", "--json"),
)
QUERIES = (
    ("sql", "select count(*) as n from cleaned", "pipeline.py", "--json"),
    ("sql", "select count(*) as n from ranked", "pipeline.py", "--json"),
    ("sql", "select count(*) as n from shipped", "pipeline.py", "--json"),
)
DECIDED = re.compile(r"dry run: decided \((\d+) keys held, (\d+) windows,")


def read(project: Path, args: tuple[str, ...], pool: str, window: str) -> tuple[object, int, int]:
    """One read: what it printed (its exit code and document, or its error), the most keys
    a prediction of it held and the windows it decided keys in."""
    env = clean_env(BARCA_POOL_SIZE=pool, BARCA_TRACE_TIMING="1", BARCA_TEST_PREDICT_WINDOW=window)
    proc = barca(project, *args, env=env)
    if window != "0":
        assert "windows stopped" not in proc.stderr, proc.stderr[-4000:]
    decided = [(int(held), int(windows)) for held, windows in DECIDED.findall(proc.stderr)]
    held = max((h for h, _ in decided), default=0)
    windows = sum(w for _, w in decided)
    if proc.returncode == 0:
        return (0, scrub(json.loads(proc.stdout))), held, windows
    error = [line for line in proc.stderr.splitlines() if line.startswith("{")]
    assert error, proc.stderr[-4000:]
    return (proc.returncode, scrub(json.loads(error[-1]))), held, windows


def same(project: Path, commands=VIEWS, windowed: bool = True) -> None:
    """Every read prints by window what it prints holding every key. `windowed` is false
    where the keys cannot be read at all (a source whose file is gone)."""
    for args in commands:
        for pool, sizes in WINDOWS.items():
            held, _, none = read(project, args, pool, "0")
            assert none == 0, args
            for size in sizes:
                found, _, windows = read(project, args, pool, size)
                assert windows > 0 or not windowed, (args, pool, size)
                assert found == held, (args, pool, size)


@pytest.fixture(scope="module")
def recorded(tmp_path_factory) -> Path:
    """The pipeline of `test_predict_windows`, run to the end once."""
    project = tmp_path_factory.mktemp("predict-listed") / "recorded"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(PIPELINE)
    write(project)
    get(project, "pipeline.py")
    return project


@pytest.fixture()
def project(recorded: Path, tmp_path: Path) -> Path:
    """The recorded project, put back as it was after the test."""
    kept = tmp_path / "kept"
    shutil.copytree(recorded, kept, symlinks=True)
    yield recorded
    shutil.rmtree(recorded)
    shutil.copytree(kept, recorded, symlinks=True)


def test_nothing_recorded(tmp_path):
    project = tmp_path / "new"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(PIPELINE)
    write(project)
    # No source has a value: the keys are not known, and nothing is decided by window.
    same(project, GRIDS, windowed=False)
    # The sources recorded, and nothing of their keys.
    get(project, "versions", "names", "listing", "pipeline.py")
    same(project)


def test_as_recorded_the_keys_are_listed_and_not_held(project):
    same(project)
    same(project, QUERIES)
    # Every key is in the answer, and the prediction registered none of them one by one.
    args = ("status", "ranked", "pipeline.py", "--grid", "--json")
    (code, grid), held, windows = read(project, args, "2", "7")
    assert code == 0 and grid["counts"]["fresh"] == len(STATE["versions"])
    assert windows > 0 and held < len(STATE["versions"]), (held, windows)
    _, held, _ = read(project, args, "2", "0")
    assert held >= 3 * len(STATE["versions"])


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('["value"] * 3', '["value"] * 5'),
        ("versions * config", "2 * versions * config"),
        ('{"factor": 2}', '{"factor": 4}'),
        ("scored + 1", "scored + 2"),
        ("name.upper()", "name.lower()"),
        ("item * 2", "item * 3"),
    ],
    ids=["scored", "cleaned", "config", "ranked", "named", "listed"],
)
def test_code_edited(project, old, new):
    edit(project, old, new)
    same(project)
    same(project, QUERIES)


def test_keys_added_removed_and_changed(project):
    versions = dict(STATE["versions"])
    versions["r99"] = 1
    versions["r00a"] = 4
    del versions["r07"]
    versions["r11"] = 6
    write(
        project,
        versions=versions,
        names=[*STATE["names"][2:], "zz", "aa"],
        listing=["e", "f", "a"],
    )
    # The edit alone: the recorded sources still name the old keys.
    same(project)
    get(project, "versions", "names", "listing", "pipeline.py")
    same(project)
    same(project, QUERIES)
    # A view no longer has the removed key's rows, and has none yet for the new ones.
    (code, rows), _, _ = read(project, QUERIES[0], "2", "7")
    assert code == 0 and rows["rows"] == [{"n": len(STATE["versions"]) - 1}], rows
    # Some of the new keys computed, in one node only.
    get(project, "cleaned", "pipeline.py")
    same(project)
    same(project, QUERIES)


def test_a_failed_key(project):
    versions = dict(STATE["versions"])
    versions["r12"] = 2
    versions["r13"] = 2
    write(project, versions=versions, fail="r12")
    get(project, "pipeline.py", ok=(1,))
    same(project)
    same(project, QUERIES)
    (code, grid), _, _ = read(
        project, ("status", "ranked", "pipeline.py", "--grid", "--json"), "2", "7"
    )
    assert code == 0 and grid["counts"]["blocked"] == 1, grid["counts"]
    edit(project, "scored + 1", "scored + 2")
    same(project)


@pytest.mark.parametrize("node", ["cleaned", "scored", "ranked", "config", "named", "versions"])
def test_results_whose_files_are_gone(project, node):
    assert lose(project, node, 3) > 0
    same(project, windowed=node != "versions")
    same(project, QUERIES, windowed=node != "versions")


def test_what_runs_reads_results_whose_files_are_gone(project):
    edit(project, "scored + 1", "scored + 2")
    for node, every in (("cleaned", 2), ("scored", 3), ("named", 2), ("config", 1)):
        assert lose(project, node, every) > 0
        same(project)


OTHER_DOMAINS = """
from barca import Manual, asset, collect, partitions, partitions_from


@asset
def source() -> list:
    return ["b", "a", "b", "x]", "k=1,k=2", "plain"]


@asset
def none() -> list:
    return []


@asset(partitions={"k": partitions_from(source)})
def first(k: str) -> str:
    return k


@asset(partitions={"k": partitions_from(first)})
def second(k: str, first: str) -> str:
    return first + "!"


@asset(partitions={"k": partitions_from(none)})
def empty(k: str) -> str:
    return k


@asset(partitions={"day": partitions(["mon", "tue", "wed"]), "region": partitions(["eu", "us"])})
def cell(day: str, region: str) -> str:
    return day + region


@asset(
    partitions={"day": partitions(["mon", "tue", "wed"]), "region": partitions(["eu", "us"])},
    inputs={"cell": cell},
    freshness=Manual(),
)
def kept(day: str, region: str, cell: str) -> str:
    return cell + "!"


@asset(partitions={"day": partitions(["mon", "tue", "wed"])}, inputs={"cells": collect(kept)})
def daily(day: str, cells: list) -> int:
    return len(cells)
"""

OTHER_VIEWS = (
    *(
        ("status", node, "pipeline.py", "--grid", "--json")
        for node in ("first", "second", "empty", "cell", "kept", "daily")
    ),
    ("status", "second", "pipeline.py", "--keys", "--json"),
    ("status", "kept", "pipeline.py", "--overview", "--json"),
    ("status", "kept", "pipeline.py", "--key", "day=tue,region=us", "--json"),
    ("sql", "select count(*) as n from second", "pipeline.py", "--json"),
    ("sql", "select count(*) as n from kept", "pipeline.py", "--json"),
)


def test_literal_compound_empty_repeated_and_unusual_keys(tmp_path):
    """The other shapes a node's keys take: literal lists in two dimensions, a `Manual`
    node, a source with no key, one that repeats a key, and keys a step id does not read
    back as themselves."""
    project = tmp_path / "other"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(OTHER_DOMAINS)
    same(project, OTHER_VIEWS[:6], windowed=False)
    get(project, "pipeline.py")
    same(project, OTHER_VIEWS)
    edit(project, 'first + "!"', 'first + "?"')
    edit(project, "day + region", "region + day")
    same(project, OTHER_VIEWS)
    get(project, "second", "pipeline.py")
    assert lose(project, "cell", 2) > 0
    same(project, OTHER_VIEWS)
    # A pinned key is said to be pinned either way.
    (project / "fixed.json").write_text('"fixed"')
    proc = barca(
        project,
        "pin",
        "cell[day=mon,region=eu]",
        "pipeline.py",
        "--from-file",
        "fixed.json",
        env=clean_env(),
    )
    assert proc.returncode == 0, proc.stderr
    same(project, OTHER_VIEWS)


def test_a_server_lists_the_same_keys(project):
    """The server's key views and `POST /sql/query` are the same reads."""
    edit(project, "scored + 1", "scored + 2")
    paths = (
        "/assets/ranked/partitions/grid",
        "/assets/scored/partitions/overview",
        "/assets/ranked/partitions/keys?needs_run=1&limit=5",
        "/assets/cleaned/partitions/key?key=retailer%3Dr03",
        "/assets/shipped/partitions/grid",
    )
    answers = []
    for window in ("0", "7"):
        env = clean_env(
            BARCA_POOL_SIZE="2", BARCA_TRACE_TIMING="1", BARCA_TEST_PREDICT_WINDOW=window
        )
        with Serve(project, "--no-schedule", env=env) as server:
            found = []
            for path in paths:
                status, body = server.request("GET", path)
                assert status == 200, body
                found.append(scrub(body))
            status, body = server.request(
                "POST", "/sql/query", {"query": "select name, kind from barca.nodes order by name"}
            )
            assert status == 200, body
            found.append(scrub(body))
        answers.append(found)
    assert answers[0] == answers[1]
    assert answers[1][0]["counts"]["stale"] == len(STATE["versions"])
