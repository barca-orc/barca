"""A key that a key list repeats is one key (#1342).

A `partitions_from` source that returns `["b", "a", "b"]`, or `partitions(["b", "a", "b"])`,
declares the keys `b` and `a`, in that order. Up to 0.63.3 the repeat stayed in the domain:
a node without `batch=` ran `b` twice and counted three keys where `barca status` counted
two, and a batched node below it hung (`batch=3` over three keys), panicked (29 keys) or
ended `success` with its keys unrun (`batch="all"`).

Every run here has a timeout: on a build with the defect the batched cases fail by timing
out or by the exit code of a panic.
"""

import json
from pathlib import Path

import pytest

from .helpers import barca, clean_env

# Seconds a run of a few dozen trivial steps may take on a slow machine before it is taken
# for the hang. A correct build takes under a second.
HANG = 180

PIPELINE = """
import pathlib

from barca import asset, batches_by, collect, partitions, partitions_from

HERE = pathlib.Path(__file__).parent
KEYS = {keys!r}


def ran(node: str, keys) -> None:
    with (HERE / "calls.txt").open("a") as log:
        log.write("".join(f"{{node}} {{key}}\\n" for key in keys))
    with (HERE / f"{{node}}.calls").open("a") as log:
        log.write(",".join(keys) + "\\n")


def initial(key: str) -> str:
    return key[0]


@asset
def source() -> list:
    return KEYS


@asset(cutoff=True, partitions={{"k": {domain}}})
def first(k: str) -> str:
    ran("first", [k])
    return k * 2

{second}

@asset(inputs={{"values": collect(second)}})
def total(values: list) -> list:
    return values
"""

UNBATCHED = """
@asset(partitions={"k": partitions_from(first)}, inputs={"first": first})
def second(k: str, first: str) -> str:
    ran("second", [k])
    return first + "!"
"""

BATCHED = """
@asset(partitions={{"k": partitions_from(first)}}, inputs={{"first": first}}, batch={batch})
def second(k: list[str], first: dict[str, str]) -> dict:
    ran("second", k)
    return {{key: first[key] + "!" for key in k}}
"""

SHAPES = {
    "unbatched": UNBATCHED,
    "batch=3": BATCHED.format(batch="3"),
    "batch=all": BATCHED.format(batch='"all"'),
    "batches_by": BATCHED.format(batch="batches_by(initial)"),
}

THREE = ["b", "a", "b"]
# 29 values, 26 keys: `b` repeated beside itself and far apart, `k07` near the end, so that
# windows of a few keys hold the repeats in different windows.
MANY = ["b", "a", "b"] + [f"k{i:02}" for i in range(24)] + ["k07", "b"]
LISTS = {"3": THREE, "29": MANY}


def distinct(keys: list[str]) -> list[str]:
    return list(dict.fromkeys(keys))


def write(root: Path, shape: str, keys: list[str], domain: str = "partitions_from(source)") -> None:
    (root / "barca.toml").touch()
    (root / "pipeline.py").write_text(
        PIPELINE.format(keys=keys, domain=domain, second=SHAPES[shape])
    )


def run(root: Path, *args: str, code: int = 0, **env: str) -> dict:
    proc = barca(root, *args, env=clean_env(**env), timeout=HANG)
    assert proc.returncode == code, proc.stdout[-2000:] + proc.stderr[-4000:]
    return json.loads(proc.stdout)


def calls(root: Path) -> dict[str, list[str]]:
    """The keys each node was called with, sorted, repeats included."""
    out: dict[str, list[str]] = {"first": [], "second": []}
    for line in (root / "calls.txt").read_text().splitlines():
        node, key = line.split(" ", 1)
        out[node].append(key)
    return {node: sorted(keys) for node, keys in out.items()}


def partitions(document: dict, node: str) -> dict:
    (step,) = [s for s in document["steps"] if s["id"] == f"pipeline.py:{node}"]
    return step["partitions"]


def key_view(root: Path, node: str, **env: str) -> dict:
    return run(root, "status", node, "pipeline.py", "--keys", "--json", **env)


def check_recorded(root: Path, keys: list[str], declared: bool = False, **env: str) -> None:
    """What every reader says once the run is over: one key per distinct value, with nothing
    left to run. The key view lists a literal list's keys as `declared`, in the order of
    their first appearance, and a source's keys as text."""
    want = distinct(keys)
    listed = want if declared else sorted(want)
    for node in ("first", "second"):
        view = key_view(root, node, **env)
        assert [entry["key"] for entry in view["keys"]] == [f"k={key}" for key in listed]
        assert view["total"] == len(want)
        assert view["needs_run"] == 0
    dry = run(root, "get", "pipeline.py", "--dry-run", "--json", **env)
    assert dry["up_to_date"] is True, dry
    for node in ("first", "second"):
        found = partitions(dry, node)
        assert (found["total"], found["cached"], found["will_run"]) == (len(want), len(want), 0)
    status = run(root, "status", "pipeline.py", "--json", **env)
    rows = {node["id"].rsplit(":", 1)[1]: node for node in status["nodes"]}
    for node in ("first", "second"):
        assert rows[node]["partitions"]["total"] == len(want), rows[node]


@pytest.mark.parametrize("count", LISTS)
@pytest.mark.parametrize("shape", SHAPES)
def test_a_repeated_source_key_runs_once(tmp_path, shape, count):
    keys = LISTS[count]
    want = distinct(keys)
    write(tmp_path, shape, keys)
    result = run(tmp_path, "get", "pipeline.py", "--json")
    assert result["status"] == "success"
    assert calls(tmp_path) == {"first": sorted(want), "second": sorted(want)}
    for node in ("first", "second"):
        found = partitions(result, node)
        assert (found["total"], found["will_run"]) == (len(want), len(want)), found
    # `collect` sorts by key as text.
    values = run(tmp_path, "get", "total", "pipeline.py", "-o", "value")
    assert values == [key * 2 + "!" for key in sorted(want)]
    check_recorded(tmp_path, keys)
    # Nothing runs again.
    again = run(tmp_path, "get", "pipeline.py", "--json")
    assert calls(tmp_path) == {"first": sorted(want), "second": sorted(want)}
    assert partitions(again, "second")["will_run"] == 0


@pytest.mark.parametrize("shape", SHAPES)
def test_a_repeated_literal_key_runs_once(tmp_path, shape):
    want = distinct(THREE)
    write(tmp_path, shape, THREE, domain=f"partitions({THREE!r})")
    listed = run(tmp_path, "list", "pipeline.py", "--json")
    assert listed, listed
    result = run(tmp_path, "get", "pipeline.py", "--json")
    assert result["status"] == "success"
    assert calls(tmp_path) == {"first": sorted(want), "second": sorted(want)}
    check_recorded(tmp_path, THREE, declared=True)


def test_a_repeated_computed_key_runs_once(tmp_path):
    """`partitions(<expression>)`, evaluated by the resolver, is read the same way."""
    write(tmp_path, "batch=3", THREE, domain="partitions(list(KEYS))")
    result = run(tmp_path, "get", "pipeline.py", "--json")
    assert result["status"] == "success"
    assert calls(tmp_path) == {"first": ["a", "b"], "second": ["a", "b"]}
    check_recorded(tmp_path, THREE, declared=True)


@pytest.mark.parametrize("shape", SHAPES)
def test_a_batched_node_directly_below_the_repeating_source(tmp_path, shape):
    """No unbatched node between the source and the calls: the other way the count call's
    members were registered twice (a panic in `coordinator/calls.rs`)."""
    write(tmp_path, shape, MANY)
    path = tmp_path / "pipeline.py"
    text = path.read_text()
    old = 'partitions={"k": partitions_from(first)}, inputs={"first": first}'
    assert old in text
    text = text.replace(old, 'partitions={"k": partitions_from(source)}')
    text = text.replace("def second(k: str, first: str)", "def second(k: str)")
    text = text.replace(
        "def second(k: list[str], first: dict[str, str])", "def second(k: list[str])"
    )
    text = text.replace('return first + "!"', 'return k + "!"')
    text = text.replace('{key: first[key] + "!" for key in k}', '{key: key + "!" for key in k}')
    path.write_text(text)
    result = run(tmp_path, "get", "pipeline.py", "--json")
    assert result["status"] == "success"
    want = distinct(MANY)
    assert calls(tmp_path)["second"] == sorted(want)
    if shape == "batch=3":
        # The calls are cut over the keys in the order of their first appearance.
        made = sorted((tmp_path / "second.calls").read_text().split())
        assert made == sorted(",".join(want[at : at + 3]) for at in range(0, len(want), 3))
    check_recorded(tmp_path, MANY)


@pytest.mark.parametrize("pool", ["1", "2"])
@pytest.mark.parametrize("shape", SHAPES)
def test_repeats_in_different_windows(tmp_path, shape, pool):
    """The run loads a few steps at a time and the predictions decide a few keys at a time:
    a repeat whose first appearance was in an earlier window is still the same key."""
    want = distinct(MANY)
    write(tmp_path, shape, MANY)
    # Before the source has run, its keys are not known.
    cold = run(tmp_path, "get", "pipeline.py", "--dry-run", "--json", BARCA_POOL_SIZE=pool)
    assert cold["up_to_date"] is False
    run(tmp_path, "get", "source", "pipeline.py", "--json", BARCA_POOL_SIZE=pool)
    documents = []
    for window in ("0", "4", "5", "4096"):
        document = run(
            tmp_path,
            *("get", "pipeline.py", "--dry-run", "--json"),
            BARCA_POOL_SIZE=pool,
            BARCA_TEST_PREDICT_WINDOW=window,
        )
        found = partitions(document, "first")
        assert (found["total"], found["will_run"]) == (len(want), len(want)), (window, found)
        assert found["will_run_keys"] == sorted(f"k={key}" for key in want)[:20], window
        documents.append(
            (
                document["summary"],
                [(s["id"], s["action"], s.get("partitions")) for s in document["steps"]],
            )
        )
    assert all(document == documents[0] for document in documents), documents
    result = run(
        tmp_path, "get", "pipeline.py", "--json", BARCA_POOL_SIZE=pool, BARCA_TEST_LOAD_WINDOW="4"
    )
    assert result["status"] == "success"
    assert calls(tmp_path) == {"first": sorted(want), "second": sorted(want)}
    for window in ("0", "4", "5"):
        check_recorded(tmp_path, MANY, BARCA_POOL_SIZE=pool, BARCA_TEST_PREDICT_WINDOW=window)


def test_a_selected_repeated_key(tmp_path):
    """`--partition k=b` selects the one key `b`."""
    write(tmp_path, "batch=3", MANY)
    result = run(tmp_path, "get", "pipeline.py", "--partition", "k=b,k07", "--json")
    assert result["status"] == "success"
    assert calls(tmp_path) == {"first": ["b", "k07"], "second": ["b", "k07"]}
    view = key_view(tmp_path, "first")
    assert view["total"] == len(distinct(MANY))
    assert view["needs_run"] == len(distinct(MANY)) - 2
    assert key_view(tmp_path, "second")["total"] == 0


@pytest.mark.parametrize("count", LISTS)
@pytest.mark.parametrize("shape", SHAPES)
def test_through_a_server(tmp_path, serve, shape, count):
    keys = LISTS[count]
    want = distinct(keys)
    write(tmp_path, shape, keys)
    server = serve("--no-schedule")
    status, accepted = server.request("POST", "/runs", {"command": "get", "targets": ["total"]})
    assert status == 202, accepted
    ended = server.wait(
        "the run to end",
        lambda: (
            (view := server.get(f"/runs/{accepted['run_id']}"))["run"]["status"]
            not in ("pending", "running")
            and view
        ),
        timeout=HANG,
    )
    assert ended["run"]["status"] == "success", ended["run"]
    assert calls(tmp_path) == {"first": sorted(want), "second": sorted(want)}
    for node in ("first", "second"):
        view = server.get(f"/assets/{node}/partitions/keys")
        assert [entry["key"] for entry in view["keys"]] == [f"k={key}" for key in sorted(want)]
        assert (view["total"], view["needs_run"]) == (len(want), 0)
    # A second run through the server computes nothing.
    status, accepted = server.request("POST", "/runs", {"command": "get", "targets": ["total"]})
    assert status == 202, accepted
    again = server.finished(accepted["run_id"])
    assert again["run"]["status"] == "success", again["run"]
    assert calls(tmp_path) == {"first": sorted(want), "second": sorted(want)}
