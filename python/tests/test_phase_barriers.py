"""A step starts when its own inputs are done, not when an unrelated step of its upstream's phase
is (#1192).

Every step appends `name start end` to spans.txt; the assertions compare those spans (which
step ended before which started), not the run's wall time. The slow steps sleep far longer than
the chains beside them, so the order holds on a loaded machine.
"""

import contextlib
import json
import os
import signal
import sqlite3
import subprocess
import textwrap
from pathlib import Path

import pytest

from .helpers import _find_binary, barca, clean_env, wait_until
from .served import Serve

SPAN = """
import os, time
from pathlib import Path

from barca import asset, batches_by, collect, partitions, partitions_from, sensor

def span(name, seconds, fail=False):
    start = time.time()
    time.sleep(seconds)
    with open(Path(__file__).parent / "spans.txt", "a") as f:
        f.write(f"{name} {start} {time.time()}\\n")
    if fail:
        raise RuntimeError(f"{name} failed on purpose")
"""

# An unrelated slow step beside a chain of diamonds; `final` reads both. Each diamond is a
# fan-in, which used to be a phase of its own: the chain waited for `slow` at the first one.
DIAMONDS = """
@asset()
def slow() -> int:
    span("slow", 3.0)
    return 1

@asset()
def d0() -> int:
    span("d0", 0.05)
    return 0

@asset(inputs={"x": d0})
def d1a(x: int) -> int:
    span("d1a", 0.05)
    return x + 1

@asset(inputs={"x": d0})
def d1b(x: int) -> int:
    span("d1b", 0.05, fail=os.path.exists("fail-d1b"))
    return x + 2

@asset(inputs={"a": d1a, "b": d1b})
def d1(a: int, b: int) -> int:
    span("d1", 0.05)
    return a + b

@asset(inputs={"x": d1})
def d2a(x: int) -> int:
    span("d2a", 0.05)
    return x * 2

@asset(inputs={"x": d1})
def d2b(x: int) -> int:
    span("d2b", 0.05)
    return x * 3

@asset(inputs={"a": d2a, "b": d2b})
def d2(a: int, b: int) -> int:
    span("d2", 0.05)
    return a + b

@asset(inputs={"c": d2, "s": slow})
def final(c: int, s: int) -> int:
    span("final", 0.05)
    return c + s
"""

# Two steps per layer over four keys, each layer reading both steps of the one before, key for
# key. Key k0 is slow in layer 0 only; key k1 is fast throughout.
KEYS = """
KEYS = ["k0", "k1", "k2", "k3"]

@asset(partitions={"key": partitions(KEYS)})
def l0a(key: str) -> str:
    span(f"l0a[{key}]", 3.0 if key == "k0" else 0.05, fail=os.path.exists(f"fail-{key}"))
    return key

@asset(partitions={"key": partitions(KEYS)})
def l0b(key: str) -> str:
    span(f"l0b[{key}]", 0.05)
    return key

@asset(inputs={"a": l0a, "b": l0b}, partitions={"key": partitions(KEYS)})
def l1a(key: str, a: str, b: str) -> str:
    span(f"l1a[{key}]", 0.05)
    return a + b

@asset(inputs={"a": l0a, "b": l0b}, partitions={"key": partitions(KEYS)})
def l1b(key: str, a: str, b: str) -> str:
    span(f"l1b[{key}]", 0.05)
    return b + a

@asset(inputs={"a": l1a, "b": l1b}, partitions={"key": partitions(KEYS)})
def l2(key: str, a: str, b: str) -> str:
    span(f"l2[{key}]", 0.05)
    return a + "|" + b

@asset(inputs={"rows": collect(l2)})
def summary(rows: list) -> list:
    span("summary", 0.05)
    return sorted(rows)
"""

# The edges that still need their upstream's whole result: a sensor read by an asset, a
# `partitions_from` source, a `collect()` fan-in; an unrelated slow step beside them.
HARD = """
@sensor()
def feed() -> tuple[bool, int]:
    span("feed", 0.05)
    return True, 3

@asset(inputs={"n": feed})
def names(n: int) -> list[str]:
    span("names", 0.05)
    return [f"n{i}" for i in range(n)]

@asset(partitions={"name": partitions_from(names)})
def per_name(name: str) -> str:
    span(f"per_name[{name}]", 0.05)
    return name.upper()

@asset(inputs={"v": per_name}, partitions={"name": partitions_from(names)})
def twice(name: str, v: str) -> str:
    span(f"twice[{name}]", 0.05)
    return v + v

@asset(inputs={"all": collect(twice)})
def gathered(all: list) -> list:
    span("gathered", 0.05)
    return sorted(all)

@asset()
def unrelated() -> int:
    span("unrelated", 1.0)
    return 1

@asset(inputs={"g": gathered, "u": unrelated})
def done(g: list, u: int) -> list:
    span("done", 0.05)
    return g
"""


def write(root: Path, body: str) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "p.py").write_text(SPAN + textwrap.dedent(body))
    (root / "spans.txt").unlink(missing_ok=True)
    return root


def get(root: Path, *args: str, code: int = 0, **env: str) -> dict:
    proc = barca(
        root,
        "get",
        *args,
        "--json",
        env=clean_env(BARCA_REMOTE="off", BARCA_POOL_SIZE="4", **env),
    )
    assert proc.returncode == code, proc.stderr
    return json.loads(proc.stdout)


def spans(root: Path) -> dict[str, tuple[float, float]]:
    out = {}
    for line in (root / "spans.txt").read_text().splitlines():
        name, start, end = line.split()
        out[name] = (float(start), float(end))
    return out


def statuses(doc: dict) -> dict[str, str]:
    return {s["id"].split(":", 1)[1]: s["status"] for s in doc["steps"]}


def test_a_chain_of_fan_ins_does_not_wait_for_an_unrelated_slow_step(tmp_path):
    root = write(tmp_path, DIAMONDS)
    doc = get(root, "final", "p.py", "-o", "value")
    assert doc["final_output"] == ((0 + 1 + 0 + 2) * 2 + (0 + 1 + 0 + 2) * 3) + 1
    s = spans(root)
    # The whole chain of diamonds finished while `slow` still ran.
    for name in ("d1", "d2a", "d2b", "d2"):
        assert s[name][1] < s["slow"][1], f"{name} waited for slow: {s}"
    # A step still starts only after its own inputs.
    for consumer, inputs in {
        "d1": ("d1a", "d1b"),
        "d2a": ("d1",),
        "d2": ("d2a", "d2b"),
        "final": ("d2", "slow"),
    }.items():
        for up in inputs:
            assert s[consumer][0] >= s[up][1], f"{consumer} started before {up} ended"
    # Cached the same way: a second run computes nothing.
    again = get(root, "final", "p.py")
    assert set(statuses(again).values()) == {"cached"}
    assert again["steps_executed"] == 0


def test_a_key_starts_when_the_same_key_of_its_inputs_is_done(tmp_path):
    root = write(tmp_path, KEYS)
    doc = get(root, "summary", "p.py", "-o", "value")
    assert doc["final_output"] == sorted(f"{k}{k}|{k}{k}" for k in ["k0", "k1", "k2", "k3"])
    s = spans(root)
    # Key k1 went through every layer while key k0 of layer 0 still ran.
    for name in ("l1a[k1]", "l1b[k1]", "l2[k1]"):
        assert s[name][1] < s["l0a[k0]"][1], f"{name} waited for l0a[k0]: {s}"
    # Key k0 of each layer waited for key k0 of its inputs.
    for consumer, inputs in {
        "l1a[k0]": ("l0a[k0]", "l0b[k0]"),
        "l2[k0]": ("l1a[k0]", "l1b[k0]"),
    }.items():
        for up in inputs:
            assert s[consumer][0] >= s[up][1], f"{consumer} started before {up} ended"
    # The fan-in saw every key: it started after the last key of l2.
    assert s["summary"][0] >= max(end for name, (_, end) in s.items() if name.startswith("l2["))


def test_a_source_a_fan_in_and_a_sensor_still_end_before_their_readers_start(tmp_path):
    root = write(tmp_path, HARD)
    doc = get(root, "done", "p.py", "-o", "value")
    assert doc["final_output"] == ["N0N0", "N1N1", "N2N2"]
    s = spans(root)
    keys = [f"n{i}" for i in range(3)]
    assert s["names"][0] >= s["feed"][1], "the sensor's reader started before it ended"
    for key in keys:
        assert s[f"per_name[{key}]"][0] >= s["names"][1], "a key started before its source"
        assert s[f"twice[{key}]"][0] >= s[f"per_name[{key}]"][1]
    assert s["gathered"][0] >= max(s[f"twice[{k}]"][1] for k in keys), "fan-in before a key"
    assert s["done"][0] >= max(s["gathered"][1], s["unrelated"][1])


# What each reader of a whole result waits for, beside a slow key `k0` it does not need.
WHOLE = """
KEYS = ["k0", "k1", "k2", "k3"]

@asset()
def names() -> list[str]:
    span("names", 0.05)
    return KEYS

@asset(partitions={"key": partitions_from(names)})
def keyed(key: str) -> int:
    span(f"keyed[{key}]", 2.5 if key == "k0" else 0.05)
    return 1

@asset(partitions={"key": partitions_from(names)})
def other(key: str) -> int:
    span(f"other[{key}]", 0.05)
    return 1

# Keys from a partitioned step (and a second input, so a later phase of the plan).
@asset(partitions={"key": partitions_from(keyed)}, inputs={"o": other})
def derived(key: str, keyed: int, o: int) -> int:
    span(f"derived[{key}]", 0.05)
    return keyed + o

# Keys of its own: the producer domain is known once it is loaded.
@asset(partitions={"key": partitions(KEYS)}, inputs={"v": keyed})
def static(key: str, v: int) -> int:
    span(f"static[{key}]", 0.05)
    return v

@asset(inputs={"all": collect(other)})
def gathered(all: list) -> int:
    span("gathered", 0.05)
    return sum(all)

@sensor(partitions={"key": partitions(KEYS)})
def feed(key: str) -> int:
    span(f"feed[{key}]", 2.5 if key == "k0" else 0.05)
    return 1

@asset(partitions={"key": partitions(KEYS)}, inputs={"f": feed})
def fed(key: str, f: int) -> int:
    span(f"fed[{key}]", 0.05)
    return f
"""


def test_what_each_reader_of_a_whole_result_waits_for(tmp_path):
    root = write(tmp_path, WHOLE)
    get(root, "p.py")
    s = spans(root)
    rest = ("k1", "k2", "k3")
    slow_end = s["keyed[k0]"][1]
    # A `partitions_from` reader of an unpartitioned source: the source's one step, for its keys.
    assert all(s[f"keyed[{k}]"][0] >= s["names"][1] for k in KEYS_OF_WHOLE)
    # A `partitions_from` reader of a partitioned step has that step's keys: each key waits
    # for its own key of it, in whatever phase of the plan it is.
    for k in rest:
        assert s[f"derived[{k}]"][1] < slow_end, f"derived[{k}] waited for keyed[k0]: {s}"
        assert s[f"derived[{k}]"][0] >= max(s[f"keyed[{k}]"][1], s[f"other[{k}]"][1])
    assert s["derived[k0]"][0] >= slow_end
    # A `collect()` needs every key of what it collects, and nothing else: not `keyed`.
    assert s["gathered"][0] >= max(s[f"other[{k}]"][1] for k in KEYS_OF_WHOLE)
    assert s["gathered"][1] < slow_end, f"the fan-in waited for a step it does not read: {s}"
    # Different declarations still read the same dimension key once the domain is loaded.
    for k in rest:
        assert s[f"static[{k}]"][0] >= s[f"keyed[{k}]"][1]
        assert s[f"static[{k}]"][1] < slow_end, s
    assert s["static[k0]"][0] >= slow_end
    # Each sensor key's observation is folded before its own reader is decided. The
    # causal overlap fixture in test_folded_key_readiness avoids assumptions about which
    # sensor keys the worker pool bundles behind the slow one here.
    for k in KEYS_OF_WHOLE:
        assert s[f"fed[{k}]"][0] >= s[f"feed[{k}]"][1], s


KEYS_OF_WHOLE = ("k0", "k1", "k2", "k3")


def test_a_failed_step_skips_its_dependents_and_only_them(tmp_path):
    root = write(tmp_path, DIAMONDS)
    (root / "fail-d1b").write_text("")
    doc = get(root, "final", "p.py", code=1)
    assert doc["failed_node"] == "p.py:d1b"
    got = statuses(doc)
    assert got["d1b"] == "failed"
    for name in ("d1", "d2a", "d2b", "d2", "final"):
        assert got[name] == "skipped", got
    # Neither the steps beside it nor its peers were held back.
    assert got["d0"] == got["d1a"] == got["slow"] == "ran"
    assert set(spans(root)) == {"d0", "d1a", "d1b", "slow"}

    # Once it can be computed, the run picks up from the steps that ran.
    (root / "fail-d1b").unlink()
    again = statuses(get(root, "final", "p.py"))
    assert again["d0"] == again["d1a"] == again["slow"] == "cached"
    assert again["d1b"] == again["final"] == "ran"


def test_a_failed_key_blocks_the_same_key_below_it_and_the_fan_in(tmp_path):
    root = write(tmp_path, KEYS)
    (root / "fail-k2").write_text("")
    doc = get(root, "summary", "p.py", code=1)
    blocked = {
        s["id"].split(":", 1)[1]: s.get("reason")
        for s in doc["steps"]
        if s["status"] == "skipped" and "[" in s["id"]
    }
    assert blocked == {
        "l1a[key=k2]": "upstream_key_failed",
        "l1b[key=k2]": "upstream_key_failed",
        "l2[key=k2]": "upstream_key_failed",
    }, doc["steps"]
    # The other keys ran through every layer; the fan-in reading every key did not run.
    ran = {name for name in spans(root)}
    for layer in ("l1a", "l1b", "l2"):
        assert {f"{layer}[{k}]" for k in ("k0", "k1", "k3")} <= ran
        assert f"{layer}[k2]" not in ran
    assert "summary" not in ran


def test_several_targets_keep_going_around_a_failure_in_the_same_phase(tmp_path):
    root = write(tmp_path, DIAMONDS)
    (root / "fail-d1b").write_text("")
    proc = barca(
        root,
        "get",
        "final",
        "d1a",
        "slow",
        "p.py",
        "--json",
        env=clean_env(BARCA_REMOTE="off", BARCA_POOL_SIZE="4"),
    )
    assert proc.returncode == 1, proc.stderr
    doc = json.loads(proc.stdout)
    assert doc["targets"]["final"]["status"] == "failed"
    assert doc["targets"]["d1a"]["status"] == "success"
    assert doc["targets"]["slow"]["status"] == "success"


def test_a_missing_input_of_a_step_in_the_same_phase_is_computed_again(tmp_path):
    root = write(tmp_path, DIAMONDS)
    get(root, "final", "p.py")
    (path,) = (root / ".barca" / "artifacts").glob("*--d2a/*/*")
    path.unlink()
    # `d2` runs again (its code changed) and reads `d2a`, whose artifact is gone.
    source = (root / "p.py").read_text()
    (root / "p.py").write_text(source.replace('span("d2", 0.05)', 'span("d2", 0.06)'))
    doc = get(root, "final", "p.py", "-o", "value")
    got = statuses(doc)
    assert got["d2a"] == "ran" and got["d2"] == "ran", got
    reasons = {s["id"].split(":", 1)[1]: s.get("reason") for s in doc["steps"]}
    assert reasons["d2a"] == "artifact_missing"
    assert got["slow"] == got["d1"] == "cached"
    assert doc["final_output"] == 16


@contextlib.contextmanager
def serving(root: Path, *args: str):
    server = Serve(root, *args, env=clean_env(BARCA_REMOTE="off"), files=("p.py",))
    try:
        yield server
    except BaseException:
        print(server.output())
        raise
    finally:
        server.kill()


def test_a_server_run_under_a_shared_capacity_keeps_to_it(tmp_path):
    root = write(tmp_path, DIAMONDS.replace("@asset()\ndef slow", "@asset(weight=2)\ndef slow"))
    (root / "barca.toml").write_text("[server]\nscheduled_share = 0\n")
    with serving(root, "--capacity", "3") as server:
        status, body = server.request("POST", "/runs", {"command": "get", "targets": ["final"]})
        assert status == 202, body
        run = server.finished(body["run_id"])["run"]
        assert run["status"] == "success", run
    s = spans(root)
    # `slow` takes 2 of the 3 units: beside it, the chain ran one step at a time.
    weight = {name: 2 if name == "slow" else 1 for name in s}
    events = [(a, weight[n]) for n, (a, _) in s.items()] + [
        (b, -weight[n]) for n, (_, b) in s.items()
    ]
    running = peak = 0
    # Ends sort before starts at the same instant: touching spans do not overlap.
    for _, delta in sorted(events, key=lambda e: (e[0], e[1])):
        running += delta
        peak = max(peak, running)
    assert peak <= 3, s
    # The first diamond (a phase after `slow`'s until #1192) finished while `slow` ran.
    for name in ("d1a", "d1b", "d1"):
        assert s[name][1] < s["slow"][1], f"{name} waited for slow: {s}"


# ─── Steps of a later phase start while an earlier phase still runs (#1192) ──────────────────

# Every edge that makes a later phase, in one chain beside an unrelated slow step: a sensor's
# reader, a `partitions_from` source (an unpartitioned producer of a partitioned step), a
# batched consumer, a `collect()` fan-in, a `cutoff=True` asset's reader, and a partitioned
# step's `_` input. `done` reads the end of the chain and `slow`.
OVERLAP = """
@asset()
def slow() -> int:
    span("slow", SLOW)
    return 1

@sensor()
def feed() -> int:
    span("feed", 0.05)
    return 3

@asset(inputs={"n": feed})
def names(n: int) -> list[str]:
    span("names", 0.05, fail=os.path.exists("fail-names"))
    return [f"n{i}" for i in range(n)]

@asset(partitions={"name": partitions_from(names)})
def per_name(name: str) -> str:
    span(f"per_name[{name}]", 0.05, fail=os.path.exists(f"fail-{name}"))
    return name.upper()

@asset(partitions={"name": partitions_from(names)}, batch="all", inputs={"v": per_name})
def batched(name: list[str], v: dict) -> dict:
    span("batched[" + ",".join(name) + "]", 0.05)
    return {n: v[n] * 2 for n in name}

@asset(inputs={"all": collect(batched)})
def gathered(all: list) -> list:
    span("gathered", 0.05)
    return sorted(all)

@asset(cutoff=True, inputs={"g": gathered})
def count(g: list) -> int:
    span("count", COUNT)
    return len(g)

@asset(inputs={"c": count, "_g": gathered}, partitions={"side": partitions(["a", "b"])})
def sided(side: str, c: int, _g=None) -> str:
    span(f"sided[{side}]", 0.05)
    return side * c

@asset(inputs={"all": collect(sided), "s": slow})
def done(all: list, s: int) -> list:
    span("done", 0.05)
    return sorted(all)
"""

CHAIN_BESIDE_SLOW = (
    "feed",
    "names",
    "per_name[n0]",
    "per_name[n1]",
    "per_name[n2]",
    "batched[n0,n1,n2]",
    "gathered",
    "count",
    "sided[a]",
    "sided[b]",
)


def overlap(root: Path, slow: float = 4.0, count: float = 0.05) -> Path:
    return write(root, f"SLOW = {slow}\nCOUNT = {count}\n" + OVERLAP)


def test_every_kind_of_later_phase_starts_while_an_unrelated_step_still_runs(tmp_path):
    root = overlap(tmp_path)
    doc = get(root, "done", "p.py", "-o", "value")
    assert doc["final_output"] == ["aaa", "bbb"]
    s = spans(root)
    # The whole chain, six phases of it, finished while `slow` (in the first phase) ran.
    for name in CHAIN_BESIDE_SLOW:
        assert s[name][1] < s["slow"][1], f"{name} waited for slow: {s}"
    # Each step still started only after everything it reads had ended.
    keys = ("n0", "n1", "n2")
    for consumer, inputs in {
        "names": ("feed",),
        **{f"per_name[{k}]": ("names",) for k in keys},
        "batched[n0,n1,n2]": tuple(f"per_name[{k}]" for k in keys),
        "gathered": ("batched[n0,n1,n2]",),
        "count": ("gathered",),
        "sided[a]": ("count", "gathered"),
        "sided[b]": ("count", "gathered"),
        "done": ("sided[a]", "sided[b]", "slow"),
    }.items():
        for up in inputs:
            assert s[consumer][0] >= s[up][1], f"{consumer} started before {up} ended"
    # Cached the same way: a second run polls the sensor and computes nothing else.
    again = get(root, "done", "p.py")
    got = statuses(again)
    assert {name for name, status in got.items() if status != "cached"} == {"feed"}, got


def test_a_step_that_fails_in_a_later_phase_skips_its_dependents_while_the_rest_finishes(
    tmp_path,
):
    root = overlap(tmp_path, slow=2.0)
    (root / "fail-names").write_text("")
    doc = get(root, "done", "p.py", code=1)
    assert doc["failed_node"] == "p.py:names"
    got = statuses(doc)
    assert got["names"] == "failed"
    # `slow` was running when `names` failed: it finished and its result is kept.
    assert got["feed"] == got["slow"] == "ran", got
    for name in ("per_name", "batched", "gathered", "count", "sided", "done"):
        assert got[name] == "skipped", got
    assert set(spans(root)) == {"feed", "names", "slow"}

    # Once it can be computed, the run picks up from the steps that ran.
    (root / "fail-names").unlink()
    (root / "spans.txt").unlink()
    again = get(root, "done", "p.py", "-o", "value")
    assert again["final_output"] == ["aaa", "bbb"]
    assert statuses(again)["slow"] == "cached"
    assert "slow" not in spans(root)


def test_a_failed_key_is_left_out_of_a_batched_call_started_beside_a_running_step(tmp_path):
    root = overlap(tmp_path, slow=3.0)
    (root / "fail-n1").write_text("")
    doc = get(root, "done", "p.py", code=1)
    assert doc["failed_node"] == "p.py:per_name[name=n1]"
    s = spans(root)
    # The batched consumer was grouped after its input's failures were known: one call of the
    # two keys that can run, made while `slow` ran.
    assert "batched[n0,n2]" in s, s
    assert s["batched[n0,n2]"][1] < s["slow"][1]
    blocked = {
        step["id"].split(":", 1)[1]: step.get("reason")
        for step in doc["steps"]
        if step["status"] == "skipped" and "[" in step["id"]
    }
    assert blocked == {"batched[name=n1]": "upstream_key_failed"}, doc["steps"]
    got = statuses(doc)
    # The fan-in reads every key: it and what is below it did not run. `slow` did.
    assert got["gathered"] == got["count"] == got["sided"] == got["done"] == "skipped", got
    assert got["slow"] == "ran"
    assert not {"gathered", "count", "sided[a]", "done"} & set(s)

    # The key runs once it can: only it, its call and what was skipped are computed.
    (root / "fail-n1").unlink()
    (root / "spans.txt").unlink()
    again = get(root, "done", "p.py", "-o", "value")
    assert again["final_output"] == ["aaa", "bbb"]
    s = spans(root)
    assert "batched[n1]" in s and "per_name[n1]" in s, s
    assert not {"slow", "per_name[n0]", "per_name[n2]", "batched[n0,n2]"} & set(s), s


def test_a_missing_input_across_phases_is_computed_again_beside_a_running_step(tmp_path):
    root = overlap(tmp_path, slow=0.05)
    get(root, "done", "p.py")
    (path,) = (root / ".barca" / "artifacts").glob("*--gathered/*/*")
    path.unlink()
    # `slow` and `count` run again (their code changed); `count` reads `gathered`, whose
    # artifact is gone, so that is computed again first, from inputs that are still cached.
    overlap(root, slow=3.0, count=0.06)
    doc = get(root, "done", "p.py", "-o", "value")
    assert doc["final_output"] == ["aaa", "bbb"]
    got = statuses(doc)
    reasons = {step["id"].split(":", 1)[1]: step.get("reason") for step in doc["steps"]}
    assert got["gathered"] == got["count"] == got["slow"] == "ran", got
    assert reasons["gathered"] == "artifact_missing"
    assert got["per_name"] == got["batched"] == "cached", got
    s = spans(root)
    assert s["count"][0] >= s["gathered"][1]
    # The recovery did not wait for the unrelated step.
    assert s["count"][1] < s["slow"][1], s


# A step fails whole in the second phase while the first still runs. `beside` is in the failed
# step's phase and reads only `slow`; `after` is a phase later.
STOP = """
@asset()
def slow() -> int:
    span("slow", 2.0)
    return 2

@sensor()
def quick() -> int:
    span("quick", 0.05)
    return 1

@asset(inputs={"q": quick})
def broken(q: int) -> int:
    span("broken", 0.05)
    raise RuntimeError("broken on purpose")

@asset(partitions={"side": partitions(["x"])}, inputs={"s": slow})
def beside(side: str, s: int) -> str:
    span("beside", 0.05)
    return side * s

@asset(inputs={"all": collect(beside)})
def after(all: list) -> list:
    span("after", 0.05)
    return all

@asset(inputs={"b": broken, "a": after})
def end(b: int, a: list) -> list:
    return a * b
"""


def test_a_run_with_one_target_stops_at_the_phase_of_a_step_that_failed_whole(tmp_path):
    root = write(tmp_path, STOP)
    plan = barca(root, "plan", "p.py", env=clean_env(BARCA_REMOTE="off"))
    assert plan.returncode == 0, plan.stderr
    phases = [
        {step.split(":", 1)[1] for stream in phase["streams"] for step in stream["steps"]}
        for phase in json.loads(plan.stdout)["phases"]
    ]
    assert phases == [{"slow", "quick"}, {"broken", "beside"}, {"after"}, {"end"}], phases

    doc = get(root, "end", "p.py", code=1)
    assert doc["failed_node"].startswith("p.py:broken")
    s = spans(root)
    # `broken` failed while `slow` ran. The steps of its phase still ran, `beside` once its
    # own input was done; no step of a later phase started.
    assert s["broken"][1] < s["slow"][1], s
    assert s["beside"][0] >= s["slow"][1], s
    assert "after" not in s, s
    got = statuses(doc)
    assert got["slow"] == got["quick"] == got["beside"] == "ran", got


# Two steps fail whole: `late` in the first phase, after `early` in the second.
TWO_FAILURES = """
@asset()
def late() -> int:
    span("late", 1.5)
    raise RuntimeError("late failed on purpose")

@asset()
def quick() -> list[str]:
    span("quick", 0.05)
    return ["a"]

@asset(inputs={"all": collect(quick)})
def early(all: list) -> int:
    span("early", 0.05)
    raise RuntimeError("early failed on purpose")

@asset(inputs={"e": early, "l": late})
def end(e: int, l: int) -> int:
    return e + l
"""


def test_of_two_failures_the_run_reports_the_one_in_the_earlier_phase(tmp_path):
    root = write(tmp_path, TWO_FAILURES)
    doc = get(root, "end", "p.py", code=1)
    s = spans(root)
    assert s["early"][1] < s["late"][1], s
    # `early` failed first; a run that finished each phase before the next stopped at `late`.
    assert doc["failed_node"] == "p.py:late"
    got = statuses(doc)
    assert got["late"] == got["early"] == "failed", got
    assert got["end"] == "skipped"


def test_a_server_run_overlaps_phases_and_keeps_to_its_capacity(tmp_path):
    root = write(
        tmp_path,
        "SLOW = 4.0\nCOUNT = 0.05\n"
        + OVERLAP.replace("@asset()\ndef slow", "@asset(weight=2)\ndef slow"),
    )
    (root / "barca.toml").write_text("[server]\nscheduled_share = 0\n")
    with serving(root, "--capacity", "3") as server:
        status, body = server.request("POST", "/runs", {"command": "get", "targets": ["done"]})
        assert status == 202, body
        run = server.finished(body["run_id"])["run"]
        assert run["status"] == "success", run
    s = spans(root)
    # `slow` takes 2 of the 3 units. The sensor is a poll and takes none; a batched call takes
    # one for its keys together.
    weight = {name: 2 if name == "slow" else 0 if name == "feed" else 1 for name in s}
    events = [(a, weight[n]) for n, (a, _) in s.items()] + [
        (b, -weight[n]) for n, (_, b) in s.items()
    ]
    running = peak = 0
    for _, delta in sorted(events, key=lambda e: (e[0], e[1])):
        running += delta
        peak = max(peak, running)
    assert peak <= 3, s
    # Beside it, the chain went through its six phases one step at a time.
    for name in CHAIN_BESIDE_SLOW:
        assert s[name][1] < s["slow"][1], f"{name} waited for slow: {s}"


# ─── A key starts when its own keys are done, whenever its step was prepared (#1192) ─────────

# One chain of two partitioned steps: the planner cuts its keys into a chunk per worker.
# These timing tests exercise readiness inside a phase. Run-hash edges
# let a consumer prepare before every producer digest is available.
CHAIN_OF_KEYS = """
KEYS = [f"k{i}" for i in range(8)]

@asset(cutoff=False, partitions={"key": partitions(KEYS)})
def a(key: str) -> str:
    span(f"a[{key}]", 3.0 if key == "k0" else 0.05)
    return key

@asset(inputs={"x": a}, partitions={"key": partitions(KEYS)})
def b(key: str, x: str) -> str:
    span(f"b[{key}]", 0.05)
    return x + "!"
"""


def test_a_key_in_a_chain_waits_for_its_own_key_not_for_the_keys_of_its_chunk(tmp_path):
    root = write(tmp_path, CHAIN_OF_KEYS)
    doc = get(root, "b", "p.py", "-o", "value")
    assert doc["final_output"] == {f"key=k{i}": f"k{i}!" for i in range(8)}
    s = spans(root)
    # With four workers `k1` shares a chunk with the slow `k0`: it used to wait for it.
    for i in range(1, 8):
        assert s[f"b[k{i}]"][1] < s["a[k0]"][1], f"b[k{i}] waited for a[k0]: {s}"
        assert s[f"b[k{i}]"][0] >= s[f"a[k{i}]"][1]
    assert s["b[k0]"][0] >= s["a[k0]"][1]


# Batched readers of `base` (with a second input, so the planner puts each a phase after it).
# `single` and `labelled` are grouped without counting keys; `pairs` cuts the keys that run
# into calls of two.
WIDE = """
KEYS = ["k0", "k1", "k2", "k3"]

@asset(cutoff=False, partitions={"key": partitions(KEYS)})
def base(key: str) -> int:
    span(f"base[{key}]", SLOW if key == "k0" else 0.05, fail=os.path.exists(f"fail-{key}"))
    return 1

@asset(cutoff=False, partitions={"key": partitions(KEYS)})
def other(key: str) -> int:
    span(f"other[{key}]", 0.05)
    return 1

@asset(cutoff=False, inputs={"v": base, "o": other}, partitions={"key": partitions(KEYS)}, batch=1)
def single(key: list[str], v: dict, o: dict) -> dict:
    span("single[" + ",".join(key) + "]", 0.05)
    return {k: v[k] + o[k] for k in key}

def half(key: str) -> str:
    return "low" if key in ("k0", "k1") else "high"

@asset(
    inputs={"v": base, "o": other},
    partitions={"key": partitions(KEYS)},
    batch=batches_by(half),
)
def labelled(key: list[str], v: dict, o: dict) -> dict:
    span("labelled[" + ",".join(key) + "]", 0.05)
    return {k: v[k] + o[k] for k in key}

@asset(inputs={"v": base, "o": other}, partitions={"key": partitions(KEYS)}, batch=2)
def pairs(key: list[str], v: dict, o: dict) -> dict:
    span("pairs[" + ",".join(key) + "]", 0.05)
    return {k: v[k] + o[k] for k in key}

@asset(inputs={"s": single}, partitions={"key": partitions(KEYS)})
def below(key: str, s: int) -> int:
    span(f"below[{key}]", 0.05)
    return s + 1

@asset(inputs={"a": collect(below), "b": collect(labelled), "c": collect(pairs)})
def total(a: list, b: list, c: list) -> int:
    span("total", 0.05)
    return sum(a) + sum(b) + sum(c)
"""


def wide(root: Path, slow: float = 3.0) -> Path:
    return write(root, f"SLOW = {slow}\n" + WIDE)


def test_a_batched_call_starts_when_the_inputs_of_its_own_keys_are_done(tmp_path):
    root = wide(tmp_path)
    doc = get(root, "total", "p.py", "-o", "value")
    assert doc["final_output"] == 4 * 3 + 4 * 2 + 4 * 2
    s = spans(root)
    slow_end = s["base[k0]"][1]
    # A call per key, and what reads it key for key: only `k0` waits for `base[k0]`.
    for k in ("k1", "k2", "k3"):
        assert s[f"single[{k}]"][1] < slow_end, f"single[{k}] waited for base[k0]: {s}"
        assert s[f"single[{k}]"][0] >= max(s[f"base[{k}]"][1], s[f"other[{k}]"][1])
        assert s[f"below[{k}]"][1] < slow_end, f"below[{k}] waited for base[k0]: {s}"
    assert s["single[k0]"][0] >= slow_end
    # Calls by label: the call that `k0` is not in does not wait for it.
    assert s["labelled[k2,k3]"][1] < slow_end, s
    assert s["labelled[k0,k1]"][0] >= slow_end
    # Calls cut by count are cut from the keys that run, in key order: a key left out would
    # move every key after it into another call, so no call is known before `k0` is.
    assert s["pairs[k0,k1]"][0] >= slow_end and s["pairs[k2,k3]"][0] >= slow_end, s
    assert s["total"][0] >= max(end for name, (_, end) in s.items() if name != "total")
    # Cached the same way.
    assert set(statuses(get(root, "total", "p.py")).values()) == {"cached"}


def test_a_key_whose_input_failed_is_left_out_of_a_call_grouped_beside_that_input(tmp_path):
    root = wide(tmp_path, slow=1.5)
    (root / "fail-k2").write_text("")
    doc = get(root, "total", "p.py", code=1)
    assert doc["failed_node"] == "p.py:base[key=k2]"
    s = spans(root)
    # Grouped while `base` ran, with `k2` in a call: the key is left out of it.
    assert {n for n in s if n.startswith("single[")} == {"single[k0]", "single[k1]", "single[k3]"}
    assert {n for n in s if n.startswith("labelled[")} == {"labelled[k0,k1]", "labelled[k3]"}
    assert s["labelled[k3]"][1] < s["base[k0]"][1], s
    # Cut from the keys that run, as a grouping made after `base` was over would.
    assert {n for n in s if n.startswith("pairs[")} == {"pairs[k0,k1]", "pairs[k3]"}
    assert {n for n in s if n.startswith("below[")} == {"below[k0]", "below[k1]", "below[k3]"}
    skipped = {
        step["id"].split(":", 1)[1]: (step.get("reason"), step.get("detail"))
        for step in doc["steps"]
        if step["status"] == "skipped" and "[" in step["id"]
    }
    failed = ("upstream_key_failed", "depends on 'base[key=k2]', which failed")
    assert skipped == {
        "single[key=k2]": failed,
        "labelled[key=k2]": failed,
        "pairs[key=k2]": failed,
        "below[key=k2]": (
            "upstream_key_failed",
            "depends on 'single[key=k2]', which was skipped",
        ),
    }, doc["steps"]
    # Each reports the keys that ran, however it came to leave `k2` out.
    will_run = {
        step["id"].split(":", 1)[1]: step["partitions"]["will_run"]
        for step in doc["steps"]
        if step.get("partitions")
    }
    assert will_run == {
        "base": 4,
        "other": 4,
        "single": 3,
        "labelled": 3,
        "pairs": 3,
        "below": 3,
    }, doc["steps"]
    got = statuses(doc)
    assert got["single"] == got["labelled"] == got["below"] == "ran", got
    assert statuses(doc)["total"] == "skipped" and "total" not in s

    # The key runs once it can: it and what was skipped, nothing else.
    (root / "fail-k2").unlink()
    (root / "spans.txt").unlink()
    again = get(root, "total", "p.py", "-o", "value")
    assert again["final_output"] == 28
    assert set(spans(root)) == {
        "base[k2]",
        "single[k2]",
        "labelled[k2]",
        "pairs[k2]",
        "below[k2]",
        "total",
    }


# Readers of `base` whose calls are cut by count (with a second input, so the planner puts
# each a phase after it): `pairs` two keys at a time, `capped` two at a time within a label.
# A file `slow-<key>` makes that key of `base` slow, `fail-<key>` makes it fail.
COUNTED = """
KEYS = ["k0", "k1", "k2", "k3", "k4", "k5"]

@asset(cutoff=False, partitions={"key": partitions(KEYS)})
def base(key: str) -> int:
    slow = os.path.exists(f"slow-{key}")
    span(f"base[{key}]", SLOW if slow else 0.05, fail=os.path.exists(f"fail-{key}"))
    return 1

@asset(cutoff=False, partitions={"key": partitions(KEYS)})
def other(key: str) -> int:
    span(f"other[{key}]", 0.05)
    return 1

@asset(inputs={"v": base, "o": other}, partitions={"key": partitions(KEYS)}, batch=2)
def pairs(key: list[str], v: dict, o: dict) -> dict:
    span("pairs[" + ",".join(key) + "]", 0.05)
    return {k: v[k] + o[k] for k in key}

def half(key: str) -> str:
    return "low" if key in ("k0", "k1", "k2") else "high"

@asset(
    inputs={"v": base, "o": other},
    partitions={"key": partitions(KEYS)},
    batch=batches_by(half, max_size=2),
)
def capped(key: list[str], v: dict, o: dict) -> dict:
    span("capped[" + ",".join(key) + "]", 0.05)
    return {k: v[k] + o[k] for k in key}

@asset(inputs={"p": pairs}, partitions={"key": partitions(KEYS)})
def below(key: str, p: int) -> int:
    span(f"below[{key}]", 0.05)
    return p + 1

@asset(inputs={"a": collect(below), "b": collect(capped)})
def total(a: list, b: list) -> int:
    span("total", 0.05)
    return sum(a) + sum(b)
"""


def counted(root: Path, slow: float = 3.0, slow_keys=(), fail_keys=(), runtime=False) -> Path:
    body = COUNTED
    if runtime:
        body = "@asset()\ndef key_source(): return KEYS\n" + body.replace(
            "partitions(KEYS)", "partitions_from(key_source)"
        )
    write(root, f"SLOW = {slow}\n" + body)
    for key in slow_keys:
        (root / f"slow-{key}").write_text("")
    for key in fail_keys:
        (root / f"fail-{key}").write_text("")
    return root


def calls_of(s: dict, node: str) -> set[str]:
    return {name for name in s if name.startswith(f"{node}[")}


def not_held(s: dict, call: str, slow_end: float, cut_from: tuple[str, ...] = ()) -> bool:
    """`call` of a reader of `base` and `other` ended before the slow key of `base` did.

    Unless a worker took together with the slow key (it takes several short steps at a time,
    and runs them in order) one of the call's own inputs, or a key of `base` before the
    call's last in `cut_from`, the keys its calls are cut from by count (a call is known
    when the keys up to its last are done): then the call could not have, and this returns
    False. A 4-CPU runner gave one worker `k5` (slow), `k0` and `k1`, in that order.
    """
    keys = call[call.index("[") + 1 : -1].split(",")
    ready = max(max(s[f"base[{k}]"][1], s[f"other[{k}]"][1]) for k in keys)
    last = max((cut_from.index(k) for k in keys if k in cut_from), default=-1)
    ready = max([ready, *(s[f"base[{k}]"][1] for k in cut_from[: last + 1])])
    if ready > slow_end - 0.5:
        return False
    assert s[call][1] < slow_end, f"{call} waited for the slow key: {s}"
    return True


ALL = ("k0", "k1", "k2", "k3", "k4", "k5")
LOW, HIGH = ALL[:3], ALL[3:]


def early(s: dict, calls: tuple[str, ...], slow_end: float) -> list[str]:
    """The calls of `pairs` and `capped` that `not_held` says ran beside the slow key."""

    def cut_from(call: str) -> tuple[str, ...]:
        if call.startswith("pairs["):
            return ALL
        return LOW if call[call.index("[") + 1 :].startswith(LOW) else HIGH

    return [call for call in calls if not_held(s, call, slow_end, cut_from(call))]


def batches_recorded(root: Path, node: str) -> list[str]:
    """The keys of each recorded call of `node`, as `k0,k1`, sorted."""
    with contextlib.closing(sqlite3.connect(root / ".barca/metadata.db")) as db:
        rows = db.execute(
            "SELECT group_concat(node_id, ' ') FROM (SELECT node_id, batch_id FROM "
            "materializations WHERE batch_id IS NOT NULL AND node_id LIKE ? ORDER BY node_id) "
            "GROUP BY batch_id",
            (f"p.py:{node}[%",),
        ).fetchall()
    return sorted(
        ",".join(part.split("key=")[1].rstrip("]") for part in row[0].split()) for row in rows
    )


def test_a_call_cut_by_count_starts_when_the_keys_up_to_its_last_are_done(tmp_path):
    # The last key of `base` is slow: every call but the one it is in is known before it ends.
    root = counted(tmp_path, slow_keys=["k5"])
    doc = get(root, "total", "p.py", "-o", "value")
    assert doc["final_output"] == 6 * 3 + 6 * 2
    s = spans(root)
    slow_end = s["base[k5]"][1]
    assert calls_of(s, "pairs") == {"pairs[k0,k1]", "pairs[k2,k3]", "pairs[k4,k5]"}
    # None, when a worker took `k0` or `k1` together with the slow key.
    ran_beside = early(s, ("pairs[k0,k1]", "pairs[k2,k3]"), slow_end)
    assert s["pairs[k4,k5]"][0] >= slow_end
    # What reads such a call key for key goes on from it.
    for call in ran_beside:
        for k in call[call.index("[") + 1 : -1].split(","):
            assert s[f"below[{k}]"][1] < slow_end, f"below[{k}] waited for base[k5]: {s}"
    # Two at a time within each label: `low` is k0 to k2, `high` k3 to k5.
    assert calls_of(s, "capped") == {"capped[k0,k1]", "capped[k2]", "capped[k3,k4]", "capped[k5]"}
    early(s, ("capped[k0,k1]", "capped[k2]", "capped[k3,k4]"), slow_end)
    assert s["capped[k5]"][0] >= slow_end
    for name in calls_of(s, "pairs") | calls_of(s, "capped"):
        for k in name[name.index("[") + 1 : -1].split(","):
            assert s[name][0] >= max(s[f"base[{k}]"][1], s[f"other[{k}]"][1]), name
    assert batches_recorded(root, "pairs") == ["k0,k1", "k2,k3", "k4,k5"]
    assert batches_recorded(root, "capped") == ["k0,k1", "k2", "k3,k4", "k5"]
    assert set(statuses(get(root, "total", "p.py")).values()) == {"cached"}


@pytest.mark.parametrize("runtime", [False, True], ids=["static", "runtime"])
def test_a_slow_first_key_holds_every_call_cut_by_count(tmp_path, runtime):
    # Whether `k0` runs decides where every later call begins.
    root = counted(tmp_path, slow=1.5, slow_keys=["k0"], runtime=runtime)
    get(root, "total", "p.py")
    s = spans(root)
    slow_end = s["base[k0]"][1]
    assert calls_of(s, "pairs") == {"pairs[k0,k1]", "pairs[k2,k3]", "pairs[k4,k5]"}
    assert all(s[call][0] >= slow_end for call in calls_of(s, "pairs")), s
    # A label's calls wait for that label's keys only.
    early(s, ("capped[k3,k4]", "capped[k5]"), slow_end)
    assert s["capped[k0,k1]"][0] >= slow_end and s["capped[k2]"][0] >= slow_end, s


@pytest.mark.parametrize("runtime", [False, True], ids=["static", "runtime"])
def test_calls_cut_by_count_are_what_they_would_be_after_a_failed_key(tmp_path, runtime):
    # `k1` fails while `k5` is still running: the calls are those of the keys that run, as a
    # grouping made once `base` was over gives them (here: the run loaded in windows, whose
    # readers start when the windowed node is over).
    expected = {
        "pairs": ["k0,k2", "k3,k4", "k5"],
        "capped": ["k0,k2", "k3,k4", "k5"],
    }
    after = counted(
        tmp_path / "after", slow=1.5, slow_keys=["k5"], fail_keys=["k1"], runtime=runtime
    )
    after_doc = get(after, "total", "p.py", code=1, BARCA_TEST_LOAD_WINDOW="2")
    root = counted(
        tmp_path / "beside", slow=1.5, slow_keys=["k5"], fail_keys=["k1"], runtime=runtime
    )
    doc = get(root, "total", "p.py", code=1)
    assert doc["failed_node"] == after_doc["failed_node"] == "p.py:base[key=k1]"
    s = spans(root)
    slow_end = s["base[k5]"][1]
    for node, calls in expected.items():
        assert batches_recorded(root, node) == calls, node
        assert batches_recorded(after, node) == calls, node
        assert calls_of(s, node) == {f"{node}[{call}]" for call in calls}
        assert calls_of(spans(after), node) == calls_of(s, node)
    # Beside the slow key, the calls it is not in were not held for it.
    early(s, ("pairs[k0,k2]", "pairs[k3,k4]"), slow_end)
    assert s["pairs[k5]"][0] >= slow_end
    early(s, ("capped[k0,k2]", "capped[k3,k4]"), slow_end)
    skipped = {
        step["id"].split(":", 1)[1]: (step.get("reason"), step.get("detail"))
        for step in doc["steps"]
        if step["status"] == "skipped" and "[" in step["id"]
    }
    failed = ("upstream_key_failed", "depends on 'base[key=k1]', which failed")
    assert skipped == {
        "pairs[key=k1]": failed,
        "capped[key=k1]": failed,
        "below[key=k1]": ("upstream_key_failed", "depends on 'pairs[key=k1]', which was skipped"),
    }, doc["steps"]
    for document in (doc, after_doc):
        will_run = {
            step["id"].split(":", 1)[1]: step["partitions"]["will_run"]
            for step in document["steps"]
            if step.get("partitions")
        }
        assert will_run == {"base": 6, "other": 6, "pairs": 5, "capped": 5, "below": 5}
    assert statuses(doc) == statuses(after_doc)
    assert statuses(doc)["total"] == "skipped" and "total" not in s

    # The key runs once it can, in a call of its own: it and what was skipped, nothing else.
    (root / "fail-k1").unlink()
    (root / "slow-k5").unlink()
    (root / "spans.txt").unlink()
    again = get(root, "total", "p.py", "-o", "value")
    assert again["final_output"] == 6 * 3 + 6 * 2
    assert set(spans(root)) == {"base[k1]", "pairs[k1]", "capped[k1]", "below[k1]", "total"}


def test_a_failed_call_cut_by_count_retries_in_halves_as_any_call_does(tmp_path):
    root = write(
        tmp_path,
        """
        KEYS = ["k0", "k1", "k2", "k3", "k4"]

        @asset(cutoff=False, partitions={"key": partitions(KEYS)})
        def base(key: str) -> int:
            span(f"base[{key}]", 1.0 if key == "k4" else 0.05)
            return 1

        @asset(cutoff=False, partitions={"key": partitions(KEYS)})
        def other(key: str) -> int:
            span(f"other[{key}]", 0.0)
            return 1

        @asset(inputs={"v": base, "o": other}, partitions={"key": partitions(KEYS)}, batch=4)
        def four(key: list[str], v: dict, o: dict) -> dict:
            span("four[" + ",".join(key) + "]", 0.05)
            if len(key) > 2:
                raise RuntimeError("too many keys")
            return {k: v[k] + o[k] for k in key}
        """,
    )
    doc = get(root, "four", "p.py")
    assert doc["status"] == "success", doc
    s = spans(root)
    # The call of four was cut and failed while `base[k4]` ran, and ran again in halves.
    if not_held(s, "four[k0,k1,k2,k3]", s["base[k4]"][1]):
        assert s["four[k0,k1]"][1] < s["base[k4]"][1], s
    assert calls_of(s, "four") == {"four[k0,k1,k2,k3]", "four[k0,k1]", "four[k2,k3]", "four[k4]"}
    step = next(st for st in doc["steps"] if st["id"] == "p.py:four")
    assert step["batch_execution"]["retried_calls"] == 1, step


# `second` reads `first` key for key and `gate` whole (an unpartitioned producer of a
# partitioned step): it is prepared when `gate` is over, after `first` was loaded.
LATE = """
KEYS = ["k0", "k1", "k2", "k3"]

@asset(GATE)
def gate() -> str:
    span("gate", 0.4)
    return "!"

@asset(cutoff=False, partitions={"key": partitions(KEYS)})
def first(key: str) -> str:
    span(f"first[{key}]", SLOW if key == "k0" else 0.05, fail=os.path.exists(f"fail-{key}"))
    return key

@asset(inputs={"v": first, "g": gate}, partitions={"key": partitions(KEYS)})
def second(key: str, v: str, g: str) -> str:
    span(f"second[{key}]", 0.05)
    return v + g

@asset(inputs={"all": collect(second)})
def joined(all: list) -> list:
    span("joined", 0.05)
    return sorted(all)
"""


def late(root: Path, slow: float = 3.0, gate: str = "") -> Path:
    return write(root, f"SLOW = {slow}\n" + LATE.replace("GATE", gate))


def test_a_step_prepared_after_its_input_was_loaded_reads_it_key_for_key(tmp_path):
    root = late(tmp_path)
    doc = get(root, "joined", "p.py", "-o", "value")
    assert doc["final_output"] == ["k0!", "k1!", "k2!", "k3!"]
    s = spans(root)
    for k in ("k1", "k2", "k3"):
        # After `gate`, which it reads whole, and its own key of `first`; not after `first`.
        assert s[f"second[{k}]"][0] >= max(s["gate"][1], s[f"first[{k}]"][1])
        assert s[f"second[{k}]"][1] < s["first[k0]"][1], f"second[{k}] waited for first: {s}"
    assert s["second[k0]"][0] >= s["first[k0]"][1]
    assert s["joined"][0] >= s["second[k0]"][1]


def test_a_key_that_fails_before_or_after_its_reader_is_loaded_blocks_that_key(tmp_path):
    root = late(tmp_path, slow=1.5)
    # `k2` fails before `second` is prepared, the slow `k0` after it was loaded.
    (root / "fail-k0").write_text("")
    (root / "fail-k2").write_text("")
    doc = get(root, "joined", "p.py", code=1)
    s = spans(root)
    assert {n for n in s if n.startswith("second[")} == {"second[k1]", "second[k3]"}
    assert s["second[k1]"][1] < s["first[k0]"][1], s
    skipped = {
        step["id"].split(":", 1)[1]: (step.get("reason"), step.get("detail"))
        for step in doc["steps"]
        if step["status"] == "skipped" and "[" in step["id"]
    }
    assert skipped == {
        f"second[key={k}]": ("upstream_key_failed", f"depends on 'first[key={k}]', which failed")
        for k in ("k0", "k2")
    }, doc["steps"]
    by_id = {step["id"].split(":", 1)[1]: step for step in doc["steps"]}
    assert by_id["second"]["status"] == "ran" and by_id["second"]["partitions"]["will_run"] == 2
    assert by_id["joined"]["status"] == "skipped"


def test_a_late_step_keeps_to_the_capacity_and_its_weight(tmp_path):
    root = late(tmp_path, slow=1.0, gate="weight=2")
    doc = get(root, "joined", "p.py", "-o", "value", BARCA_CAPACITY="3")
    assert doc["final_output"] == ["k0!", "k1!", "k2!", "k3!"]
    s = spans(root)
    events = []
    for name, (start, end) in s.items():
        weight = 2 if name == "gate" else 1
        events += [(start, weight), (end, -weight)]
    running = peak = 0
    for _, delta in sorted(events, key=lambda e: (e[0], e[1])):
        running += delta
        peak = max(peak, running)
    assert peak <= 3, s
    assert s["second[k1]"][1] < s["first[k0]"][1], s


# ─── Preparing a step does not hold up the steps that are running (#1192) ────────────────────

# `grouped` is prepared when `names` is over: its `batches_by` function is called then, by
# barca, and takes a second for each of its four keys. The chain beside it reads none of that.
PREPARED = (
    """
@asset()
def names() -> list[str]:
    span("names", 0.05)
    return ["n0", "n1", "n2", "n3"]

def label(name: str) -> str:
    time.sleep(1.0)
    return name

@asset(partitions={"name": partitions_from(names)}, batch=batches_by(label))
def grouped(name: list[str]) -> dict:
    span("grouped[" + ",".join(name) + "]", 0.05)
    return {n: n.upper() for n in name}

@asset(cutoff=False)
def c0() -> int:
    span("c0", 0.1)
    return 0
"""
    + "".join(
        f"""
@asset(cutoff=False, inputs={{"x": c{i - 1}}})
def c{i}(x: int) -> int:
    span("c{i}", 0.1)
    return x + 1
"""
        for i in range(1, 12)
    )
    + """
@asset(inputs={"g": collect(grouped), "c": c11})
def done(g: list, c: int) -> list:
    span("done", 0.05)
    return sorted(g) + [c]
"""
)


def test_a_slow_preparation_does_not_hold_up_the_steps_that_are_running(tmp_path):
    root = write(tmp_path, PREPARED)
    doc = get(root, "done", "p.py", "-o", "value")
    assert doc["final_output"] == ["N0", "N1", "N2", "N3", 11]
    s = spans(root)
    calls = [n for n in s if n.startswith("grouped[")]
    assert len(calls) == 4, s
    started = min(s[n][0] for n in calls)
    # The labels took their time, and the chain went on meanwhile: it was over before the
    # first call started. It used to stand still until the calls were grouped.
    assert started - s["names"][1] >= 1.0, s
    assert s["c11"][1] < started, f"the chain waited for the preparation: {s}"
    for i in range(1, 12):
        assert s[f"c{i}"][0] >= s[f"c{i - 1}"][1]
    # Every step that finished meanwhile is recorded like any other.
    assert set(statuses(doc).values()) == {"ran"}
    assert set(statuses(get(root, "done", "p.py")).values()) == {"cached"}


# ─── A missing input is computed again beside the preparation of other steps (#1192) ─────────

# `reader` reads `lost`, whose artifact is deleted before the second run, in which computing
# it again takes long. `tail` reads a sensor: it is prepared when the poll is over, in the
# middle of that.
RECOVERED = """
@asset()
def lost() -> int:
    span("lost", 2.5 if os.path.exists("slow-lost") else 0.05)
    return 1

@asset(inputs={"x": lost})
def keeper(x: int) -> int:
    span("keeper", 0.05)
    return x

@asset(partitions={"p": partitions(["a"])})
def parts(p: str) -> str:
    span(f"parts[{p}]", 0.05)
    return p

@asset(inputs={"k": keeper, "x": collect(parts)})
def reader(k: int, x: list) -> int:
    span("reader", READER)
    return k + len(x)

@sensor()
def poll() -> int:
    span("poll", 0.5)
    return 7

@asset(inputs={"n": poll})
def tail(n: int) -> int:
    span("tail", TAIL)
    return n + 1

@asset(inputs={"r": reader, "t": tail})
def end(r: int, t: int) -> int:
    span("end", 0.05)
    return r + t
"""


def recovered(root: Path, reader: float, tail: float) -> Path:
    return write(root, f"READER = {reader}\nTAIL = {tail}\n" + RECOVERED)


def test_another_step_is_prepared_while_a_missing_input_is_computed_again(tmp_path):
    root = recovered(tmp_path, 0.05, 0.05)
    assert get(root, "end", "p.py", "-o", "value")["final_output"] == 10
    (path,) = (root / ".barca" / "artifacts").glob("*--keeper/*/*")
    path.unlink()
    (path,) = (root / ".barca" / "artifacts").glob("*--lost/*/*")
    path.unlink()
    # `reader` and `tail` run again (their code changed). `reader` reads `keeper`, whose
    # artifact is gone, and so is the artifact of `lost`, which `keeper` reads: both are
    # computed again first, one after the other.
    recovered(root, 0.06, 0.06)
    (root / "slow-lost").write_text("")
    doc = get(root, "end", "p.py", "-o", "value")
    assert doc["final_output"] == 10
    got = statuses(doc)
    reasons = {step["id"].split(":", 1)[1]: step.get("reason") for step in doc["steps"]}
    assert got["lost"] == got["keeper"] == got["reader"] == got["tail"] == "ran", got
    assert reasons["lost"] == reasons["keeper"] == "artifact_missing", reasons
    s = spans(root)
    assert s["lost"][1] <= s["keeper"][0] and s["keeper"][1] <= s["reader"][0], s
    # `tail` was prepared and ran while `lost` was being computed again: it read nothing
    # of it. It used to wait for the recovery to end.
    assert s["lost"][0] < s["tail"][0] and s["tail"][1] < s["lost"][1], s


# ─── Limits, cancellation and a drain while phases overlap (#1192) ───────────────────────────


def seed_memory(root: Path, estimates: dict[str, int]) -> None:
    with contextlib.closing(sqlite3.connect(root / ".barca" / "metadata.db")) as conn:
        for node, memory in estimates.items():
            conn.execute(
                "INSERT INTO cost_estimates (node_id, base_id, estimate_seconds, cpu_seconds, "
                "max_rss_bytes, samples, memory_bytes, memory_samples) "
                "VALUES (?1, ?1, 1.0, 1.0, ?2, 3, ?2, 3) "
                "ON CONFLICT(node_id) DO UPDATE SET memory_bytes = ?2, memory_samples = 3",
                (node, memory),
            )
        conn.commit()


def test_a_step_of_a_later_phase_waits_for_the_memory_a_running_step_holds(tmp_path):
    root = overlap(tmp_path, slow=0.05)
    get(root, "done", "p.py")
    gb = 1_000_000_000
    seed_memory(root, {"p.py:slow": 6 * gb, "p.py:count": 6 * gb})
    # Both run again. Without a budget `count`, five phases later, runs beside `slow`.
    overlap(root, slow=2.0, count=0.06)
    get(root, "done", "p.py")
    s = spans(root)
    assert s["count"][1] < s["slow"][1], s
    # 6 GB + 6 GB does not fit 10 GB: `count` waits for `slow`, and the run says why.
    seed_memory(root, {"p.py:slow": 6 * gb, "p.py:count": 6 * gb})
    overlap(root, slow=2.01, count=0.07)
    proc = barca(
        root,
        "get",
        "done",
        "p.py",
        "--json",
        "-o",
        "value",
        env=clean_env(BARCA_REMOTE="off", BARCA_POOL_SIZE="4", BARCA_MEMORY_BUDGET="10GB"),
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["final_output"] == ["aaa", "bbb"]
    s = spans(root)
    assert s["count"][0] >= s["slow"][1], s
    assert "waits for memory" in proc.stderr, proc.stderr


def recorded(root: Path) -> dict[str, int]:
    """How many successful results the metadata database holds for each function, by name:
    what barca has recorded so far, which a run writes as it goes. Empty while the database
    is not there yet."""
    db = root / ".barca" / "metadata.db"
    try:
        with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
            rows = conn.execute(
                "SELECT node_id FROM materializations WHERE status = 'success'"
            ).fetchall()
    except sqlite3.Error:
        return {}
    out: dict[str, int] = {}
    for (node_id,) in rows:
        name = node_id.split(":", 1)[1].split("[")[0]
        out[name] = out.get(name, 0) + 1
    return out


def test_ctrl_c_while_phases_overlap_keeps_what_finished(tmp_path):
    root = overlap(tmp_path, slow=120.0)
    job = subprocess.Popen(
        [_find_binary(), "get", "done", "p.py", "--json"],
        cwd=root,
        env=clean_env(BARCA_REMOTE="off", BARCA_POOL_SIZE="4"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        # The chain is over, six phases of it, and `slow` (the first phase) still runs. Over
        # means barca has the results: a step writes its span inside its body, before its
        # worker has written the artifact and reported it, and a step interrupted there did
        # not finish (on a loaded machine Ctrl-C landed in that gap and the last key ran again).
        chain = {name.split("[")[0] for name in CHAIN_BESIDE_SLOW}
        wait_until(
            lambda: recorded(root).get("sided", 0) == 2 and chain <= set(recorded(root)),
            "the chain beside slow to be recorded",
            proc=job,
        )
        assert len(spans(root)) == len(CHAIN_BESIDE_SLOW), spans(root)
        os.killpg(job.pid, signal.SIGINT)
        out, err = job.communicate(timeout=60)
    finally:
        if job.poll() is None:
            os.killpg(job.pid, signal.SIGKILL)
    assert job.returncode == 130, err
    assert "slow" not in spans(root)
    # What finished is recorded: the next run computes `slow` and `done`, and polls the sensor.
    overlap(root, slow=0.05)
    doc = get(root, "done", "p.py", "-o", "value")
    assert doc["final_output"] == ["aaa", "bbb"]
    assert set(spans(root)) == {"feed", "slow", "done"}, spans(root)


def test_a_drained_server_run_keeps_the_later_phases_it_finished(tmp_path):
    root = overlap(tmp_path, slow=120.0)
    (root / "barca.toml").write_text("[server]\ndrain_timeout = 1\nscheduled_share = 0\n")
    with serving(root, "--no-schedule") as server:
        status, body = server.request("POST", "/runs", {"command": "get", "targets": ["done"]})
        assert status == 202, body
        run_id = body["run_id"]
        wait_until(
            lambda: (root / "spans.txt").exists() and len(spans(root)) == len(CHAIN_BESIDE_SLOW),
            "the chain beside slow to finish",
        )
        server.send(signal.SIGTERM)
        assert server.exited() == 0, server.stderr
        assert f"[barca] run {run_id} stopped and put back in the queue" in server.stderr
    # The requeued run computes what the drain interrupted, and nothing that had finished
    # (the sensor is polled again).
    overlap(root, slow=0.05)
    with serving(root, "--no-schedule") as server:
        run = server.finished(run_id)["run"]
        assert run["status"] == "success", run
    assert set(spans(root)) - {"feed"} == {"slow", "done"}, spans(root)
