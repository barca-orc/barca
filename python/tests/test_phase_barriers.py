"""A step starts when its own inputs are done, not when an unrelated step of its upstream's phase
is (#1192).

Every step appends `name start end` to spans.txt; the assertions compare those spans (which
step ended before which started), not the run's wall time. The slow steps sleep far longer than
the chains beside them, so the order holds on a loaded machine.
"""

import contextlib
import json
import textwrap
from pathlib import Path

from .helpers import barca, clean_env
from .served import Serve

SPAN = """
import os, time
from pathlib import Path

from barca import asset, collect, partitions, partitions_from, sensor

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
