"""Projects where a step waits at a phase barrier for an unrelated step (#1192).

usage: generate.py <dir> [scenario=all] [slow=4.0] [fast=0.25]

Every step sleeps (`time.sleep`) and appends `node start end` to `spans.txt` in the project, so
`measure.py` can compare the run's wall time with the longest chain by declared inputs alone.

Scenarios (one file each, `barca get <file>` runs one):

- `chains.py`: an unrelated slow step `slow` beside a chain of diamonds
  (`d0 -> d1a, d1b -> d2 -> d3a, d3b -> d4 -> ...`), and `final` reading both. Each diamond is a
  fan-in, so the planner used to put every diamond in a phase of its own, and the first of
  those phases waited for `slow`.
- `keys.py`: LAYERS layers of two partitioned steps over K keys, each layer reading both steps
  of the one before (a fan-in per layer, key for key). In layer i the key `k{i % K}` is slow.
  Key for key, a key is slow in only some layers; phase by phase, every layer waits for its
  slow key.
- `hard.py`: the edges that need their upstream's whole result before the consumer is
  prepared: a sensor's reader, a `partitions_from` source, a batched consumer (`batch=`) and a
  `collect()` fan-in, in one chain beside an unrelated slow step. Each of them is a later phase
  than its upstream; none of them reads `unrelated`, so the chain should finish while it runs.
- `wide.py`: a wide stage, WIDE_STEPS steps over WIDE_KEYS keys of a `partitions_from` source,
  each step reading the one before it key for key. Every third step is batched with a named
  group per key (`batch=batches([["k0"], ["k1"], ...])`) and also reads the step two before it,
  which makes it a later phase of the plan than its inputs, and the middle one also reads an unrelated unpartitioned step (`side`), so it is
  prepared after the step before it was loaded. In step i the key `k{i % WIDE_KEYS}` is slow.
  Key for key, a key is slow in only some steps; step by step, every step waits for its slow key.
- `prep.py`: a slow preparation beside running steps. A chain of PREP_CHAIN unpartitioned steps
  runs while a batched step is prepared, whose `batches_by` function takes PREP seconds to
  label its keys. The chain does not read the batched step: it should not wait for the labels.
- `counted.py`: calls cut by count. `load` over COUNT_KEYS keys, its last key slow; `score`
  reads it and `ref` in calls of COUNT_SIZE keys (`batch=N`); `out` reads `score` key for key.
  By its inputs a call waits for its own keys of `load`; a call is cut from the keys that run,
  in key order, so it can start once every key up to its last one is over, and only the call
  with the slow key in it has to wait for that key.
- `late.py`: a step of a later phase beside a step loaded in windows. `load` over LATE_KEYS
  keys, one of its first keys slow; `join` reads it and `ref` key for key (a call for each key,
  `batch=1`, which the planner puts a phase after both); `out` reads `join` key for key. Run it
  with `measure.py ... <window>` (8, say): a dispatch of more than 10,000 steps is loaded in
  windows, and so is this one with the window set. By its inputs a key of `join` waits for its
  own key of `load`, whether `load` was loaded whole or in windows.
"""

import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
scenario = sys.argv[2] if len(sys.argv) > 2 else "all"
SLOW = float(sys.argv[3]) if len(sys.argv) > 3 else 4.0
FAST = float(sys.argv[4]) if len(sys.argv) > 4 else 0.25
DIAMONDS = 6
LAYERS = 6
K = 4
WIDE_STEPS = 12
WIDE_KEYS = 8
PREP_CHAIN = 12
PREP = 2.0
COUNT_KEYS = 16
COUNT_SIZE = 4
LATE_KEYS = 32

SPAN = f"""import time
from pathlib import Path

from barca import asset, batches, batches_by, collect, partitions, partitions_from, sensor

SLOW = {SLOW}
FAST = {FAST}


def span(name, seconds):
    start = time.time()
    time.sleep(seconds)
    with open(Path(__file__).parent / "spans.txt", "a") as f:
        f.write(f"{{name}} {{start}} {{time.time()}}\\n")

"""


DEPS: dict[str, dict[str, list[str]]] = {}


def chains() -> str:
    deps = DEPS.setdefault("chains", {"slow": [], "d0": []})
    out = [SPAN]
    out += [
        "@asset",
        "def slow() -> int:",
        '    span("slow", SLOW)',
        "    return 1",
        "",
        "@asset",
        "def d0() -> int:",
        '    span("d0", FAST)',
        "    return 0",
        "",
    ]
    prev = "d0"
    for i in range(1, DIAMONDS + 1):
        for side in "ab":
            deps[f"d{i}{side}"] = [prev]
            out += [
                f"@asset(inputs={{'x': {prev}}})",
                f"def d{i}{side}(x: int) -> int:",
                f'    span("d{i}{side}", FAST)',
                "    return x + 1",
                "",
            ]
        deps[f"d{i}"] = [f"d{i}a", f"d{i}b"]
        out += [
            f"@asset(inputs={{'a': d{i}a, 'b': d{i}b}})",
            f"def d{i}(a: int, b: int) -> int:",
            f'    span("d{i}", FAST)',
            "    return a + b",
            "",
        ]
        prev = f"d{i}"
    deps["final"] = [prev, "slow"]
    out += [
        f"@asset(inputs={{'chain': {prev}, 's': slow}})",
        "def final(chain: int, s: int) -> int:",
        '    span("final", FAST)',
        "    return chain + s",
        "",
    ]
    return "\n".join(out)


def keys() -> str:
    names = [f"k{i}" for i in range(K)]
    deps = DEPS.setdefault("keys", {})
    out = [SPAN, f"KEYS = {names!r}", ""]
    for layer in range(LAYERS):
        slow_key = names[layer % K]
        for side in "ab":
            node = f"l{layer}{side}"
            for k in names:
                deps[f"{node}[{k}]"] = (
                    [] if layer == 0 else [f"l{layer - 1}a[{k}]", f"l{layer - 1}b[{k}]"]
                )
            inputs = "" if layer == 0 else f"'a': l{layer - 1}a, 'b': l{layer - 1}b, "
            params = "key: str" if layer == 0 else "key: str, a: int, b: int"
            out += [
                f"@asset(inputs={{{inputs}}}, partitions={{'key': partitions(KEYS)}})",
                f"def {node}({params}) -> int:",
                f'    span(f"{node}[{{key}}]", SLOW if key == {slow_key!r} else FAST)',
                f"    return {'0' if layer == 0 else 'a + b'}",
                "",
            ]
    return "\n".join(out)


def hard() -> str:
    names = [f"n{i}" for i in range(3)]
    DEPS["hard"] = {
        "feed": [],
        "unrelated": [],
        "names": ["feed"],
        **{f"per_name[{n}]": ["names"] for n in names},
        **{f"per_name_twice[{n}]": [f"per_name[{n}]"] for n in names},
        # One call computes every key: each key waits for every key of the input.
        **{f"batched[{n}]": [f"per_name_twice[{m}]" for m in names] for n in names},
        "gathered": [f"batched[{n}]" for n in names],
        "done": ["gathered", "unrelated"],
    }
    out = [SPAN]
    out += [
        "@sensor",
        "def feed() -> tuple[bool, int]:",
        '    span("feed", FAST)',
        "    return True, 3",
        "",
        "@asset(inputs={'n': feed})",
        "def names(n: int) -> list[str]:",
        '    span("names", FAST)',
        '    return [f"n{i}" for i in range(n)]',
        "",
        "@asset(partitions={'name': partitions_from(names)})",
        "def per_name(name: str) -> str:",
        '    span(f"per_name[{name}]", FAST)',
        "    return name.upper()",
        "",
        "@asset(inputs={'v': per_name}, partitions={'name': partitions_from(names)})",
        "def per_name_twice(name: str, v: str) -> str:",
        '    span(f"per_name_twice[{name}]", FAST)',
        "    return v + v",
        "",
        "@asset(",
        "    partitions={'name': partitions_from(names)},",
        "    batch='all',",
        "    inputs={'v': per_name_twice},",
        ")",
        "def batched(name: list[str], v: dict) -> dict:",
        "    start = time.time()",
        "    time.sleep(FAST)",
        '    with open(Path(__file__).parent / "spans.txt", "a") as f:',
        "        for n in name:",
        '            f.write(f"batched[{n}] {start} {time.time()}\\n")',
        "    return {n: v[n].lower() for n in name}",
        "",
        "@asset(inputs={'all': collect(batched)})",
        "def gathered(all: list) -> list:",
        '    span("gathered", FAST)',
        "    return sorted(all)",
        "",
        "@asset",
        "def unrelated() -> int:",
        '    span("unrelated", SLOW)',
        "    return 1",
        "",
        "@asset(inputs={'g': gathered, 'u': unrelated})",
        "def done(g: list, u: int) -> int:",
        '    span("done", FAST)',
        "    return len(g) + u",
        "",
    ]
    return "\n".join(out)


def wide() -> str:
    names = [f"k{i}" for i in range(WIDE_KEYS)]
    mid = WIDE_STEPS // 2
    deps = DEPS.setdefault("wide", {"names": [], "side": []})
    out = [SPAN]
    out += [
        "@asset",
        "def names() -> list[str]:",
        '    span("names", FAST)',
        f"    return {names!r}",
        "",
        "@asset",
        "def side() -> int:",
        '    span("side", 3 * FAST)',
        "    return 0",
        "",
    ]
    for i in range(WIDE_STEPS):
        node = f"w{i}"
        slow_key = names[i % WIDE_KEYS]
        batched = i % 3 == 2
        reads = [] if i == 0 else [f"'v': w{i - 1}"]
        if batched:
            reads.append(f"'u': w{i - 2}")
        if i == mid:
            reads.append("'s': side")
        for k in names:
            deps[f"{node}[{k}]"] = (
                ["names"]
                if i == 0
                else [f"w{i - 1}[{k}]"]
                + ([f"w{i - 2}[{k}]"] if batched else [])
                + (["side"] if i == mid else [])
            )
        args = "{" + ", ".join(reads) + "}"
        extra = ", s: int" if i == mid else ""
        if batched:
            out += [
                f"@asset(inputs={args}, partitions={{'key': partitions_from(names)}},",
                f"       batch=batches({[[k] for k in names]!r}))",
                f"def {node}(key: list[str], v: dict, u: dict{extra}) -> dict:",
                "    (k,) = key",
                f'    span(f"{node}[{{k}}]", SLOW if k == {slow_key!r} else FAST)',
                "    return {k: v[k] + 1}",
                "",
            ]
        else:
            params = "key: str" if i == 0 else f"key: str, v: int{extra}"
            out += [
                f"@asset(inputs={args}, partitions={{'key': partitions_from(names)}})",
                f"def {node}({params}) -> int:",
                f'    span(f"{node}[{{key}}]", SLOW if key == {slow_key!r} else FAST)',
                f"    return {'0' if i == 0 else 'v + 1'}",
                "",
            ]
    return "\n".join(out)


def prep() -> str:
    names = [f"k{i}" for i in range(4)]
    deps = DEPS.setdefault("prep", {"names": [], "c0": []})
    # measure.py prints when the chain's last step ended: the wait for the labels, if any.
    DEPS.setdefault("_watch", {})["prep"] = f"c{PREP_CHAIN - 1}"
    out = [SPAN, f"PREP = {PREP}", ""]
    out += [
        "@asset",
        "def names() -> list[str]:",
        '    span("names", FAST)',
        f"    return {names!r}",
        "",
        "def label(key: str) -> str:",
        "    # Run by barca when it groups the keys into calls, not by a step.",
        "    time.sleep(PREP / 4)",
        "    return key",
        "",
        "@asset(partitions={'key': partitions_from(names)}, batch=batches_by(label))",
        "def grouped(key: list[str]) -> dict:",
        "    (k,) = key",
        '    span(f"grouped[{k}]", FAST)',
        "    return {k: 1}",
        "",
        "@asset",
        "def c0() -> int:",
        '    span("c0", FAST)',
        "    return 0",
        "",
    ]
    for k in names:
        deps[f"grouped[{k}]"] = ["names"]
    for i in range(1, PREP_CHAIN):
        deps[f"c{i}"] = [f"c{i - 1}"]
        out += [
            f"@asset(inputs={{'x': c{i - 1}}})",
            f"def c{i}(x: int) -> int:",
            f'    span("c{i}", FAST)',
            "    return x + 1",
            "",
        ]
    return "\n".join(out)


def counted() -> str:
    names = [f"k{i:02}" for i in range(COUNT_KEYS)]
    deps = DEPS.setdefault("counted", {})
    for at, k in enumerate(names):
        first = at - at % COUNT_SIZE
        call = names[first : first + COUNT_SIZE]
        deps[f"load[{k}]"] = []
        deps[f"ref[{k}]"] = []
        deps[f"score[{k}]"] = [f"{node}[{m}]" for m in call for node in ("load", "ref")]
        deps[f"out[{k}]"] = [f"score[{k}]"]
    out = [SPAN, f"KEYS = {names!r}", ""]
    out += [
        "@asset(partitions={'key': partitions(KEYS)})",
        "def load(key: str) -> int:",
        '    span(f"load[{key}]", SLOW if key == KEYS[-1] else FAST)',
        "    return 1",
        "",
        "@asset(partitions={'key': partitions(KEYS)})",
        "def ref(key: str) -> int:",
        '    span(f"ref[{key}]", 0.0)',
        "    return 1",
        "",
        "@asset(inputs={'v': load, 'r': ref}, partitions={'key': partitions(KEYS)},",
        f"       batch={COUNT_SIZE})",
        "def score(key: list[str], v: dict, r: dict) -> dict:",
        "    start = time.time()",
        "    time.sleep(FAST)",
        '    with open(Path(__file__).parent / "spans.txt", "a") as f:',
        "        for k in key:",
        '            f.write(f"score[{k}] {start} {time.time()}\\n")',
        "    return {k: v[k] + r[k] for k in key}",
        "",
        "@asset(inputs={'s': score}, partitions={'key': partitions(KEYS)})",
        "def out(key: str, s: int) -> int:",
        '    span(f"out[{key}]", FAST)',
        "    return s + 1",
        "",
    ]
    return "\n".join(out)


def late() -> str:
    names = [f"k{i:02}" for i in range(LATE_KEYS)]
    deps = DEPS.setdefault("late", {})
    for k in names:
        deps[f"load[{k}]"] = []
        deps[f"ref[{k}]"] = []
        deps[f"join[{k}]"] = [f"load[{k}]", f"ref[{k}]"]
        deps[f"out[{k}]"] = [f"join[{k}]"]
    out = [SPAN, f"KEYS = {names!r}", ""]
    out += [
        "@asset(partitions={'key': partitions(KEYS)})",
        "def load(key: str) -> int:",
        '    span(f"load[{key}]", SLOW if key == KEYS[5] else FAST)',
        "    return 1",
        "",
        "@asset(partitions={'key': partitions(KEYS)})",
        "def ref(key: str) -> int:",
        '    span(f"ref[{key}]", 0.0)',
        "    return 1",
        "",
        "@asset(inputs={'v': load, 'r': ref}, partitions={'key': partitions(KEYS)}, batch=1)",
        "def join(key: list[str], v: dict, r: dict) -> dict:",
        '    span(f"join[{key[0]}]", FAST)',
        "    return {k: v[k] + r[k] for k in key}",
        "",
        "@asset(inputs={'j': join}, partitions={'key': partitions(KEYS)})",
        "def out(key: str, j: int) -> int:",
        '    span(f"out[{key}]", FAST)',
        "    return j + 1",
        "",
    ]
    return "\n".join(out)


root.mkdir(parents=True, exist_ok=False)
(root / "barca.toml").write_text("")
for name, make in (
    ("chains", chains),
    ("keys", keys),
    ("hard", hard),
    ("wide", wide),
    ("prep", prep),
    ("counted", counted),
    ("late", late),
):
    if scenario in ("all", name):
        (root / f"{name}.py").write_text(make())
(root / "deps.json").write_text(json.dumps(DEPS, indent=1))
