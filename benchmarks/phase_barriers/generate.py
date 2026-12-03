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

SPAN = f"""import time
from pathlib import Path

from barca import asset, collect, partitions, partitions_from, sensor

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


root.mkdir(parents=True, exist_ok=False)
(root / "barca.toml").write_text("")
for name, make in (("chains", chains), ("keys", keys), ("hard", hard)):
    if scenario in ("all", name):
        (root / f"{name}.py").write_text(make())
(root / "deps.json").write_text(json.dumps(DEPS, indent=1))
