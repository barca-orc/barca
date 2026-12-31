"""Generate large projects for the scale suite (`measure.py` runs them). Barca only.

    python benchmarks/scale/generate.py SCENARIO DEST [options]

Scenarios (each writes a project into DEST, which must not exist):

dag        `--nodes N --shape deep|wide|layered --per-file 250`: N unpartitioned assets that do
           no work, in files of `--per-file` nodes that import each other. `deep` is one chain;
           `wide` is N - N/50 independent assets and one fan-in over every 50 of them;
           `layered` is layers of `--width` (default 50) nodes, each reading two nodes of the
           layer before. The last node (`sink`) is in `main.py` and depends on everything.
partitions `--keys N --batch 1000|none --collect`: a keyed sensor (`keys.json`, key to
           version), then `first` and `second` over its keys (`partitions_from`), each a dict
           of tiny JSON values, and with `--collect` a `total` that reads every key of
           `second`. `grow.py K` adds K keys; `bump.py K` changes the version of K keys.
batched    `--keys N --batch 1000 --empty 0.5 --rows 4 --cols 8 --variant relation|dict`: one
           batched step that returns a DuckDB relation (or a dict) with `--rows` rows for each
           key, `--empty` of the keys having none.
fanin      `--keys N --stages 3 --second 0.01`: a list of N keys, `--stages` unbatched
           `partitions_from` stages over them (one call per key), a `collect()` fan-in that
           returns `--second` of the keys as a new list, a second round of stages over that
           list and a final `collect()`.
issue1192  the shape of the run reported in #1192; see `issue1192()` below for its knobs.
issue1160  the shape of the project reported in #1160 (a no-op `get` of about 200,000 steps);
           see `issue1160()` below for its knobs.

Nothing here sleeps or computes unless a `--work` option says so: the numbers are what barca
itself costs at that size.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

HELPERS = """import json
import pathlib
import sys

path = pathlib.Path(__file__).with_name("keys.json")
keys = json.loads(path.read_text())
count = int(sys.argv[1]) if len(sys.argv) > 1 else 1
{body}
path.write_text(json.dumps(keys))
"""
GROW = HELPERS.format(
    body='start = len(keys)\nkeys.update({f"k{i:07d}": 0 for i in range(start, start + count)})'
)
# Dispersed keys: every (len // count)-th.
BUMP = HELPERS.format(
    body="names = list(keys)\nfor name in names[:: max(1, len(names) // count)][:count]:\n"
    "    keys[name] += 1"
)

LEAF = """from barca import asset


@asset(cutoff=True)
def leaf() -> int:
    _ = {rev}
    return 1
"""
TOUCH = """import pathlib
import re

path = pathlib.Path(__file__).with_name("leaf.py")
text = path.read_text()
rev = int(re.search(r"_ = (\\d+)", text)[1]) + 1
path.write_text(re.sub(r"_ = \\d+", f"_ = {rev}", text))
"""

KEYED_SENSOR = """import json
import pathlib

from barca import asset, collect, partitions_from, sensor

KEYS = pathlib.Path(__file__).with_name("keys.json")


@sensor
def keys() -> tuple[bool, dict]:
    return True, json.loads(KEYS.read_text())
"""


def write_keys(dest: Path, count: int) -> None:
    (dest / "keys.json").write_text(json.dumps({f"k{i:07d}": 0 for i in range(count)}))
    (dest / "grow.py").write_text(GROW)
    (dest / "bump.py").write_text(BUMP)


def dag(dest: Path, args: argparse.Namespace) -> dict:
    n, shape, per_file, width = args.nodes, args.shape, args.per_file, args.width
    # The coordinator work gate measures a single phase with all nodes loaded.
    options = "cutoff=False, " if args.single_phase else ""
    deps: list[list[int]] = []
    for i in range(n):
        if shape == "deep":
            deps.append([i - 1] if i else [])
        elif shape == "wide":
            leaves = n - n // 50
            if i < leaves:
                deps.append([])
            else:
                j = i - leaves
                deps.append(list(range(j * 50, min(leaves, (j + 1) * 50))))
        else:
            layer, col = divmod(i, width)
            if layer == 0:
                deps.append([])
            else:
                base = (layer - 1) * width
                deps.append(sorted({base + col, base + (col + 1) % width}))
    consumed = {d for ds in deps for d in ds}
    edges = sum(len(d) for d in deps)
    files = (n + per_file - 1) // per_file
    for f in range(files):
        nodes = range(f * per_file, min(n, (f + 1) * per_file))
        imports: dict[int, list[int]] = {}
        for i in nodes:
            for d in deps[i]:
                if d // per_file != f:
                    imports.setdefault(d // per_file, []).append(d)
        lines = ["from barca import asset", ""]
        for other, names in sorted(imports.items()):
            wanted = ", ".join(f"n{d}" for d in sorted(set(names)))
            lines.append(f"from f{other:04d} import {wanted}")
        lines.append("")
        for i in nodes:
            if deps[i]:
                inputs = ", ".join(f"'a{k}': n{d}" for k, d in enumerate(deps[i]))
                params = ", ".join(f"a{k}: int" for k in range(len(deps[i])))
                total = " + ".join(f"a{k}" for k in range(len(deps[i])))
                lines += [
                    f"@asset({options}inputs={{{inputs}}})",
                    f"def n{i}({params}) -> int:",
                    f"    return ({total}) % 1000003 + 1",
                    "",
                ]
            else:
                decorator = "@asset(cutoff=False)" if args.single_phase else "@asset"
                lines += [decorator, f"def n{i}() -> int:", f"    return {i}", ""]
        (dest / f"f{f:04d}.py").write_text("\n".join(lines))
    # `sink` reads every node nothing else reads, through fan-ins of at most 50.
    loose = [i for i in range(n) if i not in consumed]
    lines = ["from barca import asset", ""]
    by_file: dict[int, list[int]] = {}
    for i in loose:
        by_file.setdefault(i // per_file, []).append(i)
    for f, names in sorted(by_file.items()):
        lines.append(f"from f{f:04d} import " + ", ".join(f"n{i}" for i in names))
    lines.append("")
    groups = [loose[i : i + 50] for i in range(0, len(loose), 50)]
    for g, group in enumerate(groups):
        inputs = ", ".join(f"'a{k}': n{d}" for k, d in enumerate(group))
        lines += [
            f"@asset({options}inputs={{{inputs}}})",
            f"def g{g}(**values: int) -> int:",
            "    return sum(values.values()) % 1000003",
            "",
        ]
    inputs = ", ".join(f"'a{g}': g{g}" for g in range(len(groups)))
    lines += [
        f"@asset({options}inputs={{{inputs}}})",
        "def sink(**values: int) -> int:",
        "    return sum(values.values())",
        "",
    ]
    (dest / "main.py").write_text("\n".join(lines))
    return {
        "target": ["sink", "main.py"],
        "nodes": n + len(groups) + 1,
        "edges": edges + len(loose) + len(groups),
        "files": files + 1,
    }


def partitions(dest: Path, args: argparse.Namespace) -> dict:
    write_keys(dest, args.keys)
    batched = args.batch != "none"
    batch = f", batch={args.batch}" if batched else ""
    if batched:
        body = f"""

@asset(partitions={{"k": partitions_from(keys)}}{batch})
def first(k: list[str], keys: dict) -> dict:
    return {{x: {{"k": x, "v": keys[x]}} for x in k}}


@asset(partitions={{"k": partitions_from(first)}}{batch})
def second(k: list[str], first: dict[str, dict]) -> dict:
    return {{x: first[x]["v"] + len(x) for x in k}}
"""
    else:
        body = """

@asset(partitions={"k": partitions_from(keys)})
def first(k: str, keys: int) -> dict:
    return {"k": k, "v": keys}


@asset(partitions={"k": partitions_from(first)})
def second(k: str, first: dict) -> int:
    return first["v"] + len(k)
"""
    target = "second"
    if args.collect:
        body += """

@asset(inputs={"values": collect(second)})
def total(values: list) -> int:
    return len(values)
"""
        target = "total"
    (dest / "pipeline.py").write_text(KEYED_SENSOR + body)
    stages = 2
    return {
        "target": [target, "pipeline.py"],
        "keys": args.keys,
        "steps": 1 + stages * args.keys + (1 if args.collect else 0),
    }


def batched(dest: Path, args: argparse.Namespace) -> dict:
    write_keys(dest, args.keys)
    percent = int(args.empty * 100)
    if args.variant == "relation":
        columns = ",\n            ".join(
            f"(r.range * {c + 1}) % 9973 AS c{c}"
            if c % 3 == 0
            else f"'v' || ((r.range * {c + 7}) % 101) AS c{c}"
            if c % 3 == 1
            else f"(r.range * {c + 3}) / 7.0 AS c{c}"
            for c in range(args.cols)
        )
        body = f"""
import duckdb


@asset(partitions={{"k": partitions_from(keys)}}, batch={args.batch})
def wide(k: list[str], keys: dict) -> duckdb.DuckDBPyRelation:
    kept = [x for x in k if (int(x[1:]) * 7919) % 100 >= {percent}]
    duckdb.execute("CREATE OR REPLACE TEMP TABLE ks AS SELECT unnest(?::VARCHAR[]) AS k", [kept])
    return duckdb.sql('''
        SELECT ks.k, r.range AS i,
            {columns}
        FROM ks, range({args.rows}) r
    ''')
"""
    else:
        body = f"""

@asset(partitions={{"k": partitions_from(keys)}}, batch={args.batch})
def wide(k: list[str], keys: dict) -> dict:
    return {{x: ([] if (int(x[1:]) * 7919) % 100 < {percent} else [{{"i": i}} for i in range({args.rows})]) for x in k}}
"""
    (dest / "pipeline.py").write_text(KEYED_SENSOR + body)
    return {"target": ["wide", "pipeline.py"], "keys": args.keys, "steps": 1 + args.keys}


def fanin(dest: Path, args: argparse.Namespace) -> dict:
    n, stages = args.keys, args.stages
    kept = max(1, int(n * args.second))
    lines = [
        "from barca import asset, collect, partitions_from",
        "",
        "",
        "@asset",
        "def names() -> list[str]:",
        f'    return [f"k{{i:07d}}" for i in range({n})]',
        "",
    ]
    prev = "names"
    for s in range(stages):
        params = "k: str" if s == 0 else f"k: str, {prev}: int"
        value = "len(k)" if s == 0 else f"{prev} + 1"
        lines += [
            "",
            f'@asset(partitions={{"k": partitions_from({prev})}})',
            f"def a{s}({params}) -> int:",
            f"    return {value}",
            "",
        ]
        prev = f"a{s}"
    lines += [
        "",
        f'@asset(inputs={{"values": collect({prev})}})',
        "def gathered(values: list) -> list[str]:",
        f'    return [f"g{{i:07d}}" for i in range(min(len(values), {kept}))]',
        "",
    ]
    prev = "gathered"
    for s in range(stages):
        params = "g: str" if s == 0 else f"g: str, {prev}: int"
        value = "len(g)" if s == 0 else f"{prev} + 1"
        lines += [
            "",
            f'@asset(partitions={{"g": partitions_from({prev})}})',
            f"def b{s}({params}) -> int:",
            f"    return {value}",
            "",
        ]
        prev = f"b{s}"
    lines += [
        "",
        f'@asset(inputs={{"values": collect({prev})}})',
        "def final(values: list) -> int:",
        "    return sum(values)",
        "",
    ]
    (dest / "pipeline.py").write_text("\n".join(lines))
    return {
        "target": ["final", "pipeline.py"],
        "keys": n,
        "steps": 3 + stages * n + stages * kept,
    }


def issue1192(dest: Path, args: argparse.Namespace) -> dict:
    """The shape of #1192's from-scratch run, with steps that do no work.

    The report: 420 planned steps, 56-57 phases, 137k-210k step executions, most of them keys
    of batched steps over one 1,443-key domain; `partitions_from` stages; `collect()` fan-ins;
    two late stages of 54 steps x 29 keys; unpartitioned steps between them; a remote store.

    Here, `--rounds` rounds (default 14), each four layers deep, so 56 layers:

      1. `--batched` (default 7) batched steps over the `--keys` (default 1,443) keys of a
         keyed sensor, each reading the same key of the round before (`batch=1000`): the even
         ones return a DuckDB relation in which `--empty` of the keys have no rows, the odd
         ones a dict; and `--plain` (default 6) unpartitioned steps reading the join of the
         round before;
      2. a `collect()` fan-in over each batched step;
      3. a step reading one fan-in and one plain step;
      4. the round's join, reading every fan-in and plain step.

    After the rounds, two chained stages of `--late` (default 54) steps x `--late-keys` (29)
    keys (unbatched, `partitions_from` a list made from the last join), a `collect()` over
    each and `final`. `scale.json` has the counts of what was generated.

    `--work SECONDS` makes one unpartitioned step per round sleep that long (the unrelated
    slow step of the report); the default is 0.
    """
    keys, rounds, nb, npl = args.keys, args.rounds, args.batched, args.plain
    write_keys(dest, keys)
    percent = int(args.empty * 100)
    out = [
        KEYED_SENSOR,
        "import time",
        "",
        "import duckdb",
        "",
        f"WORK = {args.work}",
        "",
    ]
    steps = 1
    executions = 1
    join = None
    for r in range(rounds):
        for b in range(nb):
            name = f"r{r}_b{b}"
            up = f"r{r - 1}_b{b}" if r else None
            source = up or "keys"
            relation = b % 2 == 0
            if relation:
                annotation = "duckdb.DuckDBPyRelation"
                body = [
                    f"    kept = [x for x in k if (int(x[1:]) * 7919 + {r * 31 + b}) % 100 >= {percent}]",
                    '    duckdb.execute("CREATE OR REPLACE TEMP TABLE ks AS SELECT unnest(?::VARCHAR[]) AS k", [kept])',
                    "    return duckdb.sql(\"SELECT ks.k, r.range AS i, 'v' || (r.range % 7) AS s, r.range / 3.0 AS x FROM ks, range(4) r\")",
                ]
            else:
                annotation = "dict"
                body = [f"    return {{x: {{'k': x, 'r': {r}}} for x in k}}"]
            if up:
                # A relation upstream arrives as one lazy table, a dict upstream as key -> value.
                kind = "duckdb.DuckDBPyRelation" if relation else "dict[str, dict]"
                params = f"k: list[str], {up}: {kind}"
            else:
                params = "k: list[str], keys: dict"
            out += [
                f'@asset(partitions={{"k": partitions_from({source})}}, batch={args.batch})',
                f"def {name}({params}) -> {annotation}:",
                *body,
                "",
            ]
            steps += 1
            executions += keys
        plain = []
        for p in range(npl):
            name = f"r{r}_p{p}"
            work = ["    time.sleep(WORK)"] if p == 0 else []
            if join:
                out += [f"@asset(inputs={{'x': {join}}})", f"def {name}(x: int) -> int:"]
                ret = f"    return x + {p}"
            else:
                out += ["@asset", f"def {name}() -> int:"]
                ret = f"    return {p}"
            out += [*work, ret, ""]
            plain.append(name)
            steps += 1
            executions += 1
        fans = []
        for b in range(nb):
            fan = f"r{r}_fan{b}"
            out += [
                f"@asset(inputs={{'values': collect(r{r}_b{b})}})",
                f"def {fan}(values: list) -> int:",
                "    return len(values)",
                "",
            ]
            fans.append(fan)
            steps += 1
            executions += 1
        side = f"r{r}_side"
        out += [
            f"@asset(inputs={{'x': {plain[0]}, 'f': {fans[0]}}})",
            f"def {side}(x: int, f: int) -> int:",
            "    return x + f",
            "",
        ]
        join = f"r{r}_join"
        inputs = ", ".join(f"'{n}': {n}" for n in [side, *fans, *plain])
        out += [
            f"@asset(inputs={{{inputs}}})",
            f"def {join}(**values: int) -> int:",
            "    return sum(values.values())",
            "",
        ]
        steps += 2
        executions += 2
    out += [
        f"@asset(inputs={{'j': {join}}})",
        "def late_names(j: int) -> list[str]:",
        f'    return [f"n{{i:02d}}" for i in range({args.late_keys})]',
        "",
    ]
    steps += 1
    executions += 1
    collected = []
    for stage in range(2):
        for s in range(args.late):
            name = f"late{stage}_{s}"
            up = (
                "late_names"
                if s == 0 and stage == 0
                else (f"late{stage}_{s - 1}" if s else f"late{stage - 1}_{args.late - 1}")
            )
            params = "n: str" if up == "late_names" else f"n: str, {up}: int"
            value = "len(n)" if up == "late_names" else f"{up} + 1"
            out += [
                f'@asset(partitions={{"n": partitions_from({up})}})',
                f"def {name}({params}) -> int:",
                f"    return {value}",
                "",
            ]
            steps += 1
            executions += args.late_keys
        out += [
            f"@asset(inputs={{'values': collect(late{stage}_{args.late - 1})}})",
            f"def late{stage}_total(values: list) -> int:",
            "    return sum(values)",
            "",
        ]
        collected.append(f"late{stage}_total")
        steps += 1
        executions += 1
    inputs = ", ".join(f"'{c}': {c}" for c in collected)
    out += [
        f"@asset(inputs={{{inputs}}})",
        "def final(**values: int) -> int:",
        "    return sum(values.values())",
        "",
    ]
    steps += 1
    executions += 1
    (dest / "pipeline.py").write_text("\n".join(out))
    return {
        "target": ["final", "pipeline.py"],
        "keys": keys,
        "planned_steps": steps,
        "steps": executions,
    }


def issue1160(dest: Path, args: argparse.Namespace) -> dict:
    """The shape of #1160's project, with steps that do no work.

    The report: about 200,000 steps in the plan, most of them per-key partitions of roughly
    1,250 to 1,450 keys; end outputs with about 200 upstream assets and 26 sensors, and others
    with about 355 and 40; every command a plain `get` straight after a full run.

    Here, in one file per part (a project of this size is not one file):

      sensors.py  `--domains` (default 8) keyed sensors `dom0`..., each a dict of key to
                  version read from `keys<d>.json`, of 1,250 to 1,450 keys (evenly spaced), and
                  `--sensors` (default 40) minus that many plain sensors reading `values.json`.
                  Each returns its value alone, so an unchanged value changes nothing, and
                  first sleeps the seconds in `work.txt` (`--work`, default 0; edit the file
                  to change it without changing any code): what a sensor that asks a remote
                  system costs.
      chain<d>.py one chain per domain of unbatched per-key assets (`partitions_from` the one
                  before, each key reading the same key of it), `--partitioned` (default 148)
                  assets in all, and a `collect()` fan-in over the end of the chain.
                  `--batch N` makes them `batch=N` steps instead (one call computes N keys).
      core.py     unpartitioned assets over the fan-ins and the first `--small-sensors`
                  (default 26) sensors, and `out_small`: its cone is `--small-assets` (default
                  200) assets, every partitioned one among them, and those sensors.
      extra.py    unpartitioned assets over the other sensors and `out_small`, and
                  `out_large`: its cone is `--assets` (default 355) assets and every sensor.
      outside.py  `--outside` (default 2) more chains of `--outside-depth` (default 18)
                  per-key assets over `dom0` and `dom1`, in neither cone: what a command on
                  one end output should not pay for. `everything` reads them and `out_large`.
      leaf.py     `leaf`, an `@asset(cutoff=True)` that `out_small` reads. `touch.py` changes
                  its code and not its value, so the next `get` computes one step.

    `bump.py K` changes the version of K keys of `dom0` (K keys of every asset of its chain
    then run, and what reads its fan-in). `scale.json` has the counts and the three targets.
    """
    domains, sensors = args.domains, args.sensors
    small_sensors, small_assets, assets = args.small_sensors, args.small_assets, args.assets
    partitioned = args.partitioned
    plain = sensors - domains
    small_plain = small_sensors - domains
    batch = "" if args.batch == "none" else f", batch={args.batch}"
    # `--keys N` gives every domain N keys (a small copy for a test or a gate).
    sizes = [
        args.keys or (1250 + (200 * d) // (domains - 1) if domains > 1 else 1350)
        for d in range(domains)
    ]
    depths = [
        partitioned // domains + (1 if d < partitioned % domains else 0) for d in range(domains)
    ]
    core_plain = small_assets - partitioned - domains - 2  # fan-ins, `leaf`, `out_small`
    extra_plain = assets - small_assets - 1  # `out_large`
    if min(plain, small_plain, core_plain - small_plain, extra_plain - (plain - small_plain)) < 1:
        raise SystemExit("issue1160: the counts leave no room for the unpartitioned assets")

    for d, size in enumerate(sizes):
        (dest / f"keys{d}.json").write_text(json.dumps({f"k{i:05d}": 0 for i in range(size)}))
    (dest / "values.json").write_text(json.dumps({f"s{i}": i for i in range(plain)}))
    (dest / "bump.py").write_text(
        HELPERS.replace('"keys.json"', '"keys0.json"').format(
            body="names = list(keys)\nfor name in names[:: max(1, len(names) // count)][:count]:\n"
            "    keys[name] += 1"
        )
    )
    (dest / "work.txt").write_text(f"{args.work}\n")
    (dest / "leaf.py").write_text(LEAF.format(rev=0))
    (dest / "touch.py").write_text(TOUCH)

    out = [
        "import json",
        "import pathlib",
        "import time",
        "",
        "from barca import sensor",
        "",
        "HERE = pathlib.Path(__file__).parent",
        "",
        "",
        "def work() -> None:",
        '    time.sleep(float((HERE / "work.txt").read_text()))',
        "",
    ]
    for d in range(domains):
        out += [
            "",
            "@sensor",
            f"def dom{d}() -> dict:",
            "    work()",
            f'    return json.loads((HERE / "keys{d}.json").read_text())',
            "",
        ]
    for i in range(plain):
        out += [
            "",
            "@sensor",
            f"def s{i}() -> int:",
            "    work()",
            f'    return json.loads((HERE / "values.json").read_text())["s{i}"]',
            "",
        ]
    (dest / "sensors.py").write_text("\n".join(out))

    def chain(module: str, prefix: str, domain: int, depth: int) -> str:
        key = "k: list[str]" if batch else "k: str"
        out = [
            "from barca import asset, collect, partitions_from",
            "",
            f"from sensors import dom{domain}",
            "",
        ]
        prev = f"dom{domain}"
        for s in range(depth):
            name = f"{prefix}_{s}"
            if batch:
                kind = "dict" if s == 0 else "dict[str, int]"
                body = f"    return {{x: {prev}[x] + {1 if s else 0} for x in k}}"
                returns = "dict"
            else:
                kind, returns = "int", "int"
                body = f"    return {prev} + {1 if s else 0}"
            out += [
                "",
                f'@asset(partitions={{"k": partitions_from({prev})}}{batch})',
                f"def {name}({key}, {prev}: {kind}) -> {returns}:",
                body,
                "",
            ]
            prev = name
        out += [
            "",
            f"@asset(inputs={{'values': collect({prev})}})",
            f"def {prefix}_fan(values: list) -> int:",
            "    return len(values)",
            "",
        ]
        (dest / f"{module}.py").write_text("\n".join(out))
        return f"{prefix}_fan"

    def layer(names: list[str], count: int, prefix: str, sources: list[str]) -> list[str]:
        """`count` unpartitioned assets, each reading two of what exists so far; the lines are
        appended to `names` (the module's source) and the new names returned."""
        made: list[str] = []
        pool = list(sources)
        for i in range(count):
            a, b = pool[(i * 7) % len(pool)], pool[(i * 13 + 5) % len(pool)]
            name = f"{prefix}{i}"
            if a == b:
                names += ["", f"@asset(inputs={{'a': {a}}})", f"def {name}(a: int) -> int:"]
                names += ["    return a + 1", ""]
            else:
                names += [
                    "",
                    f"@asset(inputs={{'a': {a}, 'b': {b}}})",
                    f"def {name}(a: int, b: int) -> int:",
                    "    return (a + b) % 1000003",
                    "",
                ]
            made.append(name)
            pool.append(name)
        return made

    def sink(lines: list[str], name: str, sources: list[str]) -> None:
        inputs = ", ".join(f"'{n}': {n}" for n in sources)
        lines += [
            "",
            f"@asset(inputs={{{inputs}}})",
            f"def {name}(**values: int) -> int:",
            "    return sum(values.values()) % 1000003",
            "",
        ]

    fans = [chain(f"chain{d}", f"c{d}", d, depths[d]) for d in range(domains)]
    steps = sum(size * depth for size, depth in zip(sizes, depths, strict=True))

    core = ["from barca import asset", "", "from leaf import leaf"]
    core += [f"from chain{d} import c{d}_fan" for d in range(domains)]
    core += ["from sensors import " + ", ".join(f"s{i}" for i in range(small_plain)), ""]
    readers = []
    for i in range(small_plain):
        core += [
            "",
            f"@asset(inputs={{'v': s{i}}})",
            f"def p{i}(v: int) -> int:",
            "    return v",
            "",
        ]
        readers.append(f"p{i}")
    mixed = layer(core, core_plain - small_plain, "m", [*fans, *readers])
    sink(core, "out_small", ["leaf", *fans, *readers, *mixed])
    (dest / "core.py").write_text("\n".join(core))

    extra = ["from barca import asset", "", "from core import out_small"]
    extra += [
        "from sensors import " + ", ".join(f"s{i}" for i in range(small_plain, plain)),
        "",
    ]
    readers = []
    for i in range(small_plain, plain):
        extra += [
            "",
            f"@asset(inputs={{'v': s{i}}})",
            f"def xp{i}(v: int) -> int:",
            "    return v",
            "",
        ]
        readers.append(f"xp{i}")
    mixed = layer(extra, extra_plain - len(readers), "x", ["out_small", *readers])
    sink(extra, "out_large", ["out_small", *readers, *mixed])
    (dest / "extra.py").write_text("\n".join(extra))

    outside_steps = 0
    lines = ["from barca import asset", "", "from extra import out_large"]
    outside_fans = []
    for o in range(args.outside):
        domain = o % domains
        outside_fans.append(chain(f"outside{o}", f"o{o}", domain, args.outside_depth))
        lines.append(f"from outside{o} import o{o}_fan")
        outside_steps += sizes[domain] * args.outside_depth
    sink(lines, "everything", ["out_large", *outside_fans])
    (dest / "outside.py").write_text("\n".join(lines))

    return {
        "target": ["out_large", "extra.py"],
        "targets": {
            "small": ["out_small", "core.py"],
            "large": ["out_large", "extra.py"],
            "everything": ["everything", "outside.py"],
        },
        "keys": sizes[0],
        "domain_keys": sizes,
        "small": {
            "assets": small_assets,
            "sensors": small_sensors,
            "steps": steps + small_sensors + small_assets - partitioned,
        },
        "large": {
            "assets": assets,
            "sensors": sensors,
            "steps": steps + sensors + assets - partitioned,
        },
        "outside_steps": outside_steps + args.outside + 1,
        "steps": steps + sensors + assets - partitioned,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "scenario", choices=["dag", "partitions", "batched", "fanin", "issue1192", "issue1160"]
    )
    parser.add_argument("dest", type=Path)
    parser.add_argument("--single-phase", action="store_true", help="dag: use run-hash edges")
    parser.add_argument("--nodes", type=int, default=2000)
    parser.add_argument("--shape", choices=["deep", "wide", "layered"], default="layered")
    parser.add_argument("--per-file", type=int, default=250)
    parser.add_argument("--width", type=int, default=50)
    parser.add_argument("--keys", type=int, default=None)
    parser.add_argument("--batch", default=None, help="default 1000; none for issue1160")
    parser.add_argument("--collect", action="store_true")
    parser.add_argument("--empty", type=float, default=0.5)
    parser.add_argument("--rows", type=int, default=4)
    parser.add_argument("--cols", type=int, default=8)
    parser.add_argument("--variant", choices=["relation", "dict"], default="relation")
    parser.add_argument("--stages", type=int, default=3)
    parser.add_argument("--second", type=float, default=0.01)
    parser.add_argument("--rounds", type=int, default=14)
    parser.add_argument("--batched", type=int, default=7)
    parser.add_argument("--plain", type=int, default=6)
    parser.add_argument("--late", type=int, default=54)
    parser.add_argument("--late-keys", type=int, default=29)
    parser.add_argument("--work", type=float, default=0.0)
    parser.add_argument("--domains", type=int, default=8)
    parser.add_argument("--sensors", type=int, default=40)
    parser.add_argument("--small-sensors", type=int, default=26)
    parser.add_argument("--assets", type=int, default=355)
    parser.add_argument("--small-assets", type=int, default=200)
    parser.add_argument("--partitioned", type=int, default=148)
    parser.add_argument("--outside", type=int, default=2)
    parser.add_argument("--outside-depth", type=int, default=18)
    parser.add_argument("--remote", help="[remote] uri for barca.toml, e.g. file:///scratch/store")
    args = parser.parse_args()
    if args.keys is None and args.scenario != "issue1160":
        args.keys = 1443 if args.scenario == "issue1192" else 10000
    if args.batch is None:
        args.batch = "none" if args.scenario == "issue1160" else "1000"
    args.dest.mkdir(parents=True, exist_ok=False)
    toml = '[cache]\nmax_size = "off"\n'
    if args.remote:
        toml += f'\n[remote]\nuri = "{args.remote}"\n'
    (args.dest / "barca.toml").write_text(toml)
    scale = {
        "dag": dag,
        "partitions": partitions,
        "batched": batched,
        "fanin": fanin,
        "issue1192": issue1192,
        "issue1160": issue1160,
    }[args.scenario](args.dest, args)
    scale = {"scenario": args.scenario, **scale}
    (args.dest / "scale.json").write_text(json.dumps(scale, indent=1))
    print(json.dumps(scale))


if __name__ == "__main__":
    main()
