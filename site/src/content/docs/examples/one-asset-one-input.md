---
sidebar:
  order: 2
title: "One Asset, One Input"
description: One asset that reads another, What runs after each kind of change, and what --refresh and --no-cascade do.
---

Two assets, one reading the other: how the input is passed, and which steps run after each
kind of change. The default cache policy compares the bytes each asset produces.

This page used to be a design specification (a proposed decorator signature, an indexing
step, a `.barcafiles/` layout). What follows is what the binary does. The shorter version of
the same pattern is [Asset-to-Asset](/recipes/chain-assets/).

## The two assets

```python
# pipeline.py
from barca import asset


@asset()
def a() -> str:
    return "banana"


@asset(inputs={"fruit": a})
def b(fruit: str) -> str:
    return fruit.upper()
```

`inputs={"fruit": a}` says that the parameter `fruit` receives the result of `a`. The key
must be the name of a parameter of the function. Barca checks this when it reads the file,
before anything runs: a key that is not a parameter, or a parameter with no input and no
default, is a usage error (exit 2) on every command, `barca list` included. With the key
misspelt, `inputs={"fruti": a}`:

```
Parse error: pipeline.py:b (line 10): the inputs= key `fruti` is not a parameter: b() takes `fruit`. Did you mean `fruit`?
Rename the key to `fruit`, or add a parameter `fruti` to b(). Barca passes each inputs= key to the function as a keyword argument. See `barca docs assets`.
```

`b` is still an ordinary function. Called from Python, `b("kiwi")` returns `"KIWI"`.

```bash
barca list pipeline.py
```

```
NAME           KIND   FRESHNESS  DEPS
-------------------------------------
pipeline.py:a  asset  always     -
pipeline.py:b  asset  always     pipeline.py:a
```

## Run it

Ask for `b`. Barca runs `a` first, stores its result, and passes it to `b`:

```bash
barca get b pipeline.py
```

```
[barca] 2/2 steps | done in 0.0s
Run 5274349f8960 | got 'b' in 0.165s (2 steps, 2 phases)

.barca/artifacts/pipeline.py--b/....json
  "BANANA"
```

The second run executes nothing (`0 steps`). `barca get a pipeline.py` returns `a` alone,
also from cache.

## What runs after a change

Each row was run in order, starting from the state above. `--agent` prints one line per step
on stderr, which is where the "cached" and "completed" words come from. The stderr of the row
that edits `a`:

```bash
barca get b pipeline.py --agent
```

```
[barca] importing pipeline.py
[barca] step:pipeline.py:a completed 0.0s (1/2)
[barca] step:pipeline.py:b completed 0.0s (2/2)
[barca] 2/2 steps | done in 0.1s
```

The `importing` line is printed when a worker loads the file to run a step. It names the
file's absolute path, shortened to `pipeline.py` on this page. A run served entirely from cache
imports nothing and prints only the `cached` lines.

| Change | `a` | `b` |
|---|---|---|
| Nothing | cached | cached |
| Edit the body of `b` | cached | runs |
| Edit the body of `a` (`"cherry"`) | runs | runs |
| Put `a` back (`"banana"`) | cached | cached |
| Edit `a` to return `"ban" + "ana"` | runs | cached |
| `barca get b pipeline.py --refresh a` | runs | cached |
| `barca get b pipeline.py --refresh a --no-cascade` | runs | cached |
| `barca get b pipeline.py --refresh-all` | runs | runs |

The cache key for `b` includes a digest of the bytes produced by `a`. Changing the
code of `a` without changing its output leaves `b` cached. Restoring an earlier
definition can reuse both results. To propagate changes in the run hash instead,
set `cutoff=False` on `a`.

## See what would run, and what is stored

After editing `a` and before running anything:

```bash
barca status pipeline.py
```

Barca reports `a` as stale and `b` as unknown. It needs the new result of `a`
to decide whether `b` will run.

`--dry-run` answers the same question for one command and its flags. After editing only `b`:

```bash
barca get b pipeline.py --dry-run
```

```
Dry run: barca get b (nothing executed, nothing written)

STATUS    WHY            STEP
cached    -              pipeline.py:a
will run  changed: code  pipeline.py:b

1 will run, 1 cached, 0 unknown
```

To look at a stored result, use `barca sql "select * from b"`. `barca history` lists the
runs with how many steps each executed and how many it served from cache.

## Limits

- The upstream must be named statically in `inputs=`. An input defined in another file is
  imported like any Python name; see [Discovery](/reference/discovery/).
- `a`'s result is written to a file and read back for `b`. `b` receives a deserialized copy,
  not the object `a` returned. Formats and readers: [Output Formats and Types](/reference/types/).
- An asset that reads a file or a bucket in its body has no input that changes when the data
  does. See [Sensors and External Observations](/examples/sensors/).

Next: [Parametrized Assets and Partitions](/examples/partitions/).
