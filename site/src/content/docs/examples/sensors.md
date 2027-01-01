---
sidebar:
  order: 6
title: "Sensors and Outside Data"
description: A sensor reports the version of data that lives outside the graph, so the assets that read that data re-run when it changes.
---

A `@sensor` is a function with no inputs that looks at something outside the graph (a file, a
bucket, a table). Return a version value for content comparison, or `True`/`False` when
the function already knows whether it changed. `(changed, value)` also passes data to
consumers. `True` advances freshness even without data; `False` retains the previous
observation. A dictionary defining partitions is compared per key. When a key returns to
an earlier value, Barca can reuse its earlier cached asset result and keeps that selection
on subsequent unchanged runs. Removing a key removes it from current results; its history
remains available subject to the normal artifact cache policy.

The examples below use version values for comparison. The terminal manual covers the same ground in
[External Data and Early Cutoff](/reference/external-data/#external-data-that-changes-in-place) and [Assets, Sensors and Inputs: Sensors](/reference/assets/#sensors).

## Outside data that changes in place

An asset that reads a file or a bucket in its own body is computed once and then served from
cache. Its run hash covers its code and its inputs, and neither changes when the file does.

```python
# pipeline.py
import csv
from pathlib import Path

from barca import asset


@asset()
def orders() -> list:
    with Path("orders.csv").open() as f:
        return list(csv.DictReader(f))


@asset(inputs={"orders": orders})
def total(orders: list) -> dict:
    return {"rows": len(orders), "amount": sum(int(r["amount"]) for r in orders)}
```

```bash
printf 'id,amount\n1,10\n2,20\n' > orders.csv
barca get total pipeline.py --agent -o value --json
printf '3,30\n' >> orders.csv
barca get total pipeline.py --agent -o value --json
```

The second run does not see the new row:

```
[barca] step:pipeline.py:orders cached
[barca] step:pipeline.py:total cached
{"elapsed_seconds":0.00661275,"final_output":{"amount":30,"rows":2}, ...
```

Without a sensor, the way to pick up the change is `--refresh`, which recomputes the assets you
name and checks downstream steps against the new bytes. It takes one comma-separated list (`--refresh a,b`).

```bash
barca get total pipeline.py --refresh orders --agent -o value --json
```

```
[barca] importing pipeline.py
[barca] step:pipeline.py:orders completed 0.0s (1/2)
[barca] step:pipeline.py:total completed 0.0s (2/2)
[barca] 2/2 steps | done in 0.0s
[barca] warning: pipeline.py:orders produced different bytes for the same code and inputs; the function is not deterministic
{"elapsed_seconds":0.044999188,"final_output":{"amount":60,"rows":3}, ...
```

`[barca] importing` is printed when a worker loads the file to run a step; it names the file's
absolute path, shortened to `pipeline.py` on this page. A run served entirely from cache imports
nothing.

The warning identifies the problem this page is about: the same code and inputs gave a
different result, because the data changed underneath them. `barca status` keeps a note of it
(see below).

## Converting the asset to a sensor plus an asset

Have the sensor read the CSV once. The asset parses the exact text that Barca observed,
even if a writer replaces the file before the asset starts.

```python
# pipeline.py
import csv
import io
from pathlib import Path

from barca import asset, sensor


@sensor()
def orders_version() -> str:
    return Path("orders.csv").read_text()


@asset(inputs={"text": orders_version})
def orders(text: str) -> list:
    return list(csv.DictReader(io.StringIO(text)))


@asset(inputs={"orders": orders})
def total(orders: list) -> dict:
    return {"rows": len(orders), "amount": sum(int(r["amount"]) for r in orders)}
```

The consumer receives the sensor's value, here the file contents as a string.

### First run after the conversion

```bash
barca get total pipeline.py --agent -o value --json
```

The sensor runs and the changed definition of `orders` runs. If its serialized rows
match the previous result, `total` stays cached. Starting in a clean directory
runs all three steps.

### Unchanged observation

```bash
barca get total pipeline.py --agent -o value --json
```

```
[barca] importing pipeline.py
[barca] step:pipeline.py:orders_version completed 0.0s (1/3)
[barca] step:pipeline.py:orders cached
[barca] step:pipeline.py:total cached
[barca] 1/3 steps | done in 0.1s
```

The sensor runs every time. It returned the same value, so its consumers are served from cache.
`steps_executed` is 1.

### Changed observation

```bash
printf '4,40\n' >> orders.csv
barca get total pipeline.py --agent -o value --json
```

```
[barca] importing pipeline.py
[barca] step:pipeline.py:orders_version completed 0.0s (1/3)
[barca] step:pipeline.py:orders completed 0.0s (2/3)
[barca] step:pipeline.py:total completed 0.0s (3/3)
[barca] 3/3 steps | done in 0.0s
{"elapsed_seconds":0.050542748,"final_output":{"amount":100,"rows":4}, ...
```

In the JSON output the re-run steps carry `"reason": "not_materialized"` with the detail `no
cached result for this code and these inputs`. There is no separate reason for "the sensor
changed".

### Returning to an earlier value

The cache is keyed by the sensor's value, not by time. Put the three-row file back and the result
computed for that value is reused:

```bash
printf 'id,amount\n1,10\n2,20\n3,30\n' > orders.csv
barca get total pipeline.py --agent -o value --json
```

```
[barca] importing pipeline.py
[barca] step:pipeline.py:orders_version completed 0.0s (1/3)
[barca] step:pipeline.py:orders cached
[barca] step:pipeline.py:total cached
[barca] 1/3 steps | done in 0.1s
{"elapsed_seconds":0.051768323,"final_output":{"amount":60,"rows":3}, ...
```

This is correct when the value identifies the data's content or version (a content hash, an
etag). It is wrong for a value that can repeat while the data differs, such as a row count or a
status flag: the asset would be served the result computed the last time the count had that
value.

## Return only what identifies the data

A sensor whose value differs on every run re-runs its consumers on every run. This sensor
includes the time it was checked:

```python
import time

from barca import asset, sensor


@sensor()
def checked() -> dict:
    return {"etag": "abc", "checked_at": time.time()}


@asset(inputs={"c": checked})
def consumer(c: dict) -> dict:
    return {"etag": c["etag"]}
```

Two runs in a row, with the etag unchanged, each print:

```
[barca] importing pipeline.py
[barca] step:pipeline.py:checked completed 0.0s (1/2)
[barca] step:pipeline.py:consumer completed 0.0s (2/2)
[barca] 2/2 steps | done in 0.0s
```

Return the etag alone for comparison. Explicit change signals have a different meaning:
`False` retains freshness and the previous value; `True` advances freshness even when
no value is supplied. Through 0.32.0 the flag was ignored; replace always-true tuples
with a version value when upgrading.

## What `--dry-run` and `barca status` show

Neither executes anything, so neither runs the sensor. They predict from the sensor's last
recorded value. `--dry-run --poll-sensors` (experimental, below) runs the sensor and nothing
else.

After `orders.csv` changes to content it has not had before (here a fifth row appended to the
three-row file), and before any run, both still report the consumers as cached:

```bash
barca get total pipeline.py --dry-run
```

```
Dry run: barca get total (nothing executed, nothing written)

STATUS    WHY                                                                     STEP
will run  sensors always re-run                                                   pipeline.py:orders_version
cached    assumes sensor 'orders_version' returns the same value as its last run  pipeline.py:orders
cached    -                                                                       pipeline.py:total

1 will run, 2 cached, 0 unknown
1 sensor not evaluated: its last recorded value is assumed (--poll-sensors evaluates it)
```

The real run that follows executes all three steps. A dry run that includes a sensor is a
prediction, and the `WHY` column says what it assumed.

To learn the answer without computing anything, let the dry run evaluate the sensor:

```bash
barca get total pipeline.py --dry-run --poll-sensors
```

```
Dry run: barca get total (sensors evaluated, nothing else executed, nothing written)

STATUS    WHY                                                                     STEP
will run  sensors always re-run                                                   pipeline.py:orders_version
will run  changed: sensor pipeline.py:orders_version; sensor 'orders_version' was evaluated: its value changed since its last run  pipeline.py:orders
unknown   waiting for the output of orders                                      pipeline.py:total

2 will run, 0 cached, 1 unknown
```

The poll evaluates only the sensor and discards that observation. It can predict that
`orders` will run. It cannot predict whether the output bytes will change until the
asset runs. A plain dry run still uses the last recorded observation.

Running the sensor alone records the new text. Status then reports `orders` as
stale and `total` as unknown. Before the first observation, both are unknown.

```bash
barca get orders_version pipeline.py
barca status pipeline.py
barca get total pipeline.py
```

## Looking at the results

After materializing the new rows, query the current result with
`barca sql "select * from total"`. The `orders_version` view holds the observed CSV
text in its `json` column.

## A scheduled sensor under `barca serve`

`@sensor(freshness=Schedule("<cron>"))` makes `barca serve` poll the sensor on each tick. The
same tick, in the same run, brings up to date every `Always` asset and task below the sensor
(`Always` is the default for both).

```python
@sensor(freshness=Schedule("*/5 * * * * *"))      # every 5 seconds, for the demonstration
def orders_version() -> str:
    return Path("orders.csv").read_text()
```

With `orders` and `total` left at their default freshness, each tick polls `orders_version`.
When `orders.csv` is unchanged, the sensor returns the value it returned last time, `orders` and
`total` have cached results for their run hashes, and nothing else runs. When the file changes,
the same run computes `orders` and then `total`. A task below them would fire in that run too,
because an asset it reads has a new result.

A node marked `Manual` below the sensor is not updated by its ticks, and what reads it reads its
last result; a node with a `Schedule` of its own follows its own ticks
([Scheduling](/scheduling/#what-a-tick-does)).

Before RFC-0008 a scheduled sensor's tick ran only the sensor, and the schedule had to go on the
asset or task at the end of the chain. That still works: a tick of a scheduled asset or task
polls the sensors upstream of it and computes only what has no cached result. Scheduling the
sensor once is better when several nodes read it, because two separately scheduled nodes whose
ticks coincide may both compute a shared upstream.

## Rules and limits

- A sensor cannot have inputs. `@sensor(inputs={...})` is a usage error (exit 2):
  `DAG error: sensor 'pipeline.py:s' cannot have inputs`.
- Assets and tasks may read sensors. No node may read a task result.
- A sensor's default freshness is `Manual`. `@sensor(freshness=Always)` is accepted without an
  error. A sensor is never pinned: it is polled whenever a run needs it, whatever its freshness.
  `Schedule(...)` makes `barca serve` poll it on a cron.
- A sensor is never served from cache. Keep it cheap: it runs on every command that includes it.
- Only assets that read the sensor directly have its value in their run hash. Assets further
  downstream change because their upstream's run hash changed.
- A partitioned asset that reads a sensor re-runs every key when the value changes
  ([The Cache](/reference/cache/)).
- One value is kept per sensor: each run overwrites the previous one. `barca history` lists the
  runs, not the values observed.
