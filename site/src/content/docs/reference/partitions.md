---
title: "Partitions"
description: "Fan-out over keys and fan-in with collect: updating only what changed, batched calls, failed keys and selecting keys."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/partitions.md
---

<!-- Generated from crates/barca-cli/docs/partitions.md (barca docs partitions). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

If an upstream list stops returning a key, `get` omits it. Its cached result remains
subject to normal cache retention and its published dataset files stay in place.


Partitions split one asset into independent steps, one per key; the keys run in parallel.
Each key is cached on its own: it has its own run hash, so a re-run serves unchanged keys from
cache and executes only keys with no successful materialization (a new key, or a key whose
function or upstream changed). A `collect` fan-in re-runs when its set of inputs changes.

```python
from barca import asset, partitions, partitions_from, collect


@asset(partitions={"region": partitions(["emea", "amer", "apac"])})
def sales(region: str) -> dict:
    return {"region": region, "revenue": len(region) * 100}


@asset(partitions={"region": partitions_from(sales)})   # same keys as `sales`
def margin(region: str, sales: dict) -> dict:
    return {"region": region, "margin": sales["revenue"] * 0.2}


@asset(inputs={"all_sales": collect(sales)})            # fan-in: every partition as a list
def summary(all_sales: list[dict]) -> dict:
    return {"total": sum(s["revenue"] for s in all_sales)}
```

- `partitions([...])` declares keys. A literal list of string and integer literals is read
  statically; any other expression (a list comprehension, a function call, a list with a
  constant in it) is evaluated by the Python runtime at plan time. It
  imports the asset's module the way a worker does, with the module's directory and the project
  root on `sys.path`, so a helper module beside it or a package of the project imports. Each
  expression is evaluated once per module each time barca loads the project: the nodes of a
  file that read the same expression, and the `partitions_from` consumers below them (in any
  file), have the keys of that one evaluation. An
  expression that raises (or a module that fails to import) is a load error naming the node,
  with the traceback, in `barca list`, `barca status`, `get` (exit 2 when it is the target),
  `GET /health` `load_errors` and `barca doctor`; the node and what reads it are left out of
  the plan, as for a file that does not parse. Up to 0.30 such a node got no keys, with only a
  warning.
- The partition key is passed to the function as the parameter named in `partitions={...}`. A
  dimension that is not a parameter of the function is an error when the file is read, exit 2
  ([Assets, Sensors and Inputs: Inputs and parameters](/reference/assets/#inputs-and-parameters)).
- Changing the keys: adding a key runs that key and no other; removing a key or reordering the
  list runs no key. Downstream, a `partitions_from` consumer runs for the new key only, and a
  `collect` fan-in runs again whenever a key is added or removed. This is the same however the
  keys are written: a literal list, a module-level constant, any other expression, or
  `partitions_from`. The keys are not part of the function's definition ([The Run Hash](/reference/hashing/),
  "Which decorator arguments count"); renaming the dimension is, and re-runs every key. (Up to
  0.18, editing a list written inside the decorator re-ran every key.)
- `partitions()`, `partitions_from()` and `collect()` take exactly one argument, by position. A
  keyword (`partitions(values=[...])`, `collect(asset_fn=sales)`), no argument or two are
  errors when the file is read, exit 2 ([Assets, Sensors and Inputs: Accepted arguments](/reference/assets/#accepted-arguments)).
- `partitions=` works on `@task` and `@sensor` as on `@asset`: one run per key.
- `partitions_from(upstream)` on a partitioned `upstream` gives the asset the same keys, and
  each key is called with the key and that key's output of `upstream`, passed as the parameter
  named after it: above, `margin(region="emea", sales=<the emea output of sales>)`. To receive
  it under another name, list it in `inputs=` too: `@asset(inputs={"s": sales},
  partitions={"region": partitions_from(sales)})` calls `margin(region, s)`. It chains
  (`partitions_from(margin)`) and works with keys from `partitions(<expression>)`. Each key of
  the consumer depends on its own key of `upstream` only: adding a key to `sales` runs that key of
  `sales` and of `margin`, and serves the other keys from cache.
- The dimension must keep the upstream's name (`"region"` above), `upstream` must have a single
  dimension, and `partitions_from(upstream)` must be the asset's only dimension. Anything else is
  a usage error (exit 2) when the DAG is built.
- Mixing `partitions()` and `partitions_from()` dimensions on one asset is unsupported
  and fails before execution with exit 2. Use only derived dimensions or declare every
  dimension explicitly with `partitions([...])`.
- `partitions_from(keys)` on an *unpartitioned* asset or sensor that returns a list uses the
  list's values as keys. They are only known once `keys` has run (a dry run reports the asset
  as `unknown` until then), and the list itself is not passed to the function.
- `partitions_from(source)` on an unpartitioned asset or sensor that returns a **dict** uses the
  dict's keys as keys, and each key's call receives **that key's value** as the parameter
  named after the source (or the `inputs=` key that names it); a function without that
  parameter gets the key only. Each key's run hash folds in its own value and the source's
  run hash, not the whole dict: when one value changes, that key and what `partitions_from`
  chains below it run again, and every other key is served from cache. See "Updating only
  what changed, across many partitions" below.
- What a `partitions_from` source may return: a list (or tuple) of keys, or a dict of key ->
  value. Dict keys are strings or integers; an integer key becomes its string (`{1: "a"}`
  gives the key `"1"`, as JSON writes it), and two keys that become the same string, or any
  other key type (a tuple, a bool, `None`), are an error. Values must be JSON-writable (str,
  int, float, bool, None, and lists and dicts of them; not NaN). The source is written as
  JSON whatever its return annotation. Anything else fails the source step (exit 1) with an
  error naming the key, or the types it may return. Up to 0.29.5 a dict was not read for keys,
  and its consumer failed with `TypeError: ... missing 2 required positional arguments`.
- A source that returns an empty list or dict has no keys: its `partitions_from` consumers
  run nothing, and a `collect` over them receives an empty list.
- A key that a list repeats is one key, at its first position: a source that returns
  `["b", "a", "b"]`, and `partitions(["b", "a", "b"])`, declare the keys `b` and `a`, in that
  order, and a number and its text are the same key (`[1, "1"]` is the key `1`). The step
  runs once for it, with or without `batch=`, and every count (`total`, `--keys`, a
  `collect`) has it once. The source's own output is not changed: a step that reads it as an
  ordinary input receives the list as returned. A source computed by 0.63.3 or earlier
  keeps its recorded count with the repeats in what `barca get` prints for the nodes below it,
  until the source is computed again (`--refresh` of the source; nothing below it reruns).
  A key list submitted to a server (`POST /dynamic`) that repeats a key is refused, not read
  once. (Up to 0.63.3 a node without `batch=` ran
  the key once for each repeat, and a batched node below one hung, panicked or ended
  `success` with keys unrun.)
- `collect(upstream)` inside `inputs=` aggregates all partitions of `upstream` into one list,
  sorted by key as text (`a`, `b`, `c`; `10` before `9`), whatever order the keys were declared
  or computed in.
- The reader's own partitions do not change what `collect(upstream)` is. An unpartitioned
  reader, a reader on another dimension, a reader with other keys and a reader with the very
  keys of `upstream` are each called with the same list:
  `@asset(inputs={"all_sales": collect(sales)}, partitions={"region": partitions(["emea", "amer", "apac"])})`
  calls every region with every region's sales. To read a key's own value name the upstream
  without `collect`, `inputs={"mine": sales}`; both may be given for one upstream
  (`inputs={"mine": sales, "all_sales": collect(sales)}`), and a reader that takes its keys
  with `partitions_from(sales)` still receives its own key's value as `sales` beside the
  list. With `batch=` a `collect` is that list, once per call, and not a dict of the call's
  keys.
  - Every key of `upstream` is part of the run hash of every key that collects it: a change
    of one key of `upstream`, `--refresh 'sales[region=emea]'`, or a key added or removed
    re-runs every key of the reader. `--dry-run` and `barca status` say so before the run.
  - **Up to 0.63.9 a reader partitioned on the dimensions of `upstream` was called with its
    own key's value instead** (`a:97` where the list is `[97, 98, 99]`), for every key that
    `upstream` has; with `batch=` the argument was a dict of the call's keys; and its run
    hash covered that one key, so a change of another key left it cached (#1411). Every
    key of a partitioned step that collects a step with its own dimensions is computed
    again, once, by the first run after the upgrade (also a key the upstream lacks, which
    already received the list): its results from earlier releases are not served. A step
    that meant the key's own value reads it with a plain input, `inputs={"mine": sales}`.
  - Cost: each key of the reader loads every value of `upstream` and hashes every key of it,
    so a reader of N keys that collects N keys reads N x N values. With values of a few
    bytes on 8 workers, a cold run of 1,000 keys took 28 s where the same pipeline reading
    key for key took 1.3 s, 3,000 keys took 217 s, and 10,000 keys had computed 1,507 of
    them after 8 minutes, where key for key takes 10 s (a machine under load; `--dry-run`
    took 1.5 s at 1,000 keys and 15 s at 3,000). Past a few thousand keys, compute what the
    keys share once, in an unpartitioned asset that collects (`summary = collect(sales)`),
    and give it to the partitioned reader as an ordinary input
    (`inputs={"summary": summary}`), which every key receives whole.
  - `--partition` on such a reader needs every key of `upstream`, as for any target that
    reads a fan-in ("Selecting keys" below): cached, or computed with `--with-upstream`, or
    the command is a usage error that counts the steps it would run.
- A partitioned asset in an *unpartitioned* asset's `inputs=` without `collect()`, for example
  `@asset(inputs={"all_sales": sales})`, is a usage error (exit 2) naming both fixes:
  `collect(sales)` for one list of every partition, or `partitions_from(sales)` to run once per
  key. (Up to 0.11 this silently passed the list, like `collect`.)
- An unpartitioned asset in `inputs=` is passed whole to every key, for example
  `@asset(inputs={"m": multiplier}, partitions={"k": partitions(["a", "b"])})` calls the
  function with `k` and `m`. It runs once. A change to its output bytes invalidates every
  key by default. Refreshing it with identical output leaves the keys cached.
- A partitioned asset in `inputs=` of a step partitioned on the same dimension with other
  keys (`first` on `z, a, m` and `second` on `q, a`, each a list or `partitions_from` another
  source) is read key for key where it has the reader's key and whole where it does not:
  `second[k=a]` is called with `first[k=a]`'s value, and `second[k=q]`, a key `first` does not
  have, with the list of every key's value of `first`, sorted by key as text like
  `collect(first)`. Such a key starts once every key of `first` is over, and its run hash
  covers every key of `first`: when any key of `first` is computed again with other inputs,
  added or removed, `q` re-runs, and `a` stays cached unless `first[k=a]` is the key that
  changed (if `first` loses `a`, `second[k=a]` reads the list from then on, and re-runs). The
  list and the run hash are the same whether `first` ran in this run or was cached, and
  whatever the pool size. When `first` has no key at all (its `partitions_from` source returned
  none) the list is empty: every key of `second` is called with `[]`, also when the parameter
  has a default, and re-runs when `first` gains a key.
  - **Results from 0.63.9 and earlier are not replaced.** Up to 0.63.9 a key the upstream
    lacks could be called without the argument (`TypeError: second() missing 1 required
    positional argument`, depending on the pool size and on which step ended first), and with
    the upstream already cached it was handed only the keys the reader also has. A result
    computed from those keys is still served from cache after the upgrade, until the upstream
    changes: nothing is invalidated. Run `barca get second pipeline.py --refresh second` once
    for each step that has keys its upstream lacks (#1386).
  - **Stale lists from 0.63.9 and earlier (#1410).** Up to 0.63.9 a run that computed one
    key of `first` again, or found a key added to or removed from the source of its keys,
    left `second[k=q]` cached with the list of the old values, where a run from nothing
    gives the new one. Nothing to do for these: the first run after the upgrade decides every
    step through the cache once and recomputes such a key. One case is not found that way.
    When `first` takes its keys from a source that returns a dict (`partitions_from`) and a
    run found only keys removed from it, what read `first` whole in that run (a
    `collect(first)`, or a key `first` lacks) was recorded under the run hash of a `first`
    with no key at all, and a second removal in a row was served the result of the first.
    Such a result is still served from cache when `first` later has no key. If keys were ever
    removed from such a source, run `barca get <reader> pipeline.py --refresh <reader>` once
    for each step that reads `first` whole.
  - With `batch=` the input is a dict of the call's keys, as for any input read key for key
    ([Batched Partitions](/reference/batched-partitions/)): a key the upstream has with its value, a key it lacks
    with the list. A lazy table annotation (`duckdb.DuckDBPyRelation`, `polars.LazyFrame`,
    `pyarrow.dataset.Dataset`) has one artifact per key and cannot hold a list: a call with
    such a key fails naming it.
  - With `--partition` a selected key the upstream lacks reads every key of the upstream, as
    without the flag, so the upstream is brought up to date whole (`barca get second
    --partition k=q,a` needs every key of `first`: "Selecting keys" below, "A selected key
    its input lacks"). Up to 0.63.9 such a key was called with only the selected keys of the
    upstream (`["a!"]`), under a run hash of its own, or the run ended with exit 3 (`the keys
    of pipeline.py:second were never prepared to run`) when it was selected alone (#1403). A
    result computed that way is still on disk under its own run hash and is not served again.
- A step is never called without one of its `inputs=`. A parameter whose name starts with
  `_` only orders the step: nothing is loaded for it and the function is called with `None`
  (up to 0.63.9 a key of a partitioned step was called without it, `TypeError: ... missing 1
  required positional argument: '_name'`). For any other input, if barca has no value to pass
  when the step is about to start, the run ends with exit 3 and `internal error: step '<id>'
  has no value for its input '<parameter>' (from '<upstream id>')`, which is a bug in barca
  to report, not a problem in the step. No documented case ends this way.
- Each key has an artifact file of its own, under the asset's directory:
  `.barca/artifacts/pipeline.py--sales/<hh>/<run_hash>.json`, where the run hash covers the key
  ([Where Things Live](/reference/layout/)). `barca plan` lists one step
  per key, all under the same node id (`pipeline.py:sales`).
- A fan-in (`collect`) starts after every partition of what it collects has finished, also
  when the asset has one key or barca has one worker. It does not wait for steps it does not
  read (#1192).
- A key of a step that reads a step partitioned like it starts when its own key of that step
  is done, whatever the other keys are doing and whichever phase of `barca plan` the two steps
  are in. A batched step does too when its calls do not depend on which keys run (`batch=1`,
  `batch="all"`, `batches(...)` that is not `strict`, `batches_by(...)` without `max_size`): a
  call starts when its own keys are done in the input. With `batch=N` above 1 or `max_size`,
  the keys that run are cut into calls in key order, and a call starts once every key up to
  its last one is over in the input; with `strict` groups the calls are formed once every key
  of the input is over ([Batched Partitions](/reference/batched-partitions/), "When a call starts"; #1192).
- Which keys run, and each key's run hash, do not depend on the number of workers
  (`BARCA_POOL_SIZE`, else `[execution] pool_size`, else the machine's core count, capped at
  the capacity; [Assets, Sensors and Inputs: Heavy steps](/reference/assets/#heavy-steps-weight)). Up to 0.18.1 they could: with a
  chain of `partitions_from` assets and fewer workers than keys, some keys of the second asset
  were recorded under a run hash that depended on how the keys were split across workers, and
  ran again when the split changed. Such a key, and a fan-in over it, runs once more after
  upgrading; with at least as many workers as the two assets have keys together, nothing
  changes.

## Updating only what changed, across many partitions

With many keys (10k, 200k retailers), poll once for all of them and let each key's value say
whether it changed. One sensor query returns each retailer’s count and latest timestamp;
`partitions_from(retailer_versions)` makes one key per retailer, and each key is computed
again when its count or timestamp changes:

```python
import duckdb
from barca import Schedule, asset, partitions_from, sensor


@sensor(freshness=Schedule("*/5 * * * *"))
def retailer_versions() -> dict:
    with duckdb.connect("warehouse.duckdb", read_only=True) as db:
        rows = db.execute(
            "select retailer, count(*), max(updated_at)::varchar from orders group by retailer"
        ).fetchall()
    return {key: {"rows": count, "as_of": stamp} for key, count, stamp in rows}


@asset(partitions={"retailer": partitions_from(retailer_versions)})
def cleaned(retailer: str, retailer_versions: dict) -> dict:
    # The sensor supplies this retailer's count and timestamp in one observation.
    return {"retailer": retailer, **retailer_versions}


@asset(partitions={"retailer": partitions_from(cleaned)})
def scored(retailer: str, cleaned: dict) -> dict:
    return {**cleaned, "score": cleaned["rows"] * 0.1}
```

```bash
barca get scored pipeline.py          # first run: every retailer
barca get scored pipeline.py          # the sensor runs; every key is cached
barca get scored pipeline.py --dry-run    # after the sensor saw new data: which keys, and why
barca serve pipeline.py               # every 5 minutes: the sensor, then the changed retailers
```

A tick where 1 of 10,000 retailers changed, on the fixture of `benchmarks/keyed_partitions`
(the same chain, its sensor named `versions`), run with `barca get` in a terminal; under
`barca serve` the schedule runs the same:

```
$ barca get scored pipeline.py
[barca] 3/20001 steps | done in 0.2s
Run 7a0c4e7b7357 | got 'scored' in 0.249s (3 steps, 2 phases)

retailer=r000000: .barca/artifacts/pipeline.py--scored_retailer_r000000/5ededa19....json
...                                                   (one path per retailer, 10,000 in all)

$ barca history --limit 1
RUN_ID         CMD     TARGET                   STATUS      STEPS CACHED   TIME STARTED
7a0c4e7b7357   get     scored                   success         3  19998   0.2s 2026-10-23 01:57:48 UTC
```

Three steps ran: the sensor, and the changed retailer's key of `cleaned` and of `scored`;
the other 19,998 keys were served from cache. A dry run after the sensor has seen a new value
(a scheduled poll, or `barca get versions pipeline.py`) names the key and why:

```
$ barca get scored pipeline.py --dry-run
Dry run: barca get scored (nothing executed, nothing written)

STATUS    WHY                                                                     STEP
will run  sensors always re-run                                                   pipeline.py:versions
partial   9999 of 10000 keys cached; will run: retailer=r000010 (value pipeline.py:versions changed)  pipeline.py:cleaned
partial   9999 of 10000 keys cached; will run: retailer=r000010 (input pipeline.py:cleaned changed)  pipeline.py:scored

3 will run, 19998 cached, 0 unknown
1 sensor not evaluated: its last recorded value is assumed (--poll-sensors evaluates it)
```

- In JSON (`--dry-run --json`, `barca status --json`), a partitioned step's `partitions`
  object has `changed`: for each previewed key that ran before, what changed in its run hash
  (`value ID` for a dict source's new value). A new key has no entry. Like every sensor
  prediction, the dry run assumes the sensor returns what it last returned.
- The value hash is canonical JSON: the value as written to the source's JSON artifact, with
  object keys sorted at every level and no whitespace, then SHA-256. Reordering the dict, or
  the keys of a nested dict, changes nothing; an integer outside 64 bits is compared as a
  float.
- Editing the source's code (its query) changes its run hash, and every key runs again, as for
  anything that reads a sensor ([The Cache](/reference/cache/)). Its `freshness=` does not count.
- The source may be an asset instead of a sensor. With `@asset(cutoff=True)` on it, each key
  folds in its own value only, not the source's run hash, so when the asset reruns (an upstream
  changed) only the keys whose value changed run. With `cutoff=False`, a changed source run hash
  invalidates every key.
- A removed key runs nothing; `barca get scored` returns the remaining keys. A new key runs
  that key only. A `collect(scored)` downstream runs whenever a key is added, removed or
  changed in content.
  For `partitions_from`, Barca keeps the missing key's published files and
  protects its latest cached result during automatic cleanup. A local copy
  backed by the store remains evictable. See [Disk Use](/reference/disk/) for explicit cleanup.
- Return the smallest observation the asset needs, such as a count and a timestamp: the whole dict is written once per poll and read by every worker that runs a
  key.
- The cost of a tick grows with the number of keys even when one changed: each key is hashed
  and looked up. Measured on one loaded machine (`benchmarks/HISTORY.md`, "Keyed
  partitions"), `barca get` of the chain with one key changed: 0.32 s at 10k keys, 1.7 s at 50k,
  7 s at 200k (it also checks each returned artifact is there); a `barca serve`
  tick at 200k: 4.3 to 4.6 s. A sensor that runs once per key
  (`@sensor(partitions={"retailer": partitions(KEYS)})`) makes one call per key on every
  tick instead: 3.3 s at 10k keys, 16 s at 50k.
- Under `barca serve`, what a tick keeps does not grow with the keys it served from cache:
  its outcome lists the keys it computed and counts the others ("Many keys" below). At 200k
  keys with one key changing per tick, the metadata DB grows by about 50 KB per tick and
  the server's memory stays flat (`benchmarks/HISTORY.md`, "Bounded run records").

### A global step every key reads

By default every key that reads a global asset (a rate table, a dimension, a model)
depends on its output bytes. A rerun with identical bytes leaves these keys cached.
Set `cutoff=False` on the producer to depend on its run hash instead. Before
it runs, a dry run reports the keys below it `unknown` (reason `cutoff_pending`). On a
partitioned asset, `cutoff=True` applies per key. [External Data and Early Cutoff: Early cutoff](/reference/external-data/#early-cutoff-assetcutofftrue), has the
details.

## Processing many keys per call

A partitioned step runs once per key by default. `batch=` groups the keys that need to run into
fewer calls of the function (experimental, 0.32.0, RFC-0013). The function then receives the
list of its call's keys, so the same code serves one key, a batch of 20, or every key:

```python
import csv
import json
import pathlib

import duckdb
import pyarrow as pa
from barca import asset, partitions_from, sensor

@sensor()
def retailer_versions() -> dict:
    versions = json.loads(pathlib.Path("versions.json").read_text())
    observed = {key: {"version": version, "amounts": []} for key, version in versions.items()}
    with open("orders.csv", newline="") as source:
        for row in csv.DictReader(source):
            observed[row["retailer"]]["amounts"].append(int(row["amount"]))
    return observed

@asset(partitions={"retailer": partitions_from(retailer_versions)}, batch="all")
def orders(retailer: list[str], retailer_versions: dict) -> pa.Table:
    print(f"reading orders of {len(retailer)} retailers")
    rows = [{"retailer": key, "amount": amount}
            for key in retailer for amount in retailer_versions[key]["amounts"]]
    return pa.Table.from_pylist(rows, schema=pa.schema([("retailer", pa.string()), ("amount", pa.int64())]))

@asset(partitions={"retailer": partitions_from(orders)}, batch="all")
def scored(retailer: list[str], orders: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    # `orders` is one lazy table over the call's keys, with the `retailer` column.
    return orders.aggregate("retailer, sum(amount) AS total, count(*) AS n")
```

```bash
barca get scored pipeline.py                     # first run: every retailer, one call per asset
barca get scored pipeline.py --dry-run           # which keys run, and in how many calls
barca get scored pipeline.py --batch none        # one key per call, to find the retailer that fails
barca get scored pipeline.py --batch 2           # at most 2 keys per call, this run only
barca get scored pipeline.py --batch scored=all --batch orders=100   # per node
```

How the keys are grouped (`batches()`, `batches_by()`, the `--batch` override), what a batch
function receives and returns, what stays the same, how calls are reported (the dry run and
history of this example) and the known limits are in [Batched Partitions](/reference/batched-partitions/).

## Getting partitions

`barca get` on a partitioned asset returns every key, sorted by key: one artifact path per key,
and in JSON a `final_output` object keyed by partition key (`dimension=value`, dimensions sorted
and joined with `,` for a compound key). `-o value` maps each key to its value instead.

```bash
barca get sales pipeline.py                                  # one path per key
barca get sales pipeline.py -o value                         # {"region=amer": {...}, "region=apac": {...}, "region=emea": {...}}
barca get sales pipeline.py --partition region=emea,amer     # only these keys run and are returned
barca get margin pipeline.py --partition '{"region":"apac"}'           # a JSON object (for compound keys)
```

- When some keys fail, the run fails (exit 1, `failed_node` names the key). The keys that
  succeeded are returned; a failed key has no artifact and runs again on the next `get`.
- Past 1000 keys, without `--partition`, only the keys the run computed are listed (below).

### Failed keys block their own keys

A failed key blocks only what reads it. A node that reads the failed node key for key
(`partitions_from(node)`, or a node with exactly the same dimension names reading it as a plain
input) still has everything it needs for every other key, so the run goes on: those keys run (or
are served from cache), and only the keys of the failed ones are skipped, down the chain. A node
that reads every key of the failed node cannot run at all: a `collect()` fan-in, an unpartitioned
node, a node on other dimensions, and everything below one of them, is skipped as a whole, as
before. The run still fails (exit 1) with the first failed key as `failed_node`.

```bash
barca get publish_plan planning.py          # 39 of 3077 forecasts fail: 3038 promo plans are computed
barca get promo_plan planning.py --json     # the 39 blocked keys are steps with reason upstream_key_failed
barca status planning.py                    # promo_plan: blocked, 39 of 39 missing keys wait on 'demand_forecast'
```

- **In JSON**, each blocked key is a step with `status` `skipped`, `reason` `upstream_key_failed`
  and a `detail` naming the step it reads: `depends on 'demand_forecast[account=ra-00693]', which
  failed`, or `..., which was skipped` further down the chain. The node's own step line counts
  the keys that run (`will_run`): the blocked keys are left out, whether the failure was known
  before the node was started or happened while it ran. A node skipped as a whole keeps
  `reason` `upstream_failed` and `depends on 'demand_forecast', which failed`. The stderr summary
  counts both: `80 downstream steps skipped`.
- **`barca status` and `GET /state`** report such a node `blocked` (reason `upstream_failed`,
  `detail` `39 of 39 missing keys wait on 'demand_forecast': the same keys of it failed`) rather
  than stale because of its upstream; `--state blocked` selects them and `summary.blocked` counts
  them. The same count is in its `partitions` as fields: `blocked` (39) and `blocked_on` (the
  input's id), with `behind` for the missing keys a run does compute. A node with failed keys
  of its own is reported by those first.
- **The fix** is upstream: once the failed keys succeed, the next `get` computes exactly the
  blocked keys below them, from cache for the rest.
- **Within one phase** (nodes partitioned alike that read each other key for key are planned in
  one phase, #1192), the coordinator already ran the other keys; what is new is that their node is no longer
  reported `skipped` as a whole: its skipped keys are steps of their own, as above.

### Many keys

A run lists at most 1000 keys. When a partitioned target returns more and no `--partition`
selected them, `final_output` lists the keys this run computed and counts the ones it served
from cache:

```json
{"_barca_partitions": {
  "keys": 200000, "computed": 1, "cached": 199999, "truncated": false,
  "outputs": {"retailer=r000042": {"_barca_artifact": {"path": "...", "format": "json", "size_bytes": 49}}},
  "hint": "200000 keys, more than 1000: outputs lists only the keys this run computed; ..."}}
```

- The keys served from cache are not listed here. `barca history RUN_ID --keys` lists every key
  of a run with the result it resolved to, cached ones included ([The Cache: Which result a run read](/reference/cache/#which-result-a-run-read)).
- `outputs` holds what the 1000-key object would hold for those keys: pointers, values under
  `-o value`, links under `-o url`. A cold run computes every key: `outputs` lists the first
  1000 by key and `truncated` is `true`.
- The table and `-o path` print the computed keys' paths, then a note on stderr
  (`199999 of 200000 keys not listed (199999 cached): ...`).
- `--partition` returns every key it selects, however many: name the keys whose paths you
  need. `barca sql "select * from scored"` reads every current key's rows.
- `barca.get()` in Python raises `BarcaError` for such a target; pass `partition=`.
- The run's outcome under `barca serve` (`GET /runs/{run_id}`, the `run_finished` event, the
  metadata DB) holds the same object, so a tick that recomputed one key of 200k records a few
  kilobytes. Runs recorded before 0.30.2 keep the outcome they stored, every key included.

## Selecting keys

`--partition DIMENSION=VALUE[,VALUE...]` selects partition keys for the whole run, for
backfills, reruns and debugging; a JSON object selects on several dimensions, each a value or a
list of values. It narrows every node the run plans that has a named dimension, upstream of the
target and downstream, with one exception: what the selected keys of a target read whole keeps
every key (a fan-in above the target, or an input that lacks a selected key, below):

```bash
barca get margin pipeline.py --partition region=apac                    # sales and margin: apac only
barca get margin pipeline.py --partition region=apac --refresh sales    # recompute apac of both, nothing else
barca get pipeline.py --partition region=emea,amer                      # no target: every asset and sensor
barca get pipeline.py --partition region=emea --dry-run                 # what would run; what is skipped
barca run notify pipeline.py --partition region=emea                    # a task's cone, the same way
barca plan pipeline.py --partition region=emea                          # the narrowed plan
barca get share pipeline.py --partition region=emea                     # a target below a fan-in: the fan-in from cache
barca get share pipeline.py --partition region=emea --with-upstream     # ... or computed, over every key it collects
barca get share pipeline.py --partition region=emea --with-upstream --dry-run   # what that would run
```

For scattered failures, pass a JSON array of key objects to preserve the exact combinations:

```bash
barca get sales pipeline.py --partition '[{"day":"d1","region":"east"},{"day":"d2","region":"west"}]'
```

This selects two combinations, not the four combinations of both days and both regions.
Each object must name the same dimensions with string or numeric values. Duplicate keys are
removed. A node with fewer of those dimensions receives the matching projection. The key
explorer uses this form for nonrectangular filters and issue groups. Queued runs preserve it
across server restarts. JSON reports include `exact_keys` alongside the dimension summary
`selection`, so the scope is unambiguous.

- **Narrowed.** Every planned partitioned node with a named dimension computes only the keys
  whose value of that dimension is selected: `partitions_from` chains, `partitions([...])` nodes
  that declare the same dimension name, and partitioned sensors and tasks. With a JSON object a
  node is narrowed by the named dimensions it has. `--refresh sales` with a selection recomputes
  only the selected keys of `sales` (and, by the cascade, of what is below it).
- **The same keys as a full run.** A selected key is computed exactly as without the flag, with
  the same run hash and artifact, so a later run without `--partition` serves it from cache and
  computes only the other keys, and a selection after a full run is all cache hits.
- **Planned as without the flag.** A partitioned node with none of the named dimensions keeps
  all its keys (from cache when fresh): its consumers read all of it. An unpartitioned input of a
  narrowed node runs as usual.
- **Skipped.** A node that reads every key of a narrowed node is not run: computed over the
  selected keys only it would be a different result. That is a `collect()` fan-in, a
  partitioned node whose dimensions differ from those of a narrowed input, or one with a
  selected key that an input with the same dimensions lacks (#1403, below). Everything below a
  skipped node is skipped too. Each is a step with status `skipped` (action `skipped` in a dry
  run), reason `partition_selection` and a detail naming the fix (run without `--partition` to
  update it), and stderr prints one note:

  ```
  [barca] note: --partition skips a fan-in that reads every key: summary. Run without --partition to update it.
  ```

  Skipped nodes do not change the exit code: a run whose selected keys all succeeded exits 0. A
  skipped node that is a target, or that `--refresh` names, is a usage error. A target with a
  named dimension is never skipped (next item).
- **A target below a fan-in: the fan-in is computed whole** (#1390; up to 0.63.9 a usage
  error, "depends on ..., which --partition skips"). A target with a named dimension computes its
  selected keys, and what they read is brought up to date as a full run would: a node a selected
  key reads across keys (a `collect()` fan-in, an input partitioned differently) runs on every
  key of what it reads, so those nodes, and everything above them, keep all their keys; a node
  partitioned exactly like its reader, read key for key, computes the selected keys only.
  With `share(region)` reading `sales(region)` and `summary = collect(sales)`,
  `barca get share --partition region=emea` needs every key of `sales`, `summary`, and
  `share[region=emea]`; no other key of `share` is computed. No fan-in, and no node read by a
  node with other dimensions, is computed from some of the keys it reads: the fan-in has the
  value and the run hash a full run gives it, and a later full run serves it from cache.
  - **Cache hits need no flag.** When everything outside the selection is already cached, the
    command runs the selected keys and nothing else. That never holds with a partitioned
    sensor above the fan-in: a sensor is polled on every run, so its other keys always run and
    the command needs `--with-upstream` every time (`feed(region)` a sensor, `summary =
    collect(feed)`: `would run 2 steps outside the selection (feed: 2 keys)`, also right after
    a full run).
  - **Running steps outside the selection needs `--with-upstream`** (experimental). Without it
    the command is a usage error (exit 2) before anything runs, naming the flag and counting the
    steps: `--partition: the selected keys read 'sales', 'summary' whole, and bringing them up
    to date would run 3 steps outside the selection (sales: 2 keys; summary).` A step that
    cannot be decided before the run (keys known late, a sensor never read) counts as one that
    would run. `--dry-run` makes the same check; `--dry-run --with-upstream` lists what would
    run. The check is the dry run's prediction, made before the run starts, so a command it
    lets through costs one prediction more than the same command without a fan-in above it.
  - stderr prints one note, and the JSON lists the nodes in `partition_selection.upstream_nodes`:

    ```
    [barca] note: --partition: the selected keys read sales, summary whole: they are brought up to date over every key, from cache where fresh.
    ```

  - Only a target with a named dimension has selected keys. With no target, fan-ins are skipped
    as above, and `--with-upstream` without a target is a usage error (exit 2: `--with-upstream
    needs a target`), since there is nothing it could apply to. A fan-in named as the only
    target, or an unpartitioned target below one, is still a usage error, with or without
    `--with-upstream`. Beside a target that has selected keys, such a target is refused with
    what is true of it: `'report' has no selected keys and depends on 'summary', which this run
    computes only for the selected keys of another target, so it cannot be computed for a
    selection of keys.`
  - From Python, `barca.get(..., partition=..., with_upstream=True)` and `barca.run(...,
    partition=..., with_upstream=True)` pass the flag; without it the usage error is a
    `BarcaError` with `kind == "usage"`.
  - **A selected key its input lacks reads the input whole** (#1403; up to 0.63.9 it was
    computed from the selected keys of the input, or the run ended with exit 3). "Read key
    for key" is decided from the keys, not the dimension names. With `first` on `a, b, c`,
    `second` on `a, b, c, x` reading it and `third` on the keys of `second` reading
    `second`, `barca get third --partition k=a` computes `k=a` of the three and nothing else,
    as before. `--partition k=a,x` selects a key of `second` that `first` does not have:
    `second[k=x]` is called with every value of `first`, so `first` is an upstream like the
    fan-in above (every key of it from cache, or run with `--with-upstream`, or the usage
    error: `the selected keys read 'first' whole, and bringing it up to date would run 2
    steps outside the selection (first: 2 keys)`), while `second` and `third` compute `a`
    and `x` only. `second[k=x]` has the value, the run hash and the artifact a full run gives
    it. The same holds key by key for compound keys (a key is one the input has when each of
    its values is) and for a JSON array of exact keys.
    - Which keys a node has is read where they are declared: a `partitions([...])` list, in
      any order, or the node a `partitions_from(<partitioned node>)` chain starts at. Two
      nodes that take their keys from the same place are read key for key for any selection.
    - Keys known only once a list ran (`partitions_from(<a list asset>)`) cannot be compared
      before the run. A reader with such keys reads an input with declared keys key for key
      when that input has every selected value, and whole otherwise. An input with such keys
      is read whole by any reader that does not take its keys from the same list, whatever
      is selected, so the command needs the input cached or `--with-upstream` (`would run`
      cannot be counted then: `bringing it up to date may run steps outside the selection:
      what first would run is not known before the run`).
    - With no target there are no selected keys to bring an input up to date for: a node
      with a selected key its input lacks is skipped like a fan-in, with what is below it
      (detail `reads every key of 'first' for a selected key that 'first' does not have,
      ...`). Name it as the target (`barca get second pipeline.py --partition k=a,x`) or run
      without `--partition` to compute it.
  - `--refresh` of an upstream node recomputes every key of it, since every key of it is
    planned.
  - On a server (`--server`, `RunRequest.partition`) the same rule applies, decided there from
    the server's cache: an upstream that is cached there needs no flag, one that is not is the
    same usage error (exit 2) with the same count, and `--with-upstream`
    (`RunRequest.with_upstream`) runs it. `--dry-run --server` makes the same check. The flag
    stays with a run that waits in the server's queue, over a restart of the server too, and
    with a replay of it (`POST /runs/{run_id}/replay`). A server that does not take the flag
    (0.64.0 and earlier: no `capabilities.with_upstream` in its `GET /health`) is refused on
    the client, a usage error before anything is sent: upgrade it, or bring the upstream up
    to date there without `--partition` first. A scheduled run has no selection, so no
    schedule carries the flag.
- **No target** means the default `get` target set, every asset and sensor, for those keys; the
  return value is that of the last asset planned, as without the flag. `barca run` needs a task:
  the selection narrows its cone, and a task the selection would skip is a usage error.
- **Usage errors (exit 2), before anything runs:** a dimension that no node in the cone has; a
  value that is a key of no narrowed node with that dimension (the error lists a sample of the
  valid values), checked when those keys are known before the run.
- **Keys known late.** The keys of `partitions_from(<a list asset>)` are known only once the list
  asset ran (it runs whole). They are narrowed then; a node with none of the selected values gets
  a warning on stderr, and computes and returns nothing.
- **In JSON**, `get`, `run`, `--dry-run` and `plan` carry `partition_selection`: `selection`
  (dimension to the selected values), `nodes` (each narrowed node with its `selected` and
  `skipped` key counts, `null` while its keys are not known), `skipped_nodes` and, when a target
  below a fan-in made the run compute nodes whole, `upstream_nodes`. `--server`
  (`RunRequest.partition`) and `barca.get(..., partition=...)`, `barca.run` and `barca.plan` take
  the same selection with the same meaning; `barca.get` and `barca.run` also take
  `with_upstream=True` (`--with-upstream`, `RunRequest.with_upstream` with `server=`).
- **Planning cost.** Only the selected keys of a narrowed node are built: on a three-asset chain
  with 200,000 keys, planning 10 keys takes about 70 ms, against about 380 ms (and over 850 MB) for
  every key.
- Up to 0.29.2, `--partition` narrowed only the target: upstream partitioned assets brought every
  key up to date, `--refresh` of an upstream asset recomputed all its keys, and `--partition`
  without a target was a usage error.

`barca plan` uses the same worker-pool size as execution: available cores, overridden
by a positive `BARCA_POOL_SIZE`. Warnings sort by node, parameter and kind. Key previews
list the first twenty keys in lexical order, independently of worker chunking.

Failed batched calls automatically retry failed partitions in groups at most half the previous size, down to one partition, even without configured retries. Successful partitions are retained. Single-partition failures use the configured retry budget, counting earlier attempts. This also applies when a worker exits unexpectedly.

## Listing keys: `barca status NODE --keys`, `--overview`, `--grid`, `--key`

`barca status` shows a partitioned node as one row with key counts. Four flags (experimental,
new in 0.44) show the keys of one partitioned node instead, on this machine or from a server
(`--server`), with the same output either way. They take exactly one target; a node that is not
partitioned, or no target, is a usage error (exit 2).

```bash
barca status margin pipeline.py --keys                        # every key: state, last attempt, rows, size, run, error
barca status margin pipeline.py --keys --state failed,blocked # only keys in these states
barca status margin pipeline.py --keys --needs-run            # only keys a run computes: failed, blocked, stale, never run
barca status margin pipeline.py --keys --value region=apac,emea   # only these values of a dimension; repeat for another
barca status margin pipeline.py --keys --range region=emea..apac  # a stretch of a dimension, in its own order
barca status margin pipeline.py --keys --state failed --error 0   # the failed keys of the most common error
barca status margin pipeline.py --keys --match apac           # keys that contain the text
barca status margin pipeline.py --keys --sort attempted --limit 20   # the 20 keys attempted last
barca status margin pipeline.py --keys --limit 20 --offset 20 --json # the next page: {id, known, dimensions, counts, errors, keys, total, truncated, offset, needs_run, selection, hint?}
barca status margin pipeline.py --overview                    # counts, what is wrong and where, and the grid's rows
barca status margin pipeline.py --overview --json             # {id, chain, known, dimensions, counts, needs_run, errors, issues, along, rows, rows_total, truncated, last_attempt_at, hint?}
barca status margin pipeline.py --grid                        # one character per key
barca status margin pipeline.py --grid --json                 # every key in columns
barca status margin pipeline.py --key region=apac             # one key along its chain
barca status margin pipeline.py --key region=apac --sample 5 --json
```

A key's state is the dry run's, decided for the node's chain (the partitioned nodes that share
its dimensions and are linked through their inputs):

| state | grid | meaning |
|---|---|---|
| `failed` | `f` | its latest attempt failed; a run computes it again |
| `blocked` | `b` | it waits on the same key of an input that failed (or that waits too) |
| `stale` | `s` | it succeeded before, and its code or inputs changed since |
| `never_run` | `n` | no attempt recorded |
| `pinned` | `p` | an operator holds it at a chosen version ([barca pin and unpin](/reference/cli/pin/)) |
| `fresh` | `c` | served from cache: a successful result matches its code and inputs |

- **`--keys`** lists the keys in key order (the last dimension varying fastest; a dimension's
  values in declared order). Each entry of `keys` has `key`, `values` (the key's value of each
  dimension, in the order of `dimensions`), `state`, and from the key's latest
  attempt `attempted_at` (RFC 3339), `elapsed_seconds`, `size_bytes`, `rows` (what a successful
  attempt wrote, where its worker counted them) and `run_id`, all `null` for a key with no
  attempt; `error` is a failed key's error as it is grouped: its first line with the key's own
  values replaced by their dimension's name (`no rows for <region>`). `errors` lists those
  groups, most common first (`[{error, keys}]`), and `counts` every key by state, plus `empty`
  (keys whose latest successful attempt wrote 0 rows), whatever the filters select. The list is
  bounded like every other: every key in JSON and 100 in a table unless `--limit N` or `--all`
  says otherwise; a truncated table ends with a note on stderr. The full error text and
  traceback of one key are in `--key`.
- **The filters of `--keys`** narrow the list; every one that is given must hold:

  | flag | keeps |
  |---|---|
  | `--state failed,blocked` | keys in these states (an unknown one is a usage error naming them) |
  | `--needs-run` | keys a run computes: failed, blocked, stale and never run |
  | `--value region=apac,emea` | keys whose dimension is one of the values; repeat the flag for another dimension |
  | `--range day=2026-01-01..2026-01-31` | keys whose dimension is between two of its values, both included, in the dimension's own order (the order `--grid` prints it in), either way round |
  | `--error 0` | the failed keys of one error group: its number in `errors` (the table prints it), 0 the most common |
  | `--match apac` | keys that contain the text, in any case |

  `--sort` orders what is kept: `key` (the default), `state` (most urgent first: failed,
  blocked, stale, never run, pinned, fresh), `attempted` (latest attempt first), `elapsed`
  (slowest first), `size` (largest first) or `rows` (most first); keys with nothing to compare
  come last, and keys that tie stay in key order. `--offset N` skips the first N of them, so
  `--limit 20 --offset 20` is the second page. A dimension the node does not have, a range
  value its dimension does not have, or an error number past its groups is a usage error
  (exit 2) that says what the node has; a `--value` its dimension does not have matches no
  key. In the JSON, `total` counts the keys that match, `needs_run` how many of them a run
  computes, `offset` is where the page starts, `truncated` says whether keys follow it, and
  `selection` names the keys that match as `barca get NODE --partition` takes them: a JSON
  object of each dimension's values when they are every combination of those values, a JSON
  list of the keys otherwise (never their cross-product, which would name keys that were not
  asked for). Past 5,000 scattered keys there is no list to spell: `--needs-run` with only
  `--value` and `--range` then gets the filters' own rectangle (a run of it computes exactly
  the keys matched, because a run computes only keys that need one), and any other query gets
  `"selection": null`. The table prints the same under the list: how many keys match, how many
  of them a run computes and the `barca get` line that computes them.
- **`--overview`** prints the node's keys in one picture: the summary line, then what needs
  attention, the most keys first: each error of the failed keys, then the blocked, stale and
  never-run keys, each with how many keys it is, where they are in each dimension they do not
  span whole (`day 2026-03-01 → 2026-03-09 · region apac`: up to three values by name, an
  unbroken stretch by its ends, anything else as a count between its ends), the `barca status
  --keys` line that lists them and the `barca get --partition` line that runs them; then the
  grid's rows as `--grid` prints them. `--limit` bounds the rows (100 in a table; in JSON as
  many as fit 200,000 cells). The JSON is what `GET /assets/{name}/partitions/overview`
  answers: `dimensions` (`[{name, values}]`), `counts`, `needs_run`, `errors`, `chain`,
  `issues` (`[{state, error, title, keys, places: [{dimension, words}], selection}]`; `error`
  is the group's number for failed keys, `selection` as above), `along` (the dimension the
  rows run along: the one with the most values), `rows` (`[{label, values, states}]`, one
  character per value of `along`, the characters of the table above), `rows_total`,
  `truncated` and `last_attempt_at`.
- **`--grid`** prints a summary line, then one row per combination of every dimension but the
  longest, each a strip of state characters along the longest dimension's values in order (`-`
  where a combination is not a key). A dimension of more than 100 values wraps, each line
  starting with the value it begins at. `--limit` bounds the rows of the table (100 by
  default). `--grid --json` is always the whole grid, as `GET /assets/{name}/partitions/grid`
  answers it: `dimensions` (`[{name, values}]`), `states` (one character per cell of the
  dimensions' product in row-major order), `counts`, `chain`, `known`, and per-cell columns
  `attempted_at` (seconds after `attempted_base`), `elapsed_ms`, `size_bytes`, `rows`, `run`
  (an index into `runs`) and `error` (cell index to an index into `errors`).
- **`--key KEY`** shows one key (`region=apac`, or `day=2026-01-01,region=apac` in any order
  for a compound key): its state, the same key in each node of its chain upstream first, its
  latest attempts (at most 20, newest first, the newest failure's error in full), what it wrote
  and what it read: the same key of each input that shares its dimensions, and the latest result
  of each other input. `--json` is what `GET /assets/{name}/partitions/key` answers: `{id, key,
  state, chain: [{id, state}], attempts, output, inputs}`, the states as the grid's characters,
  and each of `output` and `inputs` with `artifact_path`, `format`, `size_bytes` and the
  artifact's `shape`. `--sample N` (at most 50) adds first rows to each shape. A key the node
  does not have is a usage error (exit 2).
- `known` is `false` while the keys are not known: a `partitions_from` source that has not run.
  The list and the grid are then empty.
- With a server, `--keys` reads `GET /assets/{name}/partitions/keys` (the server filters,
  orders and pages; it lists at most 1000 keys a request, so `--all` or a longer `--limit`
  reads page after page and prints one list), `--overview` reads `.../partitions/overview`,
  `--grid` reads `.../partitions/grid` and `--key` reads `.../partitions/key`; this machine's
  unposted results are not marked (`barca status` without these flags marks them).

## Exploring keys in the web UI

`barca serve`'s web UI has a key explorer for a partitioned asset: the asset panel's
**Explore all N keys** (or **See where they are**) opens it (`#/keys?node=<asset>`), and each
of the panel's grouped errors opens it filtered to that error. It renders what the server
serves and decides nothing itself: the counts, the problems and the overview's rows are
`GET /assets/{name}/partitions/overview` (`barca status NODE --overview --json`), and the
keys are `GET /assets/{name}/partitions/keys` with the page's filters and order
(`barca status NODE --keys` with the same flags), a page of 200 at a time as the table is
scrolled. A filter or an order asks the server again, so a node with 100,000 keys costs the
browser one page. It reads top down, what is wrong first:

- **The counts**: how many keys are failed, blocked (the same key of an input failed), stale,
  never run and fresh, each a filter.
- **The problems**: one line per error of the failed keys, then the blocked, stale and never-run
  keys, each with how many keys and where they are (`day 2023-03-01 → 2023-03-20 · region apac`),
  a **Show** that narrows the keys to it and a **Run** that computes them.
- **The overview**: every key in a few rows, one per value of the shorter dimensions, the longest
  cut into columns that fit the page, each column drawn in the most urgent state of its keys
  (fresh is quiet; a column where only a few keys need attention is marked at its foot). Drag
  across columns to zoom to them, down to one key per column; click a one-key column to open it.
- **The keys**: those that need attention (`--needs-run`), or all of them, filtered by
  dimension value and key text, one line each, in a table that scrolls on its own: the page
  itself does not scroll. A column header (State, Last attempt, Took, Size) orders the keys by
  it (`--sort`); pressing it again returns to key order. The URL holds every filter, the order
  and the zoom, so a view is a link.
- **One key** (`GET /assets/{name}/partitions/key`): its error first, the same key along its
  chain (the partitioned assets that share its keys), what it read (the same key of each input)
  and wrote, schema and first rows, and its attempts.
- **Running keys.** Run in the header computes the keys shown that are not fresh, and a
  problem's Run its keys, each as the `selection` the server names them by (above). Where
  there is none (more than 5,000 scattered keys under a state, error or text filter) the
  button says to narrow the filter. Keys are known once their source ran: for a
  `partitions_from(<asset>)` asset that has not, the explorer says so.

See also: [Batched Partitions](/reference/batched-partitions/), [Sinks](/reference/sinks/) (one file per partition, or one Hive-partitioned dataset with a
directory per key), `barca docs examples/partitions`.

---

*The same text is in your terminal: `barca docs partitions`.*
