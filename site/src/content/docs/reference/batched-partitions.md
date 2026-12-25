---
title: "Batched Partitions"
description: "batch=: one call of a partitioned step computes many keys; grouping, the batch function, what stays the same, calls and known limits."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/batched-partitions.md
---

<!-- Generated from crates/barca-cli/docs/batched-partitions.md (barca docs batched-partitions). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

`batch=` makes one call of a partitioned step compute several keys, for steps where each call
has a cost of its own (loading a model, opening a connection). Below: how keys are grouped into calls, what a batch function receives and
returns, what does not change (run hashes, artifacts, caching per key), how calls are reported
and the known limits. Partitions themselves are [Partitions](/reference/partitions/).

The example pipeline these outputs come from (a `retailer_versions` sensor, `orders` and
`scored` with `batch="all"` over 20 retailers) is in [Partitions: Processing many keys per call](/reference/partitions/#processing-many-keys-per-call), with the `--batch` overrides.

A tick where 3 of 20 retailers changed (real output; the first run made one call of 20 keys per
asset):

```
$ barca get scored pipeline.py --dry-run
Dry run: barca get scored (nothing executed, nothing written)

STATUS    WHY                                                                     STEP
will run  sensors always re-run                                                   pipeline.py:retailer_versions
partial   17 of 20 keys cached; will run: retailer=r03 (value pipeline.py:retailer_versions changed), retailer=r11 (value pipeline.py:retailer_versions changed), retailer=r17 (value pipeline.py:retailer_versions changed); 3 keys in 1 call (batch=all)  pipeline.py:orders
partial   17 of 20 keys cached; will run: retailer=r03 (input pipeline.py:orders changed), retailer=r11 (input pipeline.py:orders changed), retailer=r17 (input pipeline.py:orders changed); 3 keys in 1 call (batch=all)  pipeline.py:scored

7 will run, 34 cached, 0 unknown
1 sensor not evaluated: its last recorded value is assumed (--poll-sensors evaluates it)

$ barca get scored pipeline.py
[pipeline.py:orders[batch=b1]] reading orders of 3 retailers
[barca] batch:pipeline.py:orders 1 call, 3 keys | import 0.0s, load 0.0s, compute 0.0s, split 0.0s, write 0.0s
[barca] batch:pipeline.py:scored 1 call, 3 keys | import 0.0s, load 0.0s, compute 0.2s, split 0.0s, write 0.0s
[barca] 7/41 steps | done in 0.3s
[barca] metadata 0.0s recording this run's results
Run 3bc29e9a2595 | got 'scored' in 0.277s (7 steps, 2 phases)
...

$ barca history 3bc29e9a2595
...
STEP                                STATUS   ATTEMPTS  TIME  PEAK_RSS  RUN_HASH      ARTIFACT
pipeline.py:retailer_versions       success  1         0.0s  61.3 MB   63866cd5003e  .barca/artifacts/pipeline.py--retailer_versions/63866cd5....json (json, 600 B)
pipeline.py:scored[3 keys]          success  1         0.2s  189 MB    -             batch b2
  pipeline.py:scored[retailer=r03]  success  1         0.1s  -         00e495e3007e  .barca/artifacts/pipeline.py--scored_retailer_r03/00e495e3....parquet (parquet, 404 B)
  ...
```

## Choosing the grouping

| `batch=` | Keys per call |
|---|---|
| omitted / `None` | one; the function takes a single key (the default) |
| `20` | at most 20, in key order |
| `"all"` | every key that needs to run, in one call |
| `batches([["r1", "r2"], ["r3", "r4", "r5"]])` | the groups named; a key in no group runs alone |
| `batches([...], strict=True)` | the same, and a key in no group is a usage error (exit 2) |
| `batches_by(region_of)` | keys with the same label (`region_of("r1") == "emea"`) share a call |
| `batches_by(region_of, max_size=20)` | the same, each label's keys split into calls of at most 20 |

- **Key order** is the declared order: a `partitions([...])` list's order, a keyed source's dict
  order, the upstream's order for `partitions_from(<partitioned asset>)`. Grouping is stable
  from run to run. A node of several dimensions orders its keys by their dimension names.
- **Only keys that need to run are grouped.** With a keyed sensor where 3 of 200k retailers
  changed, `batch="all"` makes one call with 3 keys; a call whose keys are all cached makes no
  step, and a partly cached group runs its stale keys together.
- **When a call starts.** A batched step that reads a step partitioned like it does not wait
  for every key of that step when its calls are known without them: with `batch=1`,
  `batch="all"`, `batches([...])` (not `strict`) and `batches_by(f)` (no `max_size`), each call
  starts when its own keys are done in the input, and a key whose input failed is left out of
  its call (the call runs with the others; no call runs when none is left). With `batch=20` or
  `max_size=`, which keys share a call depends on which keys run: the keys that run are cut
  into calls in key order, and a key whose input failed is left out before the cut, so it
  moves every later key up. Such a call starts once every key up to its last one is over in
  the input (done, or failed), not when the whole input is: the calls are the ones a cut made
  after the whole input gives, and each starts as soon as it is known. A slow first key holds
  every call of the step (within its label, under `max_size=`); a slow last key holds only its
  own. Count-cut readers of settled per-key inputs (including sensors, Manual and cutoff
  assets) register their selected domain before cache decisions and can prepare from the
  producer's first window. Cached and blocked keys take no place in the cut. Other count-cut
  readers still require the earlier whole-load checks. Explicit groups register all selected
  members and can prepare independently of other groups. With `strict=True`, keys outside
  the groups must first prove cached or blocked; a miss is a usage error before any call of
  the reader runs. Covered groups do not wait for each other's inputs after that validation.
  For settled per-key inputs, label grouping waits for its selected keys' cache decisions,
  labels only misses and validates every label before any reader call. Unselected input keys
  do not hold it. Fixed groups prepare together, preserving one `all` call across windows.
- **`batches(<expression>)`**: a literal list is read without importing anything; any other
  expression is evaluated when barca loads the pipeline, with the project importable, as for
  `partitions(<expression>)`; one that raises is a load error naming the node (exit 2; under
  `serve`, an entry in `/health` `load_errors`). `batches_by(fn)` is checked the same way when
  the pipeline loads, then called on the keys that run: a function that raises on a key, or a
  label that is not a string or an integer, is a usage error naming the node (exit 2),
  before any of its keys runs. Derived keys are checked once their source has run. With several
  dimensions, `fn` receives the key as a dict of dimension to value.
- **Where it is allowed:** a partitioned `@asset` or `@task`. On an unpartitioned step it is exit
  2; `@sensor` does not take it. `batch=0`, a negative number, any other string, an empty group,
  a key in two groups, and a partition parameter annotated as a scalar (`retailer: str`) are exit
  2, naming the fix.
- **For one run:** `--batch none|all|N` on `get` and `run` replaces `batch=` of every node that
  declares one; `--batch NODE=V` (repeatable) of the nodes named. A node without `batch=` takes a
  single key and is never batched by an override; naming one is exit 2. The same override is
  `RunRequest.batch` over HTTP (`["all"]`, `["scored=20"]`), `barca.get(..., batch="all")` or
  `batch={"scored": 20}` in Python, and `Schedule("0 * * * *", batch="all")` for the ticks of a
  schedule under `barca serve`.

## Writing a batch function

The partition parameter is always the list of the call's keys, even for a call of one key (a retry, `--batch none`). A batched function is never called with a single key.
Each input reads by where it comes from:

| Input | Annotation | The function receives |
|---|---|---|
| partitioned upstream, same dimension | `dict[str, T]` or none | key to that key's value; for a key the upstream does not have, the list of every key's value ([Partitions](/reference/partitions/)) |
| partitioned upstream, same dimension | `duckdb.DuckDBPyRelation`, `polars.LazyFrame`, `pyarrow.dataset.Dataset` | one lazy table over the call's keys' artifacts, with the dimension as a column; a call with a key the upstream does not have fails naming the key; Dataset files are fetched locally before the call, while DuckDB and Polars parquet readers use Barca’s filesystem for remote-only inputs |
| keyed source (a dict-returning `partitions_from` source) | none, or a dict | key to that key's value |
| unpartitioned upstream | as usual | the whole value, once per call |
| `collect(upstream)`, also of an upstream with the node's own keys | `list[T]` or none | the list of every key's value of `upstream`, once per call ([Partitions](/reference/partitions/)); not a dict of the call's keys |

The function returns either:

- **a dict of key to value**: each value is written as that key's artifact, by the usual type
  rules ([Output Formats and Types](/reference/types/));
- **a table with the dimension as a column**: a pandas, polars or Arrow table, or a DuckDB
  relation. barca splits it into one table per key; a key with no rows gets an empty table with
  the schema. Native tables with string/integer dimensions use their library's writer.
  Already contiguous key runs share the original value buffers; interleaved Arrow/Polars
  rows are grouped once before slicing. DuckDB relations, explicit `sort_by=` on Arrow/Polars
  and other Arrow/Polars dimension types use DuckDB's `COPY ... PARTITION_BY`.
  Other pandas dimensions retain its in-memory groupby path.
  Rows are grouped by partition key only; value columns are not sorted by default.
  As with individually computed partitions, rows within a key are not canonicalized.
  Different row orders can produce different artifact bytes and invalidate a `cutoff=True`
  consumer. Declare `sort_by=` when the stored rows need a stable order.
- **`sort_by=["col", ...]`** beside `batch=` (on `@asset` and `@task`, 0.51.1) sorts each key's
  rows by those columns only, in that order. (On a step without `batch=` it sorts the table
  each call returns: [Assets, Sensors and Inputs: Row order: `sort_by=`](/reference/assets/#row-order-sort_by).) It applies to the
  tables DuckDB splits (a DuckDB relation, a polars or Arrow table); a dict and a pandas frame
  are not sorted either way. You promise the columns order the rows of one key completely:
  two rows of a key that are equal in every one of them can be stored in either order, so the
  same rows can then give different bytes from one run to the next. The dimension columns need
  not be listed. A column the table does not have fails the call (`sort_by= names the column
  ...`). The argument must be a list of string literals; it is part of the run hash, so
  changing it runs the keys again. DuckDB 2 sorts during the partitioned write when the
  column types support it. DuckDB 1.x, unsupported types and keys written to multiple files
  use an extra read/write pass only when `sort_by=` is specified. Without it, the split keeps
  the writer's files without that pass.

```python
import pandas as pd
from barca import Failed, asset, partitions, partitions_from

@asset(partitions={"retailer": partitions(["r1", "r2", "r3"])})
def cleaned(retailer: str) -> pd.DataFrame:
    return pd.DataFrame({"retailer": [retailer], "amount": [len(retailer)]})

@asset(partitions={"retailer": partitions_from(cleaned)}, batch=20)
def scored(retailer: list[str], cleaned: dict[str, pd.DataFrame]) -> dict:
    out = {}
    for r in retailer:
        if cleaned[r].empty:
            out[r] = Failed(f"{r} has no rows")    # fails this key alone
        else:
            out[r] = {"retailer": r, "score": int(cleaned[r]["amount"].sum())}
    return out
```

- **Missing key:** a key of the call with no result fails ("batch returned no result for
  retailer=r7"); the other keys succeed.
- **Extra key:** a dict key or a table row whose key is not one of the call's (matched by its
  string form: `1` is the key `"1"`) fails the whole call. The error names the keys that are
  not in the call (the first ten, then how many more) and the call's own keys:
  `the batched call returned rows for 1 key that is not in the call: retailer=r99. The call's 3
  keys: retailer=r1, retailer=r2, retailer=r3. ...`. This happens when an input that holds
  every key's rows is not filtered to the call's keys.
- **`extra_keys="drop"`** beside `batch=` (on `@asset` and `@task`, 0.51.0) leaves those results
  or rows out instead: the call's own keys are written as usual and stderr has
  `[barca] warning: the batched call returned rows for 1 key that is not in the call
  (retailer=r99); left out (extra_keys="drop"). ...`. The default, `extra_keys="error"`, is the
  behaviour above. Anything else is a parse error (exit 2). It is not part of the run hash.
- **`barca.Failed("reason")`** as a key's value fails that key alone (`BatchKeyFailed` in
  history); the other keys succeed and are cached.
- **Lazy tables need tabular artifacts:** parquet, CSV, or a JSON list of records (CSV and
  parquet only for `pyarrow.dataset.Dataset`). Any other artifact (a pickle, a JSON object) is a
  step error naming `dict[str, T]` as the fix; nothing is converted.

## What stays the same

- **Caching is per key.** Each key has the run hash, artifact and materialization it has without
  batching. `batch=` and the grouping are not part of any hash, so a key computed in a call of
  1000 is a cache hit for `--batch none`, and the other way round. Changing a function to the
  batch form (a list instead of a scalar) is a code change: its keys run once more.
- **Per key:** `barca status`, `--partition` (it narrows first, then groups), `--refresh`,
  keyed sources (they decide which keys run; batching groups those), `cutoff=True` (each key's
  bytes are hashed), sinks (a dataset sink writes one directory per key; the keys are
  published side by side after the call, [Sinks](/reference/sinks/)), `collect` of the node (it reads
  every key's artifact), and a server's ledger (lookups and posts per key).
- **One call is one step to run:** it runs in one worker; the calls of a node run in parallel up
  to the pool and the capacity. `weight=` applies per call (`batch="all"` with `weight=8` holds 8
  for the call), as does one admission against a server's shared capacity. `retries=`,
  `retry_backoff=` and `timeout_seconds=` apply per call; a retry reruns only the keys that
  failed, together.
- **A call in which a key fails is divided.** A call that raises or runs past its timeout
  fails all its keys; `barca.Failed` or no result fails one. The failed keys of a call of more
  than one key run again in calls of at most half its size, and those again, down to calls of
  one key, whatever `retries=` says: every key that can be computed is, and a key that cannot
  fails alone with its own error. A function that raises for every key is therefore called
  about twice per key before the run fails. `retries=` counts every attempt of a key, the
  divided ones included, so it adds attempts only to a call of one key that has had fewer.
  Each call that ends this way prints a line with its reason (below).

## Seeing calls

- **Progress:** the bar and `--agent` count keys, so a run reports thousands of
  `step:...[key] completed 0.0s` lines however few calls it makes. Each batched node also gets
  one line before the end-of-run line: `[barca] batch:<node> 7 calls, 3077 keys | import 0.1s, load
  1.2s, compute 8.4s, split 3.1s, write 14.2s`. Each number is a sum over the node's calls, which
  can run in parallel, so they can add up to more than the run's wall time. A later
  `[barca] metadata 2.1s recording this run's results` is the coordinator handling each finished
  key and writing the metadata DB; part of it overlaps the workers rather than adding to the wall
  time. These lines are also in `barca logs RUN_ID`, with or without `--pretty`.
- **JSON:** a batched step of a real run gains `batch_execution` `{calls, keys, import_seconds,
  load_seconds, compute_seconds, split_seconds, write_seconds}`, and the run gains
  `metadata_seconds` on success. From 0.51.0 it also has, for a table DuckDB split (an Arrow or
  polars table, a DuckDB relation), `split_copy_seconds` (the partitioned write, in which a
  returned relation's own query runs), `split_reorder_seconds` and `split_reordered_keys` (the
  second pass that rewrites, sorted, a key the write could not leave in one sorted file) and
  `split_empty_keys` (keys with no rows); they are 0 for a dict or a pandas frame. The keys of
  a call with no rows hold the same empty table: it is encoded once per call and its bytes
  copied for each of them, the same bytes an encode of each gives; their size, hash and row
  count are the encoded table's and are not read again (0.52.0). Each key's file is renamed
  from the split's staging directory onto its artifact path, one rename per key. Hashing each
  file and reading its footer for the row count are part of `write_seconds` and not split out. `compute` is the function call. A lazy table input is read during
  it, and a returned DuckDB relation runs during `split`, so read the two together for such a
  step. `write` is writing and hashing each key's artifact and preparing its sinks; publishing
  them happens outside the call (`sink_seconds`).
- **A returned DuckDB relation** (0.51.1): its query runs inside the split's copy, as one
  streamed statement, so barca cannot time the query apart from the write. `batch_execution`
  says so instead: `split_query_calls` counts the calls whose split ran the step's own query,
  and the `batch:` line then ends `| split includes the returned relation's query`. For those
  calls `split_copy_seconds` is the query, the sort and the partitioned write together.
- **Memory** (0.51.1): for a table DuckDB split, `split_duckdb_peak_bytes` is the most memory
  DuckDB's buffer manager held during a split (the largest over the node's calls) and
  `split_duckdb_memory_limit_bytes` DuckDB's `memory_limit` in that worker; the `batch:` line
  shows them as `| DuckDB peak 700 MiB of 768 MiB`. The peak is sampled about ten times a
  second, so a shorter peak can be missed, and it covers the split only, not a query the
  function ran itself. `peak_rss_bytes` is the largest peak resident memory of a worker over
  one call, from its start to the end of its split; it is present where a step's own peak is
  known (Linux, as `max_rss_bytes`). A call that fails at the limit reports no figures: its
  error, DuckDB's out-of-memory message with the memory used and the limit, is the reason on
  the `call of N keys failed` line.
- **The plan of a split** (0.51.1, experimental): native Arrow/Polars splits write JSON
  metadata (`backend: "native_table_slices"`, `library`, `rows`, `keys`, `empty_keys`,
  `value_buffers_copied`) and log `split profile: <path>`. For DuckDB splits, `BARCA_BATCH_PROFILE=<step>` writes DuckDB's
  JSON profile of each call's copy for that step (`enable_profiling = 'json'`: the plan as it
  ran, each operator's time and rows, the peak buffer memory) to
  `.barca/profiles/<UTC time>-<function>-<call>-<pid>.json`, and prints `[barca] batch:<node>
  DuckDB profile of the split: <path>` on stderr and in `barca logs RUN_ID`. `<step>` is the
  node's id (`pipeline.py:scored`), its function name, a comma-separated list of them, or
  `all`. It profiles the copy only, so a returned relation's query is in it and a query the
  function ran itself is not. barca does not delete the files, and they count toward the size
  of `.barca/`. Set it in the environment of the process that starts the workers (`barca get`,
  `barca run`, or `barca serve`).
- **A call whose keys run again** prints, when it ends: `[barca] batch:<node> call of 1250 keys
  failed after 71.3s (TimeoutError: ...); 1250 keys run again in 2 calls of at most 625`, or
  `3 of a call's 1250 keys failed after ...` when the others were written. The reason is the
  first line of the first failure the call reported. The line is on stderr and in `barca logs
  RUN_ID`. In JSON, `batch_execution.retried_calls` counts these calls and `retried` lists the
  first 50: `{keys, failed, again, next_calls, next_size, seconds, error}`.
- **A node whose calls were divided** (0.52.0) says what that came to at the end of the run,
  after the `batch:` lines, on stderr in every output mode (with or without `--agent`, a
  progress bar or `--json`) and in `barca logs RUN_ID`: `[barca] batch:<node> 3 calls divided
  after a failure (failed with 8 down to 4 keys in 3 calls, 0.4s); 8 keys succeeded, 0 failed;
  first error: RuntimeError: expression depth exceeded (the same in all 3 calls) | succeeded
  only in smaller calls: this may be a size-dependent failure`. The sizes are the largest and
  smallest calls in which a key failed (a call of one key that failed for good included), the
  seconds those calls took, and the keys written and failed in the end. When no key failed in
  the end, the step succeeded only because its calls were made smaller: a failure that depends
  on the size of the call (a query that grows with the keys, a memory limit) passes unseen
  otherwise. The run's exit code does not change. In JSON, `batch_execution.divided` holds the
  same: `{calls, failed_calls, largest_failed, smallest_failed, failed_seconds,
  same_error_calls, keys_succeeded, keys_failed, first_error}` (`first_error` at most 300
  characters); it is absent when no call was divided. The division itself is unchanged: a
  call whose every half fails with the same error is still divided down to one key.
- **What is not in the phases:** a call that wrote no key (it raised, timed out, or every key
  failed) is not in `calls` or the phase totals. `abandoned_calls` and `abandoned_seconds` count
  those calls and their time, from the dispatch of the call to its last key's report, and the
  `batch:` line ends with `| 4 more calls wrote no key, 203.0s`. A key's `elapsed_seconds`
  includes them as before. A key's `elapsed_seconds` is
  its share of the call plus its own write, not the time of a call of its own.
- **History:** `barca history RUN_ID` lists a call as `scored[N keys]` with its total time and the
  call's peak memory, its keys under it (the first 10; `--json` lists every key, each with the
  call's id in `batch`).
- **Logs:** a call's stdout and stderr are recorded once, under `scored[batch=<id>]`, and found
  from any of its keys: `barca logs RUN_ID --step 'scored[retailer=r7]'`. A failed key's
  `output_tail` is its call's output.
- **Dry run:** a batched step gains `batch` `{grouping, keys, calls}` in JSON and "3 keys in 1
  call (batch=all)" in its WHY column. `calls` is `null` for `batches(...)`/`batches_by(...)` over
  more keys than the dry run lists (20).
- **Failed keys:** `barca status --json` and `GET /state` give a node's `partitions.failed` and
  the first 20 `failed_keys`, the keys whose latest attempt failed; a node below it that reads
  those keys key for key is `blocked` ([Partitions: Failed keys block their own keys](/reference/partitions/#failed-keys-block-their-own-keys)). `GET /assets/{name}/partitions`
  pages through the keys that have an attempt (`?status=failed`, `?q=`) and groups the failures'
  errors. `barca history RUN_ID --json` adds `steps_page.nodes`: each node's keys, failed keys,
  summed time and calls over the whole run, however few keys `steps` lists.
- **Peak memory** is measured per call (each key of a call reports the call's peak), to tune `N`.
- **Telemetry:** with `BARCA_TELEMETRY=datadog` and ddtrace in the worker, one `barca.execute`
  span per call, with `barca.batch.keys`; the coordinator's spans stay per node and per key.

## Known limits

- **Memory:** `"all"` has no automatic cap; `batch=N` is the cap. A call returning a pandas frame
  is split in memory.
- **Several dimensions:** a call's keys are tuples of values (in the order of the dimension
  names, sorted) in dicts and returned dicts. Lazy table inputs carry every partition dimension
  as a column.
- **Progress lines** stay per key (`--agent` prints a `completed` line per key), and a call's
  time is shared evenly between its keys in `elapsed_seconds`.
- **A `batches_by` function** runs in a separate Python process when the keys that run are
  known, once per batched node per phase (about 50 ms plus the module's import).
- **The dry run** counts calls from the keys it lists: for `batches(...)` and `batches_by(...)`
  over more than 20 keys, `calls` is `null`.

## When a consumer's keys are stale

`--batch` (`RunRequest.batch` over HTTP, `batch=` in `barca.get`) groups the keys that already
need to run. It is not part of any hash, so on its own it recomputes nothing: `barca get scored
pipeline.py --batch scored=all` after a full run runs no step. To recompute a partitioned
consumer's keys, name it, or an asset above it, in `--refresh`:

```bash
barca get scored pipeline.py --refresh cleaned                         # cleaned, then every key of scored
barca get scored pipeline.py --refresh scored --batch scored=all       # every key of scored, in one call
```

- **A refresh reaches its own cone only.** It recomputes the assets it names and what is below
  them on the way to the run's target. Run hashes cover code and inputs, not output bytes, so
  when a refreshed asset writes new bytes (its data changed in place), a consumer outside that
  cone keeps its run hash and its old result: after `barca get cleaned pipeline.py --refresh
  cleaned`, `scored` is served from cache as it was, and `barca status` reports it `cached`.
  Refresh with a target below it (`barca get scored pipeline.py --refresh cleaned`), or name it
  in `--refresh`. Data that changes in place is better read through a sensor or
  `freshness=Manual`: their bytes count in what reads them ([The Cache](/reference/cache/)).
- **A request with both `refresh` and `batch`** recomputes because of `refresh`: the same
  `refresh` list without `batch` recomputes the same keys, grouped by the declared `batch=`.

See also: [Partitions](/reference/partitions/), [The Cache](/reference/cache/), [Assets, Sensors and Inputs](/reference/assets/), [CLI Contract](/reference/cli-contract/).

---

*The same text is in your terminal: `barca docs batched-partitions`.*
