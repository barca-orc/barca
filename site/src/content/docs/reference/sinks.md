---
title: "Sinks"
description: "A sink exports results to local or remote paths, as one file or a partitioned dataset."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/sinks.md
---

<!-- Generated from crates/barca-cli/docs/sinks.md (barca docs sinks). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

When a step recomputes, Barca compares encoded bytes before replacing a readable
destination. Equal file contents or an identical dataset key leave the existing files
in place, with or without `cutoff=True`. Remote comparisons can require reading the
objects. A destination that cannot be compared may still need a write.

**Local `get` leaves sinks off by default.** Use
`barca get report --sinks declared` or `barca.get("report", sinks="declared")`
to publish. A long-running server publishes by default, including when a
notebook sends it a request. Use `barca.get("report", server=False, sinks="off")`
for local computation without publication even if the project enables sinks.
Explicit settings override the defaults. The `run` command still publishes
by default. Evaluation always keeps sinks off.

A sink is a terminal node that publishes the result of one asset. Declare it
after the asset in the same module. A local call with `--sinks declared`
writes only the first file. A server writes both.

```python
from barca import asset, sink

@asset()
def report():
    return {"orders": 42}

sink("report.json", asset=report)
sink("published.json", asset=report, server_only=True)
```

Declare each destination separately. Stacking a sink decorator on a function
is an error. Move the declaration below the function and pass `asset=` explicitly.

```python
import pandas as pd
from barca import asset, sink


@asset()
def orders() -> pd.DataFrame:
    return pd.DataFrame({"id": [1, 2], "amount": [9.5, 20.0]})
sink("./exports/orders.parquet", asset=orders)
sink("s3://my-bucket/exports/orders.parquet", asset=orders)


@asset()
def summary() -> dict:
    return {"orders": 2}
sink("./exports/summary.json", asset=summary)
```

- Paths are local or any fsspec URI (`abfss://`, `s3://`, `gs://`). Remote schemes need the
  matching extra (`pip install "barca[s3]"`, `[azure]`, `[gcs]`, or `[remote]`).
- The format comes from `serializer=` (`json`, `pickle`, `parquet`, `csv`), else the path extension
  (`.json`, `.pkl`/`.pickle`, `.parquet`, `.csv`), else the parent asset's artifact format.
- **A sink in the artifact's format is a copy of the artifact.** Its bytes are the ones barca
  wrote for the asset's result, copied (or uploaded) to the sink's path; the result is not
  encoded a second time. A returned DuckDB relation or Polars LazyFrame runs its query once, and
  the sink is byte-identical to the artifact. A sink in another format (a `.csv` sink of a
  parquet artifact, a `.parquet` sink of an asset with `serializer="pickle"`) is encoded from
  the result, so a returned relation runs again for it. Up to 0.44 every sink encoded the
  result: a relation ran once more per sink, and an aggregate could come out in another row order.
- A CSV sink writes a header with no pandas index. CSV readers infer types; see [Output Formats and Types](/reference/types/).
- A parquet or CSV sink needs a DataFrame, Arrow table or DuckDB relation. Anything else is a sink
  failure: barca never writes pickle bytes under a `.parquet` or `.csv` name.
- Several sinks may read one asset.
- Adding or changing a sink keeps the asset’s run hash. The next eligible run can
  publish from its cached artifact. Each destination tracks the producer version,
  format and dataset layout separately. The first eligible hit after upgrading
  checks older records again and compares encoded bytes before rewriting.
- What `sink` takes is in the table in [Assets, Sensors and Inputs: Accepted arguments](/reference/assets/#accepted-arguments). A path
  passed as `path=`, no path, a second positional argument (`sink("out.txt", "json")`) or any
  other keyword is an error when the file is read, exit 2. Up to 0.18.1 `sink(path=...)`
  declared no sink and `sink("out.txt", "json")` ignored the format.
- The path is a string literal, read from the source. A constant, an f-string or a
  concatenation (`sink(EXPORT_PATH)`, `sink(f"exports/{name}.parquet")`) is an error when the
  file is read, exit 2 ([Assets, Sensors and Inputs: Values barca reads](/reference/assets/#values-barca-reads)). Up to 0.33.1 such a sink was
  dropped without a message and never written.
- Writes are staged and finalized atomically, so a crash never leaves a partial file.
- A sink path is yours: barca writes the file there and changes nothing else. If the path is a
  symlink, the file it points to is written and the link stays. If a directory is at the path
  (or the link leads to one), the sink is not published (it is owed, "Computed and
  published" below) and the directory is left as it is.
- Sinks are leaf nodes: no other node may take a sink as an input.
- **A sink that cannot be prepared fails its step**: a value that cannot be written in the
  sink's format (a dict as `.parquet`), an unsupported `serializer=`, a missing `partition_by`
  column. The step's error is a `SinkError` naming each such sink (`SinkError: sink
  ./exports/out.parquet: ValueError: ...`), the run exits 1 with a `step_failed` envelope
  ([CLI Contract](/reference/cli-contract/)), and the step is not recorded, so the next run tries it again. Every
  sink of the step is still attempted. **A sink whose destination refuses it is owed, and
  fails nothing** ("Computed and published" below). From 0.30.0 to 0.47 every sink failure
  failed its step.
- For partitioned assets each partition writes its own file with the key inserted before the
  extension: `out.parquet` becomes `out_region_emea.parquet`. For a dataset that tools can read
  as one partitioned table, end the path with `/` (below).
- A sink's time is not part of the step's `elapsed_seconds`: it is `sink_seconds` beside it,
  on `steps[]` of `barca get --json` / `barca run --json` (summed over the keys that ran) and
  of `barca history RUN_ID --json`, and `seconds` on each sink in the step's record: the time
  to prepare it and the time to publish it. Sinks are published side by side, so a node's
  `sink_seconds` can add up to more than the run took. The web UI's run panel shows it as
  `+ 9.5s sinks` after the step's time.

## Computed and published

A step is done when its result is computed. Its sinks are published after that, while the
run's other steps go on (from 0.48.0, #1006):

1. **Prepared, in the step.** The worker reduces each sink to local files that only need to be
   moved: a file sink in the artifact's format is a hard link to the artifact's bytes; a sink
   in another format, and a dataset key, is encoded into the run's staging
   (`.barca/staging/<pid>/sinks-<run id>/`, or beside a local dataset's prefix). This is the
   part that uses the step's CPU and memory, and it is the only part the step's slot and its
   dependents wait for.
2. **Published, by the run.** One publisher process per run moves the prepared files to the
   sinks' paths: a copy or an upload for a file, the swap for a dataset key. Sinks of up to
   8 MiB are published 16 at once, larger ones one at a time beside them. A thousand small keys
   on `s3://`, `gs://` or `abfs://` are therefore bound by the store, not by one request after
   another, whatever the worker pool and with or without `batch=`. A dataset prefix's marker
   is read once per run.
3. **The run waits at its end** for everything it prepared, before pruning removed static keys
   on a full publication and before the run is recorded: when `barca get` returns, each sink is at
   its path or reported as owed. A wait of over 10 seconds prints `[barca] still publishing
   sinks (12s)`.

What follows from that:

- **A dependent sees the asset, not the sink.** A step that reads another step's sink path
  from disk, instead of declaring the asset as an input, may run before the sink is there.
- **A sink that is not published is owed.** Its destination refused it (a directory at a file
  sink's path, a dataset prefix that holds files barca did not write or belongs to another
  asset, a store that denies the write), or the run was cancelled first. The step keeps its
  result, the run exits 0, and:

  ```
  [barca] warning: 1 sink not published (pipeline.py:report -> exports/report.json): IsADirectoryError: ...; the steps' results are recorded, and the next eligible run publishes the sink
  ```

  The run's JSON gains `"sinks": {"owed": 1, "error": "...", "nodes": ["pipeline.py:report"]}`
  (absent when nothing is owed), and `barca status` shows the node `unsynced` with the reason
  `sink_owed`. The next `get` or `run` that reaches the step publishes the sink from the
  step's cached result, without running the step ("Cache hits" below); it stays owed, and is
  reported again, for as long as the destination refuses it. A cron job or CI step that must
  fail on a missing export checks `sinks` in the JSON.
- **Disk.** Prepared sinks wait in the run's staging until they are published. While more than
  8 GiB waits there (a destination much slower than the steps), a step writes its sinks
  itself, in its slot, as before 0.48.0: the steps slow down instead of the disk filling. The
  staging is removed when the run ends, and the staging of a run that was killed is removed by
  the next run. `[execution] sink_staging_max_size` in barca.toml, or
  `BARCA_SINK_STAGING_MAX_SIZE` (which wins), sets the limit: `"20GB"`, `"500MB"`, `"20GiB"`,
  a number of bytes, `"10%"` of the filesystem, or `"off"` for no limit. Anything else is a
  usage error (exit 2). The limit is per run, and each worker measures the staging at most
  once a second, so the staging can pass it by what the steps prepare in that second.
- A worker started outside a run (`python -m barca._worker` driven in a test) writes its sinks
  itself, and a sink that fails then fails the step.

## Cache hits

Barca records a publication hash per destination and partition key. It includes
the producer run hash and the sink settings. When the asset is served from cache:

- If the publication hash matches, nothing is written.
- When the hash changes, Barca publishes from the cached artifact and skips
  replacing identical bytes at readable destinations. Code A, then B, then A again: the third run is a cache hit on A, and the sink,
  which held B, holds A again. Each sink that was written prints a line on stderr:

  ```
  [barca] sink out.json: republished the cached result of orders
  [barca] sink exports/scored/: republished 1 cached key of scored
  ```

- A sink in the artifact's format is a copy of the cached artifact's bytes, so it holds what it
  held when the step ran; the cached value is not read. For a sink in another format or a
  dataset sink, the cached artifact is read back as the asset's annotated return type (pandas
  when it has none), so a sink written this way is written by that type's writer. With an artifact store,
  an artifact this machine lacks is fetched first; one that is nowhere is computed again, which
  writes the sink.
- A sink that cannot be written this way is owed, like a sink that is not published when the
  step runs ("Computed and published" above): a warning, `sinks` in the run's JSON, exit 0,
  and the next run tries again. Up to 0.47 it failed the step.
- A matching record skips destination inspection. A file deleted or edited by
  hand stays that way until the next publication check. `--refresh` naming the asset runs it, which
  writes the sink.
- The record is per machine. A sink on this machine's disk counts as published only by runs on
  this machine; a `s3://`, `gs://` or `abfss://` sink written by another machine (another
  laptop, a server) is not known here, so a run here may write it again, and a run here that
  matches its own record does not see what another machine wrote there since.
- Older records contain only the run hash or lack publication history, so
  the first eligible run after an upgrade can check a sink again.

## Redirecting or disabling sinks for a run

Experimental (new in 0.64.0, #1389). To run a pipeline as an experiment, its sinks must stay away
from the destinations the code declares. `--sinks` does that for one run, without editing a
`sink`:

```
barca get pipeline.py --sinks off                    # no sink is written anywhere
barca get pipeline.py --sinks local:out/experiment   # every sink is written under out/experiment/
barca run deploy pipeline.py --sinks off
```

- `off`: the steps run (or are read from cache) and no sink is written.
- `local:<dir>`: every sink is written under `<dir>`, at a path made from the one it declares
  (the table below). `<dir>` is on this machine; a relative one is under the project root. It
  is created when the first sink is written. A `<dir>` that is a file (or below one), and a
  `<dir>` at or inside a sink the graph declares on this machine (`--sinks
  local:exports/scored/try` with `sink("exports/scored/", asset=scored)`), are usage errors (exit 2)
  before any step runs: inside a declared dataset the directory is an entry barca did not
  write there, and the next run that writes sinks as declared would remove it when it prunes
  the dataset.
- `declared`: publish to the declared paths. This is the default for servers and
  `run`. Local `get` defaults to `off`.

The same value comes from `BARCA_SINKS`, and from `sinks` under `[env.<name>]` in barca.toml,
which holds for every run in that environment:

```toml
[env.experiment]
sinks = "local:out/experiment"
```

The flag comes first, then `BARCA_SINKS`, then barca.toml. A value that is none of the three
is a usage error (exit 2) naming the setting, before anything runs. An empty `BARCA_SINKS` is
no setting: the file, or the default, decides. A run that changes where its sinks go says so
on stderr before its first step, and so does its `--dry-run`:

```
[barca] sinks: redirected to /work/proj/out/experiment/ for this run (--sinks); no sink writes its declared destination
```

**Where `local:<dir>` writes.** The scheme and the bucket (or container) are directories of
their own, so two sinks that declare different paths never share one, and a path is found
from its declaration:

| `sink(...)` declares | written at |
|---|---|
| `s3://bucket/a/b/` | `<dir>/s3/bucket/a/b/` |
| `gs://bucket/x.parquet` | `<dir>/gs/bucket/x.parquet` |
| `az://container/p/q.csv` | `<dir>/az/container/p/q.csv` |
| `abfs://container@account.dfs.core.windows.net/p/q.csv` | `<dir>/abfs/container@account.dfs.core.windows.net/p/q.csv` |
| `abfss://container@account.dfs.core.windows.net/p/` | `<dir>/abfss/container@account.dfs.core.windows.net/p/` |
| `file:///data/exports/x.json` | `<dir>/file/data/exports/x.json` |
| `/data/exports/x.json` | `<dir>/_abs/data/exports/x.json` |
| `exports/x.json`, `./exports/x.json` | `<dir>/_rel/exports/x.json` |
| `../shared/x.json` | `<dir>/_rel/%2E%2E/shared/x.json` |

The scheme is kept as written (`S3://` is another directory than `s3://`), and so is a
trailing `/`: a dataset sink stays a dataset, with its `_barca_sink.json` under `<dir>`. A
partitioned asset's file sink gets its key before the extension as always
(`<dir>/_rel/exports/out_region_emea.parquet`). A `..` segment is written `%2E%2E`, a `.` or
empty segment of a URI `%2E` and `%2F`, and a `%` as `%25`, so no path leaves `<dir>` and no
two declarations meet. Of a local path the empty and `.` segments are dropped: `./a//b` and
`a/b` are one file. On a file system that ignores case (macOS by default) two declarations
that differ only in case are one path.

**The declared destination is not written.** The mode is applied once, to the run's graph,
before anything is planned: the workers, the publisher and the helpers that republish and
prune are handed the paths the run writes and never the declared ones. They are also told the
mode, and refuse a sink path outside it (`SinkError: sinks are off for this run ...: refusing
to write ...`): a declared path that reached one of them would fail its step or leave its
sink owed, and would not be written. Under `local:<dir>` a symlink inside `<dir>` is not
followed out of it: a file sink whose path is a link to a file elsewhere, a dataset whose
prefix is one, and a key directory or staging directory inside a dataset that is one
(`a=1 -> /elsewhere`) are refused before anything is created, replaced or removed through
them (`SinkError: ... is reached through a symlink ...: refusing to write or delete through
it`). The steps' results are recorded and their sinks are owed under `<dir>`, as for any sink
that cannot be published; a dataset with such a link is not pruned at all until the link is
removed. Nothing is read from a declared destination either: no store is listed, and no
credentials for it are needed.

**The cache.** A step's run hash excludes sinks and publication mode. A run with
`--sinks` reads and writes the same cached results as any other run. What differs is
the record of what each destination holds, which is kept per path:

- *A step that such a run computes* leaves its declared sinks **owed**: `barca status` shows
  the node `unsynced`, reason `sink_owed`, with the mode in the detail (`computed by a run
  whose sinks were off, so its sink exports/report.json is not published; ...`), and the next
  `get` or `run` that writes sinks as declared publishes them from the cached result, without
  running the step (`[barca] sink exports/report.json: republished the cached result of
  report`). Until then the declared destination holds what it held before. The mark is
  recorded with the step's result, not at the end of the run: a run that is killed after the
  step finished leaves the sink owed all the same.
- *A step such a run reads from cache* leaves the record of its declared sinks alone: they
  hold what they held.
- *Under `local:<dir>` a cached step's sinks are still written to `<dir>`* when `<dir>` does
  not hold them: a result an ordinary run computed is published under `<dir>` from the cached
  artifact, without running the step. A second run with the same `<dir>` writes nothing;
  another `<dir>` is another destination. barca does not look at what is in `<dir>`: files
  deleted there by hand are not written again while the run hash stays the same (`--refresh`
  does), as for any sink ("Cache hits" above).
- A run with `--sinks` checks every step's sinks each time, where an ordinary run of an
  unchanged graph may take a shorter path, so on a large graph it starts more slowly.

**Where it shows.**

- `barca get --json` / `barca run --json`, and their `--dry-run --json`: `"sinks_mode":
  {"mode": "off"}` or `{"mode": "local", "dir": "/work/proj/out/experiment"}` (`dir` is
  absolute); absent for a run that writes sinks as declared. `sinks` (what is owed) keeps its
  meaning: under `local:<dir>` it counts a sink that could not be written under `<dir>`.
- `barca history` prints `sinks off` or `sinks redirected to <dir>/` under the run's row, and
  `barca history --json` and `barca history RUN_ID --json` carry the same `sinks_mode` on the
  run. `barca sql` has it as the `sinks_mode` column of `barca.runs` (a struct of `mode` and
  `dir`, null for a run that wrote its sinks as declared).
- `barca status`: the declared sinks of what such a run computed are owed, as above. When the
  environment itself has a mode (`BARCA_SINKS` is set, or barca.toml sets it for the
  environment), status classifies against the sinks that environment's runs write: nothing
  is owed for a destination they never write, the JSON has `sinks_mode`, and the table ends
  with `Sinks: off in this environment ...`.

**Reading a sink's file from the pipeline.** barca does not see a path that user code opens:
a sensor that watches `s3://bucket/exports/report.json`, or a step that reads it, names it in
its own code, and still reads the declared destination in a run with `--sinks`. Ask for the
path instead of repeating it:

```python
import os

import barca
from barca import asset, sensor, sink


@asset()
def report() -> dict:
    return {"n": 1}
sink("exports/report.json", asset=report)


@sensor()
def report_file():
    path = barca.sink_path("exports/report.json")
    return {"path": path, "there": path is not None and os.path.exists(path)}
```

`barca.sink_path(declared)` (experimental) returns where this run writes the sink declared at
`declared`: the path itself in a run that writes sinks as declared (and outside a run), the
path under `<dir>` with `--sinks local:<dir>`, and `None` with `--sinks off`. It works in a
step and in a sensor. It maps the string it is given: pass what `sink(...)` declares. For a
partitioned asset's file sink add the key yourself, as barca does (`out_region_emea.parquet`).
It does not make the reader depend on the sink: a reader that is cached stays cached when the
file changes, and a sink is published after its step, so a step that must see the data takes
the asset as an input.

**Limits.**

- **Servers.** A request to a server does not carry the mode: a `barca serve` follows its
  own `BARCA_SINKS` and barca.toml for every run it starts, scheduled ones included, says so
  when it starts (`[barca] sinks: off for every run of this server (BARCA_SINKS); ...`),
  reports it as `sinks_mode` of `GET /health`, and then answers no `get` from the cache
  alone, so that `<dir>` is filled. What this machine sets is compared with it before a
  `get` or `run` is sent to a server (`--server`, or this project's own `barca serve`):
  - This machine sets nothing (no flag, no `BARCA_SINKS`, no `sinks` for the server's
    environment in the barca.toml here): the run takes the server's mode, and says which on
    stderr and in `sinks_mode`.
  - This machine sets the mode the server runs with: the run is sent. A relative
    `local:<dir>` is under each side's own project root, so `sinks = "local:out/x"` in the
    barca.toml of two checkouts agrees.
  - This machine sets another one, `declared` included: a usage error (exit 2) that names
    both, and nothing is sent. `sinks are off on this machine (--sinks off) and as declared
    on the barca server at ...`. Give the server the same setting and restart it, leave the
    setting out here, or run here with `--local`. A server before 0.64.0 reports no mode and
    is taken to write sinks as declared.
  - **A server reads its configuration when it starts.** `sinks` written to its barca.toml
    afterwards is not applied to a running server, and is not ignored either: before each
    run, scheduled ones included, and each dry run, the server reads the setting again, and
    when it is no longer the one it started with (or barca.toml cannot be read) it starts no
    run. The run fails with `this barca server started with sinks ... and its settings now
    say ...; ... it starts no run until it is restarted`. Restart `barca serve`, with or
    without `--watch`, or put the setting back. A command in the server's own project is
    refused earlier, by the comparison above.
- Only `sink` is covered. What a step writes itself (a file it opens, an API it calls) is
  not a sink, and runs as written.
- The record of what `<dir>` holds is this machine's, like that of any local sink.

## Dataset sinks

A sink path ending in `/` is a **dataset sink**: a Hive-partitioned dataset with one directory
level per partition dimension of the asset, in the order `partitions=` declares them. Nothing
is repeated in the sink:

```python
import pandas as pd
from barca import asset, partitions, sink


@asset(partitions={"retailer": partitions(["r1", "r2"])})
def scored(retailer: str) -> pd.DataFrame:
    return pd.DataFrame({
        "order_date": ["2026-10-21", "2026-10-22", "2026-10-22"],
        "amount": [1.0, 2.0, 3.0],
    })
sink("./exports/scored/", partition_by=["order_date"], asset=scored)
```

```
exports/scored/_barca_sink.json
exports/scored/retailer=r1/order_date=2026-10-21/part-0.parquet
exports/scored/retailer=r1/order_date=2026-10-22/part-0.parquet
exports/scored/retailer=r2/order_date=2026-10-21/part-0.parquet
exports/scored/retailer=r2/order_date=2026-10-22/part-0.parquet
```

Read it as one table, with the partition values recovered from the path:

```sql
select retailer, order_date, sum(amount)
from read_parquet('exports/scored/**/*.parquet', hive_partitioning = true)
group by all
```

- `partition_by=["col", ...]` adds levels from columns of the returned table, after the asset's
  own dimensions. On an unpartitioned asset it is the only partitioning
  (`orders/order_date=2026-10-22/part-0.parquet`); without it an unpartitioned asset writes
  `orders/part-0.parquet`.
- `rows_per_file=N` caps the rows of each parquet file (`part-0`, `part-1`, ...).
- The format is parquet (zstd) for a table, unless `serializer="csv"` or `serializer="json"`.
  csv and json write one file per partition; `rows_per_file=` applies to parquet only. json is
  written as JSON Lines (`part-0.jsonl`, one object per row; read it with
  `read_json('exports/scored/**/*.jsonl', hive_partitioning = true)`). A value that is not a
  table is written as one JSON document, `part-0.jsonl`, and takes neither `partition_by=` nor
  `rows_per_file=`.
- Partition columns live in the path and are left out of the files, as Hive does. A column of
  the returned table named like one of the asset's dimensions is left out too: the path carries
  the key.
- Values are encoded as pyarrow encodes them: `a b` is `a%20b`, `x/y` is `x%2Fy`, and a null or
  empty value is `__HIVE_DEFAULT_PARTITION__`. DuckDB and pyarrow decode them.

**Who writes.** The writer of the returned value writes the files, and every writer produces
the same layout and file names:

| The asset returns | Writer |
|---|---|
| a DuckDB relation (including one from `barca.duckdb_connection()`) | DuckDB (`COPY ... PARTITION_BY`), streaming: nothing is loaded into Python. With `rows_per_file=` or json, DuckDB's COPY cannot do it, so the relation is streamed in Arrow batches to pyarrow's writer. |
| a polars `DataFrame` or `LazyFrame` | polars (`sink_parquet` / `sink_csv` with `pl.PartitionBy`; a polars without `PartitionBy`, and json, go through Arrow) |
| a pandas `DataFrame` or Arrow table | `pyarrow.dataset.write_dataset`, Hive flavor |

**How a key is written.**

- *Only when the key runs, or its run hash changed.* A cached key writes nothing, unless its
  directory holds another run hash's output ("Cache hits" above). A key whose inputs changed
  rewrites its own directory and no other: one sensor key per retailer re-runs, and so
  rewrites, only the retailers whose version changed.
- *Staged, then swapped.* The writer writes the key into a staging directory next to the
  prefix (`.<name>.barca-staging/`); for `s3://`, `gs://` and `abfs://` the staging is local
  (`.barca/staging/`) and barca uploads with the store's fsspec credentials. On a local disk
  the key's directory is then swapped in with one rename (an atomic exchange of the two
  directories on Linux; elsewhere the old directory is renamed aside first, so for that
  instant the key is missing, never mixed), and the old files are deleted. A crash before the
  swap leaves the old key as it was; the next write removes what the crashed one staged. On an
  object store, which has no renames, the new files are uploaded first (each object is
  replaced whole) and the key's old files that the new write does not have are deleted after:
  a reader listing the key during the upload can see some new files and some old ones.
- *Upstream omissions keep published keys.* A `partitions_from` key that disappears leaves
  its cached result and dataset directory in place. Remove the files explicitly if you
  no longer want them. Removing a key from a fully static list in source still deletes
  its directory after the steps have run: `[barca] dataset sink exports/scored/: deleted 1 key
  its asset no longer has`. An unpartitioned asset's dataset is replaced whole, so a
  `partition_by` value that is gone disappears with the write. A run narrowed with
  `--partition` does not know every key and deletes nothing. If the deletion fails, the run
  prints a `[barca] warning:` line and still succeeds: its steps did.
- *The sink owns its prefix.* The first write puts `_barca_sink.json` at the prefix: the asset
  that owns it, the dimensions, `partition_by` and the format. Barca refuses to write into a
  prefix that holds files without that marker (`the dataset prefix exports/scored/ holds files
  barca did not write`), or whose marker names another asset: two assets cannot share a
  prefix. Point the sink at a new prefix, or empty the old one. Files whose names start with
  `.` are not counted.
- barca does not use DuckDB's `OVERWRITE`, which clears the whole target first.

**Size warnings.** A write that creates more than 1,000 directories, or at least 100 files
averaging under 1 MB, prints a warning, since many small files are slow to read:

```
[barca] warning: sink out/by_id/: one write created 1001 directories (partition_by=[id]). ...
```

The asset's own cached parquet copy is still written alongside the dataset, so a large output is
written twice. Writing straight to the store (DuckDB `httpfs`, without local staging) is not
done.

## How to choose partition columns

Partition by what readers filter on. A reader that asks for `order_date = '2026-10-22'` opens
only that directory; a column nobody filters on only adds directories.

- **Coarse to fine.** List the columns from the one with the fewest values to the most:
  `partition_by=["region", "order_date"]`, not the other way round. The asset's own dimensions
  come first, so they should be the coarsest split (a retailer, a tenant), with a finer
  `partition_by` below.
- **Cardinality.** Each distinct value is a directory, and each combination of values is a
  file. A column with thousands of values (an id, a timestamp) makes thousands of tiny files;
  partition by a coarser derived column instead (the date of a timestamp, the month of a date,
  a bucket of an id) and keep the fine column in the files.
- **File size.** Aim for files of tens to hundreds of MB. Fewer, larger files read faster than
  many small ones; the size warning fires below about 1 MB. Raise `rows_per_file=` (or drop a
  level) if files are small; set it if one partition would be one huge file.
- **Path types.** Values travel as directory names, so readers infer their type: `2026-10-22`
  reads back as a date and `7` as an integer in DuckDB. Use strings, integers and dates;
  floats and timestamps make awkward, lossy names. A null becomes
  `__HIVE_DEFAULT_PARTITION__`.

## Write-only destinations

When a remote object cannot be read because access is denied or reads are
unsupported, Barca can compare staged bytes with the digest of its last
confirmed upload in `.barca/publications`. A failed upload supplies no receipt.
Receipts are local to this project and cannot detect a change made by another
writer. Give Barca read access for direct comparison.

See also: [Output Formats and Types](/reference/types/), [Partitions](/reference/partitions/).

---

*The same text is in your terminal: `barca docs sinks`.*
