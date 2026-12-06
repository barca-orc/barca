# Benchmark history

Earlier measurement passes, newest first, as they were written. They were taken on different
machines, loads and barca versions; each section says which. The current number for every
benchmark is in [RESULTS.md](RESULTS.md), which also says which of the sections below it
re-measured and which it did not. Absolute times from different machines are not comparable;
within one pass, the ratios between frameworks are.

Passes: 2026-12-05 (0.58.1: `barca sql`, a failing query, a listing and a file of statements (#1220));
2026-12-03 (after 0.54.0: the coordinator's peak on a trivial run (#1231); 0.54.0: `barca sql` start-up on a wide project (#1220), the end of a run
with a store (#1192, #1160); before #1217: cold status read over a large partition domain (#656),
batched-step bookkeeping per key (#1192), coordinator memory on a cold full-domain run (#655));
2026-11-04 (0.39.4 fixed cost per run, incremental budgets, partition sort); 2026-10-28;
2026-10-25 (framework cold and warm updates, bounded coordinator overhead); 2026-10-24
(incremental DAG planning, batched partitions); 2026-10-23 (early cutoff, bounded server run
records); 2026-10-22 (keyed sources, server read routes); 2026-10-21 (framework comparison:
barca 0.28.0, Dagster 1.13.26, Prefect 3.9.0, Airflow 3.3.2, #65); 2026-07-20, 2026-07-17 and
2026-07-16 (Docker harness and standardized re-runs); June 2026 (Apple Silicon).

## Coordinator peak on a trivial run: where 19 MiB was (2026-12-03, #1231)

The CI gate's coordinator peak (`scripts/perf-gate.py`: the trivial pipeline, and
`incremental_dag/bench.py` at 5,000 keys) had grown to 19,200-19,800 KiB against a limit of
19,531. Measured here with the gate's own commands on `fast` profile wheels
(`maturin develop --uv --profile fast --extras test`) of four commits and of the change.
Machine: Ryzen AI MAX+ 395, Linux 7.2, 32 CPUs; other agents were building throughout, the
1-minute load average was 22-35 for every row. The peak is `VmHWM` as `BARCA_TRACE_TIMING`
prints it; ranges are minimum to maximum, with the median between.

| Build | Trivial pipeline, 30-45 runs (KiB) | Warm one-key run, 6-9 runs (KiB) | Relocations | `.text` |
|---|---|---|---:|---:|
| 0.39.4 (`9b6d76d3`, the 2026-11-04 reference) | 15,972 / 16,196 / 16,332 | 16,256 / 16,422 / 16,784 | 70,105 | 14.7 MB |
| 0.53.0 (`e6127ded`) | 18,036 / 18,324 / 18,676 | 18,684 / 18,824 / 19,528 | 88,601 | 20.3 MB |
| dependency update (`bdfa0db1`, #1224) | 18,352 / 18,552 / 18,800 | 19,152 / 19,266 / 19,332 | 88,341 | 20.3 MB |
| main before the change (`7c26a83f`) | 18,460 / 18,728 / 19,004 | 19,124 / 19,370 / 19,924 | 88,852 | 20.4 MB |
| the change | 16,884 / 17,036 / 17,224 | 17,424 / 17,676 / 18,196 | 60,560 | 20.4 MB |

Three more runs of the whole gate on the change gave 17,216-17,352 KiB (trivial) and
17,644-18,324 KiB (incremental). The published 0.53.0 wheel (release profile, whole-program
LTO) measures 15,724 / 16,128 / 16,476 and 16,672 / 16,718 / 17,072: the `fast` wheel the gate
runs is about 2 MB above what ships. 0.9 MB of that is a table of 29,000 relocated addresses
that calls between crates go through without LTO, and 0.8 MB is more of its larger code
being resident.

What the peak is made of, from `/proc/self/smaps` of the coordinator as it exits (a preloaded
library copies it; medians of 15 trivial runs, KiB):

| Resident | 0.39.4 | 0.53.0 | #1224 | main | the change |
|---|---:|---:|---:|---:|---:|
| the binary's code (`r-xp`) | 8,464 | 10,076 | 10,520 | 10,576 | 10,552 |
| the binary's read-only data: relocation records, relocated tables, constants (`r--p`) | 4,204 | 5,020 | 5,088 | 5,036 | 3,592 |
| heap (`[heap]` and anonymous) | 564 | 812 | 812 | 800 | 800 |
| libc, libm, libgcc and the loader | 2,836 | 2,832 | 2,832 | 2,820 | 2,732 |

- **The heap is 640 KiB** and did not move with #1224. Nothing a trivial run allocates is
  the problem.
- **#1224 added no size.** Every section of the binary is within 12 KiB of 0.53.0's (`.text`
  +7 KiB, the total 36 KiB smaller). What moved is which pages of the code are resident:
  the kernel maps the pages around each one a run touches (whole runs of the page cache: the
  10 MB resident is 26-28 contiguous ranges), so a build that lays the same functions out in
  another order has another peak. By crate, from the resident pages: `toml_edit` and `winnow`
  (231 KiB resident) became `toml` and `toml_parser` (161 KiB); `tokio` +68, `core` and
  `alloc` +114, `notify`, `ring`, `axum` and `hyper` +129 between them, none of which a
  `barca get` calls. That is +130 to +440 KiB between samples of the same two binaries; no
  crate or feature accounts for it, and nothing was there to remove.
- **0.39.4 to 0.53.0 is the binary growing**: 5.7 MB more code, of which 1.6 MB more is
  resident, 18,500 more relocations (0.44 MB of records, 0.25 MB of tables), 0.25 MB of heap.
- **What could be removed: chrono-tz.** A linker map of main gives `.data.rel.ro` by crate:
  1,030,776 of its 1,588,656 bytes are chrono-tz's tables, one 32-byte entry holding a pointer
  for each transition of each zone. The dynamic loader relocates every one of them at startup
  in every `barca` process (pages written, so private memory) and reads a 24-byte record to do
  each: the change has 28,292 fewer of the binary's 88,852 relocations, 1.0 MB less written and
  0.68 MB less read, for a table only `barca serve --timezone <name>` looks at. The change reads named zones from jiff's
  bundled database instead (compiled zone files as one byte string, 19 KiB of relocated
  names). In the published LTO wheel (43,665 relocations) the same tables are about two
  thirds of them.

Left as it is: 1.4 MB of relocation records stay resident after the loader has read them
(giving them back with `madvise` at the start of `main` measured 2.0 MB less on main; it is a
startup hack this change does not take); a non-PIE binary would have neither records nor
relocated tables (2.2 MB of the sections after this change; not built or measured), at the
cost of address-space randomisation of the executable, which is not a trade to make for a
gate; and RELR packing of the records needs glibc 2.36, which the manylinux wheels (glibc
2.17) cannot assume.

## `barca sql`: a failing query, a listing, a file of statements (2026-12-05, #1220)

The fixture of the section below (`benchmarks/sql_startup/`, parquet keys: 841 nodes, 200 of
them partitioned at 1,400 keys each, every result cached), generated and filled again on the
same machine (Ryzen AI MAX+ 395, 32 threads, Linux 7.2, btrfs on NVMe, Python 3.14, duckdb
2.0.1). "0.57.0" and "after" are both `fast` profile builds (`maturin develop --profile
fast`), of main at `49c49479` and of this change. Other agents were building throughout: the
1-minute load average was 22 to 41 during the 0.57.0 column and 12 to 33 during the other.
Each call is a fresh process; wall seconds, with the user and system CPU of the whole process
tree in brackets; the median of 5 calls, of 3 for the rows from `show tables` down.
`bench.py scratch/sqlproj --runs 5 --slow-runs 3 --file`.

| | 0.57.0 | after |
|---|---:|---:|
| `select count(*) from big` | 0.23 (0.18 + 0.05) | 0.16 (0.13 + 0.04) |
| `count(*)` over one partitioned view, 1,400 keys | 1.10 (0.93 + 0.30) | 0.73 (0.66 + 0.18) |
| one json asset below all 200 partitioned assets | 1.33 (1.11 + 0.22) | 0.84 (0.68 + 0.17) |
| join of the table and a partitioned view | 0.61 (0.68 + 0.20) | 0.75 (0.82 + 0.24) |
| `select count(*) from barca.runs` | 0.24 (0.16 + 0.10) | 0.26 (0.15 + 0.12) |
| `select 1` | 0.13 (0.12 + 0.03) | 0.14 (0.11 + 0.04) |
| `show tables` | 66.70 (51.37 + 10.69) | 3.97 (3.35 + 0.65) |
| `select count(*) from information_schema.columns` | not measured | 3.85 (3.33 + 0.57) |
| `select count(*) from query_table('big')` (a table named at run time) | not measured | 43.38 (37.88 + 5.49) |
| `select * from bigg` (an unknown view, exit 2) | 81.26 (61.85 + 9.85) | 0.14 (0.11 + 0.04) |
| `select nope from big` (a SQL error, exit 2) | not measured | 0.16 (0.13 + 0.05) |
| the first six queries as one `barca sql -f` call | no `-f` | 1.88 (1.79 + 0.50) |

The first six rows did not change: their differences are the load. The six calls of the
"after" column add up to 2.88 s; as one file they take 1.88 s, since the project is read and
the process, Python and DuckDB are started once.

- **A query that fails is not run again.** Until now its error was produced by a second run
  over every view, to list the views that can be read: 280,000 files opened to say that
  `bigg` is not a view. The error is now the one DuckDB gave over the views the query names,
  and it lists the project's nodes by name, from the source files that were read already.
  Which of them have a view takes every node's status (the 3 s below), which an error does
  not pay for; `barca sql "show tables"` lists them.
- **`show tables` and the catalog open one file per view.** A query that can only list the
  views (`show`, a bare `describe`, `information_schema`, `duckdb_*`, `pg_*`, `sqlite_*`) is
  given a partitioned view it does not name with one of its keys' files: one file opened
  per view where it was 280,000, and those 280,000 paths are no longer sent to the helper.
  What is left (`BARCA_TRACE_TIMING=1`, one call): 0.02 s reading the project, 3.1 s deciding every
  node and which result each view reads (the cache verdicts and partition membership of
  280,000 keys, then one metadata query per partitioned node), 0.7 s for Python, DuckDB, the
  views and the query. The first of those is what `barca status` costs on this project.
- **A query that can read a view it does not name still opens everything** (`query(...)`,
  `query_table(...)`, `pragma`, `call`, `export`, `attach`, the word `database`): 43 s here.
  It is the one case left of what every call cost before 0.54.0.

## `barca sql` start-up on a wide project (2026-12-03, #1220)

`benchmarks/sql_startup/`: 841 nodes in one file, 200 of them partitioned at 1,400 keys each
(ten chains of 20 under a list asset that returns the keys, one row per key), ten `collect`
fan-ins, 620 unpartitioned json assets in layers over them and one 150,000-row parquet table,
every result cached (280,641 steps, a 313 MB metadata DB with parquet keys). AMD Ryzen AI Max+ 395 (32 threads),
62 GiB, Linux 7.2, btrfs on NVMe, Python 3.14, duckdb 2.0.1. Other agents were building on the
machine throughout (1-minute load average 12 to 87), so times of the same call vary by a
factor of two; the change is two orders of magnitude. "0.53.0" is the released wheel (fat
LTO), "after" this change in the `fast` profile (no LTO). Each call is a fresh process; wall
seconds, with the user and system CPU of the whole process tree in brackets; "after" is the
median of 5, "0.53.0" one call.

**Where a call went on 0.53.0** (`BARCA_TRACE_TIMING=1`, and the helper's request replayed
under a timer; `select count(*) from big`, the json fixture, 81 to 120 s a call):

| part | time |
|---|---:|
| reading and parsing the project, building the graph | 0.02 to 0.06 s |
| cache verdicts and partition membership of all 841 nodes (280,000 keys) | 2.8 to 4.5 s |
| each node's history, store check | 0.1 s |
| which result each view reads (one metadata query per partitioned node) | 0.9 s |
| starting Python, importing DuckDB | 0.2 s |
| parsing the request (65 MB: 280,000 file paths) | 0.4 s |
| creating the 200 partitioned views (280,000 files opened, twice each) | 95 s |
| creating the 641 unpartitioned views | 1.3 s |
| the query | 0.3 s |

No time went to resolving partition domains in a subprocess (the keys come from cached
results here), and opening the metadata DB did not show in the trace. With parquet keys the views take about
half as long to create, which is the 50 to 60 s of the first column below; the reporter's
18 s is the same shape on a quieter machine.

| parquet keys | 0.53.0 | after |
|---|---:|---:|
| `select count(*) from big` (the issue's query) | 50.8 (41.8 + 6.8) | 0.24 (0.16 + 0.06) |
| `count(*)` over one partitioned view, 1,400 keys, 20 deep in its chain | 46.5 (40.3 + 6.0) | 1.09 (0.93 + 0.25) |
| one json asset below all 200 partitioned assets | 52.0 (41.3 + 6.8) | 1.56 (1.18 + 0.42) |
| join of the table and a partitioned view | 61.9 (45.4 + 8.0) | 1.35 (1.02 + 0.45) |
| `select count(*) from barca.runs` | 92.9 (55.8 + 10.2) | 0.43 (0.25 + 0.18) |
| `select 1` | 62.7 (44.7 + 8.0) | 0.18 (0.15 + 0.04) |
| `show tables` | 117.0 (71.8 + 12.0) | 62.1 (45.8 + 9.9) |
| an unknown view (exit 2) | 175.0 (76.9 + 16.6) | 41.3 (35.6 + 5.7) |

With json keys, after: 0.29, 1.27, 1.47, 1.00, 0.43 and 0.25 s for the first six, 426 s for
`show tables` and 129 s for the unknown view (load average 50 to 88 during those two).

A query is now answered from the views it names: their nodes' upstream cones are decided
(as `barca status NODE`), and DuckDB is given those views alone. What is left of a call over
a partitioned view is DuckDB opening its 1,400 files (0.6 s) and the verdicts of the 20
partitioned assets of its chain (0.4 to 1.0 s); for a view below all 200 partitioned assets,
their verdicts (1.1 s). Nothing is kept between calls.

Not changed, and as slow as every call was: a query that can list the views (`show tables`,
the catalog), and a query that fails, which is run again over every view so that the error
lists the views that can be read. The last two rows differ between the columns by the
machine's load, not by the code. A query over `barca.nodes` or `barca.schedules` still
decides every node (`select count(*) from barca.nodes`: 4.8 s, 3.0 s of it the verdicts) but
no longer opens the views. Not measured: a quiet machine, a release build of this change, a remote
store, a server (`GET /sql/views` still resolves every view; the helper on the client is
given the named ones).

## The end of a run with a store (2026-12-03, #1192, #1160)

What a run spends after its last step: waiting for the store to confirm uploads
(`publish_seconds` of the run JSON's `timings`), recording (`record_seconds`) and the metadata
backup (`backup_seconds`). `benchmarks/end_of_run/bench.py` against `s3_stub.py`, an S3
stand-in on the same machine that answers each request after a fixed delay. AMD Ryzen AI Max+
395 (32 threads), 62 GiB, Linux 7.2, btrfs. Other agents were building and testing on the
machine throughout (1-minute load average 10 to 110), so absolute times are not comparable with
other passes and vary between rounds; each round ran main and then this change, one run each,
from scratch. Both binaries are the `fast` profile; "main" is bdfa0db1 (0.53.0) with its own
`python/barca`, "after" is this change. Pool of 4 workers.

**Not measured:** a real object store (the stand-in answers after the same delay whatever the
load: no throttling, no TLS, no network), a metadata database of several GB, and Azure or GCS
(the connection pool applies to S3; the 64 at once and the extra processes to all three).

Many small artifacts (2 batched steps, one JSON artifact of about 40 bytes per key):

| after the last step, seconds | main | after |
|---|---:|---:|
| 40,000 artifacts, 20 ms per request, 3 rounds: waiting for uploads | 85 / 80 / 170 | 15 / 11 / 16 |
| recording | 45 / 41 / 395 | 0.7 / 0.6 / 0.6 |
| backup (17 MB database) | 1.3 / 1.5 / 7.3 | 1.3 / 1.5 / 1.3 |
| total | 131 / 123 / 573 | 17 / 13 / 18 |
| 10,000 artifacts, 100 ms per request, 2 rounds: waiting for uploads | 106 / 102 | 3.7 / 5.5 |
| recording | 0.5 / 0.4 | 0.1 / 0.1 |
| total | 109 / 105 | 5.2 / 7.2 |
| most requests in flight at the server (20 ms / 100 ms) | 16 to 18 / 14 | 170 to 248 / 251 to 257 |

What limited it on main:

- Uploads: 10 PutObject requests in flight (16 threads behind the S3 client's pool of 10
  connections; the server's count above includes the backup's requests), so the rate was 10
  divided by the response time: about 95 a second at 100 ms, 450 at 20 ms. With no delay at
  all one helper process sends 600 to 950 a second, most of its time spent signing requests.
  After: 64 in flight per process and up to 4 processes when a backlog builds.
- Recording: every statement that settles a confirmed upload committed on its own, during
  the run and again for every receipt at its end (the third round's 395 s is that many
  commits while another build was writing to the same disk). After: one transaction per
  batch, and the end settles only what the recorder had not written.

A large metadata database in a run long enough for checkpoints (1 GB of unrelated rows added to
the metadata DB before the run, 4,000 artifacts, each call of a step sleeps 6 s so the steps
take 61 s, `BARCA_BACKUP_INTERVAL=15s`, the server's uplink limited to 50 MB/s, 20 ms per
request), 3 rounds:

| seconds | main | after |
|---|---:|---:|
| backup at the end | 28.8 / 26.7 / 32.2 | 4.5 / 10.2 / 6.6 |
| total after the last step | 29.9 / 27.5 / 35.4 | 8.5 / 11.0 / 7.2 |
| wall | 92 / 89 / 97 | 69 / 72 / 68 |
| sent by the backup at the end | 1,006 MB (the whole database) | 2.3 to 2.8 MB of changed pages |
| backups in the store | 1 | 3 (a whole copy sent during the run, two of changed pages) |

On main no checkpoint reached the store: a whole copy of 1 GB takes 20 s to send at this rate,
each checkpoint had 10 s for its copy and its upload, and the next one started again from a
whole copy. After, the checkpoint's upload runs beside the run for as long as it takes and
later backups send the pages changed since it. What remains at the end is local: the copy of
the database, its hash and the comparison of its pages, 4 to 10 s for 1 GB here.

## Cold status read over a large partition domain (2026-12-03, #656)

The first `GET /state`, `GET /nodes` and `barca status` on the three-node chain of
`benchmarks/partition_audit/compact_inspection.py` (a sensor and two partitioned assets), seeded
at 200,000 and 50,000 keys. Apple M4 Max (16 cores), 64 GiB, macOS 26.2, APFS. Other agents
were building on the machine throughout: the 1-minute load average was 17 to 65, and one
`stat` of an artifact took 100 to 500 µs (200,000 of them on one thread: 43 s; on 16: 4.7 s).
Absolute times are not comparable with other passes; each pair below ran back to back,
alternating. Both binaries are the `fast` profile (release `opt-level`, no fat LTO): "main" is
4cfc75a1, "after" is this change. Server memory is `ri_lifetime_max_phys_footprint`
(`benchmarks/partition_audit/process_memory.py`, macOS's closest equivalent of Linux
`VmHWM`), the CLI's `/usr/bin/time -l` peak footprint.

Where the cold read went on main (`sample`, `BARCA_TRACE_TIMING=1`): checking that each key's
selected artifact is a file, one `stat` per key on one thread, was 83 of 107 s of a
`barca status`; the rest was SQLite reads (ages, histories). Memory was already bounded:
0.50.0's validated evidence (#1174) replaced the full-domain expansion that took 1.2 to 2.1 GiB
in the October measurements, so the peak was 55 to 104 MB on main here.

| 200,000 keys | main | after |
|---|---:|---:|
| `barca status --json`, artifact check (3 pairs) | 277 / 517 / 165 s | 18 / 24 / 60 s |
| `barca status --json`, wall | 363 / 554 / 200 s | 23 / 40 / 87 s |
| `barca status --json`, peak footprint | 76 / 75 / 75 MB | 52 / 52 / 52 MB |
| Cold `GET /state` (`recheck_inspection.py`) | 94.6 s; twice over the 180 s client timeout | 90.5 / 29.3 s |
| Cold `GET /nodes?sample=0` | 158.9 s | 95.3 / 45.1 s |
| Server peak through both | 104 MB | 97 / 126 MB |
| Slowest `GET /health` during them | 58 ms | 58 / 450 ms |

| 50,000 keys, server (5 pairs) | main | after |
|---|---:|---:|
| Cold `GET /state` | 24.1 to 53.2 s | 3.0 to 8.6 s |
| Cold `GET /nodes?sample=0` (right after it) | 23.1 to 80.1 s | 0.29 to 5.4 s |
| Server peak through both | 55 to 58 MB | 54 to 91 MB |
| First `GET /state` after an unchanged `barca get` | 1.0 s | 0.03 to 0.08 s |
| Slowest `GET /health` | 62 to 93 ms | 50 to 71 ms |

The artifact check runs each page of 1,024 keys on up to 16 threads; the CLI's peak fell by a
third because a partitioned node's value changes are kept once per second they were recorded in
rather than once per key. The server's peak moved by as much between runs of one binary as
between the binaries: with the thread count forced to 1, 4 and 16, one binary peaked at 55 to
77 MB over six runs, so no change in server memory is claimed. A cold `GET /nodes` within five
seconds of a cold `GET /state` reuses its availability check, which the faster check now
reaches; on main the first read outlasted those five seconds.

Not met: a cold read at 200,000 keys still makes 400,000 `stat` calls and, on this machine
under this load, takes tens of seconds, not one. Not measured: a quiet machine, Linux, a
release (fat LTO) build.

## Batched-step bookkeeping per key (#1192, 2026-12-03)

Apple silicon, 16 cores, macOS (APFS), duckdb 2.0.1, Python 3.14; the machine was shared and
loaded (load average 17-26, another barca run saturating the disk), so only interleaved
comparisons and counted operations are reported. `benchmarks/batched_bookkeeping/`.

**Where a key's time goes (before).** `bench.py`, one worker, 4,000 keys in calls of 1,000, a
16-column relation, 8 rows a key, 800 keys empty, median of 3 at the quietest point of the day:

| ms per key | relation | dict of tiny values |
|---|---|---|
| split (DuckDB's partitioned copy) | 1.06 (copy 1.02) | 0.00 |
| write | 1.17 | 0.70 |
| outside the worker (coordinator, start, recording) | 0.44 | 0.25 |
| of which metadata recording | 0.17 | 0.14 |

- The write is filesystem metadata, not Python: in a profile of `write_keys` (`write_ab.py`
  under cProfile) the per-key `os.replace` onto the artifact path, the `mkstemp` beside it and
  the rename of the split's file onto that temp file were most of it; the footer read is
  0.035 ms and the result message 0.035 ms. A dict value pays the same temp file and rename.
- The coordinator's cost per finished key, from 500 to 8,000 keys (dict): about 0.1 ms, plus
  0.17 ms of recording that partly overlaps the worker. The reporter's 700 keys a second is
  the worker's write, not the coordinator.
- The split's copy is DuckDB writing a directory and a file per key: Python creating a
  directory and a 3 KB file per key costs 0.6 ms here. Dropping the `ORDER BY dims` feeding
  the writer, or the writer's own `ORDER_BY`, kept the bytes identical in this shape but gave
  no difference above the noise; `threads=1` looked faster but would slow a relation whose
  query runs in that copy. None of them was kept.

**Before and after** (`write_ab.py`, the same 1,000-key call in-process, main's package and
this branch's alternated three times, best of 15 runs each):

| | main | this branch |
|---|---|---|
| write, ms per key | 1.21 | 0.63 |
| filesystem operations per key in the write | rename 1, replace 1, open 2.4, stat 4.0, mkdir 1, copy 0.2 | replace 1, open 1.2, stat 2.6, mkdir 1, copy 0.2 |
| every key's recorded (path, hash, size, rows) | `28eeb113576b2c97` | `28eeb113576b2c97` |

The target was half the non-compute time per key; the write is halved, the split is not
(its spread across the six runs, 0.57-1.24 ms, is the machine), so the two together are
about 30% lower. End-to-end `bench.py` medians taken the same afternoon varied 4-12x between
samples of the same code and are not reported. On Linux a rename is far cheaper than on APFS,
so the saving there is smaller in milliseconds; the count of operations is what changed.

## Coordinator memory on a cold full-domain run (2026-12-03, #655)

The reproduction of #655: a sensor returning N keys and two `batch=1000` assets over them
(`benchmarks/batched_partitions/bench.py`'s `pipeline("1000")`, as `incremental_dag`'s `seed`
case builds it), 2N + 1 steps, every one computed (a fresh `.barca/`). Then the same command
again, with nothing to do (warm). Machine: Apple M-series (macOS 26.2, arm64), release builds
(`maturin develop --release`) of main at `9d4b4063` (before) and of the change (after), pool
size 16. Other agents were building on the machine throughout; the 1-minute load average was
16-20 for every row below, and runs of the two builds were interleaved.

Two measures of the coordinator, never of its Python workers:

- **Heap**: the peak of live Rust allocations, counted by a global allocator wrapped around
  `System` in a throwaway build of each side (not part of the change). Exact, and what the
  issue's dhat profile measured; it misses memory C code allocates itself (libSQL).
- **Resident**: the process's own `RUSAGE_SELF` peak, as `BARCA_TRACE_TIMING`'s `coordinator
  resources peak_kib` prints it (equal to `/usr/bin/time -l` here). On macOS it counts freed
  pages the allocator keeps as well as live ones.

| Keys | Steps | Heap before | Heap after | Resident before | Resident after | Cold wall before | Cold wall after |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 20,001 | 172-176 MB | 97.5-98.0 MB | 290-296 MB | 213-237 MB | 5.9-6.6 s | 5.6-6.7 s |
| 20,000 | 40,001 | 313-323 MB | 188-190 MB | 464-525 MB | 422-438 MB | 18.0-18.1 s | 14.3-17.1 s |

Per step that is 8.4 KB of heap before and 4.6 KB after at 10,000 keys, and 7.7 KB and 4.5 KB
at 20,000 (the warm run's 5 and 10 MB subtracted). The warm run is unchanged: 0.08-0.33 s,
35 and 40 MB resident, 5 and 10 MB of heap, before and after. Wall times are ranges of three
(10,000) and two (20,000) runs per build on a loaded machine; they show no regression, and no
gain either.

What went (dhat, 10,000 keys, the issue's profile before): one `NodeSpec` per step shared by
its keys instead of the function, file, kind, limits and types copied into every key's item;
a key's keyword arguments and its dict-source input made from its key at dispatch; items
boxed, so the item table's buckets hold a pointer and not 500 bytes; each finished step's
result kept as the typed `ArtifactRef` (496 bytes and three allocations) instead of a JSON
object of about 1.4 KB and 17 allocations, and `batch_phases` boxed in it; a batch's result
receipts kept as SHA-256 digests instead of JSON values, and the journal's read buffer given
back after each read; the coordinator dropped before a phase's outputs are merged, and the
merge moves them instead of copying.

What is left (dhat of the change, 10,000 keys: 98.7 MB in 735k blocks at the peak, which is
now at the end of the execution phase, as the phase's outputs are collected): two copies of
every key's `PartitionKey`, each a one-entry `BTreeMap` whose leaf node is 544 bytes (the
coordinator's `StepId` per item and the decided plan's keys, 10.6 MB each, 21% of the peak);
the boxed items (7.8 MB, about 390 bytes each); the recorded artifacts (7.3 MB, about 370
bytes each); each worker connection's frame buffer, at most 1 MB by design (6.4 MB for 11
connections); and the run's own per-key result maps as the phase's outputs are collected into
them (about 10 MB). Sharing the keys between the plan and the coordinator needs `StepId` and
`PartitionKey` to share them, a change across the model (57 places in 29 files).

Resident memory falls less than the heap because its peak has moved. Sampled every 100 ms at
20,000 keys, the resident high-water mark is about 259-285 MB while the steps run (heap
180-195 MB), then climbs to 377-432 MB in the second after the phase ends, while the run's
results are collected and written (`persist_run`, 7 s here) and `.barca/` is measured, with
the Rust heap at 43-91 MB. libSQL keeps its default 2 MB page cache per connection, so this
is most likely the allocator keeping the pages the coordinator's state freed while the
result maps and the terminal write allocate new ones; this pass did not establish it.
Bounding that write, and executing cold work in bounded windows (the rest of #655), are what
remain for resident memory to scale with a window rather than the domain.

## 0.39.4 pass: fixed cost per run, incremental budgets, partition sort (2026-11-04)

The first `trivial` record since 0.28.0 (#800). Machine: AMD Ryzen AI MAX+ 395 (16 cores, 32
threads), 62 GiB RAM, Fedora 44, kernel 7.2.8, btrfs on NVMe, the same host as the passes
below. Other agents were building Rust on it all day; every measurement started after the
1-minute load average fell below 4, and the load is given beside each one. barca is the PyPI
wheel 0.39.4 in a fresh uv venv (Python 3.14.8, nothing else installed) unless a row says
otherwise. Older versions are their PyPI wheels in venvs of their own.

### Trivial pipeline

`benchmarks/trivial/bench.sh 10` (hyperfine 1.19, `--warmup 3 --runs 10`, `taskset -c 0-3`,
pool 4), with `BARCA` set to the wheel's binary. Dagster 1.13.7 and Prefect 3.9.1 are what
`benchmarks/trivial/*/uv.lock` resolve to. Mean ± σ (min–max):

| Pass | Load before → after | barca 0.39.4 | Dagster 1.13.7 | Prefect 3.9.1 |
|---|---|---:|---:|---:|
| 1 | 3.6 → 3.6 | 43.0 ± 1.7 ms (40.2–45.5) | 1.00 s (0.95–1.12) | 5.22 s (5.07–5.37) |
| 2 | 3.6 → 7.8 | 43.4 ± 2.2 ms (41.5–49.0) | 1.06 s (0.99–1.11) | 5.22 s (5.09–5.33) |
| 3 | 3.1 → 3.9 | 42.3 ± 1.8 ms (39.7–46.1) | 0.85 s (0.83–0.86) | 4.99 s (4.80–5.26) |

bench.sh times `bash run.sh` under the shell hyperfine starts, about 10 ms over the barca
process itself. The process alone, `barca get assets.py --refresh-all` executed directly under
`taskset -c 0-3`, 20 interleaved runs per version after 3 warm-ups (0.1.5 has no
`--refresh-all` and runs `--no-cache`), load 3.5 → 3.7:

| Version | Median | Min–max | σ |
|---|---:|---:|---:|
| 0.1.5 | 26.3 ms | 25.2–30.4 | 1.3 |
| 0.28.0 | 60.3 ms | 56.3–63.6 | 1.9 |
| 0.39.4 (wheel) | 31.7 ms | 30.2–34.3 | 1.1 |
| 0.39.4 (`main` at `79269bf0`, release build, in the dev venv with the `test` extras) | 37.1 ms | 35.0–41.2 | 1.7 |

The dev venv's 5 ms are the interpreter's: the worker starts with `site` and the `.pth` files
of every package installed beside barca. Measure the README number in a clean venv.

So the regression the 2026-10-21 pass found (42 ms at 0.1.5, 64–99 ms at 0.28.0) is gone:
0.39.4 is 5.4 ms over 0.1.5 and half of 0.28.0. With the comparison's settings (pool 16,
`taskset -c 16-31`, `benchmarks/lib/interleave.py`, three passes of 10 runs, load 3.0–3.9), the
0.39.4 wheel ran trivial in 45 ms (40–51; pass medians 48, 47, 41), chain_100 in 118 ms
(106–147), deep_diamond in 97 ms (87–111) and fan_out_500_50ms in 1.73 s (1.72–1.75, 15 runs);
the partitioned 10k workload (`run_all.py barca`, `--internal`) in 1.16 s (1.12–1.28, 15 runs).
0.28.0 took 64 ms, 112 ms, 310 ms, 2.24 s and 2.27 s there. Deep diamond and fan-out gained
the most: workers now start together (deep diamond's five connect 23–28 ms after they were
started), where 0.28.0 started each after the previous one had connected.

### Where the trivial run's time goes

`BARCA_TRACE_TIMING=1` plus temporary marks (`main`, the metadata DB calls, `persist_run`,
`gc::after_command`, exit; not committed), on a `fast`-profile build of `79269bf0` (the release
optimization level without LTO) in the clean venv, `taskset -c 0-3`, 30 runs after 3 warm-ups,
two passes interleaved with the change below, load 2.9–3.1. Medians of the pass medians:

| Phase | 0.39.4 | With the fold below | Notes |
|---|---:|---:|---|
| Process exec and exit (wall minus `main`..exit) | 2.8 ms | 3.0 ms | dynamic loading, runtime start, process teardown |
| Arguments, project root, `barca.toml` | 0.5 | 0.5 | telemetry env reads are in here: under 0.1 ms |
| Parse, DAG, plan | 0.4 | 0.4 | |
| DB: lock, read-only format check, open, schema check | 0.7 | 0.7 | first of three open cycles |
| DB: run row insert, commit | 2.0 | 2.1 | a WAL commit syncs the log (about 0.8–2 ms on this disk) |
| DB: estimates read, close | 0.8 | 0.8 | the last connection's close checkpoints the WAL |
| Pool start, phase 0 cache check | 0.6 | 0.6 | second open cycle |
| **Worker: spawn, Python start, imports, connect** | **21.7** | **21.0–22.9** | `python -c pass` 8.5 ms in this venv; `import barca` adds 6, `barca._worker` 11 more |
| Dispatch, step, result | 1.5 | 1.5 | |
| Phase end, pool shutdown, recorder stop | 1.3 | 1.3 | |
| Persist: open | 0.5 | 0.4 | third open cycle |
| Persist: ledger transaction, commit | 2.1 | 2.2 | |
| Persist: cost estimates transaction, close | 1.5 | 0.8–0.9 | the fold removes this commit |
| Logs, incremental save | 0.5 | 0.5 | |
| `gc::after_command` (cache size check, metadata trim) | 1.1 | 1.1 | one more open cycle and an estimate from the ledger; a run that wrote nothing returns in 0.1 ms; the metadata trim is a `stat` here |
| Render, emit, exit | 0.1 | 0.1 | |
| **Total wall** | **38.6 ms** | **37.8–40.5 ms** | coordinator CPU 9.0–9.6 ms |

No artifact store is configured, so the backup gate does nothing (it starts only with a
store). Against 0.1.5's 26 ms, the 0.39.4 run spends its extra time in the metadata database:
three or four open cycles (each a read-only format check, an open and a schema check, then a
WAL checkpoint on close) and two or three synced commits, about 9 ms in all, plus the larger
worker module (11 ms of imports, `_storage`, `_sinks` and `_artifacts` with `shutil`,
`tempfile`, `urllib.parse`, `datetime`, `pickle` and `hashlib`). The post-command size check is
1 ms after a run that wrote and 0.1 ms after one that did not; it was not the cause.

Fixed here: the cost-estimate upsert ran in a transaction of its own after the ledger's, one
more synced commit for every run that executed a step. It now runs in the ledger's transaction
(`persist.rs`), still best effort. About 0.7 ms on this machine, more on a disk with slower
syncs.

Not fixed (each is more than a small change):

- **Start the worker while the database is opened.** The worker is spawned after
  `db_run_started` and the phase 0 cache check (about 4 ms on the critical path). Starting it
  as the plan is known would overlap them, but a run whose steps are all cached would then
  start an interpreter it does not use, so it needs the spawn to be cancellable or decided
  from the plan alone.
- **One metadata connection per process.** Three or four open cycles cost about 1 ms each plus
  a checkpoint on each close (0.8–1.5 ms). Keeping one connection open across `start_run`, the
  cache check, `persist_run` and `gc` would save 3–5 ms, but the code opens per operation on
  purpose (the cross-process lock, the backup's checkpoint that needs no other handle).
- **`PRAGMA synchronous = NORMAL` in WAL mode** would skip the sync on each commit (2–3 commits,
  about 3–4 ms here). It trades durability of the last transactions on power loss, not on a
  crash; that is a decision for the persistence spec, not a benchmark fix.
- **Worker imports.** `_storage` is on the worker's hot path (`exists`, `suffix`,
  `local_path_of`), so lazy imports save little; most of the 11 ms is the standard library.

### incremental_dag with its budgets

`benchmarks/incremental_dag/bench.py` with `KEYS=1,50000,200000 REPEATS=3
COORDINATOR_MAX_KIB=19531 COORDINATOR_MAX_CPU_MS=20`, three passes on retained projects, all
budgets and work-count assertions passing. Pass 1 seeded; passes 2 and 3 started at load
3.3 and 3.4. Warm runs only (seed and proof rows are warm-ups), median (min–max):

| Keys | Case | Runs | Wall | Coordinator CPU | Coordinator peak | Steps / calls / identities |
|---:|---|---:|---:|---:|---:|---|
| 1 | one key | 9 | 0.056 s (0.054–0.060) | 12.7 ms (12.0–15.4) | 14.67 MiB | 3 / 3 / 3 |
| 1 | unchanged | 3 | 0.043 s (0.043–0.046) | 10.8 ms (10.5–11.7) | 14.33 MiB | 1 / 1 / 2 |
| 50,000 | one key | 9 | 0.119 s (0.113–0.136) | 15.2 ms (13.6–18.1) | 14.72 MiB | 3 / 3 / 3 |
| 50,000 | unchanged | 3 | 0.096 s (0.094–0.106) | 12.9 ms (11.5–13.4) | 14.36 MiB | 1 / 1 / 1 |
| 200,000 | one key | 9 | 0.311 s (0.293–0.375) | 15.5 ms (13.9–19.6) | 14.79 MiB | 3 / 3 / 3 |
| 200,000 | unchanged | 3 | 0.261 s (0.260–0.264) | 10.6 ms (10.4–12.0) | 14.41 MiB | 1 / 1 / 1 |

The 20 ms CPU budget held with 0.4 ms to spare at 200k (19.6 ms). The cold seeds, outside the
budget (#655), took 35.9 s / 850 MiB native at 50k and 189.7 s / 3.27 GiB native at 200k.
An earlier attempt with the projects under `/tmp` (tmpfs) failed its 200k seed: the 400k
artifact files exhausted the tmpfs inodes and a worker died mid-write; it is a property of
that fixture on tmpfs, not a budget failure. Raw rows:
[incremental_dag/v0.39.4-measurements.jsonl](incremental_dag/v0.39.4-measurements.jsonl).

### Sorting a streamed partition (0.35.3, #721)

`_split_duckdb` in `python/barca/_batch.py` on one key of 1,000,000 rows (a key column, an
integer, a double and a string, in random order), called directly with a DuckDB relation;
3 calls per variant per pass, three passes, staging on the NVMe disk. "No sort" is the 0.35.2
function (no `ORDER_BY`, no rewrite), "rewrite" forces the read-back sorted rewrite DuckDB 1.x,
multi-file keys and BIT/BIGNUM tables take. DuckDB 2.0.0. Pass medians (min–max of all calls):

| DuckDB threads | Load | No sort | Native `ORDER_BY` (the DuckDB 2 path) | Rewrite pass |
|---:|---|---:|---:|---:|
| 32 (default) | 3.3–3.6 | 53, 53, 53 ms (46–62) | 102, 112, 109 ms (92–121) | 101, 101, 103 ms (93–110) |
| 4 | 3.7–3.8 | 74, 73, 73 ms (69–90) | 166, 162, 154 ms (154–184) | 148, 149, 136 ms (134–154) |

The sort about doubles the write of a large key, 50–60 ms per million rows with every thread
and 80–90 ms with four. The native writer is not faster than the read-back rewrite here. The
sorted file is 5% smaller (18.4 MB against 19.3 MB).

## Read routes during a run over many partitioned nodes (2026-10-28)

`benchmarks/wide_partitions/bench.sh` on an Apple M-series laptop: 1,000 nodes, 1.2M
partition keys, 2.8M result rows, 3,000 runs, a 4.4 GB metadata DB. Each binary on its own
copy-on-write clone of one seeded project (database, sources and `gc-state.json`), back to
back on the same machine, which other work was loading (load average about 20). "0.34.0" is
main before #696; "after" is this change with #696 (cache lookups) and #698
(`idx_mat_failed`).

| | 0.34.0 | after |
|---|---:|---:|
| `GET /state`, unchanged | 12.9 s | 0.01 s |
| A server run of 115k steps, polled as the UI polls | 88.8 s | 58.5 s |
| Slowest `GET /runs` during it | 31.9 s | 1.0 s |
| Slowest `GET /runs/{run_id}` during it | 32.8 s | 2.0 s |
| Slowest `GET /state` during it | 53.0 s | 2.4 s |

On a quiet machine the same run took 23 to 27 s after the change, with every read under 1.4 s.

A clone without `gc-state.json` is surveyed when the server starts: the cache size check walks
every artifact (460k files) and read 3 minutes on a cold cache, during which the server did
not answer and a run stalled (a 0.34.0 run took 394 s, one after the change 445 s). That is
older than this change and not measured above.

## Framework cold paths (2026-10-25)

Empty orchestration history for every sample, with no framework warm-up or asset seed.
Python 3.13.16, four pinned cores, same host and framework versions as the warm comparison
below. Cold **selected** chains use explicit partition selection and have three samples;
wall time is the median and RSS the maximum. Cold **full** runs execute a poll and two
functions for every key, with individual durable outputs: one sample per case, no vectorized
calls for Barca. All scores, function counts, and output persistence were checked.

| Cold workload | Barca: time / tree RSS | Dagster: time / tree RSS | Prefect: time / tree RSS |
|---|---:|---:|---:|
| One selected key of 1 | 0.052 s / 37.2 MiB | 1.471 s / 137.9 MiB | 6.639 s / 403.3 MiB |
| One selected key of 1,000 | 0.053 s / 35.1 MiB | 1.354 s / 138.1 MiB | 6.332 s / 403.3 MiB |
| One selected key of 50,000 | 0.128 s / 45.4 MiB | 1.250 s / 143.7 MiB | 6.276 s / 414.1 MiB |
| One selected key of 200,000† | 0.253 s / 72.9 MiB | 1.472 s / 163.1 MiB | 6.390 s / 456.4 MiB |
| All 1 keys (3 calls), one sample | 0.058 s / 33.7 MiB | 1.330 s / 138.2 MiB | 6.724 s / 403.1 MiB |
| All 100 keys (201 calls), one sample | 0.139 s / 97.1 MiB | 8.165 s / 140.0 MiB | 6.850 s / 424.1 MiB |
| All 1,000 keys (2,001 calls), one sample | 0.584 s / 120.5 MiB | 80.017 s / 159.0 MiB | 14.050 s / 456.9 MiB |

Memory is sampled whole-process-tree RSS, including Python workers and the Prefect API;
shared pages are counted in each process. Times include fresh interpreter/engine/database
startup and shutdown. Prefect starts its ephemeral local API on each invocation. These
are not warmed-server comparisons. Dagster's full path uses dynamic mapped ops in **one**
in-process job, not thousands of separate runs. Its filesystem outputs use pickle; Barca
and Prefect use JSON. Prefect also persists the source checkpoint at the adapter boundary.
Per-key outputs are durable in all three; asset catalogs/retry/resume semantics differ.
†200k is above Dagster's recommended 100k partitions per asset, and is a stress case.

The first cold probe exposed a real Barca issue: a selected key still caused the native
coordinator to load/hash every source value before filtering. At 200k, that was 0.521 s,
190.7 MiB whole-tree RSS and 111.9 MiB native peak, versus Dagster's 161.5 MiB tree peak.
The fix streams selected values/hashes while counting the full source domain, preserves
missing-key warnings/skipped counts, and keeps compound dimension projections independent.
Final native memory remains below **20,000,000 bytes** on all twelve selected-chain samples;
this is an enforced regression budget, not the whole-tree memory in the table. Full runs
retain per-key scheduling/metadata state (the 1k run's native peak is 29.4 MiB); this fix does
not claim that all cold materializations use under 20 MB. We did not run a full 200k-key
Dagster/Prefect bootstrap, so the table makes no comparison claim for that workload.

Source: `c3227be2`, package version still 0.32.0. All 1,176 Rust tests and 118 focused Python
regressions pass; Clippy is clean. A post-fix warm check still executes only three functions
and enforces the same native-memory budget at 50k/200k (200k median 0.280 s).

[Cold methodology/reproducer](framework_partitions/README.md#cold-comparisons),
[36 cold selected records](framework_partitions/cold-measurements.jsonl),
[9 full first-materialization records](framework_partitions/cold-full-measurements.jsonl),
[initial probe before the fix](framework_partitions/cold-probe.jsonl),
[warm regression check](framework_partitions/warm-after-cold-fix.jsonl),
[cold environment/dependency versions](framework_partitions/cold-environment.json).

## Framework warm-data updates (2026-10-25)

A sensor/poll observes one changed key and refreshes its `cleaned -> scored` chain. Fresh
local processes, warm durable state, three measured updates per case. All use Python
3.13.16 and the same four pinned CPU cores on the Ryzen AI MAX+ 395/Fedora host. Barca is
source `487601d0` (package version 0.32.0, containing the pending fix), Dagster 1.13.26,
and Prefect 3.9.0. No builds or test suites ran during measurements.

| Domain | Framework | One-key update | Whole-tree peak RSS | Unchanged |
|---:|---|---:|---:|---:|
| 1,000 | Barca | 0.057 s | 51.2 MiB | 0.050 s |
| 1,000 | Dagster | 1.199 s | 137.2 MiB | 0.804 s |
| 1,000 | Prefect | 4.624 s | 430.8 MiB | 4.514 s |
| 50,000 | Barca | 0.105 s | 47.8 MiB | 0.088 s |
| 50,000 | Dagster | 1.315 s | 142.6 MiB | 0.934 s |
| 50,000 | Prefect | 5.048 s | 382.3 MiB | 4.969 s |
| 200,000† | Barca | 0.300 s | 95.0 MiB | 0.245 s |
| 200,000† | Dagster | 1.586 s | 159.9 MiB | 1.091 s |
| 200,000† | Prefect | 4.955 s | 447.2 MiB | 4.905 s |

Wall times are medians of three updates; memory is the maximum sampled sum of live RSS
across the **whole process tree**, including Barca's Python worker and Prefect's local API.
Shared pages count in each process; 5 ms sampling can miss short peaks. Unchanged has one
sample per framework/domain. These memory numbers are not Barca's native-only footprint.

Dagster/Prefect get application code that compares snapshots and explicitly routes only
the changed partition. Their history contains only that key; Barca's full domain is seeded
and its ordinary DAG workflow discovers/reuses freshness. This intentionally favors the
competitors' dispatch path rather than forcing them to revisit every task. Every update
checks three domain function calls and the new score; unchanged checks one poll and no
asset work. Dagster uses its in-process `materialize()` API and persistent local IO manager;
Prefect persists JSON results with input/source cache keys.

**Scope:** these are local invocation costs, not warmed-daemon latency, distributed
throughput, or feature equivalence. Prefect's ephemeral API startup/shutdown is included;
imports are included for all frameworks. Cold seeding and Barca's first validation are
excluded. †200k is a stress case above Dagster's recommended 100k partitions per asset;
1k/50k are the main comparison. No UI is loaded. Barca's measured release build omits UI
assets; its execution code matches the pending performance fix.

[Methodology, API references and reproducer](framework_partitions/README.md),
[raw 48 records](framework_partitions/measurements.jsonl),
[exact environment/dependency versions](framework_partitions/environment.json).

## Bounded coordinator overhead (2026-10-25)

The same `versions -> cleaned -> scored` DAG now keeps producer snapshots and comparisons
in Python, sends a bounded change summary, and builds Rust state only for affected keys.
Scheduling estimates, cache accounting, and latest sensor lookups use scoped metadata reads.
The CLI uses one event loop and a compact release binary, with bundled local-only libSQL
for existing SQLite-format history. No special incremental mode is required.

The release binary includes the production UI. The comparison baseline is the earlier
incremental implementation (`da87219f`), which still copied whole source snapshots into
Rust; it is not the published 0.32.0 baseline in the older table below. The machine is the
same Ryzen AI MAX+ 395/Fedora host. Three warm updates per size, with no concurrent builds
or test suites. Times and CPU are medians; memory is the maximum across the three updates.

| Keys | Earlier wall | New wall | Earlier native peak | New native peak | New native CPU | Python job CPU |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.096 s | 0.058 s | 25.18 MiB | 13.71 MiB | 13.1 ms | 2.5 ms |
| 50,000 | 0.492 s | 0.109 s | 98.15 MiB | 13.79 MiB | 13.5 ms | 52.2 ms |
| 200,000 | 2.028 s | 0.299 s | 221.62 MiB | 13.75 MiB | 15.9 ms | 237.4 ms |

Native memory is the coordinator's own `/proc/PID/status` high-water mark, sampled every
millisecond through exit and combined with its self-reported peak. It excludes Python
workers. Native CPU is `RUSAGE_SELF`, measured through engine and cache cleanup, before
final CLI formatting. Wall time covers process start through exit. Python job CPU includes
imports, input loading, sensor comparison, and result serialization; it excludes interpreter
startup and post-result bookkeeping. These CPU figures are not an additive wall-time
breakdown. At 200k keys, the Python worker peaks near 80 MiB because this particular sensor
loads and compares the entire map.

Each large one-key update registers three identities and makes three Python calls: one
sensor and one key in each downstream asset. An unchanged run registers one identity and
runs only the sensor. A dispersed 17-key update registers 35 identities and still makes
three calls (one sensor plus one batch per asset). The harness asserts all these counts.

| Keys / 17 changed | Wall | Native peak | Native CPU | Python calls |
|---:|---:|---:|---:|---:|
| 50,000 | 0.120 s | 15.84 MiB | 20.5 ms | 3 |
| 200,000 | 0.318 s | 15.98 MiB | 24.4 ms | 3 |

At 1,000 keys, returning every reference takes 0.077 s, 18.95 MiB native peak, and
26.0 ms native CPU. It still executes only the sensor and the two affected asset keys.

The main one-key runs enforce less than **20,000,000 bytes** of native memory and **20 ms**
of native CPU, including the unchanged checks. The 17-key batches enforce the same memory
budget and 40 ms CPU. The 1,000-key case returns every artifact reference: it consequently
registers 1,002 identities and is measured separately with a 20 MiB/40 ms budget. A result
listing is more work than returning the large target's existing bounded summary.

Limits: the first validation or a proof-version upgrade still uses normal per-key cache
decisions (the 200k reference is about six seconds and 1.2 GiB). Explicit partition
selection, refreshes, compound partition nodes, and local runs using a remote server ledger
retain normal validation. Changed fan-ins must read all inputs. Oversized source deltas
(over 256 KiB of protocol metadata) fall back to normal validation. Full cache surveys are
still proportional to cache size. The small Rust budget applies to the validated warm
single-chain path; it is not a claim about those broader operations.

```bash
export PATH="$PWD/.venv/bin:$PATH" PYTHONPATH="$PWD/python"
export BARCA_BIN="$PWD/target-local/release/barca"
# For the before/after comparison, also set BASELINE_BIN and matching
# BASELINE_PYTHONPATH (the baseline uses worker protocol 4; this branch uses 5).
KEYS=1,50000,200000 REPEATS=3 COORDINATOR_MAX_KIB=19531 \
COORDINATOR_MAX_CPU_MS=20 .venv/bin/python benchmarks/incremental_dag/bench.py
# On retained seeded projects, omit BASELINE_BIN for the batch-only pass:
KEYS=50000,200000 CHANGED_KEYS=17 REPEATS=3 COORDINATOR_MAX_KIB=19531 \
COORDINATOR_MAX_CPU_MS=40 .venv/bin/python benchmarks/incremental_dag/bench.py
```

Raw comparison: [incremental_dag/compact-measurements.jsonl](incremental_dag/compact-measurements.jsonl).
Batches: [incremental_dag/compact-batches.jsonl](incremental_dag/compact-batches.jsonl).
Small reference listing: [incremental_dag/compact-small.jsonl](incremental_dag/compact-small.jsonl).
Seed/proof rows are warm-ups and are excluded from the warm-run budgets.

## Incremental DAG planning (2026-10-24)

`benchmarks/incremental_dag/bench.py`: the same keyed sensor and two-asset chain as the
batching fixture, `versions -> cleaned -> scored`, with batches of 1000. Each warm update
changes only `r0`. The ordinary cache-aware DAG workflow reuses validated freshness before
expanding keys; no new mode or flag is involved. Execution grouping is independent.

Published 0.32.0 wheel versus this PR's release build, using the same 0.32.0 Python helpers
(protocol 4), on the AMD Ryzen AI MAX+ 395, 32 threads, 62 GiB RAM, Fedora 44 kernel 7.2.8,
NVMe. Three warm updates per size: elapsed time is their median and RSS is their maximum,
measured by `/usr/bin/time`. These historical RSS readings can include a child process's peak;
the 2026-10-25 pass below measures the native process directly. They are not summed worker memory.
Runs were not CPU-pinned; no local build or test suite ran during the measured warm updates.
The 1k and 50k caches were reused; 200k was seeded once. Seed timings are excluded.

```bash
PATH="/path/to/matching/helpers/bin:$PATH" \
BASELINE_BIN="/path/to/published-0.32.0/barca" \
BARCA_BIN="$PWD/target-local/release/barca" KEYS=1000,50000,200000 \
.venv/bin/python benchmarks/incremental_dag/bench.py
```

| Keys | 0.32.0 one-key update | Incremental update | 0.32.0 peak RSS | Incremental peak RSS | Registered identities |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 0.089 s | 0.083 s | 36.0 MiB | 31.7 MiB | 1,002 |
| 50,000 | 1.552 s | 0.491 s | 351.8 MiB | 96.7 MiB | 3 |
| 200,000 | 6.843 s | 2.162 s | 1258.5 MiB | 220.4 MiB | 3 |

Every update executes exactly three steps: the sensor and one key of each asset. At 50k
and 200k, exactly three identities enter cache/coordinator state; an unchanged run executes
only its sensor and registers one identity. The harness asserts these counts. At 1k, the
output includes every artifact reference, so the update registers 1,002 identities and an
unchanged run registers 1,001. Needed references are read in bounded SQL groups; recent
reads keep their existing one-hour timestamp refresh policy.

Sensor discovery and comparison still process its full key list. A changed fan-in still
loads all its inputs, and the initial validation of a requested warm cache uses normal
per-key decisions. A reference pass before the final lookup optimization measured that
one-time 200k validation at 7.223 s and 1,265.4 MiB, with 400,001 identities. Those are
separate from subsequent warm updates. Large outputs use the existing bounded summary;
small outputs still return every reference.

Raw final comparison: [incremental_dag/measurements.jsonl](incremental_dag/measurements.jsonl).
The final incremental pass reused valid proofs; its `seed` and `proof` cases are warm-ups.
The earlier first-validation reference is in
[incremental_dag/initial-validation.jsonl](incremental_dag/initial-validation.jsonl).

## Batched partitions (2026-10-24)

`benchmarks/batched_partitions/bench.py`: a keyed sensor followed by two partitioned assets,
`versions -> cleaned -> scored`, at 10k and 200k keys. Each asset returns a small dict. The
same keys and values are computed per key, in calls of 1000, or in one call per asset.

Release builds of the 0.32.0 implementation branch (package version still 0.31.0), on the
AMD Ryzen AI MAX+ 395, 32 threads, 62 GiB RAM, Fedora 44 kernel 7.2.8, NVMe. One sample per
case, not CPU-pinned; Rust builds and the Python suite ran concurrently, so small timing
differences are noise. Peak RSS is the coordinator only, measured by `/usr/bin/time`, not
aggregate worker memory. Every variant uses the default worker pool. Calls are counted from
materializations, grouping `batch_id`, and include the sensor.

```bash
BARCA_BIN="$PWD/.venv/bin/barca" .venv/bin/python benchmarks/batched_partitions/bench.py
```

| Keys | Batch | Cold | Calls | Coordinator peak RSS | One key changed |
|---:|---|---:|---:|---:|---:|
| 10k | none | 3.73 s | 20,001 | 206 MiB | 0.537 s |
| 10k | 1000 | 2.95 s | 21 | 241 MiB | 0.411 s |
| 10k | all | 4.17 s | 3 | 312 MiB | 0.298 s |
| 200k | none | 213.46 s | 400,001 | 2,964 MiB | 6.826 s |
| 200k | 1000 | 180.18 s | 401 | 3,798 MiB | 6.917 s |
| 200k | all | 82.83 s | 3 | 5,439 MiB | 6.548 s |

Every one-key update executes exactly three calls: the sensor and one key of each asset.
The harness asserts this. Per-key artifacts and materializations remain, so batching does
not remove their serialization or database cost. This cheap-work fixture shows the call
reduction rather than the potential gain from replacing repeated heavy SQL queries with one
set-based query. `all` trades more memory and less parallelism for fewer calls; use `batch=N`
to bound a call. Raw measurements are in
[batched_partitions/measurements.jsonl](batched_partitions/measurements.jsonl).

## Early cutoff for assets (2026-10-23)

`benchmarks/asset_cutoff`: a sensor `feed`, a global asset `rates` that reads it and rounds it,
and a two-asset chain partitioned by customer (`billed`, `invoice`, 2N keys, keys from
`partitions_from(customers)`). The feed moves by 0.001, so `rates` reruns and writes the same
bytes. **cutoff** has `@asset(cutoff=True)` on `rates` (#628); **plain** does not.

### Setup

- **Machine:** AMD Ryzen AI MAX+ 395 (16 cores, 32 threads), 62 GiB RAM, Fedora 44, kernel
  7.2.8, btrfs on NVMe. Not pinned; other agents were building and testing during the pass (1-minute
  load average 11 to 20), so differences under about 20% are noise.
- **barca:** release build of `feat/asset-cutoff` (0.30.0 plus this change), default pool (32
  workers).
- **What is timed:** `barca get invoice pipeline.py --json` from process start to exit
  (`/usr/bin/time`, which also gives the coordinator's peak RSS). Medians of 3 runs at 10k, one
  run at 200k. `dry-run` and `status` run after the sensor recorded a moved feed
  (`barca get feed`, not timed): with cutoff, `rates` would run and its consumers are `unknown`
  (`cutoff_pending`); without, they are `run`.

```bash
KEYS=10000 MODES="cutoff plain" benchmarks/asset_cutoff/bench.sh
RUNS=1 KEYS=200000 MODES="cutoff plain" benchmarks/asset_cutoff/bench.sh
```

### Results

| Keys | `rates` | Plan phases | `rates` reran, same bytes | Steps run | Nothing changed | `--dry-run` | `status` | Peak RSS (rerun) | Cold |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 10k | cutoff | 3 | 0.40 s | 2 | 0.51 s | 0.12 s | 0.22 s | 95 MB | 2.8 s |
| 10k | plain | 3 | 6.50 s | 20,002 | 0.59 s | 0.18 s | 0.24 s | 238 MB | 3.7 s |
| 200k | cutoff | 3 | 12.7 s | 2 | 8.9 s | 2.6 s | 2.8 s | 1.25 GB | 224 s |
| 200k | plain | 3 | 246 s | 400,002 | 11.2 s | 3.6 s | 3.7 s | 3.3 GB | 217 s |

- **Planning cost.** None measurable. The plan has the same phases with and without cutoff
  here: a partitioned consumer of an unpartitioned asset is in a phase of its own already. In
  an unpartitioned chain `a -> b -> c`, `cutoff=True` on `a` splits one phase into two (`a`,
  then `b` and `c`); it adds one phase boundary, not a phase per key. A consumer's run hash
  folds in a 64-hex digest instead of a 64-hex run hash, so deciding the keys costs the same:
  the cutoff tick with nothing changed (8.9 s at 200k) and the plain one (11.2 s) are within
  the load's noise.
- **The rerun.** With cutoff, `rates` reran and every one of the 400k keys was decided and
  served from cache: 12.7 s at 200k, against 246 s to recompute them all. The 12.7 s is the
  2.6 s of deciding 400k keys that every tick pays ("Keyed partitions" below), stamping their
  reads, checking the returned artifacts and returning 200k paths, plus running `rates` and
  recording it.
- **Dry run and status.** Cheaper with cutoff when `rates` would run: its consumers are
  reported `unknown` without being hashed or looked up.

## Bounded run records under serve (2026-10-23)

`benchmarks/keyed_partitions/serve_ticks.py`: the keyed fixture (`versions -> cleaned -> scored`,
200k retailers, 400k keys) with `freshness=Schedule(...)` on the sensor under `barca serve`, one
retailer's version changed before each tick, the tick's run awaited through `GET /runs`. Same
machine as the next section (32 threads, 62 GiB, other agents building). Before is 0.29.6
(`a1eae781`), after is this change (#623). The before run was stopped at 20 ticks: its RSS was
past 8 GB.

```bash
python benchmarks/keyed_partitions/serve_ticks.py 200000 50 --payloads --idle 2
python benchmarks/keyed_partitions/serve_ticks.py 200000 50 --cron "*/2 * * * * *"
```

| | Before (0.29.6) | After |
|---|---:|---:|
| Outcome stored per tick (`runs.outcome_json`) | 82.6 MB | 1.5 to 2.7 KB |
| Metadata DB growth per tick | 82.7 MB (1.47 GB over 20 ticks) | about 50 KB (2.65 MB over 50 ticks, file size with the WAL checkpointed at both ends); rows: the outcome and 3 materializations |
| Server RSS over ticks | 2.3 GB after tick 1, 8.4 GB after tick 19, about +400 MB per tick | no trend over 50 ticks: 90 MB to 1.8 GB, by whether a tick or the read routes' 200k-key cache (#617) was resident when sampled |
| Same, without returning freed memory to the system | | levels off at 4.6 to 4.9 GB (glibc keeps each thread's arena at its largest run) |
| Tick `elapsed_seconds`, median | 5.46 s (19 ticks, `*/2` cron) | 5.46 s (49 ticks, `*/2` cron); 4.66 s (`*/10` cron) |
| `GET /runs/{id}` | 82.6 MB | 2.6 to 5.9 KB |
| `GET /runs/{id}/events` | 82.6 MB | 2.0 to 4.3 KB |
| `barca history RUN_ID --json` | 2.5 KB | 1.3 to 3.9 KB |
| `barca get scored --json`, `final_output` | 42.8 MB | 277 B (`_barca_partitions` summary) |

- A run recorded before keeps its 82 MB outcome: `GET /runs/{id}` of one from the before pass
  took 6.5 s with the new server and returned it whole.
- With a sensor partitioned by retailer (`--mode partitioned`, 20k keys), every tick executes
  and records 20k sensor steps: the DB grows about 20 MB per tick, by what ran. Its outcome is
  200 KB (the first 1000 computed keys listed), `GET /runs/{id}` lists 1000 of the 20k steps, and
  the event stream (5.8 MB) carries a line per executed key. Use a keyed source.

## Keyed partitions (2026-10-22)

`benchmarks/keyed_partitions`: one tick of a sensor over N retailers feeding a two-asset
`partitions_from` chain (`versions -> cleaned -> scored`, 2N keys), with one retailer's value
changed and everything else cached. Two ways to write the sensor:

- **keyed**: one unpartitioned `@sensor()` returns `{retailer: version}` for every retailer
  (new in 0.29.6); each key folds in its own value only.
- **partitioned**: `@sensor(partitions={"retailer": partitions(RETAILERS)})`, one call per
  retailer on every tick (what worked before), each call as cheap as it can be (one read of the
  versions file per worker process).

### Setup

- **Machine:** AMD Ryzen AI MAX+ 395 (16 cores, 32 threads), 62 GiB RAM, Fedora 44, kernel
  7.2.8, btrfs on NVMe. Not pinned; other agents were building and testing during the pass, and
  the 1-minute load average ranged from 4 to 15.
- **barca:** release builds of `feat/keyed-partition-sources`, default pool (32 workers). The
  keyed rows are 0.29.4 plus this change; the partitioned rows ran on 0.29.2 plus this change,
  before 0.29.4's faster key lookups (#617) were merged in, which at 200k keys took the keyed
  tick from 8.2 s to 7.3 s.
- **What is timed:** `barca get scored pipeline.py --json` from process start to exit
  (`/usr/bin/time`, which also gives the coordinator's peak RSS). Medians of 3 runs; cold is one
  run on an empty `.barca/`. `dry-run` and `status` run after the sensor recorded a new value
  for one retailer (`barca get versions`, not timed).

```bash
KEYS="10000 50000 200000" MODES=keyed benchmarks/keyed_partitions/bench.sh
KEYS="10000 50000" MODES=partitioned benchmarks/keyed_partitions/bench.sh
```

### Results

| Keys | Sensor | Tick, 1 changed | Steps run | Tick, none changed | `--dry-run` | `status` | Peak RSS (tick) | Cold |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 10k | keyed | 0.32 s | 3 | 0.29 s | 0.13 s | 0.17 s | 98 MB | 3.0 s |
| 10k | partitioned | 3.31 s | 10,002 | 4.46 s | 2.70 s | 2.94 s | 205 MB | 4.2 s |
| 50k | keyed | 1.65 s | 3 | 1.64 s | 0.71 s | 0.77 s | 345 MB | 17.5 s |
| 50k | partitioned | 15.9 s | 50,002 | 20.1 s | 17.0 s | 19.5 s | 812 MB | 26.1 s |
| 200k | keyed | 7.25 s | 3 | 7.02 s | 2.83 s | 2.97 s | 1.24 GB | 213 s |

Under `barca serve` with `freshness=Schedule(...)` on the keyed sensor, at 200k keys, the
scheduled ticks recorded 4.3 s to 4.6 s (`elapsed_seconds` of the run, six ticks; 3 steps
executed and 399,998 cached for the tick after the change, 1 and 400,000 for the others). A serve tick
returns nothing to print, so it skips what `barca get` spends on the 200k paths it returns.

Where a 200k-key tick goes (traced with `BARCA_TRACE_TIMING=1` and `perf`, on `barca get`):

| Part | Before this change | After |
|---|---:|---:|
| Deciding the 400k keys: hashing, cache lookups | 8.2 s (one SQL query per key) | 2.6 s (one query per node, 0.4 s each, as 0.29.4 also does (#617); hashing on 8 threads) |
| Stamping `last_read_at` of the results read | 18 s (200k `UPDATE`s) | 0.3 s (a key read in the last hour keeps its stamp) |
| Checking the returned artifacts exist | about 2 s (600k lookups, each key three times) | 1.2 s (200k) |
| The cache size check (`GROUP BY` over every recorded result) | 1.3 s | 0.7 s (unchanged; it varies with load) |
| Returning 200k paths (`get` only) and exiting | about 3 s | about 3 s |
| Whole tick | 31 s | 8.2 s (7.3 s with 0.29.4's key lookups) |

What stands in the way of a tick of a few seconds at 200k keys:

- **Per-key rows.** Every key has its own row in `materializations`, read and hashed each
  tick: about 1 µs to read a row and 1.5 µs to decide a key. Deciding 400k keys costs 2.6 s
  however few changed.
- **Memory.** About 6 KB per key at peak (1.24 GB at 200k): each key's partition key (a
  `BTreeMap`), run hash, recorded output and display id, held in several maps during the run.
- **`barca serve` keeps each run's full outcome.** A tick's outcome lists every target's
  output, here 400k artifacts: 82 MB of JSON written to `runs.outcome_json` per tick, and the
  run, its events and its outcome kept in memory for an hour (the server's RSS grew by about
  600 MB per tick, to 4.8 GB after six ticks). This is the same with a partitioned sensor and is not changed here; at this
  key count it needs a bound on what a run's outcome keeps.

## Read routes and inspection at 300 assets (2026-10-22)

A user with about 300 assets reported that the web UI's state view took 20 s to load. The view
is `GET /state` (the Assets page polls it every 10 s, every 2 s while something runs). This pass
measures every read route of `barca serve` and the inspection commands on a fixture of that size,
before and after the fixes of 0.29.3.

### Setup

- **Machine:** AMD Ryzen AI MAX+ 395 (16 cores, 32 threads), 62 GiB RAM, Fedora 44, kernel
  7.2.8. Other agents were building and testing during the pass (1-minute load average 7 to 22),
  so read differences under about 20% as noise.
- **Builds:** before is `main` at `df4f7171` (0.29.2), after is the 0.29.3 branch; both release
  builds (`maturin develop --release`).
- **Fixture:** `benchmarks/read_routes/generate.py` (defaults): 300 assets and 5 tasks in six
  files, eight layers deep with a fan-in of one to four, 3 sensors and 13 `Schedule(...)` nodes,
  a json/pickle/parquet mix, partitioned assets with 5 and 24 keys and one, `retailer_sales`,
  with 200,000 keys from an expression (the user has about 200k retailers), with a `collect`
  fan-in below it. `seed.py` ran it through barca: two full `get`s (the second after an edit to
  `retailer_sales`, so its keys have two generations of rows), then 2,000 single-asset runs. The
  metadata DB holds 2,036 runs and 410k materialization rows (401 MB).
- **Runner:** `benchmarks/read_routes/bench.py`, which starts `barca serve --no-schedule`, times
  each route's first request after start (cold) and the median of 5 more (warm), a request with
  the `If-None-Match` of the last answer (304), and each CLI command locally and with
  `--server` against that server (first run and median). A route that took over 5 s was timed
  warm once.

### Routes the UI and the CLI read

| Route | Before, cold | Before, warm | After, cold | After, warm | After, 304 |
|---|---:|---:|---:|---:|---:|
| `GET /state` (the state view) | 75.7 s | 76.5 s | 2.2 s ¹ | 2 ms | 2 ms |
| `GET /state` 3 s after a run finished | | | | 4 ms ² | |
| `GET /nodes` (`barca status --server`) | 72.1 s | 77.5 s | 1.8 s | 1 ms | 1 ms |
| `GET /history` (all 2,036 runs) | 1.4 s | 1.6 s | 42 ms | 42 ms | 41 ms |
| `GET /history?limit=20` | 1.3 s | 354 ms | 3 ms | 2 ms | 2 ms |
| `GET /runs?limit=100` (Runs page, every 2 s) | 170 ms | 110 ms | 6 ms | 4 ms | 11 ms |
| `GET /runs/{id}` | 111 ms | 105 ms | 4 ms | 3 ms | 3 ms |
| `GET /runs/{id}/logs` | 95 ms | 96 ms | 2 ms | 2 ms | 2 ms |
| `GET /logs/{id}` | 99 ms | 90 ms | 1 ms | 1 ms | 1 ms |
| `GET /assets/{name}` (node panel, every 10 s) | 119 ms | 118 ms | 2 ms | 2 ms | 2 ms |
| `GET /assets/{name}/schema` | 1.1 s | 881 ms | 155 ms | 150 ms | 156 ms |
| `GET /stats/{name}` | 312 ms | 202 ms | 3 ms | 1 ms | 1 ms |
| `GET /stats/retailer_sales` | 140 ms | 128 ms | 1 ms | 1 ms | 1 ms |
| `GET /assets` | 1 ms | 1 ms | 1 ms | 1 ms | 1 ms |
| `GET /list` | 1 ms | 1 ms | 2 ms | 1 ms | 1 ms |
| `GET /plan` | 65 ms | 62 ms | 151 ms | 79 ms | 67 ms |
| `GET /schedule` | 99 ms | 0 ms | 5 ms | 0 ms | 0 ms |
| `GET /groups`, `/project`, `/health` | 0 to 1 ms | 0 ms | 0 to 1 ms | 0 ms | 0 ms |

¹ The first request in the first second after start, while the server was loading. Five seconds
after start the first `/state` took 4 ms: the server computes it once its database is still.
The first request right after a run finished took 2.1 s; the UI's next poll found it computed.

² While a client polls `/state`, the server computes it again in the background once a change
has settled and none of its runs is going.

| Command | Before, local | Before, `--server` | After, local | After, `--server` (first, then median) |
|---|---:|---:|---:|---:|
| `barca status --json` | 76.1 s | timed out after 30 s, exit 3 | 2.0 s | 1.9 s, then 13 ms |
| `barca status` (table) | 89.2 s | timed out after 30 s, exit 3 | 2.1 s | 11 ms |
| `barca history --json -l 20` | 150 ms (30 ms median) | timed out ³ | 24 ms (7 ms) | 7 ms |
| `barca list --json` | 334 ms | 7 ms | 280 ms | 7 ms |
| `barca stats retail_056 --json` | 204 ms | 11.6 s ³ | 143 ms | 6 ms |
| `barca stats retailer_sales --json` | 156 ms | 99 ms | 146 ms | 7 ms |
| `barca get` (every asset cached) | 14.1 s | | 3.6 s | |

³ The server was still computing the `status` requests the client had abandoned.

### With a `file://` artifact store

A second fixture, the same generator with 20,000 keys (`--keys 20000`) and seeded with a
`file://` store configured from the start (300 single-asset runs; 40k objects in the store),
so `barca status` also compares each cached result with the store's copy:

| | Before | After, cold | After, warm |
|---|---:|---:|---:|
| `GET /state` | 10.3 s | 395 ms | 2 ms |
| `GET /nodes` | 10.0 s | 363 ms | 1 ms |
| `GET /state` right after a run | 10.2 s | 465 ms | 3 ms 3 s later |
| `barca status --json` | 10.4 s | 493 ms | |
| `barca status --json --server` | 10.9 s | 430 ms | 13 ms |
| `barca get` (every asset cached) | 1.8 s | 0.5 s | |

### What was slow

- **Node history** (`barca status`, `/state`, `/nodes`): four queries per node filtered node
  ids with `substr(node_id, ...)`, which cannot use the node id index: four scans of the
  410k-row table per node, 1,200 scans in all. They are index range scans now (`node_id >=
  'n[' AND node_id < 'n\'`), and a node's last change in bytes comes from a partial index of the
  rows whose bytes changed.
- **Sensor outputs** (every dry run and every `get`): `node_id LIKE 'n[%'` scanned the table
  once per sensor or `Manual` node. Same fix.
- **The ETA of a partitioned step** (`barca get`): a `LIKE` scan per step, and a node split into
  one step per worker was asked once per step (66 scans). Asked once per node, by index.
- **`barca history`**: each run's attempt count summed a column over every row of the run (200k
  for a run of the big node). It is counted from indexes now (`idx_mat_attempts` holds only the
  rows whose attempts are not 1).
- **Durations** (`/state`): every row of the table was read on every poll to compute each node's
  median. Now each node's last 20 successes are read below its latest row.
- **The 200k cache decisions**: each key's lookup compiled its SQL statement again (7 µs a key).
  A node with many keys now has its key rows read in one pass when the table holds at most
  eight rows per key, else one prepared lookup per key; a fan-in sorted 200k ids with a copy per
  comparison; the dry run copied every output path once per phase.
- **The server, per request**: parsed every source file and evaluated the 200k-key expression in
  Python, copied the 401 MB database, and decided every node again. It now keeps the graph, one
  copy of the database and the status results until a source or the database changes, answers
  unchanged polls with `304` (`ETag`), computes status on the blocking pool (a `/health` waited
  2.5 s behind one), and computes `/state` ahead of the UI's polls.

### What still misses the targets

- `barca status` takes 2 s on this fixture against a 1 s target, and the server's first
  `/state` or `/nodes` after a change about the same. The time is the cache decision for each of
  the 200k keys (the run hash of each, its lookup, its output record), the work `barca get` does
  to decide what runs. Summarizing the output would not help: `status` already reports a
  partitioned node as counts and at most 20 missing keys; computing the counts is the cost.
- `GET /assets/{name}/schema` reads artifact shapes in a Python process (150 ms), on demand.

Commands (from the repository root; the fixture is about 1.5 GB, under
`benchmarks/read_routes/.fixture`):

```bash
benchmarks/read_routes/bench.sh                      # generate, seed (about 45 min), measure
benchmarks/read_routes/bench.sh <dir>                # measure a seeded project
python benchmarks/read_routes/bench.py <dir> --barca <path> --only /state,/nodes,status
```

## Re-run on current versions (2026-10-21)

### Setup

- **Machine:** AMD Ryzen AI MAX+ 395 (16 cores, 32 threads), 62 GiB RAM, Fedora 44, kernel
  7.2.8. No container.
- **Pinning:** every measured process ran under `taskset -c 16-31`. CPUs 16-31 are the SMT
  siblings of cores 0-15, where other agents were building and testing during the pass, so the
  measured processes shared physical cores with that load. The 1-minute load average is
  recorded before and after each scenario below; it ranged from 1 to 15.
- **Workers:** `BARCA_POOL_SIZE=16` and `BARCA_BENCH_WORKERS=16` (Prefect's `max_workers`),
  one per pinned CPU, except where a row says otherwise. Dagster's `materialize()` runs every
  step in process, one after another (see the README). Airflow runs `airflow dags test`, which
  without `--use-executor` also runs every task in process, one after another.
- **Versions:** barca 0.28.0 is a release build (`maturin develop --uv --release`, rustc
  1.99.0) of `main` at `8ce67c84`, the same code as the `v0.28.0` tag apart from the version
  bump. The older barca versions are the PyPI wheels. Dagster 1.13.26, Prefect 3.9.0 (released
  that morning; 3.8.8 was the previous release) and Airflow 3.3.2 with its 3.13 constraints
  file, each in its own uv venv. Python 3.13.16 everywhere except the Dagster project scaffold
  (Python 3.14.8, chosen by `create-dagster`).
- **Runner:** `hyperfine` is not installed, so `benchmarks/lib/interleave.py` ran each scenario:
  one warm-up round, then rounds of every command in turn (A B C A B C ...) so that load
  changes hit all frameworks alike. Tables give the median and the min–max range. Each timed
  run is a fresh process; the barca, Dagster and Prefect metadata stores persist across runs
  within a scenario, as with `bench.sh`.
- **What is timed:** wall time of each framework's `run.sh` (process start to exit), except
  Airflow, where `run.py` times `airflow dags test` and leaves out the `airflow db migrate`
  before it. barca runs with `--refresh-all`, so every step executes.

### Small pipelines

| Benchmark | barca 0.28.0 | Dagster 1.13.26 | Prefect 3.9.0 | Airflow 3.3.2 | Runs | Load before → after |
|---|---:|---:|---:|---:|---|---|
| trivial (1 asset) | 64 ms (61–74) | 1.07 s (0.90–1.26) | 5.09 s (4.81–5.34) | 5.05 s (4.80–5.84) | 10 | 10.9 → 9.7 |
| chain_100 | 112 ms (103–124) | 1.88 s (1.57–2.09) | 5.16 s (4.80–7.78) | 10.3 s (9.7–12.9) | 10 (Airflow 5) | 13.2 → 7.4 |
| deep_diamond (18) | 310 ms (265–342) | 1.19 s (1.05–1.31) | 5.13 s (4.68–5.70) | 6.45 s (5.97–7.35) | 10 | 7.4 → 5.7 |
| fan_out_500_50ms | 2.24 s (2.22–2.44) | 30.2 s (29.7–30.8) | 6.53 s (6.19–10.03) | 54.6 s (53.5–56.1) | 5 (Airflow 3) | 5.3 → 12.9 |

barca 0.27.0 from PyPI ran in the same rounds: 63 ms, 126 ms, 310 ms and 2.28 s.

Ratios to barca: Dagster 17×, 17×, 3.8× and 13×; Prefect 79×, 46×, 17× and 2.9×; Airflow
79×, 92×, 21× and 24×.

The trivial barca time moved between passes on the same build: 64 ms in this pass, 99 ms and
79 ms in two later passes when the machine was less loaded (table "barca across versions").
Read differences of a few tens of milliseconds as noise.

Commands (from the repository root, with each framework's `.venv` symlinked to its venv and
`AIRFLOW_BIN` set):

```bash
export BARCA_POOL_SIZE=16 BARCA_BENCH_WORKERS=16
B=benchmarks/trivial
python3 benchmarks/lib/interleave.py trivial.json --runs 10 --warmup 2 --internal airflow \
  --cmd "barca=$B/barca/run.sh" \
  --cmd "barca-0.27.0=BARCA=/path/to/barca-0.27.0/bin/barca $B/barca/run.sh" \
  --cmd "dagster=$B/dagster/run.sh" --cmd "prefect=$B/prefect/run.sh" \
  --cmd "airflow=$B/airflow/run.sh"
# chain_100: --runs 10 --warmup 1 --runs-for airflow=5
# deep_diamond: --runs 10 --warmup 1
# fan_out_500_50ms: --runs 5 --warmup 1 --runs-for airflow=3
```

### Partitioned: 10 steps × 1000 partitions = 10,000 steps

| Framework | Pattern | Time | Runs |
|---|---|---:|---|
| barca 0.28.0 | `partitions()` | 2.27 s (2.14–2.40) | 5 |
| barca 0.27.0 | `partitions()` | 3.08 s (2.85–3.40) | 5 |
| Dagster 1.13.26 | `StaticPartitionsDefinition`, one `materialize()` per key | 141 s (137–144) | 3 |
| Prefect 3.9.0 | `task.map()` | killed at 10 min; 3,050 of 10,000 task runs completed | 1 |
| Airflow 3.3.2 | `expand()`, `dags test`, PostgreSQL 18 metadata DB | killed at 10 min; 1,000 of 10,000 task instances succeeded | 1 |

Load average 15.2 → 5.9 (barca, Dagster), 6.3 → 2.9 (Prefect, Airflow). Each framework runs in
a child of `scripts/run_all.py`, which kills its process group after `BENCH_TIMEOUT` (600 s);
the time includes the child's imports. The Prefect count is from the temporary server's
`task_run` table and the Airflow count from `task_instance`, read after the kill. PostgreSQL ran
in a podman container whose processes were pinned to CPUs 16-31.

```bash
cd benchmarks/partitioned_10k/scripts
BARCA=/path/to/barca python3 run_all.py barca
/path/to/dagster-venv/bin/python run_all.py dagster
/path/to/prefect-venv/bin/python run_all.py prefect
AIRFLOW_BIN=/path/to/airflow-venv/bin/airflow \
  AIRFLOW_SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@127.0.0.1:55432/airflow \
  /path/to/airflow-venv/bin/python run_all.py airflow
```

(each under `taskset -c 16-31`, through `interleave.py` with `BENCH_RESULTS=/dev/stdout` and
`--internal` for every label, so the time `run_all.py` reports is the one used).

### barca across versions, same machine

To separate barca's own changes from the change of machine, the PyPI wheels of the versions
the June pages quoted ran on this machine, interleaved with 0.28.0 (`--no-cache` in place of
`--refresh-all`, which those versions did not have). Load average 1.6–4.

| Benchmark | barca 0.1.5 (2026-06-05) | barca 0.2.0 (2026-06-10) | barca 0.28.0 |
|---|---:|---:|---:|
| trivial | 42 ms (38–107); 32 ms in a 20-run recheck | 242 ms (238–278) | 99 ms (84–207); 79 ms in the recheck |
| chain_100 | 53 ms (46–99) | 255 ms (250–296) | 143 ms (115–385) |
| deep_diamond | 87 ms (75–91) | 1.39 s (1.36–1.39) | 360 ms (265–385) |
| fan_out_500_50ms | 1.69 s (1.69–1.70) | 5.28 s (5.27–5.28) | 2.31 s (2.23–2.37) |
| partitioned 10k (`get step_9`) | 0.42 s (0.40–0.42), 5 runs | not run | 2.27 s (table above) |

### Partition scaling (`benchmarks/partition_scaling`)

Three assets over N keys (`fetch → normalize → score`), `barca get score assets.py`,
`BARCA_POOL_SIZE=8` to match the #456 and #510 measurements. Cold deletes `.barca/` before
every run; warm runs with everything cached. Coordinator peak RSS from `/usr/bin/time -f %M`.

| Case | barca 0.24.2 | barca 0.26.1 | barca 0.27.0 | barca 0.28.0 |
|---|---:|---:|---:|---:|
| 2k cold | 1.99 s / 108 MB | 1.45 s / 78 MB | 1.51 s / 79 MB | 1.15 s / 76 MB |
| 2k warm | 330 ms / 41 MB | 400 ms / 50 MB | 413 ms / 50 MB | 314 ms / 47 MB |
| 20k cold | 300 s / 5.3 GB (1 run) | 11.7 s / 0.58 GB (1 run) | 11.6 s / 0.58 GB | 6.91 s / 0.60 GB |
| 20k warm | not run | not run | 3.25 s / 0.24 GB | 2.23 s / 0.24 GB |

Medians of 5 runs at 2k and 3 at 20k unless marked. 0.26.1, 0.27.0 and 0.28.0 ran interleaved;
0.24.2 ran afterwards on its own. Load average 1.5–4.8.

### Planning pipeline (`benchmarks/planning_pipeline`, 116 nodes)

The fixture from #250 (74 assets, 42 tasks, 262 edges; DuckDB, pandas and polars in every
worker), generated with `generate.py DEST`, `BARCA_POOL_SIZE=4` as in its tests.

| Case | Command | Steps run | barca 0.27.0 | barca 0.28.0 |
|---|---|---|---:|---:|
| cold | `barca run <all 42 tasks> assets.py --json` after deleting `.barca/` | 114 | 688 ms (608–702) | 674 ms (632–730) |
| warm | `barca get assets.py --json` | 0 (74 cached) | 30 ms (29–33) | 23 ms (23–25) |
| helper edit | `barca get assets.py --json` after editing the function in `drivers.py` that three driver assets call | 10 | 419 ms (405–440) | 403 ms (390–423) |

Each helper-edit run changes the multiplier in that function to a value not used before, so
every run sees a new edit. 5 runs cold and edit, 10 warm. Load average 2.1–4.7.

### Install, import and a two-asset pipeline

| Metric | barca 0.28.0 | Dagster 1.13.26 | Prefect 3.9.0 | Airflow 3.3.2 |
|---|---:|---:|---:|---:|
| Packages in a fresh venv (`uv pip install X`) | 1 | 48 | 103 | not measured |
| Venv size (`du -sm`) | 31 MB | 81 MB | 147 MB | not measured |
| Lockfile entries (`uv lock`, project depending on X) | 2 | 53 | 106 | not measured |
| Wheel (manylinux x86_64) | 13.9 MB | 2.0 MB | 7.0 MB | not measured |
| `python -c "import X"` (bare `python -c pass`: 13 ms) | 42 ms | 365 ms | 502 ms | 733 ms (`airflow.sdk`) |
| Two-asset pipeline, cold | 73 ms (67–76) | 3.64 s (3.45–3.94) | 4.59 s (4.37–4.91) | not measured |
| Same pipeline, everything cached | 13 ms (13–15) | not measured | not measured | not measured |

The `create-dagster@1.13.26 project` scaffold, which adds `dagster-dg-cli` and
`dagster-webserver` as dev dependencies, installs 98 packages (184 MB, 112 lock entries). The
two-asset pipeline is `raw_data → summary` (three rows, count and sum): `barca get pipeline.py`,
`dg launch --assets raw_data,summary` in that scaffold, and `python pipeline.py` with a
`@flow` calling two `@task`s. 10 runs each, interleaved, load average 2.7 → 1.6. `import barca`
spends most of its 29 ms above bare Python in `barca.api`, which imports `urllib.request`.

### What changed since June, and why

- **Partitions.** The 20k-key cold run went from 300 s and 5.3 GB of coordinator memory on
  0.24.2 to 11.7 s and 0.58 GB on 0.26.1: #456 (in 0.24.3) replaced the K² ordering edges
  between partition keys with one gate per step and indexed recorded outputs. 0.28.0 cuts the
  20k cold run again to 6.9 s and the warm run from 3.25 s to 2.23 s: #510 prepares each
  per-row metadata write once per transaction instead of once per row. #515 (failed keys'
  dependents) is not exercised here, since no key fails. The partitioned 10k comparison
  follows: 3.08 s on 0.27.0, 2.27 s on 0.28.0.
- **10k against June's 0.7 s.** barca 0.1.5 runs the same file in 0.42 s on this machine. It
  recorded no result per key (`final_output` is `null`), so a later run could not reuse a
  partition. By 0.18.0 each key was cached and recorded on its own, which is where the time
  between 0.42 s and 2.27 s goes.
- **Fixed cost per run.** 0.1.5 ran the trivial asset in 32–42 ms, 0.28.0 in 64–99 ms. With
  `BARCA_TRACE_TIMING=1` on 0.28.0 the worker's Python start and connect take about 30 ms and
  the run ledger, read stamps and persistence about 15 ms after the step finishes. 0.2.0's
  242 ms was the per-worker 200 ms shutdown sleep that the 2026-07-17 pass below fixed.
- **Workers start one at a time.** deep_diamond takes 87 ms on 0.1.5 and 310–360 ms on 0.28.0,
  fan-out 1.69 s against 2.24–2.31 s. The trace shows the coordinator start a worker, wait
  30–40 ms for it to connect, and only then start the next; a step that finished in the
  meantime is recorded after the wait. deep_diamond starts 6 workers this way (about 210 ms),
  fan-out 16 (about 0.55 s). Not changed in this PR.
- **The other frameworks.** Absolute June numbers came from an Apple Silicon Mac and are not
  comparable with this machine. Within each pass, Dagster stayed at 15–17× barca on trivial
  and went from 12× to 17× on chain_100 and from 12× to 13× on fan-out. Prefect's fan-out
  dropped from 30.7 s to 6.5 s because the harness now submits tasks with `.submit()` to a
  16-thread runner (fixed 2026-07-16); June called them directly, one after another. Airflow
  3.3's `dags test` takes 10 s on chain_100 and 55 s on fan-out, where June's Airflow 3.2.2
  pass recorded 79.5 s and 417 s. Dagster's 10k run took 141 s here against 95 s in June; the
  pattern (one `materialize()` per partition key) is unchanged.

## Standardized re-run via Docker harness (2026-07-17)

Ran via the new `benchmarks/docker/bench.sh` (see `benchmarks/README.md#reproducible-fairness-via-docker-recommended`):
Docker Desktop's Linux VM on an Apple Silicon Mac (M4 Max host, 16 cores/64GB — VM itself
provisioned with 12 vCPU/24GB), container `arm64` (aarch64), **hard-enforced** via `docker
run --cpuset-cpus=0-3 --memory=4g`  — 4 cores, 4GiB RAM, identical ceiling for barca,
Dagster, and Prefect alike, not just reported but actually unexceedable by the container.
barca Python 3.12 (uv venv baked into the image alongside the wheel), Dagster/Prefect each
in their own `uv sync`'d venv, also baked in at image build time so no timed run touches
the network. `/proc/cpuinfo` on this VM's kernel doesn't expose a `model name` field (ARM64
convention — `CPU part`/`CPU implementer` instead), hence "cpu model: unknown" in each run's
banner; two bugs this exposed are fixed as part of this pass, see Notes.
`--warmup 1 --runs 5` per each benchmark's own `bench.sh` defaults (`--warmup 3 --runs 10`
for `trivial`), `BARCA_BENCH_MEMORY=1` requested on every run but unavailable this pass —
see Notes.

**A first attempt on this environment surfaced a real barca-core bug, not just environment
noise — fixed before the table below, not after.** A first full pass showed dagster winning
or roughly tying on 14 of the 20 rows (`deep_diamond`, `etl_duckdb`, `etl_duckdb_dataframes`,
`large_payloads`, `map_reduce`, `mixed_io_cpu`, `multi_file_discovery`, `parallel_tasks`,
`partitioned_etl`, `partitioned_fan_in`, `resilience_pileup` (~tied), `spaceflights`,
`wide_join`, `wide_layers`) — a sharp reversal from the 2026-07-16 pass, where barca won
nearly everything. Re-running `deep_diamond`, `mixed_io_cpu`, and `wide_join` a second time
in isolation reproduced the same ratios within ~2-3%, ruling out sampling noise as the
explanation. `BARCA_TRACE_TIMING=1` (the waterfall tracer already in
`crates/barca-run/src/commands.rs`, see its doc comment) pointed at the actual cause: on
`deep_diamond`, the trace showed 18/18 steps complete by ~285ms into a ~1160ms total run —
the missing ~830ms was entirely inside a single call, `pool.shutdown()`. `fan_out_500`
showed the identical ~830ms shutdown cost despite doing 500x more real work, while
`chain_100` — which never needs more than one worker, since a linear chain has no
independent-branch parallelism to spawn a second one for — paid only ~200ms. That pointed
straight at `WorkerPool::shutdown()` in `crates/barca-service/src/io_loop.rs`: it looped over
every spawned worker *sequentially*, sending SIGTERM and then unconditionally sleeping
200ms before checking whether the process had exited (`graceful_kill()`) — a flat
`pool_size * 200ms` tax on every single run (~800ms for the default 4-worker pool),
regardless of how much or little actual work the run did. This bug isn't new — it's been in
every prior pass too — but a slower CPU (the 2026-07-16 pass's Intel Xeon @ 2.80GHz
container) made Dagster's own compute-bound overhead proportionally larger, which masked
barca's flat, CPU-speed-independent shutdown tax. On the much faster cores here (Apple M4
Max), Dagster's overhead shrank while barca's fixed `sleep()`-based teardown didn't, so it
started dominating wall time on every benchmark whose DAG isn't a single long chain.
**Fixed** in this PR: `shutdown()` now signals every worker first, then polls all of them
together for one shared 200ms grace window instead of sleeping 200ms per worker in
sequence, before falling back to SIGKILL for stragglers. Confirmed via the same tracer:
`deep_diamond`'s `pool_shutdown` phase dropped from ~830ms to ~9ms, and its total run time
roughly halved. The table below is the **post-fix** re-run — barca now wins or ties on
19/20 rows, restoring (and, on several rows, beating) the 2026-07-16 pass's pattern, with
`etl_duckdb` (1.06x dagster) and `large_payloads` (1.05x dagster) the only two within noise
of a tie, consistent with those two being the pass's known cross-process-serialization edge
cases (see the 2026-07-16 section's Notes on `etl_duckdb`).

| Benchmark | barca | dagster | prefect | barca vs dagster | barca vs prefect |
|---|---:|---:|---:|---:|---:|
| trivial | 37.7ms ± 1.7ms | 521.6ms ± 6.7ms | 4.108s ± 0.047s | 13.84x faster | 109.01x faster |
| chain_100 | 123.1ms ± 6.2ms | 1.101s ± 0.017s | 4.128s ± 0.051s | 8.94x faster | 33.53x faster |
| deep_diamond | 161.2ms ± 1.1ms | 652.2ms ± 3.6ms | 4.169s ± 0.050s | 4.05x faster | 25.86x faster |
| etl_duckdb | 1.047s ± 0.077s | 992.7ms ± 13.5ms | 10.241s ± 0.088s | **~tied** (dagster 1.06x) | 9.78x faster |
| etl_duckdb_dataframes | 394.9ms ± 16.2ms | 820.2ms ± 10.7ms | 4.355s ± 0.059s | 2.08x faster | 11.03x faster |
| fan_out_500 | 903.4ms ± 58.2ms | 2.306s ± 0.007s | 4.648s ± 1.032s | 2.55x faster | 5.15x faster |
| fan_out_500_50ms | 7.620s ± 0.053s | 35.415s ± 0.095s | 10.166s ± 0.047s | 4.65x faster | 1.33x faster |
| incremental_backfill | 608.6ms ± 12.2ms | 5.904s ± 0.032s | 41.773s ± 0.918s | 9.70x faster | 68.64x faster |
| large_payloads | 660.3ms ± 9.7ms | 629.1ms ± 5.7ms | 6.193s ± 0.030s | **~tied** (dagster 1.05x) | 9.38x faster |
| map_reduce | 197.0ms ± 8.4ms | 882.1ms ± 5.3ms | 4.192s ± 0.014s | 4.48x faster | 21.28x faster |
| mixed_io_cpu | 310.1ms ± 14.0ms | 1.038s ± 0.005s | 4.465s ± 0.756s | 3.35x faster | 14.40x faster |
| multi_file_discovery | 276.7ms ± 8.7ms | 862.5ms ± 3.9ms | 4.149s ± 0.037s | 3.12x faster | 15.00x faster |
| parallel_tasks | 150.1ms ± 2.0ms | 563.2ms ± 10.2ms | 3.975s ± 0.057s | 3.75x faster | 26.49x faster |
| partitioned_chain | 288.5ms ± 5.7ms | 1.276s ± 0.015s | 3.925s ± 0.057s | 4.42x faster | 13.60x faster |
| partitioned_etl | 149.8ms ± 3.8ms | 818.5ms ± 11.4ms | 3.973s ± 0.060s | 5.46x faster | 26.53x faster |
| partitioned_fan_in | 229.7ms ± 12.4ms | 978.6ms ± 6.6ms | 3.965s ± 0.086s | 4.26x faster | 17.26x faster |
| resilience_pileup | 1.934s ± 0.009s | 2.297s ± 0.028s | 5.915s ± 0.655s | 1.19x faster | 3.06x faster |
| spaceflights | 580.2ms ± 7.9ms | 1.058s ± 0.002s | 4.013s ± 0.046s | 1.82x faster | 6.92x faster |
| wide_join | 133.4ms ± 1.3ms | 599.7ms ± 14.9ms | 3.946s ± 0.061s | 4.50x faster | 29.59x faster |
| wide_layers | 360.6ms ± 6.5ms | 905.7ms ± 2.5ms | 3.910s ± 0.058s | 2.51x faster | 10.84x faster |

### Peak memory

Unavailable this pass. `BARCA_BENCH_MEMORY=1` was set on every run, but the opt-in
whole-process-tree memory measurement (`bench_mem_peak` in `benchmarks/lib/env.sh`) needs
to create its own child cgroup with a writable `cgroup.subtree_control` inside the
already-restricted outer container, which Docker Desktop's container doesn't expose without
`--privileged` (out of scope for a "minimal" harness) — every row correctly falls back to
reporting "memory measurement unavailable" per its documented graceful-degradation path
rather than a misleading number.

**Since fixed (2026-07-20):** the harness now runs the container `--privileged` and the
entrypoint delegates the cgroup v2 memory controller at boot, which makes the cgroup
peak-memory path work under Docker Desktop — first exercised by the scheduler-overhead
pass below. A future full-suite re-run would fill this table too.

### Notes

- **The worker-pool shutdown fix** (`crates/barca-service/src/io_loop.rs`,
  `WorkerPool::shutdown()`): previously, `graceful_kill()` was called once per worker in a
  plain `for` loop — each call sent SIGTERM, then unconditionally `std::thread::sleep`'d
  200ms before its first liveness check, only moving to SIGKILL if the worker was still
  alive after that. With `pool_size` workers (default 4) all needing termination at the end
  of a run, that's up to 4 sequential 200ms sleeps — ~800ms of pure `thread::sleep`, on
  every single `barca get`/`barca run` invocation, independent of workload size. Fixed by
  sending SIGTERM (and SIGCONT-then-SIGTERM for frozen `parallel()` workers) to every
  worker up front, then polling all of them together in one shared 200ms window (5ms poll
  interval) before SIGKILL-ing any stragglers — turning an O(pool_size) cost into O(1). This
  is a real, general barca-core performance fix, not benchmark-specific: any `barca`
  invocation that spawns more than one worker pays this tax on exit, so every real-world
  multi-asset project benefits, not just this suite.
- Two smaller bugs surfaced and fixed while building `benchmarks/docker/`, both specific to
  running the existing benchmark harness on ARM64 Linux for the first time (every prior
  pass ran x86_64):
  - `bench_env_banner()` in `benchmarks/lib/env.sh` unconditionally did
    `cpu_model="$(grep -m1 'model name' /proc/cpuinfo | ...)"`; ARM64's `/proc/cpuinfo` has
    no `model name` line (it uses `CPU part`/`CPU implementer` instead), so `grep` exits 1,
    and under the calling `bench.sh`'s `set -euo pipefail` that aborted the entire benchmark
    before hyperfine ever ran. Fixed by tolerating the failure (`|| true`) for both the CPU
    model and `free -h` lookups, falling back to "unknown" — matches the function's existing
    `${cpu_model:-unknown}` display fallback, which was already written assuming the
    assignment could come back empty but not that it could kill the script outright.
  - The runtime image was also missing `free` (`procps` isn't installed by default in the
    `bookworm-slim` base) — added explicitly for the same banner.
  - Root barca venv (`/work/.venv` in the image, `.venv` in local dev) needs
    `scikit-learn`, `pandas`, and `pyarrow` installed alongside the barca wheel itself —
    `spaceflights/barca/assets.py` and `etl_duckdb_dataframes/barca/assets.py` import them
    directly, and unlike the Dagster/Prefect sides there's no separate per-benchmark barca
    venv to isolate them in. This mirrors `.github/workflows/ci.yml`'s benchmark-smoke-test
    step, which does the same `pip install scikit-learn` / `pip install pandas pyarrow`
    alongside its own wheel-installed barca. Without this, both benchmarks failed their
    first hyperfine warmup run with a barca-side import error before any timing was
    collected.
- The Prefect `.submit()` fix from the 2026-07-16 "Further note" above is included in this
  pass (it landed on `main` before this pass ran) — Prefect still loses every single row by
  a wide margin regardless, consistent with the 2026-07-16 pass's conclusion that its high
  fixed per-run overhead dominates regardless of environment or concurrency fixes.

## Standardized re-run (2026-07-16)

Ran on this container: 4 vCPU (Intel Xeon @ 2.80GHz, pinned via `taskset -c 0-3`),
15 GiB RAM, barca Rust release build, Python 3.13 (barca) / 3.12 (Dagster, Prefect).
Worker count = 4 for all three frameworks (`BARCA_BENCH_CORES` default, `--warmup 1
--runs 5` except trivial at `--warmup 3 --runs 10`). Absolute times are inflated by
container overhead (cold PyPI-installed venvs, virtualized CPU, no dedicated
hardware, shared with whatever else is on the host) — read the **relative** ratios,
not the raw ms/s, and don't compare these numbers to the Apple Silicon rows above.

| Benchmark | barca | dagster | prefect | barca vs dagster | barca vs prefect |
|---|---:|---:|---:|---:|---:|
| trivial | 339ms ± 13ms | 1.98s ± 0.15s | 10.74s ± 0.24s | 5.85x faster | 31.68x faster |
| parallel_tasks | 1.28s ± 0.02s | 2.10s ± 0.06s | 11.46s ± 0.94s | 1.64x faster | 8.92x faster |
| resilience_pileup | 2.56s ± 0.02s ⚠ | 3.61s ± 0.04s | 11.75s ± 0.21s | 1.41x faster | 4.59x faster |
| chain_100 | 765ms ± 80ms | 3.88s ± 0.09s | 11.09s ± 0.13s | 5.07x faster | 14.50x faster |
| deep_diamond | 1.49s ± 0.04s | 2.41s ± 0.15s | 11.11s ± 0.17s | 1.62x faster | 7.46x faster |
| etl_duckdb | 4.44s ± 0.10s | 3.59s ± 0.22s | 47.63s ± 0.83s | **dagster 1.24x faster** † | 13.28x faster |
| etl_duckdb_dataframes ‡ | 1.54s ± 0.03s | 2.36s ± 0.05s | 9.56s ± 0.13s | 1.53x faster | 6.19x faster |
| fan_out_500 | 2.69s ± 0.06s | 8.59s ± 0.32s | 12.95s ± 0.15s | 3.20x faster | 4.82x faster |
| fan_out_500_50ms | 9.84s ± 0.55s | 34.89s ± 0.27s | 37.92s ± 0.16s | 3.55x faster | 3.85x faster |
| incremental_backfill | 16.25s ± 0.17s | 20.47s ± 0.29s | 108.52s ± 1.47s | 1.26x faster | 6.68x faster |
| large_payloads | 3.67s ± 0.40s | 2.14s ± 0.07s | 17.70s ± 0.12s | **dagster 1.72x faster** | 8.29x faster |
| map_reduce | 2.57s ± 0.07s | 3.09s ± 0.14s | 10.48s ± 0.04s | 1.20x faster | 4.08x faster |
| mixed_io_cpu | 3.07s ± 0.08s | 3.05s ± 0.11s | 11.27s ± 0.34s | **dagster 1.01x faster** (~tied) | 3.70x faster |
| multi_file_discovery | 3.16s ± 0.51s ⚠ | 3.15s ± 0.15s | 10.73s ± 0.33s | **~tied** (1.00x) | 3.40x faster |
| partitioned_chain | 3.37s ± 0.13s | 4.32s ± 0.05s | 11.45s ± 0.50s | 1.28x faster | 3.40x faster |
| partitioned_etl | 2.96s ± 0.06s | 2.95s ± 0.17s ⚠ | 10.98s ± 0.14s | **~tied** (1.00x) | 3.72x faster |
| partitioned_fan_in | 3.43s ± 0.11s | 3.49s ± 0.07s | 10.81s ± 0.11s | 1.02x faster (~tied) | 3.15x faster |
| spaceflights | 4.34s ± 0.22s | 4.01s ± 0.20s | 12.26s ± 0.17s | **dagster 1.08x faster** | 3.06x faster |
| wide_join | 3.14s ± 0.13s | 2.19s ± 0.08s | 11.18s ± 0.26s | **dagster 1.43x faster** | 5.10x faster |
| wide_layers | 3.53s ± 0.61s ⚠ | 3.47s ± 0.10s | 11.09s ± 0.21s | **~tied** (1.02x) | 3.19x faster |

⚠ = hyperfine flagged statistical outliers for that row's barca (or, for
partitioned_etl, dagster) measurement — see variance notes below.

† = stale as of the serialization fix described in Notes — `etl_duckdb`'s two
heaviest assets now use `serializer="pickle"`, closing this to ~1.07-1.14x
dagster-faster (within noise). The row above is left as originally measured
since it's what motivated the fix; see Notes for before/after numbers. ‡ =
`etl_duckdb_dataframes` was added later as a follow-up benchmark (same
topology, DataFrame/parquet payloads instead of dict-of-rows) and measured in
isolation via `bench.sh 8 2`, not as part of this table's single full-suite
pass — see Notes before comparing its absolute times to the other rows here.

### Variance

Relative standard deviation (σ/mean) per framework, averaged across the original
19 full-suite-pass rows (excludes `etl_duckdb_dataframes`, added later and
measured separately — see the table's ‡ footnote):
**barca ~5.2%, dagster ~3.6%, prefect ~1.9%**. Barca is consistently the noisiest
of the three here, and four rows crossed hyperfine's outlier-detection threshold
(resilience_pileup, multi_file_discovery, partitioned_etl's dagster leg,
wide_layers) — worst case was wide_layers at σ = 17% of the mean. Prefect and
dagster are quieter because their per-run cost is dominated by fixed Python
import/framework overhead, which swamps scheduler jitter; barca's per-run cost is
smaller in absolute terms, so the same container noise is a larger fraction of it.
This reads as environment noise (a shared, virtualized 4-vCPU container), not a
barca-specific issue — but it does mean any individual row within ~1.3x of 1.0
(the "~tied" ones above) shouldn't be read as a confident win either direction
without more runs or a quieter machine. `benchmarks/lib/env.sh` pins cores via
`taskset`, which helps, but can't fully isolate a shared host from noisy
neighbors the way dedicated hardware would.

### Peak memory (whole process tree)

Collected separately via `BARCA_BENCH_MEMORY=1` (opt-in — see
`benchmarks/README.md#methodology` — not part of the timed hyperfine runs above,
so it isn't in the variance figures either):

| Benchmark | barca | dagster | prefect |
|---|---:|---:|---:|
| trivial | 55.8 MB | 156.7 MB | 410.5 MB |
| chain_100 | 32.2 MB | 132.9 MB | 408.8 MB |
| deep_diamond | 62.6 MB | 120.5 MB | 373.7 MB |
| etl_duckdb | **287.6 MB** | 265.8 MB | 482.4 MB |
| etl_duckdb_dataframes | 258.2 MB | 174.4 MB | 386.7 MB |
| fan_out_500 | 66.1 MB | 136.5 MB | 404.1 MB |
| fan_out_500_50ms | 64.4 MB | 137.4 MB | 460.6 MB |
| incremental_backfill | 25.1 MB | 113.4 MB | 378.0 MB |
| large_payloads | 62.2 MB | 124.6 MB | 384.9 MB |
| map_reduce | 56.2 MB | 116.9 MB | 376.3 MB |
| mixed_io_cpu | 53.3 MB | 112.2 MB | 359.4 MB |
| multi_file_discovery | 56.6 MB | 116.4 MB | 373.6 MB |
| parallel_tasks | 63.2 MB | 117.0 MB | 395.4 MB |
| partitioned_chain | 54.7 MB | 119.6 MB | 381.7 MB |
| partitioned_etl | 56.1 MB | 115.1 MB | 370.4 MB |
| partitioned_fan_in | 55.2 MB | 117.2 MB | 371.8 MB |
| resilience_pileup | 52.8 MB | 119.5 MB | 372.5 MB |
| spaceflights | **409.4 MB** | 322.5 MB | 563.7 MB |
| wide_join | 54.6 MB | 87.6 MB | 361.6 MB |
| wide_layers | 55.6 MB | 90.8 MB | 371.5 MB |
| **median** | **56.1 MB** | **119.5 MB** | **378.0 MB** |

Barca's footprint is roughly half dagster's and a sixth to an eighth of prefect's
almost everywhere — except `etl_duckdb` and `spaceflights`, which spike to match
or exceed dagster's own footprint. Those are the same two benchmarks flagged below
as barca's genuine (not noise) losses, and the memory spike is the same root cause
showing up a second way — see Notes.

### Notes

- **Barca does not universally win here, and most of that turned out to be noise
  rather than a real result — verified, not assumed.** The table above was
  generated over roughly an hour; re-running individual rows afterward, in
  isolation, showed several "dagster wins" reverse completely (`wide_layers`:
  dagster-favored in the table above → barca 2.17x faster on rerun; `wide_join`:
  dagster 1.43x faster above → barca 1.29x faster on rerun; `large_payloads`:
  dagster 1.72x faster above → ~tied, barca 1.05x faster on rerun). The tell is in
  the CPU-time breakdown hyperfine already reports: dagster's `(user+sys)/wall` is
  ≈1.00 on almost every row (it's single-process and sequential — script mode, per
  the Execution modes table below — so wall time *is* CPU time, nothing hidden).
  Barca's ratio sits at 0.3–0.5 almost everywhere: most of its wall-clock time is
  spent *waiting* (process coordination, socket IPC, DB writes), which is exactly
  what a shared, virtualized container's scheduler jitter hits hardest — a
  multi-process architecture has more "waiting" surface for noise to land on than
  a single sequential process does.
- **`etl_duckdb` is the one benchmark confirmed real, not noise** — re-run twice
  (~1.24x, then ~1.40x dagster-faster) under different container load and it held
  both times, unlike the others above. Its CPU-time pattern is also qualitatively
  different: barca's *user* time is higher than dagster's here (barca is doing
  more total compute, not just waiting), and its peak memory (287.6 MB) roughly
  matches dagster's rather than sitting far below it like every other benchmark.
  The mechanism: `etl_duckdb` generates three separate 100k-row datasets
  (`raw_orders`, `raw_customers`, `raw_products`) that flow through *parallel*
  raw→staging→intermediate branches before merging. Barca's coordinator + separate
  Python workers is genuinely multi-process, so each parallel branch's 100k-row
  payload gets serialized to a JSON artifact on disk and deserialized by the next
  worker — real, repeated cross-process I/O and duplicated in-memory copies.
  Dagster's script-mode execution is single-process and sequential, so it just
  passes Python objects by reference between steps — zero serialization cost.
  `spaceflights` (sklearn models/dataframes, also flagged above) shows the same
  memory-spike signature and is worth the same suspicion, though it wasn't
  independently re-run to confirm reproducibility the way `etl_duckdb` was.
  `large_payloads` looks superficially similar (also large payloads) but is a
  *linear* chain — one worker handles it start to finish with no cross-process
  handoff — which is consistent with it turning out to be noise, not a real cost:
  the tax shows up when large payloads *and* parallel branching combine, not from
  payload size alone.
- **`etl_duckdb`'s loss was investigated further and substantially fixed** (not
  just diagnosed). Root cause was two-layered: (1) the cross-process
  serialization cost above was real, but (2) barca's own per-step timing was
  *undercounting* it — `_materialize()` in `python/barca/_worker.py` measured
  `elapsed`/`cpu_seconds` before calling `serialize()`, so the actual artifact
  write (the expensive part for large payloads) was invisible to barca's own
  cost model, `barca stats`, and `barca history`. Fixed by moving the
  measurement to wrap `serialize()` too — confirmed via a `BARCA_TRACE_TIMING=1`
  waterfall trace (new, permanent, zero-cost-when-unset debug env var) that
  `raw_orders`'s self-reported cost jumped from a wrong 396ms to a correct
  ~1049ms, and the run's previously-"unaccounted" ~1.6s coordination gap shrank
  to ~0.37s of legitimate, understood overhead (worker spawn + DB init/persist).
  This fix benefits any barca project with large-payload assets, not just this
  benchmark. Two follow-up changes then closed most of the actual gap:
  - **Pickle quick win** (`benchmarks/etl_duckdb/barca/assets.py`): added
    `serializer="pickle"` to `raw_orders` and `stg_orders`, the two heaviest
    payloads (14.9MB/8.1MB as JSON vs 5.3MB/3.4MB as pickle — pickle is both
    smaller and much faster to (de)serialize for this list-of-small-dicts
    shape: measured `json.dump` ~635ms vs `pickle.dump` ~64ms for
    `raw_orders`). This is an existing, already-shipped `@asset()` kwarg, not
    an engine change. Result, two confirming isolated runs
    (`bench.sh 8 2`): dagster's lead narrowed from 1.24-1.40x to **1.07x, then
    1.14x** — within noise of tied. One side effect worth documenting: pickled
    `raw_orders` drops under the in-process `_ArtifactLRU`'s 8MB cache
    threshold (`python/barca/_worker.py`), making it newly eligible for
    caching — but its only consumer runs on a different worker process, so the
    cache can never hit and the `copy.deepcopy()` mutation-safety guard
    (measured ~469ms for this payload) is pure waste on every read. Left
    unfixed (out of scope, core-engine cache logic) but noted for anyone
    chasing a similar case where deepcopy cost outweighs a cache that can't be
    hit.
  - **DataFrame + parquet rewrite** (new sibling benchmark,
    `benchmarks/etl_duckdb_dataframes/`, same 11-asset topology across all
    three frameworks so the comparison isn't conflated with a framework
    difference): rewrote each asset from manual Python loops over dict-of-rows
    to vectorized pandas (`groupby`/`merge`/`assign`). Barca auto-detects
    DataFrame return values and routes them to parquet
    (`detect_format()`/`resolve_format()` in `python/barca/_artifacts.py`) —
    no code changes needed beyond returning DataFrames; confirmed via
    `.barca/artifacts/` that every asset except the two dict-of-scalars mart
    outputs serialized as `.parquet`. This is a categorically faster
    mechanism than JSON or pickle for tabular data (vectorized, typed-array
    (de)serialization via pyarrow's C++ reader/writer, not Python-level object
    traversal), not just a smaller payload. Result: barca flipped from
    *losing* to dagster to **winning 1.53-1.57x faster**, confirmed across two
    isolated timing runs (1.55x, 1.53x) plus a `BARCA_BENCH_MEMORY=1` pass
    (1.57x, peak memory 258.2 MB vs dagster's 174.4 MB — both frameworks'
    memory dropped from the dict-of-rows version, since DataFrames are more
    memory-efficient than nested dicts in both). All three frameworks produce
    identical output values on this workload (exact match, not just within
    tolerance).
  - Net: the original `etl_duckdb` loss traced to a fixable barca-side gap
    (missing format optimization for large/tabular payloads), not an inherent
    architectural ceiling — the multi-process, cross-process-serialization
    design this benchmark stresses is real, but the *format* used for that
    serialization was the actual lever, and the DataFrame/parquet path is the
    strictly better one when the workload is tabular.
- Prefect is unaffected by any of the above — it loses every benchmark by a wide
  margin regardless of environment or re-run, consistent with a much higher fixed
  per-run overhead swamping everything else (confirmed by its own peak memory,
  6-8x barca's baseline, and `(user+sys)/wall` also ≈1.0 — it's not parallelizing
  in script mode either).
- **Takeaway**: don't trust any single hyperfine table from a shared/virtualized
  host at face value — re-run rows that look surprising in isolation before
  drawing conclusions, and check whether the CPU-time ratio and (if available)
  peak memory corroborate the wall-clock story. A re-run of this whole suite on
  dedicated hardware would settle both the noise question and give a cleaner
  baseline for the `etl_duckdb`/`spaceflights` cross-process-serialization cost.
- Fixed three pre-existing bugs uncovered while running this, unrelated to the
  CPU/RAM standardization work itself:
  - `parallel_tasks/{barca,dagster,prefect}/run.sh` called bare `barca`/`python`
    instead of the pinned venv binaries (worked only if a venv happened to
    already be active on `PATH`).
  - `resilience_pileup/barca/run.sh` was missing `--no-cache`, so every run after
    the first was a cache-hit no-op (measured: 2.5s cold vs 8ms warm) — the
    historical "330ms" figure above is suspect for the same reason.
    `resilience_pileup/prefect/run.py` had a variable name collision (`t0` was
    both a `@task` and the `__main__` timer, so every run raised
    `TypeError: 'float' object is not callable`) — always broken, not a
    regression from this change.
  - A real correctness bug in `barca-core`: dynamic partitions (`partitions_from`)
    combined with explicit `inputs={}` wiring to a downstream partitioned
    consumer could silently drop the dependency edge (root cause: partition-key
    chunks get bin-packed across dispatch streams by load alone, with no
    dependency awareness, so a consumer's chunk could be visited before its
    producer's). This broke `partitioned_etl` — confirmed pre-existing via
    bisect, not a regression from the adaptive-executor merge. Fixed in
    `coordinator.rs` (two-pass dependency resolution) and covered by a new Rust
    unit test plus `tests/integration/test_partitions.sh`, both wired into CI
    along with `tests/integration/test_benchmark_examples.sh` (runs every
    benchmark's barca side as a correctness smoke test on every PR).

## Scheduler overhead (daemon mode)

Unlike every table above (one-shot cold start), `scheduler_overhead` compares the
long-running **cron scheduler daemons**: `barca serve` vs `dagster dev` vs
`prefect .serve()`. See [`scheduler_overhead/README.md`](scheduler_overhead/README.md)
for the harness and fairness rationale.

Ran 2026-07-20 via `benchmarks/docker/bench.sh scheduler_overhead`: Docker
Desktop's Linux VM on an Apple Silicon Mac (M4 Max host), container `arm64`,
enforced `--cpuset-cpus=0-3 --memory=4g` — the same environment class as the
2026-07-17 full-suite pass above. Defaults: 3 fire-boundaries sampled per
framework (the observation window spans up to 5 minute-boundaries including
boot slack, hence 4–5 recorded fires), 60s idle window, 20s cadence window.
Unlike the 2026-07-17 pass, **peak memory worked this time**: the harness now
runs the container `--privileged` and delegates the cgroup v2 memory
controller at boot (see `benchmarks/docker/bench.sh` / `entrypoint.sh`) —
without that, Docker mounts `/sys/fs/cgroup` read-only and the measurement
falls back to "unavailable", which is exactly what the 2026-07-17 pass hit.
Caveat: the host was shared with unrelated running containers during this
pass; that adds CPU noise, but the effects measured here (seconds-scale poll
floors, hundreds-of-MB footprint gaps) are far above that noise floor.

Three dimensions:

1. **Trigger latency** — measured at a **1-minute cron** (`* * * * *`), the finest
   cadence all three share, so it is apples-to-apples. Expectation from the
   architecture: barca's ≤1s tick loop vs Dagster's ~30s daemon-eval interval and
   Prefect's ~10–15s runner poll (each floors how soon a fire can follow the tick).
2. **Idle footprint** — peak memory of the daemon holding 10 idle jobs. This is
   the closest head-to-head axis: barca is a single Rust process (workers spawned
   only on fire), Dagster runs a webserver + code server + schedule daemon, and
   Prefect's `.serve()` runs its own ephemeral API in-process.
3. **Minimum cadence** — **barca schedules sub-minute (6-field cron, 1-second
   resolution); Dagster and Prefect cannot express any cron finer than 1 minute.**
   Barca fires ~10× in a 20s window where the other two fire 0–1×.

| Dimension | barca | dagster | prefect |
|---|---|---|---|
| Trigger latency (median, 1-min cron) | **0.062s** | 4.929s | 3.698s |
| Idle footprint (peak MB, 10 jobs) | **7.9 MB** | 473.7 MB | 315.7 MB |
| Minimum cadence | **1 second** | 60 seconds | 60 seconds |

Full trigger-latency distribution (seconds past the minute boundary):

| framework | fires | min | median | p95 | max |
|---|---:|---:|---:|---:|---:|
| barca serve | 5 | 0.061s | **0.062s** | 0.218s | 0.218s |
| dagster dev | 4 | 1.782s | 4.929s | 5.882s | 5.882s |
| prefect serve | 5 | 1.402s | 3.698s | 5.52s | 5.52s |

Reading the results:

- **Latency**: barca's per-second tick loop fires ~60ms after the minute
  boundary, with worst case ~220ms. Dagster and Prefect land 1.4–5.9s late —
  better than their documented worst-case poll intervals (~30s daemon eval /
  ~10–15s runner poll) would allow in the worst case, but 20–80× barca's
  median. Dagster also recorded one fewer fire in the same window (4 vs 5):
  its first minute-boundary passed during daemon boot before the schedule was
  being evaluated.
- **Idle footprint**: barca's daemon holding 10 registered schedules is a
  single idle Rust process — **7.9 MB** peak over boot + 60s idle (workers
  only spawn when something fires; these jobs never fire). Dagster boots a
  webserver + code server + schedule daemon (473.7 MB), Prefect an in-process
  ephemeral API (315.7 MB) — a ~40–60× gap, and the closest thing this
  benchmark has to a pure head-to-head axis since nothing is executing.
- **Cadence**: barca's `*/2 * * * * *` fired exactly 10× in the 20s window, as
  scheduled. This axis is a capability difference, not a race — Dagster and
  Prefect cannot express any cron finer than 1 minute (see the fairness notes
  in the README).

## Methodology

### Environment
- **Hardware**: Apple Silicon (M-series), same machine for all benchmarks
- **Barca**: Python 3.14.3 (workspace .venv), Rust release binary
- **Dagster**: Python 3.12.0 (latest compatible), dagster latest
- **Prefect**: Python 3.12.0, prefect latest
- **Airflow**: Python 3.12.0, apache-airflow latest (3.2.2)
- **Python version note**: dagster, prefect, and airflow do not yet support Python 3.14

### Architecture (v0.2.0)

Barca uses a **stateless worker pool** with **Unix domain sockets** for coordination:
- Rust owns a global ready queue and assigns one task at a time to idle workers
- Workers receive tasks, execute, report back — no pre-assigned queues
- `parallel()` uses **SIGSTOP/SIGCONT** to freeze the requesting worker, spawn a temp replacement, and dispatch children across the pool
- Nested `parallel()` works recursively (frozen processes stack, active pool stays at `pool_size`)

### Execution modes tested

| Framework | Mode | Parallelism |
|---|---|---|
| **Barca** | multi-process | Rust spawns N Python workers via UDS (pool_size = cpu_count) |
| **Dagster** (script) | `materialize()` | Sequential in-process (only mode available in script mode) |
| **Dagster** (server) | `dagster dev` + GraphQL | multiprocess_executor spawns subprocess per asset |
| **Prefect** (sequential) | direct task calls | Sequential (default) |
| **Prefect** (parallel) | `ConcurrentTaskRunner` + `.submit()` | Thread-based concurrency (max_workers=16) |
| **Airflow** (dags test) | `dags test` | Sequential in-process (testing mode) |
| **Airflow** (LocalExecutor) | scheduler + trigger | Parallel subprocesses (requires PostgreSQL) |

### Measurement
- hyperfine with --warmup 2-3 for sub-100ms benchmarks (5-10 runs)
- hyperfine with --warmup 1 for longer benchmarks (3-5 runs)
- All times are wall-clock cold start (process spawn to exit)

## Summary: script mode (cold start)

All frameworks invoked as scripts — no pre-started servers.

| # | Benchmark | barca | dagster | prefect | airflow |
|---|---|---:|---:|---:|---:|
| 1 | Trivial (1 asset) | **38ms** | 500ms | 3.6s | 3.5s |
| 2 | Chain 100 (linear) | **72ms** | 999ms | 3.7s | 83s |
| 3 | Fan-out 500 (no work) | **439ms** | 2.1s | 4.3s | — |
| 4 | Fan-out 500×50ms | **2.2s** | 31.5s | 31.2s | 461s |
| 5 | Spaceflights (sklearn) | **720ms** | 1.1s | 3.8s | — |
| 6 | Deep Diamond (18 assets) | **159ms** | 678ms | 4.0s | 17s |
| 7 | Wide Layers (63 assets) | **1.2s** | 919ms | 3.9s | — |
| 8 | Mixed I/O+CPU | **334ms** | 1.1s | 4.0s | — |
| 9 | Large Payloads (10k rows) | **210ms** | 631ms | 6.0s | — |
| 10 | Map/Reduce (1→50→1) | **443ms** | 917ms | 4.1s | — |
| 11 | Multi-file (50 files) | **60ms** | 911ms | 4.0s | — |
| 12 | ETL Pipeline (100k rows) | **500ms** | 953ms | 14.2s | — |
| 13 | Wide Join (10→1) | **267ms** | 635ms | 4.1s | — |
| 14 | Backfill (10-step × 10) | **282ms** | 6.2s | 40.1s | — |
| 15 | Partitioned Chain (3×50) | **1.2s** | — | — | — |
| 16 | Resilience Pileup | **330ms** | — | — | — |
| 17 | parallel(1000) tasks | **1.7s** | — | — | — |
| 18 | Nested parallel (3×5) | **650ms** | — | — | — |

*Rows 5-14 dagster/prefect numbers from 2026-06-03 run; barca numbers updated 2026-06-10.*

## Internal performance profile

Profiler thresholds (all pass):

| Check | Measured | Threshold |
|---|---:|---:|
| Trivial (total) | 31ms | <100ms |
| Plan 100 nodes | 5.6ms | <50ms |
| Plan 2002 nodes | 21ms | <500ms |
| Per-step overhead | 0.40ms | <1.0ms |

### Timing breakdown (trivial, 1 asset)

| Phase | Time |
|---|---:|
| Rust parse + plan | 4ms |
| Python process spawn | ~18ms |
| UDS connect + execute + serialize | ~5ms |
| DB init + write | ~5ms |
| **Total** | **32ms** |

Python process startup is the dominant fixed cost. For workloads with >10 steps, it amortizes to <0.6ms/step.

## Parallel mode comparison (fan_out_500_50ms)

500 independent tasks, each sleeping 50ms. Sequential minimum: 25.0s.

| Framework | Mode | Time | Speedup vs sequential |
|---|---|---:|---:|
| **Barca** | 16 worker processes (UDS) | **2.2s** | 11.4x |
| **Prefect** | ConcurrentTaskRunner (16 workers) | **4.2s** | 6.0x |
| Dagster | script mode (sequential) | 31.5s | 1.0x |
| Prefect | script mode (sequential) | 31.2s | 1.0x |
| Dagster | server + multiprocess_executor | 68.5s | 0.5x (slower than sequential!) |

### Dynamic parallel dispatch (v0.2.0)

`parallel()` at runtime — dispatches tasks dynamically, not known at plan time.

| N items | Time | Notes |
|---:|---:|---|
| 10 | 300ms | includes process spawn overhead |
| 200 | 530ms | previously hung in v0.1.x |
| 1000 | 1.7s | 1000 unique results, SIGSTOP/SIGCONT |
| Nested 3×5 | 650ms | 3 outer × 5 inner = 15 leaf tasks |

## Reproducing

The commands of the June 2026 pass, kept as they were. They no longer work as written: the
glob also matches the `airflow/` and `*_server/` scripts, and `/tmp/parallel_1000.py` was never
in the repository. Run each benchmark's `bench.sh` instead ([README.md](README.md)).

```bash
cargo build --release && maturin develop --release

# Script-mode benchmarks:
for bench in trivial chain_100 fan_out_500 fan_out_500_50ms spaceflights deep_diamond \
             wide_layers mixed_io_cpu large_payloads map_reduce multi_file_discovery \
             etl_duckdb etl_duckdb_dataframes wide_join incremental_backfill \
             partitioned_chain partitioned_etl partitioned_fan_in resilience_pileup \
             parallel_tasks; do
  echo "=== $bench ==="
  hyperfine --warmup 1 --runs 3 benchmarks/$bench/*/run.sh
done

# Performance profiler:
python benchmarks/perf/profile.py

# Parallel tasks:
barca run fan_out_1000 /tmp/parallel_1000.py --agent
```
