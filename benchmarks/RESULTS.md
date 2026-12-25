# Benchmark results

## Barca 0.60.0

[Partition benchmarks for Barca, Dagster and Prefect](framework_partitions/0.60.0.md)
covers the December 7 measurements of 5,000-key runtime and process-tree memory.

## December 3 baseline

The original baseline was measured on 2026-12-03, on one machine, from two builds of main:

- **`815e79b5`** (0.52.0 plus #1217), where the pass started and where most of it was taken:
  every section below unless it says 0.54.0.
- **0.54.0** (`593324a0`), which main reached during the pass (#1221 artifact directories,
  #1222 and #1226 steps across phases, #1227 the end of a run with a store). The scale suite,
  the fixed-cost comparison and the merge gate were run again on it:
  [0.54.0 against `815e79b5`](#0540-against-815e79b5) has both builds side by side. The framework
  comparison and the other harnesses were not repeated on 0.54.0.

Both are `maturin develop --uv --release` (the release profile, fat LTO: what wheels ship).
"0.39.4", "0.51.1" and "0.52.0" in a comparison are the PyPI wheels of those versions.

- **Machine**: AMD Ryzen AI Max+ 395 (16 cores, 32 threads), 62 GiB, Fedora 44, Linux 7.2.8,
  btrfs on NVMe. Python 3.14.8, DuckDB 2.0.1, pyarrow 26.0.1, hyperfine 2.0.0.
- **Load**: the machine was shared with other builds all day. The 1-minute load average is
  beside each group of numbers; it ranged from 3 to 60 during the runs recorded here (runs taken
  above that were thrown away and repeated, except where a row says otherwise). Read a wall
  time together with its load: the same command was measured at 10 s (load 11) and 26 s
  (load 29). Ratios within one table hold better than absolute times, and CPU time and peak
  memory do not move with load.

Earlier passes, on other machines and versions, are in [HISTORY.md](HISTORY.md), unchanged.
[What was not re-run](#not-re-run-in-this-pass) lists the sections of it that still stand as the
latest measurement. [Findings](#findings) lists what these numbers show that is not filed
anywhere yet, and which of them 0.54.0 already answers.
[Unpartitioned DAGs after #1237](#unpartitioned-dags-after-1237) was added on 2026-12-04.
[Fixed cost after #1253](#fixed-cost-after-1253) was added on 2026-12-04.
[The shape of #1160](#the-shape-of-1160) was added on 2026-12-04, on 0.56.0.

## 0.54.0 against `815e79b5`

`benchmarks/scale` (described under [Scale suite](#scale-suite)), pool 8 (pool 4 for the #1192
shape), one cold run per cell unless it says otherwise. Raw rows:
[`scale/results/2026-12-03-0.54.0.jsonl`](scale/results/2026-12-03-0.54.0.jsonl).

### The shape of #1192, with and without a store

Back to back, load 5 to 16.

| | `815e79b5` | 0.54.0 |
|---|---:|---:|
| Local, cold `get` | 43.4 s | 40.2 s |
| `file://` store, cold `get` | 588 s | 48.1 s |
| of it `steps` / `record` / `publish` / `backup` | 403 / 180 / 2.2 / 0.7 s | 42.9 / 3.3 / 0.3 / 0.3 s |
| Coordinator / tree peak, store | 1,555 / 2,780 MiB | 1,034 / 2,385 MiB |
| Cached `get`, store | 0.74-0.82 s (earlier run) | 0.53 s |
| `status --json`: local / store | 5.2 s / 0.9 s (earlier run) | 4.8 s / 0.64 s |
| Disk after the cold run, store beside it | 989 MB, 8 backup objects | 450 MB, 4 backup objects |
| Directories after the cold run, local | 144,766 | 28,631 |

With a store, 0.54.0 is 12 times faster on this shape and within 8 s of the local run. Two
earlier `815e79b5` runs of the same project took 485 s ("The shape of #1192" below).

### Unpartitioned DAGs: slower on 0.54.0

`generate.py dag --shape layered`, the two builds alternating, load 4 to 10.

| Nodes | Build | Cold `get` | `plan` | `start` | `steps` | Cached `get` |
|---:|---|---:|---:|---:|---:|---:|
| 10,000 | `815e79b5` | 10.2 s | 0.93 s | 7.4 s | 1.5 s | 1.03 s |
| 10,000 | 0.54.0 | 10.0 s | 0.79 s | 6.5 s | 2.4 s | 1.03 s |
| 20,000 | `815e79b5` (2 runs) | 19.8, 23.3 s | 2.8, 2.6 s | 13.5, 17.2 s | 3.0, 2.9 s | 3.3, 3.2 s |
| 20,000 | 0.54.0 (2 runs) | 35.6, 25.0 s | 2.7, 2.8 s | 25.1, 14.0 s | 7.2, 7.4 s | 3.2, 3.4 s |
| 50,000 | `815e79b5` (2 runs) | 59.2, 72.2 s | 16.2, 16.7 s | 34.0, 45.8 s | 7.5, 8.1 s | 18.0, 18.9 s |
| 50,000 | 0.54.0 (2 runs) | 119, 126 s | 16.2, 16.5 s | 63.6, 70.2 s | 37.2, 37.6 s | 18.6, 19.0 s |
| 100,000 (layers of 100) | `815e79b5` | 180 s | 79.0 s | 82.0 s | 15.6 s | 91.6 s |
| 100,000 (layers of 100) | 0.54.0 | 435 s | 130 s | 97.9 s | 203 s | 146 s |

The time in steps grew 1.6 times at 10,000 nodes, 2.5 times at 20,000, 4.8 times at 50,000 and
13 times at 100,000: it was linear in the node count on `815e79b5` and is not on 0.54.0. At
50,000 nodes the start of the run is also about 30 s slower in both pairs. Planning and the
cached `get` are the same at 10,000 to 50,000; the two 100,000-node rows were taken two hours
apart, one run each, so their `plan` difference is not established. `status --json` at 50,000
on 0.54.0: 41.6 s cold, 39.8 s warm, 1,014 MiB, at load 17 (the `815e79b5` figure was taken at
load 140 and is not comparable). 0.54.0 writes two directories per unpartitioned asset
(10,005 files in 20,006 directories) where `815e79b5` wrote one.

### Unpartitioned DAGs after #1237

Measured on 2026-12-04, same machine. Three release builds: `815e79b5`; main at `4b664d0a`
(0.54.0 plus a time zone change, the run loop of 0.54.0 and 0.55.0); and `4b664d0a` with the
fix of #1237 (reading a node that ended no longer walks the nodes still open:
[phase barriers](../docs/engineering/phase-barriers.md)). `generate.py dag --shape layered`,
pool 8, every run from scratch, the three builds alternating; the 1-minute load average when
each run started is in the last column. Raw rows:
[`scale/results/2026-12-04-1237.jsonl`](scale/results/2026-12-04-1237.jsonl).

On the machine's disk (btrfs on NVMe):

| Nodes | Build | Cold `get` | `plan` | `start` | `steps` | Coordinator CPU | Load |
|---:|---|---:|---:|---:|---:|---:|---:|
| 20,000 | `815e79b5` | 34.0, 24.6 s | 2.7, 2.7 s | 28.3, 18.7 s | 2.3, 2.3 s | 7.6, 7.4 s | 6, 4 |
| 20,000 | `4b664d0a` | 31.1, 37.4 s | 2.7, 2.7 s | 21.2, 27.5 s | 6.4, 6.6 s | 12.2, 12.4 s | 4, 3 |
| 20,000 | with the fix | 20.8, 33.7 s | 2.7, 2.7 s | 14.7, 27.8 s | 2.6, 2.5 s | 7.7, 7.8 s | 4, 3 |
| 50,000 | `815e79b5` | 82.9, 70.4 s | 19.1, 19.3 s | 56.7, 44.0 s | 5.7, 5.5 s | 30.9, 31.4 s | 3, 4 |
| 50,000 | `4b664d0a` | 137, 107 s | 17.5, 18.1 s | 80.2, 47.5 s | 37.6, 39.4 s | 63.6, 66.0 s | 3, 3 |
| 50,000 | with the fix | 72.1, 80.2 s | 19.2, 17.9 s | 44.8, 53.9 s | 6.4, 6.6 s | 32.2, 31.7 s | 4, 5 |
| 100,000 (layers of 100) | `815e79b5` | 255 s | 135 s | 102 s | 15.7 s | 161 s | 14 |
| 100,000 (layers of 100) | `4b664d0a` | 380 s | 122 s | 95.7 s | 158 s | 298 s | 6 |
| 100,000 (layers of 100) | with the fix | 239 s | 123 s | 100 s | 13.2 s | 149 s | 5 |

On tmpfs, which takes the disk out of it (the start of a run is then under 2 s):

| Nodes | Build | Cold `get` | `plan` | `steps` | Coordinator CPU | Load |
|---:|---|---:|---:|---:|---:|---:|
| 20,000 | `815e79b5` | 6.6, 6.2, 5.4 s | 2.7, 3.5, 2.6 s | 3.0, 1.8, 1.9 s | 5.6, 5.9, 5.1 s | 11, 9, 9 |
| 20,000 | `4b664d0a` | 10.1, 10.5, 10.0 s | 2.8, 2.9, 2.7 s | 6.4, 6.5, 6.4 s | 10.3, 10.6, 10.3 s | 11, 9, 9 |
| 20,000 | with the fix | 6.0, 5.8, 5.8 s | 2.7, 2.8, 2.7 s | 2.1, 2.0, 2.0 s | 5.6, 5.5, 5.4 s | 9, 9, 8 |
| 50,000 | `815e79b5` | 25.3, 24.1, 36.0 s | 16.1, 16.5, 25.2 s | 6.9, 4.7, 8.0 s | 23.2, 23.6, 33.0 s | 8, 8, 10 |
| 50,000 | `4b664d0a` | 60.3, 58.4, 85.0 s | 18.8, 17.4, 27.5 s | 39.1, 38.5, 55.1 s | 60.9, 59.1, 75.7 s | 8, 7, 43 |
| 50,000 | with the fix | 25.3, 29.2, 25.3 s | 18.1, 20.7, 17.8 s | 4.9, 5.8, 5.0 s | 25.0, 28.8, 25.0 s | 9, 10, 86 |

- **The time in steps is back to what `815e79b5` took**: 2.5 s against 2.3 s at 20,000 nodes
  on disk, 6.5 s against 5.6 s at 50,000 and 13.2 s against 15.7 s at 100,000 (one run each
  at 100,000), where `4b664d0a` took 6.5, 38.5 and 158 s. The coordinator's CPU for the whole
  command is the same as on `815e79b5` to within 3%.
- **The start of a run did not get slower in 0.54.0.** The 34 to 46 s against 64 to 70 s of the
  first pass was the disk: `start` is 14.7 to 28.3 s at 20,000 nodes and 44 to 80 s at 50,000
  for all three builds here, in no order, and 0.3 s and 0.9 s on tmpfs for all three. Both
  builds use the same CPU up to the trace mark `db_run_started` (5.83 s at 20,000 nodes); the
  wall time there is one database commit per new definition (finding 3 below).
- **A partitioned project is unchanged by the fix**: `generate.py partitions --keys 100000`
  from scratch on disk took 27.1 and 27.1 s on `815e79b5`, 30.0 and 38.4 s on `4b664d0a` and
  27.5 and 36.9 s with the fix (load 5 to 15; the second round was slower for both).
- An earlier attempt on disk at load 40 to 78, most of it other processes waiting for the
  disk, was thrown away: the same binary's `steps` at 20,000 nodes ranged from 2.9 to 28.6 s.
  The coordinator's CPU in those nine runs was 8.9 to 14.9 s on `815e79b5`, 12.4 to 24.7 s on
  `4b664d0a` and 12.3 to 15.1 s with the fix.

`benchmarks/phase_barriers` (what #1222 and #1226 were for) with the fix, `fast` build, two
runs each, first step start to last step end: `hard` 4.25 and 4.26 s, `chains` 4.26 and 4.29 s,
`keys` 14.3 s with 4 workers and 9.05 and 9.08 s with 8, as recorded for those changes. `wide`
(10.9 and 11.0 s with 8 workers against 10.8 s by inputs alone) and `prep` (3.03 s against
3.00 s) were generated with `generate.py`'s default step times, which are longer than the ones
their recorded figures used; `origin/main` without the fix measures the same on the same
projects (10.9 s and 3.05 s).

The merge gate's new check (`scripts/perf-gate.py` `unpartitioned`,
[performance](../specs/behavior/performance.md#gates)) runs this DAG at 2,000 and at 20,000
nodes, `fast` builds:

| | With the fix | Without |
|---|---:|---:|
| What the run loop looked at per node read (`run_loop_work`), 300 to 20,000 nodes | 4.83-5.00 (4.00 for `--shape deep` and `wide` at 2,000) | 155 at 300 nodes, 2,505 at 5,000 (one walk put back) |
| CPU per node, first quarter of 20,000 nodes against 2,000 nodes | 1.09-1.79 (8 runs pinned to 4, 8 and 32 CPUs, load 3-9) | 5.1, 6.8 (`f12adcd4`, pinned to 4 CPUs) |
| Limits | 10 and 4 | |

The check takes 27 to 40 s on this machine's disk, the whole gate 40 s. Its first form timed 5,000 nodes against
1,000 with a limit of 1.5 and failed on the fixed build on the CI runner (1.77): here the fixed
build measured 0.90 to 1.23 unpinned at load 10 to 58 and 1.30 to 1.48 pinned to 4 CPUs, the
unfixed one 1.89 to 2.68. With that form the whole gate, `fast` builds at load 10: the fix
1.07, every other budget met (trivial 52.8 ms and 17,644 KiB, one key of 5,000 changed 12.1 ms
and 18,768 KiB; 17,808 and 19,068 KiB without the fix).

### Partitioned assets

| | `815e79b5` | 0.54.0 |
|---|---:|---:|
| 100,000 keys, cold `get` (back to back, load 5) | 30.8 s, 1,048 MiB | 30.9 s, 907 MiB |
| 100,000 keys, 10 keys added | 5.6 s, 715 MiB | 5.7 s, 686 MiB |
| 100,000 keys, directories after the cold run | 200,007 | 523 |
| 300,000 keys, cold `get` | 262 s (load 26), 3,288 MiB | 141 s (load 22), 2,765 MiB |
| 300,000 keys, 10 keys added | 17.2 s, 2,149 MiB | 23.5 s, 2,059 MiB |
| 300,000 keys, `--dry-run` / `status` | 6.8 s / 7.8-9.1 s, 1,824 MiB | 5.5 s / 8.4-8.5 s, 1,820 MiB |
| 300,000 keys, `gc --max-size off` / `--max-size 1` | 44.1 s / 63.1 s | 73.0 s / 109 s |
| 300,000 keys, directories left after `gc --max-size 1` | 600,027 | 525 |
| 1,000,000 keys, cold `get` | 451 s, 10,860 MiB (tree 13,785) | 488 s, 9,293 MiB (tree 12,492) |
| 1,000,000 keys, of it `record` | 40.7 s | 63.5 s |
| 1,000,000 keys, cached `get` | 1.9 s | 2.5 s |
| 1,000,000 keys, `--dry-run` / `status` | 17.2 s / 29.9 s, 6,225 MiB | 18.8 s / 29.8 s, 6,209 MiB |
| 1,000,000 keys, 10 keys added | 69.2 s, 7,225 MiB | 74.0 s, 6,920 MiB |
| 1,000,000 keys, files / directories | 2,000,005 / 2,000,007 | 2,000,005 / 523 |

Except for the first three rows the two columns were taken hours apart, one run each, so only
the memory and the directory counts are comparisons; the times say that nothing here moved by
a large factor. gc at 300,000 keys took longer on 0.54.0 in its one run (it now removes the
emptied directories); gc at 100,000 keys took 12.0 and 19.2 s on 0.54.0 against 11.4 and 25.2 s.

### Batched steps and fan-ins

| | `815e79b5` | 0.54.0 |
|---|---:|---:|
| batched relation, 100,000 keys, alternating, 2 runs each (load 5-10) | 15.5, 15.1 s | 16.2, 16.4 s |
| batched relation, 500,000 keys, back to back (load 6) | 89.8 s, `record` 7.3 s, 2,840 MiB | 110 s, `record` 11.6 s, 2,491 MiB |
| batched dict, 100,000 keys | 14.1 s (load 37) | 20.3 s (load 28) |
| fan-in, 100,000 keys | 54.8 s, 1,512 MiB (load 26) | 66.7 s, 1,295 MiB (load 25) |

The 500,000-key pair is one run each; a second 0.54.0 run two hours earlier took 122 s with
`record` 14.9 s.

### Fixed cost and the merge gate

Interleaved, 10 runs each, pool 16, load 3 to 4:

| Pipeline | 0.39.4 | 0.52.0 | `815e79b5` | 0.54.0 |
|---|---:|---:|---:|---:|
| trivial | 47.2 ms (44.6-53.2) | 59.8 ms (56.7-66.0) | 60.2 ms (56.7-67.4) | 63.4 ms (56.3-74.1) |
| chain_100 | 111.3 ms (102-132) | 125.2 ms (123-138) | 123.9 ms (117-151) | 127.2 ms (115-131) |
| fan_out_500_50ms | 1.730 s (1.722-1.746) | 2.180 s (2.160-2.194) | 2.163 s (2.146-2.174) | 2.165 s (2.152-2.178) |

`scripts/perf-gate.py` on 0.54.0: all budgets met. Trivial wall median 55.4 ms (51.5-58.7),
coordinator CPU 10.6 ms, coordinator peak 17,404 KiB (16,268 KiB on `815e79b5`; the limit is
20,480 KiB since #1232); one key of 5,000 changed 12.9 ms of coordinator CPU and 17,460 KiB;
history `plan_reasons` 1.7 ms.

## Framework comparison

`benchmarks/<name>/bench.sh`: hyperfine, 3 warmups, 10 runs, every process pinned to cores 0-3
with 4 workers (`benchmarks/lib/env.sh`), each framework running the same pipeline from scratch.
Dagster 1.13.31 (1.13.7 in `trivial`), Prefect 3.9.6. Mean ± σ; memory is the largest process.
barca's memory was 23 to 28 MiB in every row, Dagster's 120 to 145 MiB, Prefect's 220 to 230 MiB.

| Benchmark | barca | Dagster | Prefect | Dagster / barca | Prefect / barca | Load |
|---|---:|---:|---:|---:|---:|---:|
| trivial | 91 ± 14 ms | 1.67 ± 0.07 s | 6.36 ± 0.15 s | 18× | 70× | 40 |
| chain_100 | 223 ± 35 ms | 3.03 ± 0.09 s | 7.09 ± 0.82 s | 14× | 32× | 39 |
| deep_diamond | 188 ± 50 ms | 2.06 ± 0.15 s | 7.43 ± 0.84 s | 11× | 40× | 35 |
| wide_join | 108 ± 5 ms | 1.78 ± 0.05 s | 6.27 ± 0.18 s | 17× | 58× | 36 |
| wide_layers | 132 ± 5 ms | 2.54 ± 0.07 s | 4.97 ± 0.48 s | 19× | 38× | 32 |
| map_reduce | 116 ± 8 ms | 1.72 ± 0.07 s | 4.82 ± 0.17 s | 15× | 41× | 23 |
| multi_file_discovery | 104 ± 4 ms | 3.02 ± 0.69 s | 5.58 ± 0.37 s | 29× | 54× | 20 |
| fan_out_500 | 222 ± 12 ms | 4.16 ± 0.30 s | 5.86 ± 0.13 s | 19× | 26× | 19 |
| fan_out_500_50ms | 6.78 ± 0.02 s | 30.95 ± 0.68 s | 11.61 ± 0.69 s | 4.6× | 1.7× | 17 |
| incremental_backfill | 1.08 ± 0.32 s | 13.53 ± 0.91 s | 48.27 ± 2.68 s | 13× | 45× | 13 |
| spaceflights | 1.08 ± 0.48 s | 1.89 ± 0.36 s | 5.24 ± 0.30 s | 1.8× | 4.9× | 12 |
| mixed_io_cpu | 333 ± 6 ms | 1.51 ± 0.14 s | 4.37 ± 0.33 s | 4.5× | 13× | 12 |
| etl_duckdb | 813 ± 92 ms | 1.93 ± 0.12 s | 15.04 ± 0.64 s | 2.4× | 19× | 9 |
| etl_duckdb_dataframes | 782 ± 108 ms | 1.67 ± 0.13 s | 5.66 ± 1.11 s | 2.1× | 7.2× | 7 |
| large_payloads | 582 ± 28 ms | 1.20 ± 0.13 s | 7.71 ± 0.50 s | 2.1× | 13× | 11 |
| partitioned_chain | 187 ± 49 ms | 1.87 ± 0.03 s | 4.82 ± 0.65 s | 10× | 26× | 9 |
| partitioned_etl | 106 ± 5 ms | 1.61 ± 0.23 s | 4.65 ± 1.08 s | 15× | 44× | 19 |
| partitioned_fan_in | 123 ± 5 ms | 1.71 ± 0.10 s | 5.00 ± 0.39 s | 14× | 41× | 13 |
| collect_fan_in | 114 ± 5 ms | 1.46 ± 0.05 s | 4.53 ± 0.07 s | 13× | 40× | 11 |
| parallel_tasks | 112 ± 6 ms | 1.13 ± 0.06 s | 4.36 ± 0.23 s | 10× | 39× | 9 |
| resilience_pileup | 1.68 ± 0.01 s | 2.64 ± 0.07 s | 7.40 ± 0.78 s | 1.6× | 4.4× | 8 |

`fan_out_500_50ms` on 4 workers is bounded by the work itself (500 × 50 ms / 4 = 6.25 s), so
barca's 6.78 s is 0.53 s over the floor. The first five rows were taken at load 32 to 40 and are
the least reliable: the same five at load 23 to 60 gave barca 101, 292, 133, 105 and 128 ms.

The Airflow harnesses, the `*_server` variants, the Docker harness (`benchmarks/docker`) and
`framework_partitions` were not run; their last numbers are in HISTORY.md.

## Fixed cost per run

### Across versions

A second round, with 0.54.0, is under [0.54.0 against `815e79b5`](#0540-against-815e79b5).

`benchmarks/lib/interleave.py`: the versions run in alternating rounds, 2 warmups and 10 runs
each, cores 16-31, pool 16, so load falls on all of them alike. Median (min to max), load 21 to 24.

| Pipeline | 0.39.4 | 0.51.1 | 0.52.0 | main (`815e79b5`) |
|---|---:|---:|---:|---:|
| trivial (1 asset) | 60.7 ms (54.9-67.9) | 74.8 ms (70.2-83.3) | 76.6 ms (65.9-80.6) | 78.4 ms (67.3-87.7) |
| chain_100 | 154.8 ms (146-162) | 163.9 ms (155-176) | 165.9 ms (156-176) | 168.0 ms (161-177) |
| deep_diamond | 125.5 ms (113-146) | 139.3 ms (131-152) | 138.5 ms (131-155) | 141.3 ms (134-201) |
| fan_out_500_50ms | 1.776 s (1.755-1.872) | 2.217 s (2.193-2.277) | 2.213 s (2.195-2.226) | 2.216 s (2.192-2.229) |
| partitioned_10k | 2.01 s (1.84-3.22) | 2.07 s (1.92-2.59) | 2.04 s (1.91-2.79) | 2.00 s (1.92-2.47) |

Between 0.39.4 and 0.51.1 the one-asset run gained about 14 ms and `fan_out_500_50ms` 0.44 s
(25%); 0.51.1, 0.52.0 and `815e79b5` are within noise of each other. See [Findings](#findings).

### Fixed cost after #1253

Measured on 2026-12-04, same machine. "main" is `fc0c0689` (0.55.0 plus #1237) and "fixed" is
main with the change of #1253, both `maturin develop --uv --release`; every other column is
that version's PyPI wheel. Each build has its own virtualenv (Python 3.12, pyarrow, no
`orjson`) and its own copy of the project, so no build reads another's metadata.
`benchmarks/lib/interleave.py`: the builds run in alternating rounds, 2 warmups, cores 16-31,
pool 16. Median (min to max); the load is the 1-minute average when each table started.

Before and after, with 0.39.4 beside them:

| Pipeline | 0.39.4 | main | fixed | Runs | Load |
|---|---:|---:|---:|---:|---:|
| trivial (1 asset) | 47.1 ms (43.4-59.7) | 57.1 ms (51.3-68.7) | 49.8 ms (43.3-57.6) | 20 | 5 |
| chain_100 | 128.0 ms (110-147) | 135.0 ms (124-152) | 124.8 ms (114-136) | 12 | 5 |
| fan_out_500_50ms | 1.752 s (1.734-1.938) | 2.175 s (2.157-2.235) | 1.755 s (1.746-2.372) | 10 | 3 |
| fan_out_500 (no sleep) | 192.4 ms (163-209) | 256.1 ms (234-284) | 247.9 ms (223-267) | 15 | 18 |
| partitioned_10k (`run_all.py barca`) | 2.06 s (1.86-2.39) | 1.94 s (1.74-2.39) | 1.97 s (1.69-2.03) | 7 | 16 |

Where it came from. No version between 0.39.4 and 0.51.1 had been measured; these are all of
them, by a measure that does not move with load: the instructions the whole process tree
executes in user space (`perf_event_open` with `inherit`, median of three runs, repeatable to
0.1%), in millions.

| Release | Worker imports (`import barca._worker`) | trivial | chain_100 | fan_out_500_50ms |
|---|---:|---:|---:|---:|
| 0.39.4, 0.39.5 | 146 | 173 | 680 | 4,495 |
| 0.39.6 to 0.46.3 | 207 | 209-213 | 700-719 | 5,128 |
| 0.46.4 to 0.47.1 | 208 | 225-227 | 717-729 | 5,279 |
| 0.48.0 to 0.55.0 | 234 | 251 | 751-768 | 5,682-5,780 |
| main (`fc0c0689`) | 235 | 255 | 778 | 5,830 |
| fixed | 165 | 197 | 722 | 4,880 |

The last column was measured at 0.39.4, 0.39.6, 0.47.1, 0.48.0, 0.55.0, main and fixed only.
A project's counts rise a little as its history grows, which is the range within a row.

Four causes, three of them in what one worker does before its first step:

- **0.39.6** (`dc7c5080`, #822): the worker's modules were split up and three of them declare
  a class with `@dataclass`. `dataclasses` imports `inspect`, which imports `ast`, `dis` and
  `tokenize`: 61 M instructions more in every worker, and 3.7 ms on the one-asset run
  (0.39.5 47.2 ms, 0.39.6 50.8 ms, 20 runs each, load 5).
- **0.46.4** (`759dc47b`, #1113): each connection to the metadata database installs the
  triggers that record which version last wrote it. 8 M instructions on a run where every
  step is cached (12.6 M to 20.6 M for the whole `barca get`) and 16 M on a run of one step;
  2.0 ms on the one-asset run (0.46.3 46.9 ms, 0.46.4 48.9 ms). Not changed: it is what makes
  the warning of #672 exact, and [its own investigation](../docs/engineering/writer-version-perf.md)
  already reduced it.
- **0.48.0** (`002a8a48`, #1159): the sinks module imports `concurrent.futures`, which imports
  `logging` and `traceback`, for a thread pool only the publish helper uses: 26 M instructions
  more in every worker, 2.5 ms (0.47.1 51.5 ms, 0.48.0 54.0 ms).
- **0.46.3** (`228dad1e`, #1108), the 0.44 s of `fan_out_500_50ms`: since that fix, steps that
  do not read each other are ready together instead of one behind another in their stream.
  The size of a lease counts a workload under one second as trivial and packs it into two
  pulls, and the last 19 ready steps of the 500 are under one second: one worker was leased
  10 of them and ran them in turn, 0.45 s, while the other 15 had nothing to do
  (`BARCA_TRACE_TIMING`: the busiest worker ran 39 or 40 steps where the mean is 31).
  Bisected over every release (5 runs each, load 10-13): 0.39.6 to 0.46.2 1.75-1.82 s,
  0.46.3 to 0.47.1 2.17-2.20 s.

The fix (#1253): the three classes are plain classes, the thread pool is imported where it
is used, and a lease counts the steps already dispatched as part of the workload. A worker
connects 23 to 29 ms after it is started where it took 31 to 34 (0.39.4: 23 to 24 ms;
`BARCA_TRACE_TIMING`, medians of 15 runs, three alternating rounds, load 11), and the
coordinator's CPU is what it was (11.3-12.0 ms against 11.6-11.7 ms). What is left above
0.39.4 on the one-asset run, 2.7 ms, is the triggers of 0.46.4 and the worker's own modules,
which are larger than they were.

Not fixed, and not in the issue: **`fan_out_500` without the sleep is still at 0.25 s against
0.19 s** (0.46.2 0.179 s, 0.46.3 0.232 s, 10 runs each, load 14). It is the same rule seen from
the other side: 500 steps of about a millisecond are under one second in all, so half of them
are leased to the first worker that connects, where until 0.46.2 only the 16 heads of the
streams were ready at a time. A workload under a second packed into two pulls is what the
rule is for (`barca-engine`'s `cost`), and changing it trades workers started against time.
The benchmark sits on that threshold (its estimate crosses one second in all during the run,
at a different step each time), so its leases and its time vary from run to run: main against
fixed measured 256 against 248 ms, 319 against 340 and 318 against 341 in three rounds at
load 18 to 20, while the instructions executed fell from 5,734-5,782 M to 4,830-4,865 M.

The merge gate (`scripts/perf-gate.py`, [performance](../specs/behavior/performance.md#gates)),
`fast` wheels on Python 3.14, pinned to 8 CPUs, load 15 to 30:

| Check | fixed (3 runs) | main's Python sources (2 runs, each measured twice) | Limit |
|---|---:|---:|---:|
| trivial wall, median of 15 | 34.9-42.2 ms | 46.0-47.9 ms | 100 ms (was 150) |
| trivial coordinator CPU | 8.4-10.8 ms | 7.8-8.3 ms | 25 ms (was 50) |
| worker start CPU over `python -c pass` | 3.89-4.00 | 5.47-5.91 | 4.7 (new) |
| fan-out of 160 steps on 8 workers: busiest worker over the mean | 1.00 | 1.35 (main's binary) | 1.15 (new) |
| same: a worker's time per step over the 50 ms sleep | 1.03-1.04 | 1.39-1.41 (main's binary) | 1.25 (new) |
| same: coordinator CPU per step | 283-321 us | 264-324 us (main's binary) | 800 us (new) |

### The gate and the profile

`scripts/perf-gate.py` (what the merge queue runs) on `815e79b5`, load 9 to 15: all budgets met.

| Measure | Result | Budget |
|---|---:|---:|
| trivial wall, median (min-max) | 56.2 ms (53.1-62.9) | 150 ms |
| trivial coordinator CPU | 10.2 ms | 50 ms |
| trivial coordinator peak | 16,268 KiB | 19,531 KiB |
| one key of 5,000 changed, coordinator CPU (max) | 15.4 ms | 40 ms |
| one key of 5,000 changed, coordinator peak | 16,480 KiB | 19,531 KiB |
| history `plan_reasons`, median | 1.4 ms | 25 ms |

`benchmarks/perf/profile.py`: trivial 65 ms; plan of 100 nodes 9.2 ms; plan of 2,002 nodes
56.4 ms; 0.998 ms per step against its own 1.0 ms threshold. `benchmarks/perf/measure.sh`
(`perf/results.json`): trivial 44 ms / 23.1 MB, chain_100 108 ms, deep_diamond 110 ms,
fan_out_500_50ms 1.385 s.

## Scale suite

Everything in this section is `815e79b5`. `benchmarks/scale` (new in this pass): `generate.py` writes a project of a given size,
`measure.py` runs it and records, per command, the wall time, the coordinator's own peak
resident memory (`VmHWM`; never the workers), the peak of the whole process tree, the run
JSON's `timings` and the disk it leaves. Nothing in a generated step computes or sleeps, so
these are barca's own costs. Pool 8 unless stated. Where three runs were taken the median is
given; cold runs and everything at 1M keys, 500k keys and 100k nodes are single runs. The raw
rows, one JSON object per command, are in
[`scale/results/2026-12-03-815e79b5.jsonl`](scale/results/2026-12-03-815e79b5.jsonl).

"Outside the steps" is the wall time minus `timings.steps_seconds`: planning, starting the run,
recording, publishing and the backup.

### Generated DAGs of unpartitioned assets

`generate.py dag --nodes N --shape layered`: layers of 50 assets (100 at 100k), each reading two
of the layer before, in files of 250 that import each other; a `sink` reads the last layer.

| Nodes | Cold `get` | of it: plan / start / steps | Cached `get` | `plan` | `get --dry-run` | `status --json` (cold / warm) | Load |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2,000 | 3.7 s | 0.09 / 3.07 / 0.39 s | 0.15 s | 0.09 s | 0.12 s | 0.42 / 0.40 s | 26 |
| 10,000 | 22.0 s | 1.18 / 17.6 / 2.63 s | 1.80 s | 1.12 s | 1.45 s | 3.7 / 5.1 s | 21-30 |
| 10,000 (again) | 10.1 s | 0.90 / 6.93 / 1.78 s | 1.21 s | - | - | 3.1 / 3.2 s | 11 |
| 20,000 | 26.4 s | 3.02 / 18.0 / 4.63 s | 4.43 s | 3.08 s | 3.45 s | 6.0 / 8.3 s | 21-36 |
| 50,000 | 107 s | 23.4 / 67.8 / 13.8 s | 27.0 s | 42.2 s | 43.8 s | 70 / 51 s | 24-170 |
| 100,000 | 180 s | 79.0 / 82.0 / 15.6 s | 91.6 s | - | - | 94 / 147 s | 3-7 |

At 50,000 the `plan`, `--dry-run` and `status` columns were taken while the load rose to 140-170
and overstate; the cached `get` beside them (load 24) spent 23.8 s in planning. A first attempt
at 50,000 was stopped by `measure.py` when other work took the machine under 4 GiB of free
memory; its rows are in the raw file as `failed`.

| Nodes | Coordinator peak: cold / cached / `plan` / `status` | Process tree peak, cold | Files / directories | `.barca` size | `status --json` output |
|---:|---:|---:|---:|---:|---:|
| 2,000 | 50 / 42 / 26 / 53 MiB | 255 MiB | 2,005 / 2,004 | 4.4 MB | 3.2 MB |
| 10,000 | 176 / 144 / 87 / 220 MiB | 480 MiB | 10,005 / 10,004 | 21 MB | 16 MB |
| 20,000 | 347 / 290 / 176 / 417 MiB | 736 MiB | 20,005 / 20,004 | 42 MB | 32 MB |
| 50,000 | 852 / 717 / 526 / 1,013 MiB | 1,565 MiB | 50,005 / 50,004 | 106 MB | 80 MB |
| 100,000 | 2,829 / 2,540 / - / 2,626 MiB | 4,080 MiB | 100,006 / 100,005 | 212 MB | 160 MB |

Nearly all of `.barca` is the metadata database (2.1 KB per node); the artifacts are a few bytes each.

Other shapes, 3 runs, load 22 to 35:

| Shape | Cold `get` (plan / start / steps) | Cached `get` | `plan` | `--dry-run` | `status` | Coordinator peak, cold |
|---|---:|---:|---:|---:|---:|---:|
| `deep`, one chain of 5,000 | 7.5 s (0.25 / 4.32 / 2.80) | 0.34 s | 0.22 s | 0.27 s | 0.95 / 0.90 s | 94 MiB |
| `wide`, 10,000 independent, fan-in over every 50 | 22.0 s (0.35 / 19.9 / 1.36) | 0.57 s | 0.34 s | 0.48 s | 1.93 / 1.92 s | 164 MiB |

### Partitioned assets, 100k to 1M keys

`generate.py partitions --keys N --collect`: a keyed sensor, two `batch=1000` assets over its
keys (`partitions_from`), and a fan-in over every key. Step executions are 2N + 2.

| | 100,000 keys | 300,000 keys | 1,000,000 keys |
|---|---:|---:|---:|
| Cold `get` | 32.4 s | 262 s | 451 s |
| Cold, outside the steps (of it `record`) | 3.9 s (2.8) | 18.0 s (13.4) | 53.0 s (40.7) |
| Cold, coordinator peak / process tree peak | 1,047 / 1,614 MiB | 3,288 / 4,290 MiB | 10,860 / 13,785 MiB |
| Cached `get` (the sensor runs, nothing else) | 0.18 s, 16 MiB | 0.90 s, 16 MiB | 1.90 s, 16 MiB |
| `get --dry-run` | 1.29 s, 612 MiB | 6.78 s, 1,824 MiB | 17.2 s, 6,225 MiB |
| `status --json`, cold / warm | 2.12 / 2.14 s, 612 MiB | 9.1 / 7.8 s, 1,824 MiB | 29.9 / 29.0 s, 6,227 MiB |
| 10 keys added (`grow.py 10`), 22 steps | 5.4 s, 715 MiB | 17.2 s, 2,149 MiB | 69.2 s, 7,225 MiB |
| 10 keys changed (`bump.py 10`), 22 steps | 6.0 s, 716 MiB | 17.8 s, 2,151 MiB | 63.3 s, 7,227 MiB |
| Cached `get` after that | 0.18 s | 0.45 s | 1.65 s |
| Every key changed (a second generation) | 35.4 s | 183 s | not run |
| Files / directories after the cold run | 200,005 / 200,007 | 600,005 / 600,007 | 2,000,005 / 2,000,007 |
| `.barca`: bytes / allocated on disk | 240 MB / 1.06 GB | 720 MB / 3.17 GB | 2.40 GB / not recorded |
| Load during the run | 13-21 | 16-38 | 4-25 |

The memory column beside a time is the coordinator's peak. `barca plan` on this project is
static (the keys come from a sensor): 3 to 6 ms and 943 bytes at every size. The 300,000-key cold
run was taken at a higher load than its second generation (262 s against 183 s for the same
work); 100,000 keys measured again gave 32.2 and 46.2 s. Without `batch=`
(`--batch none`, 100,000 keys, no fan-in): cold 37.2 s, coordinator 972 MiB, cached 0.23 s,
`status` 1.10 s at 52 MiB.

### gc and eviction over many small artifacts

After the second generation above, each key has a current and a superseded artifact.

| | 100,000 keys | 300,000 keys |
|---|---:|---:|
| Before: files / directories / bytes | 400,050 / 200,028 / 452 MB | 1,200,050 / 600,028 / 1,353 MB |
| `gc --max-size off --dry-run` | 5.9 s, 750 MiB | 17.9 s, 2,253 MiB |
| `gc --max-size off` (evicts the superseded generation) | 11.4 s, 750 MiB | 44.1 s, 2,254 MiB |
| After: files / directories / bytes | 200,028 / 200,027 / 478 MB | 600,028 / 600,027 / 1,296 MB |
| `gc --max-size 1` (evicts every current result) | 25.2 s, 423 MiB | 63.1 s, 1,227 MiB |
| After: files / directories / bytes | 7 / 200,027 / 256 MB | 7 / 600,027 / 769 MB |
| `get` after it (recomputes every key) | 35.6 s, 1,336 MiB | 185 s, 4,042 MiB |

gc at 1,000,000 keys was not run. `benchmarks/metadata_lock` (a 5.2 GB metadata database:
1,002,000 materializations, 20,000 runs, 2,000,000 log lines): `gc --local` took 84 s, held the
metadata lock 1,686 times for 82.0 s in total and 5.5 s at the longest, and left a 674 MB file
(the rewrite itself took 2.2 s).

### Batched steps with many small and empty keys

`generate.py batched`: one `batch=1000` step returning 4 rows × 8 columns per key as a DuckDB
relation, with no rows for half the keys (`relation`), or a dict of tiny values (`dict`).

| Keys, variant | Cold `get` | Outside the steps | Coordinator / tree peak | Cached `get` | `status` | Files | `.barca` | Load |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 20,000 relation | 28.3 s | 0.5 s | 128 / 1,165 MiB | 0.13 s | 0.18 s | 20,004 | 41 MB | 10 |
| 50,000 relation (2 runs) | 8.0, 12.6 s | 1.1, 1.4 s | 300 / 1,807 MiB | - | - | 50,004 | 102 MB | 12, 28 |
| 100,000 relation | 135 s | 2.2 s | 529 / 1,798 MiB | 0.22 s | 0.58 s | 100,004 | 204 MB | 22 |
| 500,000 relation | 88.1 s | 12.1 s | 2,847 / 5,087 MiB | 0.85 s | 2.8 s | 500,004 | 1.02 GB | 3 |
| 100,000 dict | 14.1 s | 2.3 s | 546 / 899 MiB | 0.17 s | 0.52 s | 100,004 | 120 MB | 37 |
| 1,000,000 dict | 215 s | 46.1 s | 5,311 / 6,470 MiB | 3.2 s | 8.2 s | 1,000,004 | 1.21 GB | 5 |

The 20,000 and 100,000 relation runs are slower than the 500,000 one: their workers reported
173 and 955 s of `write_seconds` summed over 8 workers (8.6 and 9.6 ms per key, against 0.11 ms
per key at 500,000 keys an hour later). Nothing in barca differed between them; other work on
the machine was writing to the same disk. They are kept as an example of how far a run that
writes one file per key moves with the disk, and are not a scaling result.

`benchmarks/batched_bookkeeping` (4,000 keys, one worker, median of 3, load 10): a relation
costs 0.642 ms per key of wall time (split 0.278, write 0.208, outside the worker 0.152, of
which metadata 0.053); a dict 0.236 ms per key (write 0.109, outside the worker 0.124).
`write_ab.py`: split 0.25 and write 0.137 ms per key.

`benchmarks/batched_partitions` (a sensor and two assets, load 8 to 35):

| Keys | `batch=` | Cold | Coordinator peak | One key changed |
|---:|---|---:|---:|---:|
| 10,000 | none | 2.83 s | 139 MiB | 0.10 s |
| 10,000 | 1000 | 2.26 s | 167 MiB | 0.09 s |
| 10,000 | "all" | 4.22 s | 196 MiB | 0.10 s |
| 200,000 | none | 272 s | 1,916 MiB | 0.74 s |
| 200,000 | 1000 | 243 s | 2,081 MiB | 0.71 s |
| 200,000 | "all" | 80 s | 3,598 MiB | 0.60 s |

### `partitions_from` stages and `collect()` fan-ins

`generate.py fanin`: three unbatched `partitions_from` stages over a list of N keys (one call
per key each), a `collect()`, a second round over 1% of the keys, a final `collect()`.

| Keys | Step executions | Cold `get` | Outside the steps (`record`) | Coordinator / tree peak | Cached `get` | `status` | Files | Load |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 20,000 | 60,603 | 7.2 s | 0.9 s (0.59) | 370 / 606 MiB | 0.03 s | 0.53 s, 214 MiB | 60,606 | 28 |
| 100,000 | 303,003 | 54.8 s | 5.9 s (4.65) | 1,512 / 1,904 MiB | 0.02 s | 2.6 s, 833 MiB | 303,006 | 26 |

Five times the keys took 7.6 times as long. The plan has 5 phases at both sizes.

### The shape of #1192

`generate.py issue1192`: 421 planned steps and 144,761 step executions: 14 rounds of 7 batched
steps over 1,443 keys (half relations with empty keys, half dicts), a `collect()` over each, 6
unpartitioned steps and a join per round, then 54 late `partitions_from` stages over 29 keys.
Pool 4. One cold run per row.

| Store | Version | Cold `get` | `steps` | `publish` | `record` | Phases | Coordinator / tree peak | Load |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| none (local) | `815e79b5` | 66.2 s | 58.5 s | 0.1 s | 5.9 s | 5 | 844 / 2,088 MiB | 24 |
| `file://` | `815e79b5` | 485 s | 294 s | 180 s | 8.4 s | 5 | 1,670 / 3,141 MiB | 20 |
| `file://` | 0.52.0 | 462 s | 360 s | 90.7 s | 9.1 s | 33 | 1,167 / 2,579 MiB | 28 |
| `file://` | 0.51.1 | 468 s | 390 s | 67.6 s | 8.1 s | 33 | 1,654 / 3,018 MiB | 12 |

With a store: cached `get` 0.74 to 0.87 s on all three versions, of which the metadata backup
(a 150 MB database) is 0.5 to 0.6 s; `--dry-run` 0.03 s; `status --json` 0.9 to 1.0 s, 74 to
86 MiB. Without one: cached `get` 0.18 s; `status --json` 8.7 s cold and 4.9 to 8.6 s warm,
403 MiB. Disk after the cold run: 144,764 files and 144,766 directories, 206 MB locally; with
the store beside it, 1.0 to 1.4 GB.

#1217 took the plan from 33 phases to 5 and the time in steps from 360 to 294 s, and the run as
a whole did not get faster: the rest went to the store. 0.54.0 removes that (48 s; see
[0.54.0 against `815e79b5`](#0540-against-815e79b5)). `--work` (steps that take time) was not
run.

`benchmarks/phase_barriers` (pool 4, 3 runs): `chains` 4.36 s wall against 4.25 s by declared
inputs alone, 1 phase; `keys` 14.4 s against 9.0 s, 1 phase (the pool was busy 3.99 of 4 the
whole time: the bound is the pool, not a barrier); `hard` 5.43 s against 4.25 s, 4 phases.
`benchmarks/proof_interference`: 0.14 s in both cases.

Calls cut by count (2026-12-05, `benchmarks/phase_barriers` `counted`: `load` over 16 keys
whose last one takes 4 s, `score` reading it in calls of 4 (`batch=4`), `out` reading `score`
key for key; steps of 0.25 s, pool 4, `fast` build, Ryzen AI MAX+ 395 at load 20 to 27, 3 runs
then 3 more of each build): on 0.57.0 (`49c49479`) first step start to last step end took 6.03
to 6.47 s, of which 1.53 to 1.97 s above the 4.50 s longest chain by declared inputs; with the
calls cut as their keys' inputs end, 5.27 to 5.38 s and 0.77 to 0.88 s. What is left is the
pool: the slow key is the last of 16 and starts 0.77 s in, behind the 12 keys before it. The
other scenarios are unchanged (`chains` 4.25 s, `keys` 14.28 s, `hard` 4.25 s, `wide` 18.9 to
19.0 s on both builds run in turn, `prep` 3.04 to 3.06 s).

A later phase beside a windowed load (2026-12-05, `late`: `load` over 32 keys whose sixth
takes 4 s, `join` reading it and `ref` key for key from a later phase, `out` reading `join`;
steps of 0.25 s, pool 4, `fast` build, same machine at load 60 to 100, `measure.py ... late 3 4
[8]`, first step start to last step end). Loaded whole, 0.57.0 takes 7.77 to 8.03 s and this
build 7.67 to 7.98 s. In windows of 8 steps (`BARCA_TEST_LOAD_WINDOW=8`, standing in for a
dispatch of more than 10,000 steps), 0.57.0 takes 8.62 to 9.17 s over five runs, and 19.99 s in
a sixth, taken as the machine's (`busy` 1.39): `join` waits for the whole of `load`. This build
takes 7.28 to 8.24 s over five runs: `join` is loaded when the last window of `load` is, and
only its key of the slow key waits. The pool bounds both (27.75 s of steps on 4
workers is 6.9 s). `wide` and `keys` in windows of 4 are the same on both builds (18.9 to
20.2 s and 14.5 to 14.7 s): their workers are busy either way.

### The shape of #1160

Measured on 2026-12-04, same machine, 0.56.0 (`22b72c86`, release profile), pool 8, load 5 to
19. `generate.py issue1160`: the project of #1160, where a `get` with nothing to compute took
about 20 s on 0.46.2. 40 sensors (8 of them a dict of 1,250 to 1,450 keys), 355 assets of
which 148 are per-key partitions over those keys (unbatched, 8 chains of 18 or 19), a
`collect()` over each chain, and unpartitioned assets over the rest: 199,763 steps under
`out_large` (355 assets, 40 sensors) and 199,594 under `out_small` (200 assets, 26 sensors),
with 45,507 more steps in neither. No step does any work. Raw rows:
[`scale/results/2026-12-04-1160.jsonl`](scale/results/2026-12-04-1160.jsonl).

| Command (`out_large` unless it says otherwise) | Wall | Coordinator CPU | Coordinator peak | Steps run |
|---|---:|---:|---:|---:|
| From scratch, local | 29.2 s (33.0 s in an earlier run) | 34.1 s | 831 MiB (1,020 MiB with the workers) | 199,763 |
| From scratch, `file://` store | 62.2 s | 51.5 s | 1,139 MiB | 199,763 |
| `get`, nothing changed, local (9 runs) | 0.16-0.20 s, once 0.40 s | 0.07-0.11 s | 22.3-22.9 MiB | 40 (the sensors) |
| Same, `out_small` | 0.12-0.13 s | 0.05 s | 20.9-21.0 MiB | 26 |
| Same, `file://` store (273 MB database) | 0.15-0.17 s; 0.38 s straight after the first run | 0.07-0.08 s | 22.5-22.9 MiB | 40 |
| Same, `file://` store, 1.0 GB database (four generations of every key) | 0.15-0.16 s; 0.23 s the first | 0.06-0.07 s | 23.4-23.9 MiB | 40 |
| After the code of one leaf asset changed and not its value, local | 0.16 s | 0.06 s | 22.7 MiB | 41 |
| Same, `file://` store, 273 MB database | 1.10 s, of it the backup 0.75 s | 0.71 s | 27.7 MiB | 41 |
| Same, `file://` store, 1.0 GB database (3 runs) | 1.8-3.1 s, of it the backup 1.7-3.0 s | 1.7-2.8 s | 27.8-28.0 MiB | 41 |
| After 10 keys of one domain changed, local | 0.49 s | 0.24 s | 34.5 MiB | 352 |
| `get --dry-run` | 1.6-2.1 s | | 515 MiB | none |
| `status extra.py --json` | 2.3-2.5 s | | 515 MiB | none |
| `plan extra.py` | 0.022 s | | 14-15 MiB | none |

The `timings` of an unchanged `get` (local, medians): `plan` 0.025 s, `start` 0.010 s, `steps`
0.11 s (in it the 40 sensors, 0.045 s summed over them, and the 50 ms a worker takes to
connect), `publish` 0.003 s, `record` 0.005 s, `backup` 0. Together they are the wall time less 12 to
22 ms in every one of the nine runs (the process starting and exiting), so nothing a run of
this size does is outside them; `elapsed_seconds` ends before `record`. Disk after the first run: 199,766 files in 38,334 directories, a 215 MB database
(273 MB with a store, and as much again in the store and in `.barca/backups/`).

What this says about #1160:

- **A command with nothing to compute costs 0.15 to 0.2 s at 200,000 steps, and no more with a
  store or a 1 GB database.** It decides 41 things, not 199,763: each node that has a proof
  of its last run is not read key by key (`incremental identities 41` in
  `BARCA_TRACE_TIMING`; with the `freshness_proofs` rows deleted from a 15,047-step copy it
  is 15,047, 0.36 s of CPU instead of 0.055 and 77 MiB instead of 22). With a store, no helper
  starts and nothing is read from the store when it was checked in the last five minutes;
  when it was not, the run is 0.17 to 0.20 s on a `file://` store. An object store adds its
  own start (importing `adlfs` alone is 0.66 s here) and round trip to that one run in five
  minutes: not measured, there is no object store on this machine.
- **What is left of a run that computed little is the backup.** One step computed is 0.16 s
  without a store, 1.1 s with a 273 MB database and 1.8 to 3.1 s with a 1.0 GB one: the copy
  through SQLite's backup API (0.98 s for 1.0 GB on its own), its SHA-256 (0.49 s) and the
  comparison of its pages with the copy before (0.22-0.27 s), for 0.9 MB of changed pages
  sent. 1.7 to 3 s per GB on this machine, where #1160 reports about 4.
- **The sensors bound the rest, by their own time.** `work.txt` makes each sensor sleep:
  at 0.5 s each, an unchanged `get` is 1.1 s on the 32 workers a machine of 32 threads
  starts for sensors, 2.6 s with `BARCA_POOL_SIZE=8`, 5.1 s with 4, and 1.1 s with
  `capacity = 1` (sensors are not counted, 0.49.0).
- **A dry run costs ten times the run it predicts**, and 23 times its memory: 1.6-2.1 s and
  515 MiB (not profiled). It reports 199,723 cached and 40 `will_run` here, because every
  sensor has a recorded value; `status --json` is the same work.

One thing was changed. Sensors that had answered in milliseconds were a workload under a
second, packed into six pulls, one of twenty sensors: when each then took 0.5 s, the first
run took 10.2 s at every pool size, and the next 1.1 s (the record had caught up). A worker
now leases at most four sensors. Each cell is after 14 runs with sensors that return at once;
the two builds alternated for the unchanged runs (15 each, median, with the workers started):

| Workers | Build | Unchanged `get` | First `get` after every sensor takes 0.5 s | The next |
|---|---|---:|---:|---:|
| 32 (default) | 0.56.0 | 0.160 s, 6 workers | 10.15 s | 1.14 s |
| 32 (default) | with the bound | 0.174 s, 12-13 workers | 2.12 s | 1.16 s |
| 8 | 0.56.0 | 0.165 s, 6 workers | 10.16 s | 2.64 s |
| 8 | with the bound | 0.167 s, 8 workers | 4.12 s | 2.66 s |
| 4 | 0.56.0 | 0.161 s, 4 workers | 10.16 s | 5.16 s |
| 4 | with the bound | 0.165 s, 4 workers | 6.14 s | 5.17 s |

One sensor to a worker was measured too and not kept: 1.14 s for that first run, and 0.23 s
against 0.18 s for every unchanged run, because it starts the whole pool. These rows were
taken with a script of their own and are not in the file above.

`scripts/perf-gate.py` `noop` holds the first point at 10 and 100 keys a domain (1,727 and
15,047 steps), in 4 s: 42 identities at most, 43.5-49.4 ms of coordinator CPU at either size
(ratio 0.92-1.08), 22,260-23,136 KiB (the larger size 208 KiB under to 552 KiB over the
smaller), 83-90 ms wall, over four runs of the check, the last with the bound on sensors.

### `815e79b5` against 0.52.0 at scale

Alternating, two rounds; the first at load 11 to 26, the second at 27 to 34.

| Cold `get` | 0.52.0 | `815e79b5` | 0.52.0 | `815e79b5` |
|---|---:|---:|---:|---:|
| partitions, 100,000 keys with fan-in | 52.1 s | 32.2 s | 53.0 s | 46.2 s |
| batched relation, 50,000 keys | 10.0 s | 8.0 s | 14.8 s | 12.6 s |
| fan-in, 20,000 keys | 9.4 s | 7.2 s | 14.0 s | 12.7 s |
| layered DAG, 10,000 nodes | 10.4 s | 10.1 s | 26.7 s | 26.0 s |

The 10,000-node plan is 201 phases on 0.52.0 and 1 on `815e79b5`; a cached `get` of it spends
0.35 to 0.53 s in `steps` on 0.52.0 and 0.06 to 0.09 s on `815e79b5`.

## Partition domains

### Keyed partitions

`benchmarks/keyed_partitions/bench.sh` (a sensor, `cleaned`, `scored`), median of 3.

Keyed mode (the sensor returns a dict of key to version), load 9 to 15:

| Keys | Cold | One key changed | Nothing changed | `--dry-run` | `status` |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 2.84 s, 144 MB | 0.07 s, 25 MB | 0.07 s | 0.13 s, 82 MB | 0.23 s |
| 50,000 | 17.1 s, 514 MB | 0.13 s, 34 MB | 0.13 s | 0.60 s, 323 MB | 0.86 s |
| 200,000 | 154 s, 1,937 MB | 0.33 s, 61 MB | 0.30 s, 85 MB | 2.81 s, 1,152 MB | 3.50 s, 1,152 MB |

Partitioned mode (a per-key sensor), load 21 to 29:

| Keys | Cold | One key changed | Nothing changed | `--dry-run` | `status` |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 4.02 s, 208 MB, 30,000 steps | 2.01 s, 170 MB, 10,002 steps | 1.99 s, 10,000 steps | 0.59 s, 109 MB | 1.11 s |
| 50,000 | 24.2 s, 808 MB, 150,000 steps | 9.09 s, 617 MB, 50,002 steps | 9.56 s, 50,000 steps | 5.81 s, 394 MB | 8.22 s |

The partitioned fixture's sensor returned `(True, value)`, which since the sensor-semantics
change means "changed" every time; it now returns the bare value. 200,000 keys in partitioned
mode was not re-run after that fix.

`serve_ticks.py 10000 30` (a server ticking a 10,000-key keyed pipeline, one key changing per
tick; load 3 to 25): tick median 0.06 s, max 0.10 s; server RSS 36 MB after the first tick,
23 MB from the second on; the metadata database grew 9.0 KB per tick, 2.6 KB of it the run's
outcome.

### Early cutoff

`benchmarks/asset_cutoff/bench.sh` (`rates` feeds a per-key asset; the fixture's `feed` sensor
had the same stale `(True, value)` and is fixed).

| Keys | Mode | Cold | `rates` reran | Nothing changed | `--dry-run` | `status` | Load |
|---:|---|---:|---:|---:|---:|---:|---:|
| 10,000 | cutoff | 3.06 s, 143 MB | 0.25 s (2 steps) | 0.48 s (1 step) | 0.08 s | 0.20 s | 11 |
| 10,000 | plain | 3.00 s | 2.83 s, 155 MB (20,002 steps) | 0.06 s | 0.11 s | 0.39 s | 11 |
| 200,000 | cutoff | 162 s, 2,013 MB | 0.56 s, 118 MB | 0.07 s | 2.98 s, 580 MB | 4.31 s | 57-93 |
| 200,000 | plain | 142 s, 1,995 MB | 299 s, 2,038 MB (400,002 steps) | 0.12 s | 4.42 s, 1,074 MB | 7.64 s | 57-93 |

The 200,000-key rows were taken at load 57 to 93 and are single runs.

### Incremental planning

`benchmarks/incremental_dag/bench.py`, coordinator only (load 25 to 39):

| Keys | Case | Wall | Coordinator CPU | Coordinator peak |
|---:|---|---:|---:|---:|
| 1 | one key changed (3 runs) | 0.08-0.09 s | 16.0-18.6 ms | 16.3-16.7 MiB |
| 50,000 | seed | 40.6 s | 44.5 s | 589 MiB |
| 50,000 | one key changed (2 runs) | 0.18 s | 19.9, 22.1 ms | 16.4 MiB |
| 50,000 | 17 keys changed (3 runs) | 0.16 s | 25.5-27.7 ms | 18.1-18.4 MiB |
| 50,000 | unchanged | 0.12 s | 11.4 ms | 16.3 MiB |
| 200,000 | seed | 226 s | 237 s | 2,092 MiB |
| 200,000 | 17 keys changed (3 runs) | 0.36-0.46 s | 24.3-27.7 ms | 18.4-18.5 MiB |
| 200,000 | unchanged | 0.31 s | 14.0 ms | 16.1 MiB |

The one-key case stopped at 50,000 keys: the run was started with a 20 ms coordinator CPU limit
and the second sample was 22.1 ms (the merge gate's limit for this case is 40 ms). One key
changed at 200,000 was therefore not measured in this pass.

#### Cold runs after #655 (2026-12-04)

The `seed` case again, on 0.56.0 (`22b72c86`) and on the branch of #655, which hands a
dispatch of more than 10,000 steps to the coordinator a window at a time, keeps a partition
key's dimensions in one shared allocation and reads one weight for the keys of a batched call.
`cargo build --release`, 4 workers (`BARCA_POOL_SIZE=4`), calls of 1,000 keys, the two builds
run in turn, load 4 to 8. Ranges are over two to five runs.

| Keys (steps) | Build | Wall | Coordinator CPU | Coordinator peak |
|---:|---|---:|---:|---:|
| 50,000 (100,001) | 0.56.0 | 10.5-10.9 s | 13.4-13.7 s | 486-503 MiB |
| 50,000 (100,001) | #655 | 9.4-10.3 s | 11.8-12.4 s | 350-362 MiB |
| 200,000 (400,001) | 0.56.0 | 51.7-55.7 s | 65.3-70.2 s | 1,689-1,749 MiB |
| 200,000 (400,001) | #655 | 43.5-46.5 s | 57.6-60.9 s | 1,100-1,120 MiB |

From 50,000 to 200,000 keys the peak grows by 4.1-4.3 KiB a step on 0.56.0 and 2.5-2.6 on
the branch (8.3 and 5.2 KiB a key of this two-step chain). One run of each build at 50,000
keys taken while another build was compiling (13.6 s and 16.8 s) is left out of the ranges.
The parts, at 200,000 keys, one or two runs each: keys alone (the windows turned off) 46.8-49.5 s
and 1,543-1,583 MiB; keys and windows 54.8-57.9 s and 1,109-1,125 MiB, the windows costing
time because smaller loads made the coordinator add up its workers' leases more often; with
that sum read from one key of a call, the row above.

Warm runs on the branch, 200,000 keys: one key changed (3 runs) 0.32-0.43 s, 14.9-15.2 ms of
coordinator CPU, 14.9-15.1 MiB; unchanged 0.30 s, 11.1 ms, 14.9 MiB. On 0.56.0 the same day:
0.32-0.34 s, 13.3-14.9 ms, 14.9-15.3 MiB; unchanged 0.30 s, 11.5 ms, 15.0 MiB.

What is still held for every key (heap at the end of a cold run of 20,000 keys, 40,001 steps,
75.7 MB, by `dhat`): 32 MB the results the terminal record is written from (each step's
output reference, attempts, CPU and memory, clock times and call), 11.6 MB coordinator tables
that keep their size after their items are released, 10.5 MB run hashes, 9.2 MB the cost
model's per-key estimates, 4.2 MB the hashes pinned against collection, 4 MB the sensor's
keys. Writing the terminal record then takes about 0.5 kB a step more (199 MB against 150 MB
at 100,001 steps).

#### The size check and the pack pass after a run (2026-12-23)

The same `seed` case on 0.63.1 (`3e051bfa`) and on the branch that counts the rows of the
metadata database a chunk at a time in the size check after a command (when `.barca/` is
under its limit) and reads an asset's loose results a page of keys at a time in the pack
pass. Apple M4 Max (16 cores, 64 GB), macOS 26.2 on APFS, Python 3.14.3, `cargo build
--release`, 4 workers (`BARCA_POOL_SIZE=4`), calls of 1,000 keys, projects in a temporary
directory (a short path: the check on 0.63.1 holds each file's path several times, and a
project under a path 80 characters longer peaked at 1,498 MiB at 200,000 keys
instead of 1,401). Other work was
running on the machine (load 6 to 17), so the wall times are not comparable between rows;
the peak is the coordinator's `ru_maxrss`, which macOS does not lower when pages are freed.
One run each unless a range is given.

| Keys (steps) | Build | Cold `get` peak | Refresh (`--refresh-all`) peak |
|---:|---|---:|---:|
| 5,000 (10,001) | 0.63.1 | 107 MiB | 99 MiB |
| 5,000 (10,001) | branch | 95-102 MiB (3 runs) | 99-111 MiB (3 runs) |
| 20,000 (40,001) | 0.63.1 | 272 MiB | 249 MiB |
| 20,000 (40,001) | branch | 236 MiB | 248 MiB |
| 50,000 (100,001) | 0.63.1 | 492 MiB (2 runs) | 342 MiB |
| 50,000 (100,001) | branch | 365-393 MiB (4 runs) | 359-366 MiB (3 runs) |
| 200,000 (400,001) | 0.63.1 | 1,401-1,402 MiB (2 runs) | not measured |
| 200,000 (400,001) | branch | 811-900 MiB (2 runs) | not measured |

From 5,000 to 50,000 keys the cold peak grows by 4.4 KiB a step on 0.63.1 and 3.1-3.3 on the
branch; from 50,000 to 200,000, by 3.1 and 1.5-1.8. The refresh's peak is reached
during the run, which is not changed: the builds differ there by less than the branch's own
cold runs do (28 MiB at 50,000 keys). The refresh of 200,000 keys was not measured: the disk did not
have room for a second copy of the results beside the first. Memory during the run is not
changed and grows with the keys: at 200,000 keys on 0.63.1 the run itself reached 630 MiB
and the check after it added 770 (an instrumented build, one run).

Commands after the cold run, 65 seconds later (the results have settled, so each command's
pack pass packs for its five seconds):

| Keys | Build | One key changed: peak, wall | Unchanged: peak, wall | Packed by the two |
|---:|---|---:|---:|---:|
| 50,000 | 0.63.1 | 167 MiB, 15.1 s | 150 MiB, 6.7 s | 8,194 |
| 50,000 | branch | 97 MiB, 15.2 s | 91 MiB, 6.9 s | 16,384 |
| 200,000 | 0.63.1 | 398 MiB, 7.2 s | 385 MiB, 5.4 s | 16,385 |
| 200,000 | branch | 164-166 MiB, 9.8-27.6 s | 106-107 MiB, 6.6-7.7 s | 8,192-20,480 |

The wall time of these is the pack pass (5 to 11 s of it, with the machine's load), not the
run, which takes 0.2 to 1.4 s; before the results settle the same commands take 0.1-0.3 s
and 15-52 MiB at 50,000 keys on both builds. On 0.63.1 an earlier run at 200,000 keys spent its five
seconds reading the rows and packed nothing (400 MiB, 8.0 s). A pass packs about 4,096
results in 2 s here, so 400,000 results take thirty to a hundred commands,
or one `barca gc`.

What the branch still holds for every key after the run: the size of each file under
`.barca/` by path, and the largest recorded size of each artifact path, while the first
check of a day counts the rows (about 43 MiB at 50,000 keys, one instrumented run). The rows themselves are held
20,000 at a time by the check and 16,383 by the pack pass (`most rows held` on the
`BARCA_TRACE_TIMING` lines), which is what the merge gate's `cold` check counts.

`benchmarks/partition_scaling/bench.sh` (load 10): 2,000 keys cold 0.94 s / 56 MB, warm 0.05 s /
23 MB; 20,000 keys cold 7.40 s / 424 MB, warm 0.14 s / 95 MB. With half the keys failing: 2,000
keys 0.87 s, then 0.48 s; 20,000 keys 5.84 s / 389 MB, then 2.12 s / 315 MB.

`benchmarks/partition_audit/wide_graph.py` (1,000 nodes × 1,200 keys, 1.2M partition keys,
load 3 to 5): seed 444 s, coordinator peak 4,793 MiB and 481 s of coordinator CPU; unchanged
`get` 9.9 s, 1,152 MiB; refresh of every key 397 s, 5,093 MiB.

#### What a cold run holds, by structure (2026-12-26)

The `seed` case on 0.64.1 (`c22985dc`) and on the branch that shares a source's read between
the nodes of a chain, keeps one table for each waiting key in key preparation, holds pinned
run hashes as bytes and has the size check keep digests in place of paths (#655). Apple M4 Max,
macOS 26.2, `fast` profile build (not `release`), 4 workers, calls of 1,000 keys, the two
builds run in turn, load 5 to 6. `proof` is the unchanged run straight after the cold one.

| Keys (steps) | Build | Cold wall | Cold coordinator peak | Unchanged run after, peak |
|---:|---|---:|---:|---:|
| 50,000 (100,001) | 0.64.1 | 20.1-21.5 s | 384-393 MiB | 51 MiB |
| 50,000 (100,001) | branch | 19.2-22.6 s | 339-355 MiB | 40 MiB |
| 200,000 (400,001) | 0.64.1 | 98-137 s | 898-929 MiB | 158-168 MiB |
| 200,000 (400,001) | branch | 114-146 s | 603-647 MiB | 124 MiB |

Three runs of each build at 50,000 keys and two at 200,000. Between the sizes the peak grows
by 1.7-1.8 KiB a step on 0.64.1 and 0.9-1.0 on the branch. The wall times are within the
noise of a shared machine and are not a result.

Where the memory was on 0.64.1, from `dhat` heap profiles of an instrumented build stopped at
chosen points (one run each; the instrumentation is not in the tree):

- During key preparation at 200,000 keys (351 MB live at the eighth fragment of 10,000):
  about 107 MB the preparation's indexes (475 bytes a key for a node that waits for the one
  before it, 40 for one whose inputs are known), about 106 MB the expanded domain (each
  node's own copy of the source's per-key hashes and of the key order, and the keys), 33 MB
  the ids of the steps expected to run, 30 MB the coordinator's two loaded windows.
- At the end of the steps at 20,000 keys (35.6 MB, 890 bytes a step): run hashes 179 bytes a
  step, the run hashes pinned against collection 105, the source's hashes about 150 a key,
  the registered step ids 82, the rest the outputs and the cost model's tables.
- In the size check after the run at 100,000 keys: 82 MB (410 bytes a step) in a map from
  each file's path to its size and a map from each recorded path to its largest size, beside
  the walk's list of files. At 200,000 keys this, not the run, was the process's peak: resident
  memory rose from about 550 to about 850 MiB after the last step ended.

Still held for every key on the branch: the expanded domain and the preparation's sequence
of keys before the first step, run hashes, the ids of expected steps, and an intermediate
asset's output references until the asset that reads it has ended.

### Inspection (`GET /state`, `GET /nodes`) over a large domain

`benchmarks/partition_audit/compact_inspection.py`, pool 2, load 3:

| Keys | Cold `GET /state` | Cold `GET /nodes?sample=0` | Server peak | Slowest `GET /health` |
|---:|---:|---:|---:|---:|
| 5,000 | 0.051 s | 0.049 s | 29 MiB | 1.4 ms |
| 50,000 | 0.47 s | 0.049 s | 73 MiB | 1.8 ms |
| 200,000 | 1.55 s | 0.084 s | 100.7 MiB | 1.8 ms |

The 200,000-key run failed the harness's own limit: a peak of 103,088 KiB against
`INSPECTION_MAX_KIB=97656`. The same case took 90 to 160 s on main before #1217 (HISTORY.md,
on another machine).

#### After #656 (2026-12-04)

The same harness, release builds of 0.56.0 and of the change on one machine (32 cores, 62 GB,
Fedora 44, Python 3.14.8, pool 4, load 8 to 40 from other work), each row a new server. The
change passes the harness's default limits at all three sizes; 0.56.0 fails them at 200,000.

| Keys an asset | Build | Cold `GET /state` | Cold `GET /nodes?sample=0` | Server peak | Kept after the cold read | `/state` after an unchanged `get` (5) | Slowest `GET /health` |
|---:|---|---:|---:|---:|---:|---:|---:|
| 5,000 | 0.56.0 | 0.057 s | 0.057 s | 26.3 MiB | 20.1 MiB | 7-8 ms | 24 ms |
| 5,000 | change | 0.047 s | 0.052 s | 26.6 MiB | 26.3 MiB | 5-6 ms | 24 ms |
| 50,000 | 0.56.0 | 0.54 s | 0.066 s | 66.1 MiB | 31.6 MiB | 19-24 ms | 11 ms |
| 50,000 | change | 0.26 s | 0.079 s | 30.1 MiB | 18.3 MiB | 10-21 ms | 11 ms |
| 200,000 | 0.56.0 | 1.59 s | 0.088 s | 111.4 MiB | 77.6 MiB | 43-50 ms | 1.8 ms |
| 200,000 | change | 1.14 s | 0.091 s | 31.0 MiB | 17.8 MiB | 21-23 ms | 2.7 ms |

The peak is the whole run of the harness (cold reads, five unchanged runs, a run in progress),
not the cold read alone: after the cold `/state` the change's peak was 28.7 MiB at 200,000
keys. A cold `/state` of 0.56.0 at 200,000 was measured six more times: 89 to 145 MiB. What grew with the keys
was SQLite's page cache: each read connection had 32 MiB and several read at once. A read
connection now has 2 MiB, and the first `/state` reads the ages beside the cache decisions
instead of after them.

On the 200,000-key project (400,000 partition keys, a 462 MB database), each a new process,
two to four runs each (the code edit one):

| Case | Build | `barca status --json` | Cold `GET /state` | Then `GET /nodes?sample=0` | Server peak | Server kept |
|---|---|---:|---:|---:|---:|---:|
| As recorded | 0.56.0 | 1.7-2.8 s, 47-49 MiB | 1.5-2.5 s | 0.04-0.05 s | 89-97 MiB | 88-97 MiB |
| As recorded | change | 1.4-2.7 s, 20.2-22.1 MiB | 1.03-2.13 s | 0.05-0.08 s | 29-31 MiB | 18-21 MiB |
| One artifact of `scored` deleted | 0.56.0 | 5.1-5.8 s, 1,164-1,166 MiB | 4.9-6.6 s | 4.8-7.4 s | 1,262-2,590 MiB | 808-2,204 MiB |
| One artifact of `scored` deleted | change | 1.6-1.8 s, 20.3-20.7 MiB | 1.03-1.61 s | 0.39-0.52 s | 27-29 MiB | 18 MiB |
| Code of `scored` edited (the full prediction in both) | 0.56.0 | 6.0 s, 1,185 MiB | 6.4 s | 5.0 s | 2,139 MiB | 1,947 MiB |
| Code of `scored` edited (the full prediction in both) | change | 5.1 s, 1,153 MiB | 5.0 s | 4.4 s | 1,187 MiB | 61 MiB |

The answers of the two builds are the same JSON in all three cases (`disk_usage` and `as_of`
aside). With an artifact missing 0.56.0 expanded every key (about 3.4 KB a key: a heap profile
at 40,000 keys is 136 MB, in the per-key decisions, the expanded steps and the key maps); the
change looks at the files of the nodes whose results the command returns and marks the keys
that are gone. Not changed: a code edit, a failed key, a changed key set, and any graph with an
unpartitioned asset, a task, a cutoff, a remote store or a server's ledger still expand every
key, in 5 s and 1.2 GiB at this size. The server now gives that memory back after the read
(61 MiB kept against 1.9 GiB).

The memory of `barca status` is the process and its children. For about 20 seconds after a
run both builds measure 53 to 54 MiB instead: the Python helper that reads one artifact per
node for its shape (`barca._inspect`) reads the sensor's value again, which in this project
is a 200,000-entry object, and peaks at 41 MiB or more itself. Not changed.

#### The full prediction by window (#656, 2026-12-05)

`benchmarks/partition_audit/full_prediction.py`: release builds of 0.57.0 with #1281 (the
base) and of the change on one machine (32 cores, 62 GB, Fedora 44, Python 3.14.8, pool 4,
load 24 to 59 from other work), each read a new process, three runs each (the range; a first
run after a change of the project is slower and is in it). Memory is the peak of the process
and its children (`wait4`). `chain`: a keyed sensor and two assets over its keys in calls of
1,000. `mixed`: an unpartitioned asset the keyed ones read, the two keyed assets, a
`collect()` over the last and a task after it.

| Project | Case | Command | Base | Change | Keys held, windows |
|---|---|---|---:|---:|---:|
| chain, 200,000 keys an asset | as recorded | `status --json` | 1.5 s, 21-22 MiB (compact) | 1.5-1.6 s, 22 MiB (compact) | |
| | as recorded | `get --dry-run --json` | 2.8-4.3 s, 796 MiB | 2.2-2.7 s, 75-76 MiB | 1, 104 |
| | code of `scored` edited | `status --json` | 3.8-4.2 s, 735 MiB | 3.2-4.5 s, 45-46 MiB | 1, 104 |
| | code of `scored` edited | `get --dry-run --json` | 2.7-2.9 s, 766 MiB | 2.1-2.4 s, 76-77 MiB | 1, 104 |
| | one key added | `status --json` | 4.2-5.0 s, 764 MiB | 2.6-3.7 s, 44-54 MiB | 1, 104 |
| | one key added | `get --dry-run --json` | 3.3-3.7 s, 795 MiB | 2.0-2.5 s, 75 MiB | 1, 104 |
| | one key failed | `status --json` | 5.0-6.2 s, 765 MiB | 2.5-3.1 s, 45-52 MiB | 1, 104 |
| chain, 50,000 | as recorded | `get --dry-run --json` | 0.68-0.82 s, 230 MiB | 0.49-0.51 s, 58-59 MiB | 1, 32 |
| | code of `scored` edited | `status --json` | 0.87-1.0 s, 193 MiB | 0.74-1.7 s, 27-28 MiB | 1, 32 |
| | code of `scored` edited | `get --dry-run --json` | 0.65 s, 223 MiB | 0.55-0.70 s, 59-60 MiB | 1, 32 |
| | one key added | `status --json` | 1.0 s, 200 MiB | 0.78-0.90 s, 27-29 MiB | 1, 32 |
| | one key added | `get --dry-run --json` | 0.66 s, 231 MiB | 0.56-0.63 s, 57-59 MiB | 1, 32 |
| | one key failed | `status --json` | 1.2-1.3 s, 200 MiB | 0.77-1.2 s, 28-30 MiB | 1, 32 |
| mixed, 100,000 | as recorded | `status --json` | 2.3-2.4 s, 373 MiB | 1.2 s, 58-59 MiB | 4, 56 |
| | as recorded | `get --dry-run --json` | 1.6-1.8 s, 404 MiB | 0.68-0.85 s, 89-90 MiB | 3, 56 |
| | code of `scored` edited | `status --json` | 2.3-2.4 s, 372 MiB | 1.6-2.3 s, 61 MiB | 4, 56 |
| | code of `scored` edited | `get --dry-run --json` | 1.6-1.8 s, 404 MiB | 0.97-1.2 s, 92-93 MiB | 3, 56 |
| `scale/generate.py issue1160` (245,270 steps) | as recorded | `get out_small core.py --dry-run --json` | 2.0-2.2 s, 293-296 MiB | 0.76-0.77 s, 55-60 MiB | 78, 592 |
| | as recorded | `get out_large extra.py --dry-run --json` | 2.1-2.2 s, 297 MiB | 0.78-0.89 s, 61-62 MiB | 247, 592 |
| | as recorded | `get everything outside.py --dry-run --json` | 2.2-3.1 s, 409 MiB | 0.99-1.1 s, 63 MiB | 250, 736 |
| | as recorded | `status outside.py --json` | 2.9 s, 375-378 MiB | 1.9-2.0 s, 32 MiB | 250, 736 |

"Keys held" is the steps the prediction registered one by one (the unpartitioned nodes; a key
of a partitioned node held is one more: the base holds every one), from
`dry run: decided (N keys held, W windows)` in `BARCA_TRACE_TIMING`'s output. The JSON of the
two builds is the same in each case compared (`as_of` aside): `status` and the dry run of
chain at 200,000 keys with the code edited, and the three `issue1160` documents (`status`
and two dry runs).

What still grows with the keys: about 60 bytes a partition key (chain, 100,000 to 400,000
partition keys: 27 to 45 MiB for `status`, 59 to 77 MiB for the dry run, which starts from a
32 MiB page cache), and in `mixed` the run hashes of the node the `collect()` reads, held
while that step is decided (about 26 MiB at 100,000 keys). The time still grows with the
keys: `dry run: decided` is 1.5 to 1.6 s at 400,000 partition keys, about 4 microseconds a
key. With a `file://` store (a 3,000-key project) a local `status` and dry run report the
keyed nodes `partitions_unknown` in both builds and expand nothing (22-23 MiB). Not measured:
the server's routes on their own, a server's ledger, a heap profile (no heap profiler on the
machine).

`GET /assets/scored/partitions?limit=50` on the same project: 0.30 s and 200 MiB more
resident on 0.56.0, 0.22 s and no growth with the change (it counts the keys as it reads
them, and keeps the page it returns).

`scripts/perf-gate.py`'s `inspection` check at 20,000 keys an asset (two `status` reads by new
processes, as recorded and with one artifact deleted): the change 196-280 ms and 22.1-24.2 MiB
in both, expanding in neither; 0.56.0 280 ms and 41.4 MiB as recorded, 729 ms and 147.6 MiB
expanded with the artifact deleted.

#### What the full prediction holds (#656, 2026-12-26)

The heap profile the section above lacks. `fast` profile builds of 0.64.1 and of the change
on one laptop (Apple M-series, macOS 26, Python 3.14, load 15 to 30 from other builds), the
`chain` and `mixed` projects of `benchmarks/partition_audit/full_prediction.py`. Memory is
the process's peak footprint (`/usr/bin/time -l`), which leaves out the binary's own pages:
resident size is about 11 MiB more.

At 200,000 keys an asset (400,000 partition keys), `get --dry-run --json` after a code edit:

| What | How measured | Held |
|---|---|---:|
| The prediction's own state (Rust heap at its peak) | `dhat` as the global allocator, removed afterwards | 6.1 MiB in 47,528 blocks (2.5 MiB at 20,000 keys an asset, where a window is 1,250 keys) |
| of it, one window's run hashes by step id (`cache::hash_step`) | same | 1.9 MiB |
| of it, one window's lookup: the JSON of 4,096 `(id, run hash)` pairs, its bound copy and the rows found | same | 1.3 MiB |
| Everything `malloc` had live mid-prediction | `malloc_history -callTree` on the running process | 46.2 MiB in 45,537 blocks |
| of it, SQLite's page cache (`pcache1Alloc`, 8,446 pages) | same | 41.2 MiB |

The prediction allocates 3.06 GB in 47 million blocks on the way (about 120 allocations a
partition key), and none of it outlives its window. What grew with the keys was the page
cache of the connection the process writes through, up to its 32 MiB: `status` reads through
a view (2 MiB) and held 9.9 MiB at its high-water mark on the same project
(`malloc_history -highWaterMark`).

With the cache bounded while keys are decided in windows (three runs each, old and new taken
in turn; the JSON is the same in every pair):

| Project | Case | Command | 0.64.1 | Change |
|---|---|---|---:|---:|
| chain, 20,000 keys an asset | as recorded | `get --dry-run --json` | 47-49 MiB, 0.43-0.87 s CPU | 16-18 MiB, 0.44-0.46 s |
| | code of `scored` edited | `get --dry-run --json` | 31-33 MiB | 14 MiB |
| | code of `scored` edited | `status --json` | 12-14 MiB | 13-14 MiB |
| chain, 200,000 | as recorded | `get --dry-run --json` | 60-67 MiB, 5.3-7.8 s CPU | 26-28 MiB, 4.6-4.8 s |
| | code of `scored` edited | `get --dry-run --json` | 63-67 MiB, 5.2-7.1 s | 23-28 MiB, 4.6 s |
| | code of `scored` edited | `status --json` | 28-31 MiB | 29-30 MiB |
| | one key added | `get --dry-run --json` | 64-67 MiB | 23-29 MiB |
| | one key added | `status --json` | 29-30 MiB | 30-31 MiB |
| | one key failed | `get --dry-run --json` | 66 MiB | 28-29 MiB |
| | one key failed | `status --json` | 26 MiB | 26-27 MiB |
| chain, 400,000 | as recorded | `get --dry-run --json` | 66-67 MiB, 17-20 s CPU | 29-30 MiB, 15-19 s |
| | code of `scored` edited | `get --dry-run --json` | 66 MiB | 28-29 MiB |
| | code of `scored` edited | `status --json` | 30-35 MiB | 30-32 MiB |
| mixed, 100,000 | as recorded | `get --dry-run --json` | 59-67 MiB, 2.1-2.2 s CPU | 22-28 MiB, 2.0 s |
| | code of `scored` edited | `get --dry-run --json` | 58-66 MiB | 24-29 MiB |
| | code of `scored` edited | `status --json` | 24-29 MiB | 24 MiB |

From 400,000 to 800,000 partition keys the dry run grows by 1 to 3 MiB and `status` by 1 to
2. Below 100,000 keys an asset a window is smaller than 4,096 keys, which is why the smaller
projects hold less. The answers of the two builds were also compared on a 20,000-key chain in
seven states (nothing recorded, as recorded, an artifact missing, code edited, a key added, a
key removed, a key failed), eight commands each (`status`, dry runs with and without a
target, `--refresh`, `--partition`, `--poll-sensors`): 56 of 56 the same, durations and
`as_of` aside; on the 16 metadata fixtures of earlier releases, an empty database file and
`examples/chain_100` and `examples/scheduler`: 22 of 22, with the same files beside the
database afterwards; and on a server's `GET /state`, `GET /nodes?sample=0` and
`POST /runs` with `dry_run`, as recorded and with the code edited. Not measured: release
builds, Linux, a remote store, a server's ledger.

## Server and store

### Bounded run records

Measured by `serve_ticks.py` above (9.0 KB of metadata per tick, flat server memory), and by
`benchmarks/planning_pipeline/bench_status.py` (373 nodes, 500,000 history rows, a 1.17 GB
database): `GET /state` 1.23 s; while a writer ran, the slowest `/health` 1.2 ms, `/assets`
9.5 ms, `/groups` 0.8 ms.

### Read routes at 300 assets and 200,000 keys

`benchmarks/read_routes/bench.sh` (seeded in 11 min: two full `get`s 139 s, 2,000 runs 523 s),
load 5 to 13. Cold / warm / with `If-None-Match`:

| Route | Bytes | Cold | Warm | 304 |
|---|---:|---:|---:|---:|
| `/state` | 522,637 | 2,918 ms | 4 ms | 4 ms |
| `/nodes` | 595,048 | 1,731 ms | 7 ms | 6 ms |
| `/history` | 2,192,524 | 233 ms | 213 ms | 213 ms |
| `/plan` | 11,519 | 138 ms | 111 ms | 108 ms |
| `/stats/retailer_sales`, `/assets/retailer_sales` | 1,109, 1,021 | 605, 677 ms | 634, 640 ms | 643, 644 ms |
| `/assets/retail_056/schema` | 1,322 | 179 ms | 43 ms | 42 ms |
| `/runs?limit=100` | 89,945 | 7 ms | 6 ms | 5 ms |
| `/health`, `/project`, `/assets`, `/groups`, `/schedule`, `/list`, `/history?limit=20`, `/stats/retail_056`, `/assets/retail_056`, `/runs/{id}`, `/runs/{id}/logs`, `/logs/{id}` | 2 to 77,913 | 0 to 4 ms | 0 to 3 ms | 0 to 4 ms |

`/state` right after a run 1,009 ms, 3 s later 6 ms. `barca status --json`: locally 1,026 ms
first and 663 ms median, with `--server` 18 and 19 ms. `barca list --json`: 309 ms locally,
8 ms with `--server`. `barca stats retailer_sales --json`: 646 ms locally, 669 ms with `--server`.

### Read routes during a run over many partitioned nodes

`benchmarks/wide_partitions/bench.sh` (1,000 nodes, 2,764,896 materializations, 3,000 runs),
load 6 to 7: `status` 44.1 s cold and 30.9 s warm; the first `GET /state` 27.0 s, the next
1.0 s. During a run of 460,816 steps (63.4 s): the slowest `/runs` 1.03 s over 28 answers, the
slowest `/runs/{run_id}` 1.36 s over 43, the slowest `/state` 2.08 s over 19.

### Metadata backup

`benchmarks/backup_cadence` (a 256 MB database): a backup that is due sends 256,503,808 bytes in
87 ms, 20 ms of it comparing pages; a tick that is not due makes no hash, copy or upload call;
shutdown 0.46 s. `benchmarks/backup_delta` (a 150 MB database): the first backup 0.24 s; after
one step changed, 0.29 s and 86.2 KB of changed pages sent.

#### Checkpoints of a busy run on a long history (#1272, added 2026-12-05)

`benchmarks/backup_restart`: the project of `scale/generate.py issue1192` (144,761 step
executions from scratch) with a `file://` store, after ten from-scratch runs (a 1.74 GB
metadata database that the measured run grows to 1.9 GB), run once more with
`--refresh-all`, a checkpoint every 10 s, and, in the first two columns, a second connection
committing a row every 500 ms. "0.57.0" is `8f807dbf`'s parent built the same way (release
profile); "this change" is the branch of #1272. Same machine as above, shared with other
agents' builds and a load test while these ran: the 1-minute load average is in the table and
the wall times move with it (the steps took 65 s at load 20 and 271 s at load 98), so read the
counts and the bytes, which do not.

| | 0.57.0 | 0.57.0 | this change | this change | 0.57.0, no second writer | this change, no second writer |
|---|---|---|---|---|---|---|
| load average at the start | 98 | 19 | 29 | 18 | 37 | 21 |
| steps | 270.9 s | 156.6 s | 103.1 s | 95.2 s | 65.7 s | 64.9 s |
| `metadata backup restarted` lines | 21 | 9 | 0 | 0 | 0 | 0 |
| copies finished "in a single step" | 7 | 3 | 0 | 0 | 0 | 0 |
| checkpoints the store confirmed during the run | 5 | 1 | 4 | 5 | 1 | 4 |
| of them sent as changed pages | 4 | 1 | 4 | 5 | 1 | 4 |
| bytes the checkpoints sent | 2.27 GB | 134 MB | 1.21 GB | 1.25 GB | 224 MB | 1.22 GB |
| the backup at the end sent | 109 MB (pages) | **1.91 GB (whole)** | 75 MB (pages) | 39 MB (pages) | **1.94 GB (whole)** | 47 MB (pages) |
| after the last step (publish + record + backup) | 13.2 s | 29.4 s | 14.3 s | 7.8 s | 16.5 s | 14.6 s |
| of it the backup | 5.3 s | 5.7 s | 4.9 s | 3.0 s | 4.5 s | 9.7 s |
| the newest backup restored from the store alone | ok, equals the live database | ok, equal | ok, equal | ok, equal | ok, equal | ok, equal |

What it shows: on 0.57.0 a commit beside the copy restarts it (three times, then one step
that reads the whole database at once), a checkpoint occupies the thread that records steps
(one took 31 s, another 122 s and 165 s under load, almost all of it "comparing pages", which
is that thread's time), and the backup at the end is sent whole when no checkpoint is recent
enough to be within 25% of it. A `file://` store takes 1.9 GB in a second, so the time after
the last step barely differs here; over an uplink the whole copy is its size over the rate
(at the 30 MB/s of the report in #1272, about a minute for 1.9 GB and four for its 7.1 GB)
against two seconds for 39 to 75 MB. That is arithmetic: no object store was used.
`benchmarks/end_of_run/bench.py --pad-bytes 2000000000 --mbps 25 --call-seconds 6
--backup-interval 10s` (a padded database that a run barely changes, behind a 25 MB/s
stand-in) does not separate the two builds: 94.8 s after the last step on 0.57.0 and 120.9 s
with this change, one run each, both spent waiting for the first whole copy (80 s of uplink)
that the artifacts queue behind, and both ending with a backup of changed pages.

A run did not always start: with the machine's disks busy, the first commit of a
`--refresh-all` run (it marks the previous run's 144,761 results as refreshed, folds the log
into the database and syncs it, under the metadata lock) took 9 to 47 s, and the transfer
helper gives up reaching the coordinator after 10 (`transfer helper exited before connecting`,
exit 3, or `transfer helper connection/protocol: Broken pipe`). Both builds did it, several
times each; the harness runs such a start again. Not fixed here.

### Auth and reconnect

`benchmarks/server_auth_resume`, loopback, 200 samples: `/health` p50 171 µs, p95 280 µs with
auth off; 913 µs and 1,450 µs with a token. Reconnect headers p50 261 µs off, 854 µs with a token.

### Scheduler

`benchmarks/scheduler_overhead/bench.sh`: `barca serve` fired a 1-minute cron 46 to 52 ms past
the minute (4 fires, median 49 ms) and a 2-second cron 10 times in 20 s. The Dagster daemon did
not start and Prefect recorded no fire within the window, so there is no comparison in this
pass; the idle-memory part needs a writable cgroup and printed nothing.

## Other

- `benchmarks/tree_discovery` (1,000 `.py` files, 100 pipelines, 20 runs): `barca list` by
  discovery 21.6 ± 3.0 ms, 12.6 MiB; naming the 100 files 18.1 ± 2.1 ms.
- `benchmarks/file_chain` (each pipeline file reads the asset of the file before it, #1346;
  2026-12-24, a machine busy with other builds, 10 runs): `barca list` at 50, 100, 200, 500,
  1,000 and 2,000 files 51 ± 20 ms, 79 ± 24 ms, 99 ± 16 ms, 235 ± 65 ms, 406 ± 37 ms and
  1.6 ± 0.4 s (CPU 30, 50, 85, 196, 387 and 860 ms); 0.63.7 took 13.5 ± 1.7 s at 500 files.
- `benchmarks/transfer_hash`: SHA-256 of a local file, 256 MB in 0.141 s (0.56 s/GB), 1,024 MB
  in 0.495 s (0.50 s/GB).
- `benchmarks/planning_pipeline/bench.sh --scale 67 --pool 4` (22.3M forecast rows): cold run of
  42 tasks 16.2 s, 114 steps, process tree peak 16.4 GB (largest process 8.7 GB); `get` of 2
  leaf assets 2.1 s; warm run 1.8 s, 42 steps.

- Packing by default (#1218), measured on 2026-12-05 on the same machine with the `fast`
  profile (release without LTO, not the wheel's build) at a load average of 22 to 26, one run
  each unless a range is given: 2 assets of 20,000 keys, a 20-byte JSON result each, computed
  by one `barca get` (7.4 s). #1270 measured `barca gc` on 100,000 keys
  (`docs/engineering/artifact-packs.md`); what is new here is the smaller project and the pass
  a user gets without typing `barca gc`.

  | | one file per result | after the pack pass |
  | --- | --- | --- |
  | files under `artifacts/` | 40,000 | 10 |
  | disk use of `artifacts/` (`du -sh`) | 157 MB | 6.1 MB |
  | the bytes themselves (`du --apparent-size`) | 760 KB | 6.1 MB |
  | `.barca/` (`du -sh`, with the metadata database) | 198 MB | 47 MB |
  | `barca gc`, the whole command | | 5.0 s (0.58 s when run again) |
  | `barca get` of both assets, everything cached (three runs) | 0.09 to 0.11 s | 0.08 to 0.13 s |
  | reading one value (`barca get a --partition k=12345 -o value`) | 0.06 s | 0.06 to 0.08 s |
  | a path for one result (`-o path`, written out of the pack) | | 0.06 to 0.08 s |
  | `rm -rf` of a copy of `artifacts/` | 0.57 s | under 0.01 s |

  The automatic pass (the check after a command that wrote something, once an asset has 1,000
  small results recorded for a minute; at most 5 s a command):

  | the command, on a project that had 10 keys and has just computed 2 x 20,000 | packing on (the default) | `pack_small = false` |
  | --- | --- | --- |
  | a `barca get` that computes nothing, over a minute later | 0.15 s, packs nothing | 0.33 s |
  | the first `barca get` after that which computes something (one new key, 2 steps) | 3.09 s, of which the pack pass 2.43 s: `packed 40000 small results (778 KB) into 10 pack files` | 0.85 s |
  | the next one (one more key) | 0.64 s, of which the pack check 1.4 ms | 0.72 s |

## Not re-run in this pass

These sections of [HISTORY.md](HISTORY.md) remain the latest measurement of what they cover:

- Airflow, the `*_server` framework variants, the Docker harness, `framework_partitions`.
- `benchmarks/end_of_run` and `benchmarks/sql_startup`, added on main during this pass with their
  own measurements (HISTORY.md, 0.54.0).
- `benchmarks/store_inspection` (needs a second binary to compare with) and the MinIO runs of
  `planning_pipeline`; every remote-store number here used a `file://` store on the same disk.
- The partition sort (#721) and the batched-partition call counts of 0.39.4.
- macOS: nothing here was measured on Apple Silicon.

## Findings

Not filed anywhere. Each says whether it holds on 0.54.0 and has the command that reproduces
it; `S` is a scratch directory on a real disk, `B` the barca binary, and `G`/`M` are
`benchmarks/scale/generate.py` and `measure.py` run with `.venv/bin/python` and `BARCA_BIN=$B`.

**New on 0.54.0**

1. **Fixed in #1237** ([Unpartitioned DAGs after #1237](#unpartitioned-dags-after-1237)); the
   start of the run had not moved, that was the disk. As found:
   **Running a large unpartitioned DAG from scratch got slower between `815e79b5` and 0.54.0,
   and the more nodes the worse.** `timings.steps_seconds`, alternating builds at load 4 to 10:
   3.0 against 7.3 s at 20,000 nodes, 7.8 against 37.4 s at 50,000 (two runs each, within 0.6 s
   of each other), 15.6 against 203 s at 100,000 (one run each). The start of the run at 50,000
   nodes also went from 34 to 46 s to 64 to 70 s. Partitioned and batched projects did not move.
   The commits between the two builds that touch how steps start are #1222 and #1226.
   `$G dag $S/d --nodes 50000 && $M $S/d --phases cold --repeats 1` with each binary.
2. **An unpartitioned asset now has two directories** (10,005 files in 20,006 directories at
   10,000 nodes; one each before #1221). `$M $S/d --phases cold,disk`. This is the layout
   #1221 chose for every result, `artifacts/<asset>/<hh>/<run_hash><ext>`: the `<hh>`
   directory that keeps 200,000 partitions of one asset out of one directory is also made
   for an asset with one result. Writing an unpartitioned asset's result straight into
   `<asset>/` would be a second artifact layout (the local tree, the store and `gc` all know
   this one), so it is left as it is.

**Still true on 0.54.0**

3. **Starting a run costs about 0.7 to 2 ms of wall time per unpartitioned node, before any step
   runs.** `timings.start_seconds` on a first run: 3.1 s at 2,000 nodes, 6.5 to 17.6 s at
   10,000, 34 to 81 s at 50,000, 82 to 98 s at 100,000, with about 0.3 ms of CPU per node; it
   moves with disk load. On 1,000 nodes the trace mark `db_run_started` came at 1.23 s
   (0.39.4), 1.83 s (0.51.1), 1.88 s (0.52.0) and 1.45 s (`815e79b5`), so it is old.
   `record_definitions` (`crates/barca-db/src/db/materializations.rs`) inserts each new
   definition as its own statement outside a transaction: one commit per node. A second run
   pays 0.1 to 3 s.
   `$G dag $S/d --nodes 10000 && cd $S/d && BARCA_TRACE_TIMING=1 $B get sink main.py --json`
4. **Planning is superlinear in unpartitioned nodes.** `plan_seconds`: 0.09 s at 2,000, 0.8 to
   1.2 s at 10,000, 2.6 to 3.0 s at 20,000, 16 to 23 s at 50,000, 79 to 140 s at 100,000 (the
   last with layers of 100 instead of 50). A fully cached `get` of 100,000 nodes takes 92 to
   146 s, all of it planning, and 2.5 GiB. `$G dag $S/d --nodes 50000 && $M $S/d --phases cold,noop,plan`
5. **`status --json` of a large unpartitioned project is slow and large.** 2.2 to 5 s and 16 MB
   of JSON at 10,000 nodes, 6 to 8 s and 32 MB at 20,000, 40 s and 80 MB at 50,000, 94 to 147 s,
   160 MB and 2.6 GiB at 100,000 (the last on `815e79b5` only). `$M $S/d --phases cold,status`
6. **Adding or changing 10 keys of a large `batch=` domain costs seconds and gigabytes, while
   doing nothing costs neither.** 5.7 s / 686 MiB at 100,000 keys, 23.5 s / 2.1 GiB at 300,000,
   74 s / 6.9 GiB at 1,000,000, for 22 step executions; the cached `get` beside it is 0.16 to
   2.7 s at 16 MiB. The keyed, unbatched pipeline of `benchmarks/keyed_partitions` does one
   changed key of 200,000 in 0.33 s at 61 MB, so the cost is in the batched or fan-in path, not
   in the size of the domain. `$G partitions $S/p --keys 300000 --collect && $M $S/p --phases cold,incremental,bump`
7. **A cold run's coordinator holds 9 to 11 KB per key.** 0.9 GiB at 100,000 keys, 2.8 GiB at
   300,000, 9.3 GiB at 1,000,000 (two partitioned assets; 1.0, 3.3 and 10.9 GiB on
   `815e79b5`). `--dry-run` and `status` of the same domain hold 6 KB per key (6.2 GiB at
   1,000,000) and take 19 and 30 s. Same command as 6 with `--phases cold,dry,status`.
8. **`status` of the #1192 shape is slower without a store than with one.** 4.0 to 4.8 s and
   404 MiB locally, 0.6 to 1.2 s and 75 MiB with a `file://` store, for the same 144,761
   results. `$G issue1192 $S/i && $M $S/i --phases cold,status --pool 4`, and again with
   `--remote file://$S/i/store`.
9. **Evicting tiny artifacts grows `.barca`.** After evicting only the superseded generation
   it is larger than before (436 to 471 MB at 100,000 keys): the metadata database grows by
   more than the artifacts free. gc of 300,000 keys took 73 s and 109 s in its one 0.54.0 run
   against 44 s and 63 s before. `$M $S/p --phases cold,gc`
10. **Fixed in #1253** ([Fixed cost after #1253](#fixed-cost-after-1253)), except the
    no-sleep fan-out noted there. As found:
    **The fixed cost of a run rose between 0.39.4 and 0.51.1 and has not come back.**
    Interleaved, twice: one asset 47 to 63 ms (61 to 78 ms at a higher load); `fan_out_500_50ms`
    on 16 workers 1.73 to 2.17 s (0.44 s over 500 steps, 0.9 ms per step). 0.51.1, 0.52.0,
    `815e79b5` and 0.54.0 are level. The merge gate did not see it: its trivial budget is 150 ms.
    `benchmarks/lib/interleave.py out.json --runs 10 --warmup 2 --cmd "old=BARCA=<0.39.4>/barca benchmarks/fan_out_500_50ms/barca/run.sh" --cmd "new=BARCA=$B benchmarks/fan_out_500_50ms/barca/run.sh"`
11. **A run that writes one file per key varies several-fold with other disk activity.** The
    same batched step wrote a key in 0.11 ms and in 9.6 ms an hour apart. See "Batched steps".

**Answered by 0.54.0**

12. **With a store, the #1192-shaped run took 7 to 14 times as long as without one** (462 to
    588 s against 43 to 66 s, on 0.51.1, 0.52.0 and `815e79b5` alike). 0.54.0: 48 s.
    `$G issue1192 $S/i --remote file://$S/i/store && $M $S/i --phases cold --pool 4`
13. **gc left one empty directory per key** (600,027 directories and 7 files after
    `gc --max-size 1` on 300,000 keys). 0.54.0: 525 directories, and 523 for 2,000,005 files
    after a cold run of 1,000,000 keys.

**Measured on `815e79b5` only**

14. **`plain` early-cutoff rerun of 200,000 keys took twice its cold run** (299 s against 142 s,
    400,002 steps each), at load 57 to 93 and once only. The scale suite's second generation at
    300,000 keys was not slower than its cold run, so this may be load. Unconfirmed.
    `RUNS=1 KEYS=200000 MODES=plain benchmarks/asset_cutoff/bench.sh`
15. **Two budgets are at their edge.** `benchmarks/perf/profile.py` measures 0.998 ms per step
    against its 1.0 ms threshold. `compact_inspection.py` at 200,000 keys peaks at 103,088 KiB
    against its 97,656 KiB limit and fails (31,716 KiB after #656, above). `.venv/bin/python benchmarks/perf/profile.py`;
    `KEYS=200000 BARCA_POOL_SIZE=2 PROJECT_DIR=$S/insp .venv/bin/python benchmarks/partition_audit/compact_inspection.py`


## Source index prediction scaling (2026-12-06)

The supported windowed predictor now stores source keys/value digests in a disposable
SQLite index and run-hash digests in a scratch file. On a source-only seed followed by a
full dry run of two uncomputed keyed nodes, pool 4, `fast` profile, three samples per size:

| Source keys | Logical partition keys | Native peak RSS, median (range) | Wall time, median (range) |
|---:|---:|---:|---:|
| 100,000 | 200,000 | 26.2 MiB (25.7–26.8) | 1.062 s (1.034–1.170) |
| 400,000 | 800,000 | 28.5 MiB (28.2–28.8) | 4.267 s (4.226–4.318) |

Fedora load 2.5–2.6; no task builds/tests overlapped these samples. Every command reported
the expected two keyed domains plus the sensor, zero unknowns, no full-hold retry and one
run hash retained after each window. These are current-build scaling observations, not an
interleaved regression comparison or a bound on arbitrary prediction shapes. Missing-result
bits, whole-reader fan-in, unsupported shapes and cold execution remain outside this result.
The earlier per-key prediction measurements predate both scratch-storage changes.

[Raw samples, source patch, binary identity and reproducer](scale/results/fedora-source-index-scaling-2026-12-06.json)
include the initial harness correction: its first count assertion omitted the sensor.
No production change was made for that correction. Temporary databases and generated
projects were removed after the samples.


## Whole-input prediction tokens (2026-12-06)

A source-only seed followed by a dry run of two uncomputed keyed nodes and a `collect()`
now uses disk-backed whole-input tokens. Same Fedora machine, `fast`, pool 4, three samples
per size, no owned builds/tests overlapping the samples:

| Source keys | Logical partition keys | Native peak RSS, median (range) | Wall time, median (range) |
|---:|---:|---:|---:|---:|
| 100,000 | 200,000 | 25.6 MiB (25.4–25.6) | 1.463 s (1.358–1.466) |
| 400,000 | 800,000 | 33.6 MiB (32.8–33.6) | 5.824 s (5.715–5.868) |

Every result had the expected keyed counts plus the sensor and collector, zero unknowns,
no full-hold retry, and one run hash retained after each window. These samples still grow
in RSS; they are not a universal bound or a fixed/per-in-flight cost model. Bitsets and
unsupported prediction shapes remain gaps, as does cold execution. Scratch storage was
on disk (`TMPDIR=/var/tmp`); filesystem backing memory is outside coordinator RSS.

An additional 100,000-key compatibility control compared the complete documents, stripping
only timing fields, with the test-only full-held predictor. They matched. Windowed:
1.476 s / 24.8 MiB; full-held: 0.884 s / 223.2 MiB. This shows a memory/time trade in that
control; it is not an interleaved regression comparison against the previous production build.
The full-held test mode is not proposed as a release fallback for disk errors.

[Samples, source patch, binary identity and both reproducers](scale/results/fedora-fanin-index-scaling-2026-12-06.json)
retain all six scaling samples and both control reads. Generated projects and scratch
indexes were removed after measurement.

The earlier pre-byte-key diagnostic is retained in the raw data directory; the table above
uses the rebuilt BLOB-key implementation. The byte-key correction is covered by source
lookup and cursor-boundary tests containing embedded NULs and UTF-8.

## Coordinator memory with a fixed domain and varying in-flight keys (2026-12-06)

With one worker paused in its first batch of 16 keys and the domain fixed at 8,192,
the coordinator held two load windows. Each held item corresponded to one partition
key in this single-asset fixture. Three runs per setting gave these medians:

| Held keys | Coordinator RSS (KiB) | Anonymous RSS (KiB) |
|---:|---:|---:|
| 128 | 22,568 | 6,580 |
| 512 | 22,960 | 7,016 |
| 2,048 | 25,092 | 9,276 |
| 8,192 | 36,436 | 20,308 |

A least-squares fit to the four RSS medians gives a fixed cost of **21.5 MiB plus
1.75 KiB per held key** at that point in execution. The anonymous portion fits
6.0 MiB plus 1.72 KiB per held key. The intercept includes preparation of this fixed
domain and the coordinator executable. The worker's address space is excluded.
Varying total domain size, the number of DAG nodes, or batch shape can change both costs.

Separately, the release binary at `38fcafac` completed 400,001 steps with 200,000
source keys, batch size 1,000 and pool size 4. The coordinator peaked at 977 MiB
cold (74.2 s) and 817 MiB on full refresh (98.7 s). These are single samples with
other local work running. The 5,000/50,000-key release gate measured growth of 2.39
and 2.56 KiB per additional logical step respectively. Those slopes include retained
domain state throughout the run, whereas the table varies only the number held
at the first worker call.

[Run the held-key probe](incremental_dag/held_items.py) with `BARCA_BIN` pointing
to the binary. [Raw samples and binary hashes](scale/results/fedora-held-items-2026-12-06.json)
record the build profiles. For the 200,000-key pair, use
`scripts/perf-gate.py`'s `cold_and_refresh(binary, fresh_directory, 200000)`.

## Key views and the server's routes at 200,000 keys (2026-12-23)

Issue #656. What an inspection read holds for a project whose partitioned assets have 200,000
keys each, on 0.63.1 (`3e051bfa`) and with the change that lists a windowed node's keys for the
key views.

Machine: Apple M4 Max, 16 cores, 64 GB, macOS 26.2, Python 3.14.3, `pool_size = 4`, release
builds of both commits. The machine was shared with other builds during every run (load average
8 to 65, the disk 97 to 100% full), so the wall times are not comparable with the Fedora figures
elsewhere in this file and are loose between columns. The memory figures repeat within a few MiB.

The key views cost more CPU with the change. A separate check (chain, as recorded, four
interleaved runs a build, load average 12 to 45) of `status scored --overview --json`: 4.5 to
5.7 s of user CPU on 0.63.1 and 7.8 to 9.3 s with the change (wall 8.8 to 19.1 s and 11.3 to
14.3 s); `--grid`, `--keys --limit 5` and `--key` take 4.6 to 5.1 s and 6.8 to 7.0 s. System
time is equal. The same binary with the windows off (`BARCA_TEST_PREDICT_WINDOW=0`) takes 5.4
to 5.5 s, so the cost is deciding by window and listing the keys afterwards. The key views
also write the prediction's scratch file under the temp directory now (14.4 MB at 200,000
keys), as `get --dry-run` does: with no room there they fail with exit 3, and a read that is
killed leaves the file behind.

Method: `benchmarks/partition_audit/inspection_cases.py seed SHAPE DIR --keys N`, then
`measure DIR --bin BARCA --runs R`. Shapes: `chain` (a sensor yields the keys, `raw` and `scored`
partitioned by it), `mixed` (the same with an unpartitioned asset and a task), `static` (literal
keys). Each case changes the project, takes the reads and restores it. A CLI read is a new
process: wall time and peak RSS from `wait4`, the count of steps held from `BARCA_TRACE_TIMING=1`
(`compact` where status answered from the recorded evidence without a prediction). A server read
starts a new `barca serve` for the case and issues the requests in the order listed: the request's
wall time, then the server's lifetime peak physical footprint and, in brackets, its resident size
after the request (`benchmarks/process_memory.py`). `load` is the time from starting the server to
its first answer. A range is the minimum and maximum of the runs (2 for `mixed` and the store,
1 for `chain`).

What changed: `status NODE --grid | --keys | --overview | --key`, the server's
`/assets/NODE/partitions/*` routes and the key membership `barca sql` reads held every step of
the chain (400,001 to 400,004 here, 782 to 918 MiB in the CLI). They now take the same windows
as the dry run and list the keys from its scratch files (337 to 359 MiB, 1 or 2 steps held). The
grid and overview JSON of the `chain` project are byte-identical between the two builds after
scrubbing times, as recorded and after a code edit with 201 keys removed and one added (sha256
of `--grid`: `b0908f5c9b614e4d`, 5.9 MB, and `ecaa590788294d02`). `status --json`,
`get --dry-run`, `/state` and `/nodes` held at most 4 steps in every case on both builds.

**mixed, 200,000 keys an asset**

| Case | Read | 0.63.1 | Steps held | Change | Steps held |
|---|---|---:|---:|---:|---:|
| as recorded | `status --json` | 9.7-38.6 s, 40-68 MiB | 4 | 6.3-12.5 s, 36 MiB | 4 |
|  | `get --dry-run --json` | 7.2-9.3 s, 75-78 MiB | 3 | 6.2-7.5 s, 74-75 MiB | 3 |
|  | `status scored --overview --json` | 14.6-14.7 s, 887-891 MiB | 400,002 | 10.1-11.4 s, 339-340 MiB | 2 |
| | `GET /state` | 7.0 s, 415 MiB (348) | | 5.6 s, 396 MiB (298) | |
| | `GET /nodes?sample=0` | 9.1 s, 415 MiB (314) | | 5.2 s, 396 MiB (298) | |
| | `GET /assets/scored/partitions/overview` | 12.8 s, 879 MiB (827) | | 11.5 s, 401 MiB (510) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.0 s, 879 MiB (829) | | 0.0 s, 401 MiB (511) | |
| | load | 27.7 | | 7.9 | |
| code of scored edited | `status --json` | 13.4-29.8 s, 41-42 MiB | 4 | 10.4-12.1 s, 35-36 MiB | 4 |
|  | `get --dry-run --json` | 23.9-42.4 s, 78 MiB | 3 | 11.0-12.9 s, 74-76 MiB | 3 |
|  | `status scored --overview --json` | 24.9-25.8 s, 799-803 MiB | 400,002 | 15.3-27.3 s, 359 MiB | 2 |
| | `GET /state` | 33.2 s, 411 MiB (306) | | 21.5 s, 390 MiB (293) | |
| | `GET /nodes?sample=0` | 35.5 s, 411 MiB (430) | | 16.3 s, 390 MiB (294) | |
| | `GET /assets/scored/partitions/overview` | 24.8 s, 811 MiB (817) | | 29.4 s, 462 MiB (599) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 28.1 s, 811 MiB (1042) | | 16.3 s, 462 MiB (573) | |
| | load | 65.6 | | 19.6 | |
| one key failed | `status --json` | 18.6-31.9 s, 36-69 MiB | 4 | 10.6 s, 36-68 MiB | 4 |
|  | `get --dry-run --json` | 16.4-21.4 s, 75 MiB | 3 | 6.5-7.8 s, 74-76 MiB | 3 |
|  | `status scored --overview --json` | 16.2-19.0 s, 888 MiB | 400,002 | 11.9-14.1 s, 339-340 MiB | 2 |
| | `GET /state` | 16.4 s, 406 MiB (306) | | 10.9 s, 382 MiB (291) | |
| | `GET /nodes?sample=0` | 11.4 s, 406 MiB (308) | | 6.2 s, 382 MiB (292) | |
| | `GET /assets/scored/partitions/overview` | 16.7 s, 856 MiB (827) | | 18.4 s, 382 MiB (513) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.0 s, 856 MiB (828) | | 0.0 s, 382 MiB (514) | |
| | load | 21.5 | | 17.9 | |
| one key added | `status --json` | 22.5-34.5 s, 37-71 MiB | 4 | 7.5-13.8 s, 36-70 MiB | 4 |
|  | `get --dry-run --json` | 15.6-23.2 s, 77 MiB | 3 | 5.5-6.6 s, 74-76 MiB | 3 |
|  | `status scored --overview --json` | 11.7-12.6 s, 889 MiB | 400,004 | 11.5-25.8 s, 339-341 MiB | 2 |
| | `GET /state` | 16.1 s, 402 MiB (300) | | 18.6 s, 352 MiB (277) | |
| | `GET /nodes?sample=0` | 19.3 s, 402 MiB (301) | | 21.3 s, 352 MiB (278) | |
| | `GET /assets/scored/partitions/overview` | 19.8 s, 852 MiB (746) | | 17.2 s, 352 MiB (505) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.0 s, 852 MiB (748) | | 0.0 s, 352 MiB (505) | |
| | load | 18.6 | | 21.4 | |
| after an unchanged run | `status --json` | 23.6-25.9 s, 38-70 MiB | 4 | 9.8-13.1 s, 37-70 MiB | 4 |
|  | `get --dry-run --json` | 12.1-13.1 s, 75-77 MiB | 3 | 6.7-7.0 s, 75-78 MiB | 3 |
|  | `status scored --overview --json` | 20.3-24.8 s, 889-904 MiB | 400,002 | 14.9-15.2 s, 339 MiB | 2 |
| | `GET /state` | 28.0 s, 397 MiB (293) | | 6.3 s, 346 MiB (272) | |
| | `GET /nodes?sample=0` | 27.1 s, 397 MiB (257) | | 5.7 s, 346 MiB (273) | |
| | `GET /assets/scored/partitions/overview` | 25.9 s, 964 MiB (902) | | 13.1 s, 351 MiB (490) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.0 s, 964 MiB (904) | | 0.0 s, 351 MiB (491) | |
| | `GET /state` again | 1.0 s, 964 MiB (1006) | | 1.0 s, 351 MiB (578) | |
| | `GET /nodes?sample=0` again | 1.0 s, 964 MiB (1006) | | 1.0 s, 351 MiB (578) | |
| | load | 7.5 | | 14.8 | |

**chain, 200,000 keys an asset**

| Case | Read | 0.63.1 | Steps held | Change | Steps held |
|---|---|---:|---:|---:|---:|
| as recorded | `status --json` | 5.6 s, 70 MiB | compact | 1.9 s, 27 MiB | compact |
|  | `get --dry-run --json` | 6.5 s, 74 MiB | 1 | 5.0 s, 74 MiB | 1 |
|  | `status scored --overview --json` | 9.9 s, 918 MiB | 400,001 | 9.2 s, 338 MiB | 1 |
| | `GET /state` | 3.0 s, 376 MiB (308) | | 1.5 s, 302 MiB (226) | |
| | `GET /nodes?sample=0` | 0.1 s, 376 MiB (308) | | 0.1 s, 302 MiB (226) | |
| | `GET /assets/scored/partitions/overview` | 9.7 s, 1095 MiB (869) | | 8.5 s, 339 MiB (469) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 12.4 s, 1095 MiB (1222) | | 8.2 s, 339 MiB (581) | |
| | load | 15.4 | | 9.3 | |
| code of scored edited | `status --json` | 10.3 s, 41 MiB | 1 | 7.2 s, 36 MiB | 1 |
|  | `get --dry-run --json` | 7.5 s, 78 MiB | 1 | 4.5 s, 77 MiB | 1 |
|  | `status scored --overview --json` | 6.0 s, 782 MiB | 400,001 | 8.6 s, 357 MiB | 1 |
| | `GET /state` | 8.2 s, 366 MiB (280) | | 5.1 s, 296 MiB (239) | |
| | `GET /nodes?sample=0` | 6.6 s, 366 MiB (281) | | 5.6 s, 296 MiB (240) | |
| | `GET /assets/scored/partitions/overview` | 9.1 s, 761 MiB (733) | | 7.8 s, 349 MiB (496) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.0 s, 761 MiB (733) | | 0.0 s, 349 MiB (496) | |
| | load | 19.9 | | 9.8 | |
| one key failed | `status --json` | 12.9 s, 71 MiB | 1 | 7.6 s, 68 MiB | 1 |
|  | `get --dry-run --json` | 8.5 s, 74 MiB | 1 | 5.2 s, 74 MiB | 1 |
|  | `status scored --overview --json` | 9.3 s, 888 MiB | 400,001 | 10.4 s, 338 MiB | 1 |
| | `GET /state` | 7.3 s, 357 MiB (278) | | 7.2 s, 281 MiB (229) | |
| | `GET /nodes?sample=0` | 4.9 s, 357 MiB (281) | | 5.3 s, 281 MiB (230) | |
| | `GET /assets/scored/partitions/overview` | 6.5 s, 938 MiB (754) | | 11.5 s, 346 MiB (466) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.0 s, 938 MiB (755) | | 0.0 s, 346 MiB (467) | |
| | load | 14.4 | | 14.1 | |
| one key added | `status --json` | 6.1 s, 68 MiB | 1 | 11.5 s, 70 MiB | 1 |
|  | `get --dry-run --json` | 4.8 s, 75 MiB | 1 | 5.8 s, 74 MiB | 1 |
|  | `status scored --overview --json` | 5.3 s, 913 MiB | 400,003 | 12.5 s, 338 MiB | 1 |
| | `GET /state` | 5.1 s, 340 MiB (300) | | 7.9 s, 262 MiB (197) | |
| | `GET /nodes?sample=0` | 4.3 s, 340 MiB (268) | | 5.8 s, 262 MiB (198) | |
| | `GET /assets/scored/partitions/overview` | 5.3 s, 918 MiB (806) | | 10.7 s, 304 MiB (460) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.0 s, 918 MiB (808) | | 0.0 s, 304 MiB (460) | |
| | load | 10.5 | | 14.1 | |
| after an unchanged run | `status --json` | 2.3 s, 69 MiB | compact | 2.6 s, 68 MiB | compact |
|  | `get --dry-run --json` | 5.3 s, 76 MiB | 1 | 6.9 s, 76 MiB | 1 |
|  | `status scored --overview --json` | 5.5 s, 907 MiB | 400,001 | 11.3 s, 337 MiB | 1 |
| | `GET /state` | 1.8 s, 313 MiB (236) | | 1.9 s, 235 MiB (223) | |
| | `GET /nodes?sample=0` | 0.3 s, 313 MiB (236) | | 0.1 s, 235 MiB (224) | |
| | `GET /assets/scored/partitions/overview` | 5.7 s, 1024 MiB (827) | | 9.2 s, 301 MiB (455) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 5.3 s, 1024 MiB (1203) | | 7.0 s, 301 MiB (566) | |
| | `GET /state` again | 0.9 s, 1024 MiB (734) | | 0.7 s, 324 MiB (405) | |
| | `GET /nodes?sample=0` again | 0.1 s, 1024 MiB (734) | | 0.1 s, 324 MiB (405) | |
| | load | 8.8 | | 10.3 | |

**static with a `file://` store, 20,000 keys an asset**

| Case | Read | 0.63.1 | Steps held | Change | Steps held |
|---|---|---:|---:|---:|---:|
| as recorded | `status --json` | 1.3-1.8 s, 36 MiB | 3 | 1.0-1.2 s, 35-37 MiB | 3 |
|  | `get --dry-run --json` | 0.6-0.7 s, 71 MiB | 2 | 0.6 s, 71 MiB | 2 |
|  | `status scored --overview --json` | 0.6-1.0 s, 115-118 MiB | 40,001 | 1.1-1.7 s, 64 MiB | 1 |
| | `GET /state` | 1.1 s, 88 MiB (90) | | 0.6 s, 84 MiB (95) | |
| | `GET /nodes?sample=0` | 1.6 s, 88 MiB (98) | | 0.8 s, 85 MiB (97) | |
| | `GET /assets/scored/partitions/overview` | 1.1 s, 141 MiB (156) | | 0.9 s, 113 MiB (114) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.5 s, 141 MiB (192) | | 0.0 s, 113 MiB (115) | |
| | load | 20.6 | | 17.7 | |
| code of scored edited | `status --json` | 1.2-1.3 s, 33-34 MiB | 3 | 1.0-1.1 s, 36 MiB | 3 |
|  | `get --dry-run --json` | 0.9-1.0 s, 55-57 MiB | 2 | 0.9 s, 55-56 MiB | 2 |
|  | `status scored --overview --json` | 0.6 s, 100-104 MiB | 40,001 | 0.8-1.0 s, 65-66 MiB | 1 |
| | `GET /state` | 1.1 s, 81 MiB (92) | | 0.9 s, 75 MiB (87) | |
| | `GET /nodes?sample=0` | 1.0 s, 85 MiB (96) | | 0.9 s, 77 MiB (88) | |
| | `GET /assets/scored/partitions/overview` | 0.9 s, 153 MiB (141) | | 1.2 s, 109 MiB (121) | |
| | `GET /assets/scored/partitions/keys?limit=100` | 0.0 s, 153 MiB (142) | | 0.0 s, 109 MiB (121) | |
| | load | 19.9 | | 17.4 | |

A server with a ledger (static shape, 20,000 keys an asset, the runs made with
`get pipeline.py --server`, then two copies of the project pointed at it): a copy's
`status --json` is answered by the server (11 to 13 MiB in the client), its `get --dry-run`
peaks at 34 to 43 MiB holding 2 steps over 16 windows on both builds, a new server's first
`/state` at 39 to 42 MiB. The overview: 124 MiB holding 40,001 steps on 0.63.1, 72.5 MiB holding
3 with the change.

The perf gate's inspection check (20,000 keys an asset) with the third read added: 60,048 to
64,272 KiB, 1 step held, 16 windows with the change; 99,568 KiB, 40,001 steps held, no windows
on 0.63.1, which fails it.

Limits and findings:

- A server's peak before any key view is requested (235 to 415 MiB at 200,000 keys) is not the
  prediction. It is the pack pass of the startup checkpoint, which reads every loose result row
  of an asset to choose 4,096 to pack: the same server with `[cache] pack_small = false` peaks
  at 29 to 52 MiB for `/state` and `/nodes`. Not changed here.
- A key view's answer is still one entry per key: the grid keeps a state and the latest attempt
  for each key of each node in the chain, which is most of the 337 to 359 MiB.
- `barca get --cached` holds every key, as before (it needs each key's run hash).
- The store case measured two of the five cases, and only a `file://` store. No other object
  store, no ledger above 20,000 keys, no heap profile.
- A client's run of 4,002 steps was refused by `POST /ledger/runs` with 413, so the ledger
  figures above come from runs the server made itself.
- Seeding took 380 s (`chain`), 468 s (`static`) and 1,661 s (`mixed`) for 400,000 steps on this
  loaded machine; the end of each run spent minutes walking the artifact directory. Not
  investigated here.

## A new server's first reads after the pack pass was paged (2026-12-24)

The section above ends on what it did not change: a new server's first `GET /state` peaked at
313 to 415 MiB at 200,000 keys an asset, because the pack pass of the startup checkpoint read
every loose result of an asset to choose 4,096 to pack. #1338 (0.63.2) reads them a page of
keys at a time. Measured again on `dd38d9d6` (0.63.3) against 0.63.1.

Machine: Apple M4 Max, 16 cores, 64 GB, macOS 26.2, Python 3.14.3, `pool_size = 4`. 0.63.3
is a `maturin develop --profile fast` build of the commit (no LTO); 0.63.1 is the released
wheel from PyPI (`uv tool run --from barca==0.63.1`). The profiles differ, so the times are
not comparable between the two; the question here is memory. The machine was shared with
other builds and test runs throughout (load average 17 to 62).

Method: `benchmarks/partition_audit/inspection_cases.py seed mixed DIR --keys N` on 0.63.3
(with `BARCA_CACHE_PACK_SMALL=0` for the 200,000-key project, so every result was loose:
400,003 files), then for each row a new `barca serve pipeline.py --no-schedule` over that
project: `GET /state`, `GET /nodes?sample=0`, twenty seconds with no request (longer while the
peak was still growing), then `GET /assets/scored/partitions/overview`. Each cell is the
request's wall time, the server's lifetime peak physical footprint after it and, in brackets,
its resident size (`benchmarks/partition_audit/process_memory.py`). "First start" has
`.barca/gc-state.json` put back to what the seed left, so the server's first size check counts
the project as a new one; "second start" follows it without that. A range is two rounds, in
the order 0.63.1 then 0.63.3. The rounds are not identical projects: each start with packing
on packed 0 to 12,288 results, so the loose results went from 400,003 to 354,943 over the
twelve starts.

**mixed, 200,000 keys an asset**

| `[cache] pack_small` | Build | Start | `GET /state` | `GET /nodes?sample=0` | Idle | `GET .../overview` |
|---|---|---|---:|---:|---:|---:|
| on (default) | 0.63.1 | first | 8.6-15.0 s, 397-422 MiB (313-334) | 6.3-56.0 s, 397-422 MiB | 397-421 MiB | 11.5-50.1 s, 883-897 MiB |
| on (default) | 0.63.1 | second | 5.9-26.6 s, 397-402 MiB (301-340) | 4.8-17.6 s, 397-402 MiB | 403 MiB | 11.6-41.7 s, 784-1,126 MiB |
| on (default) | 0.63.3 | first | 9.7-15.3 s, 119-122 MiB (121-124) | 9.0-15.1 s, 119-122 MiB | 119-122 MiB | 21.7-38.2 s, 299-316 MiB |
| on (default) | 0.63.3 | second | 17.9-28.6 s, 112-123 MiB (120-123) | 10.5-19.8 s, 112-123 MiB | 112-123 MiB | 27.2-38.7 s, 294-298 MiB |
| off | 0.63.1 | first | 10.4-19.0 s, 38-40 MiB (50-51) | 9.9 s, 38-42 MiB | 39-42 MiB | 15.9-17.4 s, 842-848 MiB |
| off | 0.63.3 | first | 14.6-23.8 s, 40 MiB (53-54) | 13.5-15.3 s, 40 MiB | 40 MiB | 23.2-35.4 s, 303-304 MiB |

**mixed, 50,000 keys an asset** (seeded with packing on: 91,811 loose results; one round)

| `[cache] pack_small` | Build | Start | `GET /state` | `GET /nodes?sample=0` | `GET .../overview` |
|---|---|---|---:|---:|---:|
| on (default) | 0.63.1 | first | 4.4 s, 81 MiB (90) | 6.3 s, 81 MiB | 4.1 s, 201 MiB |
| on (default) | 0.63.1 | second | 3.6 s, 45 MiB (56) | 3.1 s, 45 MiB | 3.1 s, 192 MiB |
| on (default) | 0.63.3 | first | 2.0 s, 72 MiB (86) | 1.7 s, 73 MiB | 5.0 s, 112 MiB |
| on (default) | 0.63.3 | second | 2.4 s, 51 MiB (65) | 1.7 s, 51 MiB | 6.8 s, 109 MiB |
| off | 0.63.1 | first | 2.7 s, 37 MiB (49) | 4.2 s, 40 MiB | 2.7 s, 223 MiB |
| off | 0.63.3 | first | 2.4 s, 34 MiB (47) | 2.3 s, 36 MiB | 8.4 s, 98 MiB |

What the numbers say:

- At 200,000 keys with packing on, the first read of a new server peaks at 112 to 123 MiB on
  0.63.3 where 0.63.1 peaked at 397 to 422 MiB. The server's trace says why: the pack pass
  held at most 16,383 rows (`[trace] pack pass 5851.4ms (most rows held 16383)`), took 6 to
  16 s and packed 4,096 to 12,288 results a start. 0.63.1's passes took 6 to 16 s as well;
  its first start packed nothing in three passes and each of the other three packed 4,096.
- With packing off both builds stay at 38 to 42 MiB for `/state` and `/nodes` at 200,000 keys
  and 34 to 40 MiB at 50,000: those reads do not grow with the keys. The 0.63.3 server with
  packing on is therefore about 80 MiB above the same server with it off at 200,000 keys.
  What makes up that difference was not broken down.
- At 50,000 keys, in the one round of the table, the pack pass did nothing at startup on
  either build (4 to 12 ms, no rows held, the loose count unchanged), and the first start is
  72 to 81 MiB against 45 to 51 MiB for the second: the difference is the first size check,
  which counts the rows of the metadata database (`[trace] cache size check 985.2ms (most
  rows held 20000)` on 0.63.3). That round is not what a start at 50,000 keys always does. A
  second seeding of the same project (91,813 loose results) on the same build ran a pack
  pass in each of four starts with packing on (6.5 to 17.1 s, at most 16,383 rows held,
  4,096 to 8,192 results packed a start), and `GET /state` peaked at 106 to 125 MiB; with
  packing off it peaked at 37 MiB. So the roughly 80 MiB above packing-off is there at 50,000
  keys too when a pass runs: it does not grow from 50,000 to 200,000 keys.
- The overview peak (the key view) is the change of the section above, not of #1338: 294 to
  316 MiB on 0.63.3 against 784 to 1,126 MiB on 0.63.1 at 200,000 keys.

Not measured: a release build of 0.63.3, a project with a store, more than two rounds, and
why the starts of the first 50,000-key round ran no pack pass while those of the second
seeding did.
