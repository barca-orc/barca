# Benchmark results

Every number here was measured on 2026-12-03, on one machine, from one build:

- **barca**: 0.52.0 at `815e79b5` (main, 0.52.0 plus #1217), `maturin develop --uv --release`
  (the release profile, fat LTO: what wheels ship). "0.39.4", "0.51.1" and "0.52.0" in a
  comparison are the PyPI wheels of those versions.
- **Machine**: AMD Ryzen AI Max+ 395 (16 cores, 32 threads), 62 GiB, Fedora 44, Linux 7.2.8,
  btrfs on NVMe. Python 3.14.8, DuckDB 2.0.1, pyarrow 26.0.1, hyperfine 2.0.0.
- **Load**: the machine was shared with other builds all day. The 1-minute load average is
  beside each group of numbers; it ranged from 3 to 60 during the runs recorded here (runs taken
  above that were thrown away and repeated). Read a wall time together with its load: the same
  command was measured at 10 s (load 11) and 26 s (load 29). Ratios within one table hold
  better than absolute times, and CPU time and peak memory do not move with load.

Earlier passes, on other machines and versions, are in [HISTORY.md](HISTORY.md), unchanged.
[What was not re-run](#not-re-run-in-this-pass) lists the sections of it that still stand as the
latest measurement. [Findings](#findings) lists what these numbers show that is not filed
anywhere yet.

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
(25%); 0.51.1, 0.52.0 and main are within noise of each other. See [Findings](#findings).

### The gate and the profile

`scripts/perf-gate.py` (what the merge queue runs), load 9 to 15: all budgets met.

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

`benchmarks/scale` (new in this pass): `generate.py` writes a project of a given size,
`measure.py` runs it and records, per command, the wall time, the coordinator's own peak
resident memory (`VmHWM`; never the workers), the peak of the whole process tree, the run
JSON's `timings` and the disk it leaves. Nothing in a generated step computes or sleeps, so
these are barca's own costs. Pool 8 unless stated. Where three runs were taken the median is
given; cold runs and everything at 1M keys, 500k keys and 100k nodes are single runs. The raw
rows, one JSON object per command, are in
[`scale/results/2026-12-03.jsonl`](scale/results/2026-12-03.jsonl).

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
| none (local) | main | 66.2 s | 58.5 s | 0.1 s | 5.9 s | 5 | 844 / 2,088 MiB | 24 |
| `file://` | main | 485 s | 294 s | 180 s | 8.4 s | 5 | 1,670 / 3,141 MiB | 20 |
| `file://` | 0.52.0 | 462 s | 360 s | 90.7 s | 9.1 s | 33 | 1,167 / 2,579 MiB | 28 |
| `file://` | 0.51.1 | 468 s | 390 s | 67.6 s | 8.1 s | 33 | 1,654 / 3,018 MiB | 12 |

With a store: cached `get` 0.74 to 0.87 s on all three versions, of which the metadata backup
(a 150 MB database) is 0.5 to 0.6 s; `--dry-run` 0.03 s; `status --json` 0.9 to 1.0 s, 74 to
86 MiB. Without one: cached `get` 0.18 s; `status --json` 8.7 s cold and 4.9 to 8.6 s warm,
403 MiB. Disk after the cold run: 144,764 files and 144,766 directories, 206 MB locally; with
the store beside it, 1.0 to 1.4 GB.

#1217 took the plan from 33 phases to 5 and the time in steps from 360 to 294 s; the time
publishing to the store after the steps rose from 91 to 180 s, so the run as a whole did not
get faster. `--work` (steps that take time) was not run.

`benchmarks/phase_barriers` (pool 4, 3 runs): `chains` 4.36 s wall against 4.25 s by declared
inputs alone, 1 phase; `keys` 14.4 s against 9.0 s, 1 phase (the pool was busy 3.99 of 4 the
whole time: the bound is the pool, not a barrier); `hard` 5.43 s against 4.25 s, 4 phases.
`benchmarks/proof_interference`: 0.14 s in both cases.

### main against 0.52.0 at scale

Alternating, two rounds; the first at load 11 to 26, the second at 27 to 34.

| Cold `get` | 0.52.0 | main | 0.52.0 | main |
|---|---:|---:|---:|---:|
| partitions, 100,000 keys with fan-in | 52.1 s | 32.2 s | 53.0 s | 46.2 s |
| batched relation, 50,000 keys | 10.0 s | 8.0 s | 14.8 s | 12.6 s |
| fan-in, 20,000 keys | 9.4 s | 7.2 s | 14.0 s | 12.7 s |
| layered DAG, 10,000 nodes | 10.4 s | 10.1 s | 26.7 s | 26.0 s |

The 10,000-node plan is 201 phases on 0.52.0 and 1 on main; a cached `get` of it spends 0.35 to
0.53 s in `steps` on 0.52.0 and 0.06 to 0.09 s on main.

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

`benchmarks/partition_scaling/bench.sh` (load 10): 2,000 keys cold 0.94 s / 56 MB, warm 0.05 s /
23 MB; 20,000 keys cold 7.40 s / 424 MB, warm 0.14 s / 95 MB. With half the keys failing: 2,000
keys 0.87 s, then 0.48 s; 20,000 keys 5.84 s / 389 MB, then 2.12 s / 315 MB.

`benchmarks/partition_audit/wide_graph.py` (1,000 nodes × 1,200 keys, 1.2M partition keys,
load 3 to 5): seed 444 s, coordinator peak 4,793 MiB and 481 s of coordinator CPU; unchanged
`get` 9.9 s, 1,152 MiB; refresh of every key 397 s, 5,093 MiB.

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

## Server and store

### Bounded run records

Measured by `serve_ticks.py` above (9.0 KB of metadata per tick, flat server memory), and by
`benchmarks/planning_pipeline/bench_status.py` (373 nodes, 500,000 history rows, a 1.17 GB
database): `GET /state` 1.23 s; while a writer ran, the slowest `/health` 1.2 ms, `/assets`
9.5 ms, `/groups` 0.8 ms. The 300-asset and 3,000-run figures this section used to carry
(HISTORY.md, "Bounded run records" and "Read routes") were not reproduced: see below.

### Metadata backup

`benchmarks/backup_cadence` (a 256 MB database): a backup that is due sends 256,503,808 bytes in
87 ms, 20 ms of it comparing pages; a tick that is not due makes no hash, copy or upload call;
shutdown 0.46 s. `benchmarks/backup_delta` (a 150 MB database): the first backup 0.24 s; after
one step changed, 0.29 s and 86.2 KB of changed pages sent.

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
- `benchmarks/transfer_hash`: SHA-256 of a local file, 256 MB in 0.141 s (0.56 s/GB), 1,024 MB
  in 0.495 s (0.50 s/GB).
- `benchmarks/planning_pipeline/bench.sh --scale 67 --pool 4` (22.3M forecast rows): cold run of
  42 tasks 16.2 s, 114 steps, process tree peak 16.4 GB (largest process 8.7 GB); `get` of 2
  leaf assets 2.1 s; warm run 1.8 s, 42 steps.

## Not re-run in this pass

These sections of [HISTORY.md](HISTORY.md) remain the latest measurement of what they cover:

- **Read routes at 300 assets** (`benchmarks/read_routes`) and **wide partitions**
  (`benchmarks/wide_partitions`): both harnesses read `status` from the top level of
  `GET /runs/{id}`, which moved under `run`; they stopped there on the first attempt (after
  seeding: `read_routes` printed its route table first, `wide_partitions` 2,764,896
  materializations). The harnesses are fixed; whether the re-run finished is in the pull request
  that added this file.
- Airflow, the `*_server` framework variants, the Docker harness, `framework_partitions`.
- `benchmarks/store_inspection` (needs a second binary to compare with) and the MinIO runs of
  `planning_pipeline`; every remote-store number here used a `file://` store on the same disk.
- The partition sort (#721) and the batched-partition call counts of 0.39.4.
- macOS: nothing here was measured on Apple Silicon.

## Findings

Not filed anywhere. Each has the command that reproduces it; `S` is a scratch directory on a
real disk, `B` the barca binary, and `G`/`M` are `benchmarks/scale/generate.py` and
`measure.py` run with `.venv/bin/python` and `BARCA_BIN=$B`.

1. **Starting a run costs about 0.7 to 2 ms of wall time per unpartitioned node, before any step
   runs.** `timings.start_seconds` on a first run: 3.1 s at 2,000 nodes, 6.9 to 17.6 s at
   10,000, 68 to 81 s at 50,000, 82 s at 100,000, with about 0.3 ms of CPU per node; it moves
   with disk load. On 1,000 nodes the trace mark `db_run_started` came at 1.23 s (0.39.4),
   1.83 s (0.51.1), 1.88 s (0.52.0) and 1.45 s (main), so it is old. `record_definitions`
   (`crates/barca-db/src/db/materializations.rs`) inserts each new definition as its own
   statement outside a transaction: one commit per node. A second run pays 0.2 to 2 s.
   `$G dag $S/d --nodes 10000 && cd $S/d && BARCA_TRACE_TIMING=1 $B get sink main.py --json`
2. **Planning is superlinear in unpartitioned nodes.** `plan_seconds`: 0.09 s at 2,000, 0.9 to
   1.2 s at 10,000, 3.0 s at 20,000, 23 s at 50,000, 79 to 88 s at 100,000 (the last with layers
   of 100 instead of 50). A fully cached `get` of 100,000 nodes takes 92 s, all of it planning,
   and 2.5 GiB. `$G dag $S/d --nodes 50000 && $M $S/d --phases cold,noop,plan`
3. **`status --json` of a large unpartitioned project is slow and large.** 3 to 5 s and 16 MB
   of JSON at 10,000 nodes, 6 to 8 s and 32 MB at 20,000, 94 to 147 s, 160 MB and 2.6 GiB at
   100,000. `$M $S/d --phases cold,status`
4. **Adding or changing 10 keys of a large `batch=` domain costs seconds and gigabytes, while
   doing nothing costs neither.** 5.4 s / 715 MiB at 100,000 keys, 17.2 s / 2.1 GiB at 300,000,
   69 s / 7.2 GiB at 1,000,000, for 22 step executions; the cached `get` beside it is 0.18 to
   1.9 s at 16 MiB. The keyed, unbatched pipeline of `benchmarks/keyed_partitions` does one
   changed key of 200,000 in 0.33 s at 61 MB, so the cost is in the batched or fan-in path, not
   in the size of the domain. `$G partitions $S/p --keys 300000 --collect && $M $S/p --phases cold,incremental,bump`
5. **A cold run's coordinator holds about 11 KB per key.** 1.0 GiB at 100,000 keys, 3.3 GiB at
   300,000, 10.9 GiB at 1,000,000 (two partitioned assets); 5.3 GiB for one asset at 1,000,000.
   `--dry-run` and `status` of the same domain hold 6 KB per key (6.2 GiB at 1,000,000) and take
   17 and 30 s. Same command as 4 with `--phases cold,dry,status`.
6. **With a store, the #1192-shaped run spends 6 to 7 times as long as without one, and #1217
   moved time from the steps to the publish instead of removing it.** 66 s locally; 485 s with a
   `file://` store on main (`publish` 180 s), 462 s on 0.52.0 (`publish` 91 s), 468 s on 0.51.1
   (`publish` 68 s). One run each, so the 20 s between versions is noise; the 400 s between
   local and store is not. `$G issue1192 $S/i --remote file://$S/i/store && $M $S/i --phases cold --pool 4`
7. **`status` of the #1192 shape is slower without a store than with one.** 4.9 to 8.7 s and
   403 MiB locally, 0.9 s and 75 MiB with a `file://` store, for the same 144,761 results.
   `$G issue1192 $S/i && $M $S/i --phases cold,status --pool 4`
8. **gc leaves one empty directory per key.** After `gc --max-size 1` on 300,000 keys: 7 files
   and 600,027 directories. After evicting only the superseded generation `.barca` is larger
   than before (452 to 478 MB at 100,000 keys): the metadata database grows by more than the
   artifacts free when the artifacts are tiny. `$M $S/p --phases cold,gc`
9. **The fixed cost of a run rose between 0.39.4 and 0.51.1 and has not come back.** Interleaved:
   one asset 60.7 to 74.8 ms; `fan_out_500_50ms` on 16 workers 1.78 to 2.22 s (0.44 s over 500
   steps, 0.9 ms per step). Main is level with 0.51.1. The merge gate did not see it: its
   trivial budget is 150 ms. `benchmarks/lib/interleave.py out.json --runs 10 --warmup 2 --cmd "old=BARCA=<0.39.4>/barca benchmarks/fan_out_500_50ms/barca/run.sh" --cmd "new=BARCA=$B benchmarks/fan_out_500_50ms/barca/run.sh"`
10. **`plain` early-cutoff rerun of 200,000 keys took twice its cold run** (299 s against 142 s,
    400,002 steps each), at load 57 to 93 and once only. The scale suite's second generation at
    300,000 keys was faster than its cold run, so this may be load. Unconfirmed.
    `RUNS=1 KEYS=200000 MODES=plain benchmarks/asset_cutoff/bench.sh`
11. **Two budgets are at their edge.** `benchmarks/perf/profile.py` measures 0.998 ms per step
    against its 1.0 ms threshold. `compact_inspection.py` at 200,000 keys peaks at 103,088 KiB
    against its 97,656 KiB limit and fails. `.venv/bin/python benchmarks/perf/profile.py`;
    `KEYS=200000 BARCA_POOL_SIZE=2 PROJECT_DIR=$S/insp .venv/bin/python benchmarks/partition_audit/compact_inspection.py`
12. **A run that writes one file per key varies several-fold with other disk activity.** The
    same batched step wrote a key in 0.11 ms and in 9.6 ms an hour apart. See "Batched steps".
