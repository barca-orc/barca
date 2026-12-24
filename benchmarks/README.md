# Benchmarks

For Barca 0.60.0, see [partition runtime and RAM across frameworks](framework_partitions/0.60.0.md).

Two kinds of benchmark live here:

- **Framework comparisons**: the same small pipeline in barca, Dagster and Prefect (and Airflow
  for four of them), timed with [hyperfine](https://github.com/sharkdp/hyperfine). Each has a
  `bench.sh`.
- **Barca-only harnesses**: what one barca feature costs at a size (partition domains, batched
  steps, read routes, backups), each with its own runner. The [scale suite](#scale-suite)
  (`scale/`) is the newest: generated projects of thousands of nodes and up to a million
  partition keys.

[RESULTS.md](RESULTS.md) has the current number for every benchmark, with the machine, build
profile, barca commit and date; [HISTORY.md](HISTORY.md) keeps the older passes.
[Every benchmark](#every-benchmark) below lists what each directory measures, how to run it
and how long it takes.

## Methodology

### What's controlled
- **Same machine**: all benchmarks run on the same hardware
- **Same workload**: each benchmark implements identical logic across all three frameworks
- **Process-level cold start**: every timed run execs a fresh process (no warm interpreter,
  no in-memory caches carried between samples). Note this is *not* a full state wipe: each
  framework's own run-history/metadata store (barca's `.barca/metadata.db`, Dagster's and
  Prefect's SQLite run storage under `DAGSTER_HOME`/`PREFECT_HOME`) persists and grows
  across hyperfine's repeated samples within one `bench.sh` invocation. This is symmetric
  across all three frameworks (none of them get a full wipe between samples either), so it
  isn't a between-framework fairness issue, but it does mean a single `bench.sh` invocation
  isn't a set of fully independent cold-start measurements.
- **Parallel where applicable**: benchmarks whose steps have genuinely independent branches
  (no dependency on each other, so they could run concurrently) enable real concurrency in
  barca and Prefect, both capped to the same worker count (see "Worker count" below).
  Dagster is a deliberate exception — see the dedicated note below.
- **CPU affinity**: every measured process is pinned to the same fixed set of cores via
  `taskset` (see `benchmarks/lib/env.sh`), so the OS scheduler can't migrate work mid-run
  and load on unrelated cores doesn't leak into the measurement
- **Worker count**: Barca's `pool_size` and Prefect's `max_workers` are set to the *same*
  value for a given run on every benchmark that has real parallel branches to exploit, via
  `BARCA_BENCH_WORKERS`/`BARCA_POOL_SIZE` (see `benchmarks/lib/env.sh`) — neither is over- or
  under-subscribed relative to the other. Dagster does not participate in this — see below.
- **RAM**: total system RAM and CPU model are captured and printed in every `bench.sh`
  run's banner for transparency; no benchmark here is memory-bound enough to warrant
  an artificial memory ceiling
- **Peak memory (opt-in)**: `BARCA_BENCH_MEMORY=1 benchmarks/<name>/bench.sh` adds an
  extra untimed pass per framework that reports peak memory for the *whole process
  tree* (parent + every child it spawns), via a fresh cgroup per run — falls back to
  `/usr/bin/time -v` (single-process only, clearly labeled) if no cgroup memory
  controller is writable. This matters because barca is multi-process (Rust
  coordinator + N Python workers): a naive single-process wrapper would only see the
  coordinator and make barca look artificially light next to Dagster/Prefect's single
  process. Off by default since it re-runs each framework once more and adds
  wall-clock, especially for slow-starting frameworks.

### Reproducible fairness via Docker (recommended)

The native path above (`benchmarks/<name>/bench.sh`, `benchmarks/lib/env.sh`) pins CPU
affinity via `taskset` but only *reports* RAM — there's no enforced memory ceiling, and
`taskset` itself isn't available everywhere (e.g. macOS has no `taskset`, and no writable
cgroup memory controller outside a Linux container). That's fine for fast local iteration,
but it means the CPU/memory budget barca, Dagster, and Prefect actually run under can
silently vary by host.

`benchmarks/docker/bench.sh` is the standard, documented way to get a genuinely
**enforced**, reproducible CPU + memory ceiling shared identically across all three
frameworks, on any Docker-capable machine (including Apple Silicon Macs, via Docker
Desktop's Linux VM):

```bash
# Build the image and run the full suite (22 benchmarks)
benchmarks/docker/bench.sh

# Or a subset, for quick iteration
benchmarks/docker/bench.sh trivial chain_100

# Override the shared resource ceiling (defaults: 4 cores, 4g memory)
BARCA_BENCH_CORES=8 BARCA_BENCH_MEM=8g benchmarks/docker/bench.sh
```

What it does differently from the native path:
- **Enforced CPU ceiling**: `docker run --cpuset-cpus` hard-restricts which host cores the
  whole container (barca's coordinator + worker pool, Dagster, and Prefect alike) can ever
  schedule onto — not just an advisory pin inside the process, but a limit the container
  cannot exceed regardless of host load. `BARCA_BENCH_CORES` reuses the same env var name
  and convention as `benchmarks/lib/env.sh` (default 4), translated into a
  `--cpuset-cpus=0-N-1` range.
- **Enforced memory ceiling**: `docker run --memory` gives all three frameworks a real,
  identical, kernel-enforced RAM budget (default `4g`, generous relative to the largest
  peak-memory figure ever recorded in `RESULTS.md` — ~560MB for Prefect on
  `spaceflights` — but a genuine ceiling rather than "no limit"), overridable via
  `BARCA_BENCH_MEM`.
- **Fully offline, reproducible timed runs**: `benchmarks/docker/Dockerfile` builds the
  barca wheel from source, then bakes every benchmark's Dagster/Prefect `uv sync` venv at
  *image build time* — so the timed portion of a run never touches the network, and one
  image can be reused across repeated runs without first-run cold-cache variance.
  `benchmarks/docker/entrypoint.sh` (baked into the image) then loops over all 22
  benchmarks (or a subset passed as args), running each with
  `BARCA_BENCH_MEMORY=1 ./bench.sh` and collecting logs + `results.md` under
  `benchmarks/docker/out/` on the host (gitignored — raw output, not committed).

The native path stays documented and unchanged for fast local iteration without a Docker
image build; the Docker path is what to reach for when the numbers need to be defensible
across machines (e.g. for a `RESULTS.md` update).

### Why Dagster is excluded from the worker-count fix

Dagster's `materialize()`/`job.execute_in_process()` — what every `dagster/run.py` here
calls — **hard-ignores `executor_def`** regardless of configuration; it's documented
behavior ("The executor_def on the Job will be ignored, and replaced with the in-process
executor") and confirmed empirically against the installed package. Dagster's *only* way to
get real multiprocess parallelism is the out-of-process `execute_job(reconstructable(...),
instance=...)` API, which spawns a brand-new OS subprocess **per step** — not a reused pool.
Measured directly: 12 zero-work steps at `max_concurrent=4` took 8.5s wall time, i.e. roughly
0.5–1.5s of pure interpreter-boot/import overhead per step. Every task in this benchmark
suite does ≤50ms of real work, so switching any benchmark to Dagster's real multiprocess
executor would make Dagster slower, not more comparable — trading the original bug (Dagster
never parallelizing genuinely parallel work) for a different distortion (Dagster measured on
subprocess-spawn cost that swamps the actual task). Given the current suite's task sizes,
there is no benchmark where the out-of-process executor would be a net win, so `dagster/run.py`
is deliberately left on the default in-process (sequential) executor everywhere, and Dagster's
numbers on parallel-shaped benchmarks should be read as "Dagster's realistic default local-run
behavior for this workload size," not as "Dagster's best possible parallel throughput." If a
future benchmark's individual steps are heavy enough (roughly >500ms each, per the measured
spawn cost above) to amortize that per-step subprocess cost, `execute_job`/`reconstructable`
is the right mechanism to revisit this — see `dagster_server/`/`prefect_server` in a few
benchmark directories for a partially-built alternative (a warm `dagster dev` daemon + GraphQL
`launchRun`, which amortizes the spawn cost differently). Those aren't wired into `bench.sh`
today.

### What differs
- **Python version**: each framework's `pyproject.toml` asks for `>=3.10` or `>=3.12` and `uv sync`
  picks the interpreter; on the 2026-12-03 pass all three ran Python 3.14.8. The Docker image
  uses Python 3.12 for all three.
- **Parallelism model**: Barca uses multi-process (Rust spawns N persistent Python workers,
  reused across tasks). Prefect uses `ConcurrentTaskRunner`, capped to the same worker count
  (see above). Dagster uses its default in-process executor (sequential) everywhere in this
  suite — see "Why Dagster is excluded" above for why its multiprocess executor isn't a fair
  comparison point here.
- **DB persistence**: Barca writes to Turso/libSQL. Dagster and Prefect use their own internal SQLite stores

### Parallelism configuration

`benchmarks/lib/env.sh` exports `BARCA_POOL_SIZE` and `BARCA_BENCH_WORKERS` (both
default to `BARCA_BENCH_CORES`, default `4`) for every framework to read:

- **Barca**: `pool_size` — set via the `BARCA_POOL_SIZE` env var (falls back to `cpu_count` if unset)
- **Prefect**: `ConcurrentTaskRunner(max_workers=BARCA_BENCH_WORKERS)` — wired on every
  `prefect/run.py` whose workload has independent branches to parallelize (falls back to 16 if
  unset, matching Barca's own cpu_count fallback and Dagster's historical default). Benchmarks
  that are a strict single chain (no step ever has an independent sibling ready at the same
  time) are intentionally left on Prefect's plain sequential calls, since there's nothing to
  parallelize either way.
- **Dagster**: not wired to `BARCA_BENCH_WORKERS` — see "Why Dagster is excluded" above.

17 of the 22 `prefect/run.py` scripts read `BARCA_BENCH_WORKERS` (every one whose workload has
independent branches); the strict chains (`trivial`, `chain_100`, `incremental_backfill`,
`large_payloads`, `resilience_pileup`) do not. No `dagster/run.py` does. Override the pin with
`BARCA_BENCH_CORES=8 benchmarks/trivial/bench.sh`.

For the `*_server` benchmarks (persistent `dagster dev` / long-running Prefect
processes), source `benchmarks/lib/env.sh` in the shell that runs `start.sh` — the
worker count is read once, at server startup, from the environment.

## Benchmark suite

### Overhead & scaling

| Benchmark | Assets | Topology | Parallelism |
|---|---|---|---|
| `trivial` | 1 | single node | N/A |
| `chain_100` | 100 | linear chain | None (sequential) |
| `fan_out_500` | 500 | independent | All frameworks parallel |
| `fan_out_500_50ms` | 500 | independent + 50ms I/O | All frameworks parallel |
| `incremental_backfill` | 10 × 10 | linear chain × 10 runs | None (sequential) |
| `multi_file_discovery` | 98 | independent (49 files) | All frameworks parallel |

### DAG topologies

| Benchmark | Assets | Topology | Parallelism |
|---|---|---|---|
| `deep_diamond` | 18 | 5-wide → merge → chain | Parallel fan-out |
| `wide_layers` | 63 | 3 × 20 + aggregation | Parallel within layers |
| `map_reduce` | 52 | 1 → 50 → 1 | Parallel mappers |
| `wide_join` | 11 | 10 dims → 1 fact | Parallel dims |

### Real workloads

| Benchmark | Assets | Topology | Parallelism |
|---|---|---|---|
| `spaceflights` | 10 | diamond + sklearn | Parallel sources |
| `mixed_io_cpu` | 8 | 5 API calls → merge → compute | Parallel API calls |
| `etl_duckdb` | 11 | raw → staging → marts over 100k rows as Python dicts (pickle); despite the name, no DuckDB | Parallel sources |
| `etl_duckdb_dataframes` | 11 | raw → staging → marts (DataFrame/parquet payloads) | Parallel sources |
| `large_payloads` | 5 | linear chain, 10k rows/step | None (sequential) |

### Partitioned workloads

| Benchmark | Steps | Topology | Parallelism |
|---|---|---|---|
| `partitioned_chain` | 150 | 3 assets × 50 partitions | Parallel partitions |
| `partitioned_etl` | — | ETL with partitioning | Parallel partitions |
| `partitioned_fan_in` | 100 | 50 partitions × 2 assets, 1:1 partition-aligned chain | Parallel partitions |
| `collect_fan_in` | 51 | 50 partitions → 1 (`collect()`, many-to-one gather) | Parallel partitions |
| `partitioned_10k` | 10k | 10 assets × 1000 partitions, barca, Dagster, Prefect and Airflow (`scripts/run_all.py`) | Parallel partitions |
| `partition_scaling` | 3 × N keys (2k, 20k) | 3 assets × N partitions, cold and warm, barca only (#345); `FAIL_HALF=1` fails every odd key (#461) | Parallel partitions |
| `keyed_partitions` | 1 sensor + 2 × N keys (10k, 50k, 200k) | one tick with one key changed: a dict sensor feeding `partitions_from` (`MODES=keyed`) against a sensor partitioned by key (`MODES=partitioned`); also the tick with nothing changed, `--dry-run` and `status`, barca only; `serve_ticks.py N TICKS`: scheduled `barca serve` ticks, what each keeps in the DB and in memory | Change detection across many partitions; bounded run records under serve |
| `phase_barriers` | 21 / 48 / 14 / 98 / 17 steps | `generate.py DIR`: a chain of diamonds beside an unrelated slow step (`chains`), key for key fan-ins over 6 layers (`keys`), a sensor, `partitions_from`, a batched step and `collect()` (`hard`), a wide stage of 12 steps × 8 keys read key for key with batched steps in it (`wide`), a chain beside a step whose `batches_by` labels take 2 s (`prep`, which also prints when the chain ended); `measure.py BINARY DIR SCENARIO [REPEATS] [POOL]` prints wall time against the longest chain by declared inputs, and the average busy workers, from spans the steps write; barca only (#1192) | Steps waiting at a phase barrier for steps they do not read |

### Dynamic dispatch & resilience (v0.2.0)

| Benchmark | Steps | What it tests |
|---|---|---|
| `parallel_tasks` | N (param) | `parallel()` runtime dispatch — SIGSTOP/SIGCONT, temp workers |
| `resilience_pileup` | 18 | Failure/retry behavior — one flaky chain shouldn't stall healthy work |

### Artifact hash check

Not a `hyperfine` run: `.venv/bin/python benchmarks/transfer_hash/bench.py [MB] [--max-seconds-per-gb N]`
times the SHA-256 a remote-backed run takes of each local artifact it reads (about 0.5 s/GB with a
warm page cache), so a regression in `python/barca/_transfer.py` shows up as a number.

### The end of a run with a store (#1192)

Not a `hyperfine` run, barca only: `python benchmarks/end_of_run/bench.py --binary .venv/bin/barca
--workdir <new dir>` generates a project whose batched steps write one small artifact per key
(40,000 by default), runs it from scratch against `benchmarks/end_of_run/s3_stub.py` (an S3
stand-in on this machine that answers each request after `--latency-ms`, with an optional
uplink rate `--mbps`) and prints what the run JSON's `timings` say the run spent after its
last step: waiting for uploads, recording, the metadata backup. `--pad-bytes`,
`--call-seconds` and `--backup-interval` give it a large metadata database and a run long
enough for checkpoints. The server is not an object store: it shows what the client can send,
not what a store accepts. Results: [HISTORY.md](HISTORY.md), "The end of a run with a store".

### Read routes at 300 assets

Not a `hyperfine` run, barca only: `benchmarks/read_routes/bench.sh` generates a 300-asset
project with a 200k-key partitioned node, seeds it with 2,000 runs through barca, and times
every read route of `barca serve` (cold, warm and `304`) and `barca status`, `list`, `history`
and `stats`, locally and with `--server`. `STORE=1` adds a `file://` artifact store; `KEYS` and
`RUNS` shrink it. Results: [RESULTS.md](RESULTS.md), "Read routes and inspection at 300
assets".

### Many partitioned nodes, long history

Not a `hyperfine` run, barca only: `benchmarks/wide_partitions/bench.sh` generates 1,000 nodes
in ten files, 960 of them partitioned with 1,200 keys each (1.2M keys, from an expression),
runs four files, gives every key five older results and adds 3,000 runs (2.8M result rows, a
4 GB metadata DB), then times `barca status` and, while a server run of a fresh file executes
(115k steps), the slowest answer of `GET /state`, `GET /runs` and `GET /runs/{run_id}` polled
as the web UI polls them. `KEYS` shrinks it. Results: [RESULTS.md](RESULTS.md), "Read routes
during a run over many partitioned nodes".

### `barca sql` start-up on a wide project (#1220)

Not a `hyperfine` run, barca only: `benchmarks/sql_startup/generate.py DEST` writes a project of
841 nodes, 200 of them partitioned at 1,400 keys each (keys from a cached list asset, one
parquet or json row per key), plus one 150,000-row parquet table. Fill its cache once with
`barca get pipeline.py` (280,641 steps, about two minutes), then
`benchmarks/sql_startup/bench.py DEST --barca <binary>` times eleven `barca sql` calls as fresh
processes (`--file` adds the six fast ones as one `barca sql -f` call): wall, and user and
system CPU of the process tree. Results: [HISTORY.md](HISTORY.md), "`barca sql` start-up on a
wide project" and "`barca sql`: a failing query, a listing, a file of statements".

### Planning pipeline (#250)

Not a `hyperfine` run, barca only: `benchmarks/planning_pipeline/bench.sh [--scale N] [--pool N]`
writes the 116-node planning-pipeline fixture (74 assets, 42 tasks, 262 edges; see
`planning_pipeline/skeleton.txt`) with seeded data and reports wall time and peak resident memory
of barca's whole process tree and of its largest process for a cold `barca run` of all 42 tasks,
a `barca get` of the two leaf assets, and a warm rerun. Set `BARCA_REMOTE_URI` and the store's
credentials to keep barca's artifacts in a store; `PLANNING_SOURCE_MODE=store` (with the
`PLANNING_STORE_*` variables of `project/settings.py`) reads the sources from one too.

`--scale` is the row-count knob. The default, 67, is the large size calibrated to #233's
pipeline: 22.3M forecast rows, and the central `forecast_reconciled` table (34 consumers) at the
same 22.3M rows. Its synthetic keys compress well, so the artifact is 106 MB, not the 350 MB of
#233's wider rows. CI runs scale 1 (`python/tests/test_planning_pipeline.py`) and scale 8 (the
store tests, `test_planning_pipeline_remote.py`), never this size.

Measured 2026-10-21 on an AMD Ryzen AI Max+ 395 (32 threads), pool 4, duckdb 1.5.6,
polars 2.0.0, pandas 3.0.6, while other builds were running on the machine (rough numbers;
rerun on an idle machine before quoting them):

| Scale 67 | Artifacts | Wall | Peak RSS, tree | Peak RSS, largest process |
|---|---|---|---|---|
| cold run, 42 tasks (114 steps) | local | 26.0 s | 13.2 GB | 8.7 GB |
| `get`, 2 leaf assets | local | 0.9 s | 0.9 GB | 1.6 GB |
| warm run, 42 tasks | local | 2.4 s | 4.9 GB | 2.5 GB |
| cold run, 42 tasks (114 steps) | MinIO on the same machine | 35.6 s | 13.2 GB | 8.8 GB |
| `get`, 2 leaf assets | MinIO on the same machine | 2.5 s | 1.0 GB | 1.6 GB |
| warm run, 42 tasks | MinIO on the same machine | 5.6 s | 4.9 GB | 2.4 GB |

On 2026-12-03 (0.52.0 at `815e79b5`, release profile, DuckDB 2.0.1, load 7), local artifacts:
cold run 16.2 s, 16.4 GB tree, 8.7 GB largest process; `get` of the two leaf assets 2.1 s;
warm run 1.8 s, 3.8 GB tree. The MinIO rows were not re-run.

The largest process is a worker. Its peak comes from the steps that convert a 22M-row relation to
polars and back (`driver_carryover_item` and the projection assets below it): the cost of the
pipeline's own engine hops, not of barca. The tree peak is four such workers at once (#436 is
the open question of limiting heavy workers). "Largest process" can exceed "tree" in a short run
because the tree is sampled every 50 ms and the per-process peak is exact.

### Scheduler / daemon

The odd one out: not a `hyperfine` cold-start measurement but a comparison of the
long-running **cron scheduler daemons** (`barca serve` vs `dagster dev` vs
`prefect .serve()`). See [`scheduler_overhead/README.md`](scheduler_overhead/README.md).

| Benchmark | What it tests |
|---|---|
| `scheduler_overhead` | Trigger latency (fair, pinned to 1-minute cron), idle-daemon memory footprint, and minimum achievable cadence — **barca's 1-second / 6-field sub-minute cron vs Dagster's & Prefect's 1-minute floor** |

**Methodology note.** Latency is measured with a 1-minute cron (`* * * * *`) —
the finest cadence all three frameworks share — so it is apples-to-apples;
Dagster (daemon eval ~30s) and Prefect (runner poll ~10–15s) land up to one poll
interval after the tick regardless of workload. Barca's ability to schedule
*sub-minute* (6-field cron, 1-second resolution), which the other two cannot
express at all, is reported on its own "minimum cadence" axis rather than folded
into the latency comparison. This benchmark is **slow** — it waits on real minute
boundaries (~`(FIRES+1)` min per framework) — and starts real daemons rather than
one-shot processes.

## Scale suite

`scale/` generates projects far larger than the fixed benchmarks and measures one barca command
at a time on them. Barca only, Linux only (it reads `/proc`), not run in CI.

```bash
maturin develop --uv --release --extras test
export BARCA_BIN=$PWD/.venv/bin/barca
S=benchmarks/scale/.scratch                      # gitignored; keep it off tmpfs (inodes)
.venv/bin/python benchmarks/scale/generate.py partitions $S/p100k --keys 100000 --collect
.venv/bin/python benchmarks/scale/measure.py $S/p100k \
    --phases cold,noop,plan,dry,status,incremental,bump,gc --out $S/p100k.jsonl
rm -r $S/p100k
```

`generate.py SCENARIO DEST [options]` writes a project and `scale.json` (its target and
counts). Nothing in a generated step computes or sleeps, so the numbers are barca's own cost:

| Scenario | Shape | Size options |
|---|---|---|
| `dag` | unpartitioned assets in files of 250 that import each other; a `sink` reads everything | `--nodes N`, `--shape deep` (one chain), `wide` (independent, with a fan-in over every 50) or `layered` (layers of `--width`, each node reading two of the layer before) |
| `partitions` | a keyed sensor, two `batch=1000` assets over its keys (`partitions_from`), and with `--collect` a fan-in over every key; `grow.py K` adds keys, `bump.py K` changes K | `--keys N`, `--batch 1000\|none` |
| `batched` | one batched step returning a DuckDB relation (or a dict) with a few rows per key and no rows for `--empty` of the keys | `--keys N`, `--empty 0.5`, `--rows 4`, `--cols 8`, `--variant relation\|dict` |
| `fanin` | `--stages` unbatched `partitions_from` stages over a list of N keys (one call per key), a `collect()`, a second round over `--second` of the keys, a final `collect()` | `--keys N`, `--stages 3`, `--second 0.01` |
| `issue1192` | the shape of the run in #1192: 421 planned steps and 144,761 step executions in 14 rounds of 7 batched steps over 1,443 keys (half relations with empty keys, half dicts), a `collect()` over each, 6 unpartitioned steps and a join, then two chained stages of 54 steps × 29 keys | `--keys`, `--rounds`, `--batched`, `--plain`, `--late`, `--work SECONDS` (one sleeping step per round), `--remote file:///…` |
| `issue1160` | the shape of the project in #1160: 40 sensors (8 of them key domains of 1,250 to 1,450 keys), 355 assets of which 148 are unbatched per-key partitions in chains, a `collect()` over each chain, unpartitioned assets over the rest; 199,763 steps under `out_large`, 199,594 under `out_small` (200 assets, 26 sensors), 45,507 more in neither; `touch.py` changes the code of one leaf and not its value, `bump.py K` changes K keys of one domain, `work.txt` is the seconds every sensor sleeps | `--keys` (every domain; the default spreads them), `--domains`, `--partitioned`, `--sensors`, `--small-sensors`, `--assets`, `--small-assets`, `--outside`, `--batch N`, `--work SECONDS`, `--remote file:///…` |

`measure.py PROJECT --phases …` runs, in the order given: `cold` (a `get` with no `.barca/`),
`noop` (the same again), `plan`, `dry` (`get --dry-run`), `status` (the first after the run,
then warm ones), `incremental` (`grow.py`, `get`), `bump` (`bump.py`, `get`), `touch` (`touch.py`, `get`:
one step runs; `issue1160`), `gc` (a second
generation of every key, `gc --max-size off` to evict the superseded one, `gc --max-size 1` to
evict the current one, a `get` after it) and `disk`. Each JSON line has the wall time, the
coordinator's own peak resident memory (never the workers), the sampled peak of the whole
process tree, the run JSON's `timings`, `outside_steps_s` (wall minus `timings.steps_seconds`)
and the load average. `--target NAME` runs one of the project's other targets (`issue1160`:
`small`, `large`, `everything`). A command that fails, passes `--timeout` (3600 s) or takes the machine
under `--min-free-gib` (4) of available memory is stopped and recorded as `failed`.

What the sizes cost on the reference machine (2026-12-03, 0.54.0, pool 8; RESULTS.md has every number):
| Project | Cold `get` | Everything else `measure.py` runs on it | Coordinator memory | Disk |
|---|---:|---|---:|---:|
| `dag --nodes 2000` | 4 s | under a second each | 50 MiB | 2k files, 4 MB |
| `dag --nodes 10000` | 10–22 s | 1–5 s each | 220 MiB | 10k files, 21 MB |
| `dag --nodes 50000` | 2 min | 20–40 s each | 1 GiB | 50k files, 106 MB |
| `dag --nodes 100000 --width 100` | 7 min | 2.5 min each | 2.8 GiB | 100k files, 212 MB |
| `partitions --keys 100000 --collect` | 30–50 s | seconds; the `gc` phase 2 min | 0.9 GiB | 200k files, 0.2 GB |
| `partitions --keys 300000 --collect` | 2.5–4 min | seconds to 25 s; the `gc` phase 8 min | 2.8 GiB (3.8 GiB in `gc`) | 600k files, 0.7 GB |
| `partitions --keys 1000000 --collect` | 8 min | `status` 30 s, `incremental` and `bump` over 1 min each; `gc` not run | 9.3 GiB (12.5 GiB with workers) | 2M files, 2.3 GB |
| `batched --keys 100000` | 15 s–2 min | under a second | 0.5 GiB | 100k files, 0.2 GB |
| `batched --keys 500000` | 2 min | 1–3 s | 2.5 GiB | 500k files, 1 GB |
| `batched --keys 1000000 --variant dict` | 3.5 min | 3–8 s | 5.3 GiB | 1M files, 1.2 GB |
| `fanin --keys 100000` | 1 min | under 3 s | 1.5 GiB | 303k files, 0.3 GB |
| `issue1192` | 40 s | under 5 s | 0.7 GiB | 145k files, 0.2 GB |
| `issue1160` (0.56.0, 2026-12-04) | 30 s | `get` with nothing changed 0.16 s and 22 MiB; `--dry-run` and `status` 2 s and 0.5 GiB | 0.8 GiB | 200k files, 0.2 GB |
| `issue1192 --remote file://DIR` | 50 s (8–10 min before 0.54.0) | about a second | 1.0 GiB | 145k files, 0.45 GB with the store |

The `batched` and `issue1192` projects import DuckDB, pyarrow and pandas in their steps: the
barca under test needs them beside it (`--extras test` has them; a PyPI wheel in its own venv
needs `uv pip install duckdb pyarrow pandas`). Sizes above these were not run: a cold run holds
9 to 11 KB of coordinator memory per key, so 1M keys of two assets needs 13 GB free, and planning grows faster than the node count (100k nodes: 80 to 140 s of every
command).

Before a size above these: a cold run writes one file per key and per partitioned asset (1M
keys × 2 assets is 2M files; before 0.53.0 also 2M directories), so check free inodes as
well as bytes (`df -i`), and keep the scratch directory off `/tmp` when it is a tmpfs.

## Every benchmark

One row per directory. "Compared" benchmarks have a `bench.sh RUNS [WARMUP]` that times barca,
Dagster and Prefect with hyperfine; barca's side alone is `benchmarks/<name>/barca/run.sh`
(`BARCA=/path/to/barca` runs another binary). Durations are for the defaults on the reference
machine. A `.barca/` is written in the directory a command runs from.

| Directory | Measures | Run | Takes |
|---|---|---|---|
| `trivial` `chain_100` `deep_diamond` `wide_join` `wide_layers` `map_reduce` `multi_file_discovery` `fan_out_500` `mixed_io_cpu` `partitioned_chain` `partitioned_etl` `partitioned_fan_in` `collect_fan_in` `parallel_tasks` | compared, small pipelines (tables above) | `benchmarks/<name>/bench.sh` | 40–70 s each |
| `fan_out_500_50ms` `incremental_backfill` | compared; Dagster runs the 500 sleeps one after another, Prefect's ten runs take 48 s each | `bench.sh` | 5–7 min each |
| `spaceflights` `etl_duckdb` `etl_duckdb_dataframes` `large_payloads` `resilience_pileup` | compared, real work (`spaceflights` needs scikit-learn in the root `.venv`) | `bench.sh` | 1–2 min each |
| `scheduler_overhead` | compared daemons: trigger latency, idle memory, minimum cadence | `bench.sh [FIRES] [IDLE_SECONDS]`; ports 8290 and 3333 | about 15 min |
| `partitioned_10k` | 10 steps × 1000 partitions; barca, Dagster, Prefect, Airflow | `cd scripts && BARCA=… python run_all.py barca` (also `dagster`, `prefect`, `airflow`) | barca 2 s; Dagster 2–3 min; Prefect and Airflow do not finish in 10 min |
| `framework_partitions` | one changed key in 1k–200k, barca against Dagster and Prefect, with process-tree memory | [its README](framework_partitions/README.md) | minutes; needs both frameworks' interpreters |
| `docker` | the compared suite under an enforced CPU and memory ceiling | `benchmarks/docker/bench.sh [names]` | image build plus the suite |
| `scale` | generated projects at 2k–100k nodes and 20k–1M keys | [above](#scale-suite) | seconds to an hour |
| `perf` | `profile.py`: four thresholds (trivial under 100 ms, `plan` of 100 and of 2,002 nodes, per-step overhead under 1 ms), the pre-push hook; `measure.sh`: wall, RSS and CPU of four pipelines into `perf/results.json` | `.venv/bin/python benchmarks/perf/profile.py`; `bash benchmarks/perf/measure.sh`, both from the repository root | 3 s; 5 s |
| `timeseries_1000` | a 2,002-asset fixture with no runner of its own; `perf/profile.py` plans and runs it | (through `perf/profile.py`) | |
| `incremental_dag` | a one-key update and an unchanged run on a 1–200k-key chain, with coordinator CPU and memory budgets; the `incremental` check of `scripts/perf-gate.py` | `BARCA_BIN=… KEYS=1,50000,200000 REPEATS=3 PROJECTS_DIR=… .venv/bin/python benchmarks/incremental_dag/bench.py` | 5,000 keys: 2 s; 200k: 3 min, most of it the seed |
| `batched_partitions` | per key, `batch=1000` and `batch="all"` at 10k and 200k keys: cold, calls, coordinator memory, one key changed | `BARCA_BIN=… .venv/bin/python benchmarks/batched_partitions/bench.py` (`KEYS`) | about 8 min |
| `batched_bookkeeping` | what a batched step spends per key outside its function (split, write, recording) | `BARCA_BIN=… .venv/bin/python benchmarks/batched_bookkeeping/bench.py`; `write_ab.py` for the write alone | 10 s; 3 s |
| `phase_barriers` | wall time against the longest chain by declared inputs (#1192) | `generate.py DIR`, then `measure.py BINARY DIR chains\|keys\|hard [REPEATS] [POOL]` | 15–45 s a scenario |
| `ready_order` | a simulation of one run: first in, first out against backfill and ordering by duration or critical path, on mixed weights and durations (#1152); checked against a real run of 40 steps | `benchmarks/ready_order/bench.sh`; [its README](ready_order/README.md) | 20 s |
| `proof_interference` | a no-op run right after its own run against one after an unrelated run (#951) | `generate.py DIR`, then `measure.py BINARY DIR REPEATS LABEL` | 10 s |
| `keyed_partitions` | one tick with one key changed: a dict sensor feeding `partitions_from` against a sensor partitioned by key; `serve_ticks.py` for scheduled ticks under `barca serve` | `BARCA=… KEYS="10000 50000 200000" MODES="keyed partitioned" benchmarks/keyed_partitions/bench.sh` | keyed 4 min; partitioned 200k alone 5 min |
| `asset_cutoff` | `cutoff=True` on a global asset above 2N keys, against none | `BARCA=… KEYS=10000 benchmarks/asset_cutoff/bench.sh`; `RUNS=1 KEYS=200000` | 30 s; about 15 min |
| `partition_scaling` | three assets over N keys, cold and warm; `FAIL_HALF=1` fails every odd key | `BARCA=… benchmarks/partition_scaling/bench.sh` (`KEYS`) | 10 s |
| `partition_audit` | inspection (`status`, `/state`, `/nodes`) and memory at 5k–200k keys (#654–#656) | `compact_inspection.py` with `KEYS`, `PROJECT_DIR`; `wide_graph.py` with `PROJECTS_DIR` | 1–10 min |
| `read_routes` | every read route of `barca serve` and the inspection commands at 300 assets and 200k keys | `benchmarks/read_routes/bench.sh [DIR]` | 45 min of seeding, then 2 min; 1.5 GB |
| `wide_partitions` | `status` and the routes the UI polls during a run over 1,000 nodes and 1.2M keys | `BARCA=… benchmarks/wide_partitions/bench.sh [DIR]` | minutes of seeding; 8 GB |
| `planning_pipeline` | the 116-node planning fixture (#250): cold run, leaf `get`, warm run | `benchmarks/planning_pipeline/bench.sh [--scale N] [--pool N]`; `bench_status.py` | scale 67: 1 min and 13 GB of memory |
| `tree_discovery` | `barca list` over 1,000 files against 100 named ones | `BARCA=… benchmarks/tree_discovery/bench.sh` | 10 s |
| `file_chain` | `barca list` over 50 to 500 pipeline files, each reading the previous file's asset (#1346) | `BARCA=… benchmarks/file_chain/bench.sh` (`SIZES`) | 10 s |
| `transfer_hash` | the SHA-256 of a local artifact a remote-backed run reads | `.venv/bin/python benchmarks/transfer_hash/bench.py [MB]` | 2 s |
| `backup_cadence` `backup_delta` | what a routine and an end-of-run metadata backup cost | `bench.py --binary … --workdir NEW_DIR` | seconds |
| `server_auth_resume` | `/health` and cursor reconnect with token auth | `bench.py --binary … --workdir NEW_DIR` | seconds |
| `store_inspection` | `status` with a 1 GiB artifact in a store, an old binary against a new one | `bench.py --before OLD --after NEW --workdir NEW_DIR` | needs two binaries |
| `backup_restart` | metadata checkpoints of a from-scratch run on a database with a long history, with commits beside it: restarts, checkpoints confirmed during the run, bytes sent, time after the last step, and the restore (#1272) | `bench.py prepare` then `bench.py measure --binary … --workdir NEW_DIR` | minutes; the workdir is about 30 GB |
| `end_of_run` | what a run with a store spends after its last step (uploads, recording, backup), against a local S3 stand-in (#1192) | `bench.py --binary … --workdir NEW_DIR` | not run in the 2026-12-03 pass |
| `sql_startup` | `barca sql` start-up on 841 nodes, 200 of them partitioned (#1220) | `generate.py DEST`, `barca get`, then `bench.py DEST --barca …` | 2 min of seeding; not run in the 2026-12-03 pass |
| `metadata_lock` | a fixture only (a 4 GB metadata DB), for timing how long `barca gc` holds the lock | `fixture.py DIR`, then `BARCA_TRACE_TIMING=1 barca gc --local` in it | |
| `lib` | `env.sh` (pinning, worker counts, peak memory) and `interleave.py` (a runner for machines without hyperfine, and for comparing versions in alternating rounds) | sourced by every `bench.sh` | |

## Running benchmarks

```bash
# Prerequisites: Rust toolchain, uv, hyperfine, taskset (util-linux)
maturin develop --uv --release --extras test     # the release profile; numbers come from it
uv pip install scikit-learn                      # spaceflights needs it in the root .venv
for d in benchmarks/*/dagster benchmarks/*/prefect; do (cd $d && uv sync); done

# Run individual benchmark (sets up venvs on first run):
benchmarks/trivial/bench.sh 10

# Override the pinned core count / worker count (default: 4 cores):
BARCA_BENCH_CORES=8 benchmarks/trivial/bench.sh 10

# Or run manually with hyperfine, pinned and worker-matched the same way bench.sh does:
source benchmarks/lib/env.sh
hyperfine --warmup 3 --runs 10 \
  "$(bench_pin benchmarks/trivial/barca/run.sh)" \
  "$(bench_pin benchmarks/trivial/dagster/run.sh)" \
  "$(bench_pin benchmarks/trivial/prefect/run.sh)"
```

Each `run.sh` uses the framework's `.venv` next to it. A `.venv` may be a symlink to a venv kept
outside the repository (`ln -s ~/venvs/dagster benchmarks/trivial/dagster/.venv`); `.venv` is
gitignored, symlinks included. Two more overrides:

- `BARCA=/path/to/barca benchmarks/trivial/barca/run.sh` runs another barca binary, for example a
  PyPI release in its own venv, instead of the repository's `.venv/bin/barca`.
- `AIRFLOW_BIN=/path/to/airflow` points the `airflow/run.py` scripts at an Airflow install; it
  wins over `BARCA_BENCH_AIRFLOW_VENV` (see "Airflow harnesses" below).
  They time `airflow dags test` only; `airflow db migrate` runs first, untimed. Without
  `--use-executor`, `dags test` runs the tasks in process, one after another.

`partitioned_10k/scripts/run_all.py` runs one framework per call, killed after 10 minutes
(`BENCH_TIMEOUT`): `python run_all.py dagster` with Dagster's venv, `BARCA=... python
run_all.py barca`, and `AIRFLOW_BIN=... AIRFLOW_SQL_ALCHEMY_CONN=postgresql+psycopg2://...
python run_all.py airflow` against a PostgreSQL server. With no argument it runs barca,
Dagster and Prefect in one interpreter, as the Docker image does.

Each benchmark directory contains:
- `barca/` — barca implementation + `run.sh`
- `dagster/` — equivalent Dagster implementation + `run.sh`
- `prefect/` — equivalent Prefect implementation + `run.sh`

### Airflow harnesses

`trivial`, `chain_100`, `deep_diamond` and `fan_out_500_50ms` also have an `airflow/` harness.
`bench.sh` does not run them. Each `airflow/run.sh` uses the venv named by
`BARCA_BENCH_AIRFLOW_VENV`, falling back to `airflow/.venv` in its own directory. To share one
Airflow install across all four:

```bash
uv venv ~/.cache/barca-bench/airflow && uv pip install --python ~/.cache/barca-bench/airflow apache-airflow
export BARCA_BENCH_AIRFLOW_VENV=~/.cache/barca-bench/airflow
benchmarks/trivial/airflow/run.sh
```

`partitioned_10k` is Docker-only: its `Dockerfile` builds the barca wheel from source and
`airflow/run.sh` runs Airflow from the `apache/airflow` image, so neither needs a local venv or
a prebuilt wheel.
