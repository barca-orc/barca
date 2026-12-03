# Benchmarks

Compares Barca, Dagster, and Prefect on orchestration overhead and parallel throughput.

Most script comparisons use [hyperfine](https://github.com/sharkdp/hyperfine). The
[warm-data partition comparison](framework_partitions/README.md) uses a subprocess harness with
output/call-count checks and whole-process-tree memory sampling. See [RESULTS.md](RESULTS.md)
for the latest numbers.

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
# Build the image and run the full 20-benchmark suite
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
  `benchmarks/docker/entrypoint.sh` (baked into the image) then loops over all 20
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
- **Python version**: Barca uses Python 3.14 (from workspace .venv). Dagster and Prefect use Python 3.12 (latest compatible with both)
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

In practice, only `deep_diamond/prefect/run.py` and `mixed_io_cpu/prefect/run.py`
(plus the `*_server` variants, which aren't invoked by `bench.sh`) actually read
`BARCA_BENCH_WORKERS` today — the rest of the script-mode Dagster/Prefect files
call `materialize()` / `execute_in_process()` / `@flow` with framework defaults.
For those, cross-framework worker parity comes from the shared `taskset` CPU pin
alone (same core budget), not a matched worker count. Override the pin with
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
| `multi_file_discovery` | 98 | independent (50 files) | All frameworks parallel |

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
| `etl_duckdb` | 12 | raw → staging → marts | Parallel sources |
| `etl_duckdb_dataframes` | 12 | raw → staging → marts (DataFrame/parquet payloads) | Parallel sources |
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

Not a `hyperfine` run: `python benchmarks/transfer_hash/bench.py [MB] [--max-seconds-per-gb N]`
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
not what a store accepts. Results: [RESULTS.md](RESULTS.md), "The end of a run with a store".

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
`benchmarks/sql_startup/bench.py DEST --barca <binary>` times eight `barca sql` calls as fresh
processes: wall, and user and system CPU of the process tree. Results:
[RESULTS.md](RESULTS.md), "`barca sql` start-up on a wide project".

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

## Running benchmarks

```bash
# Prerequisites: Rust toolchain, uv, hyperfine, taskset (util-linux)
cargo build --release && maturin develop --release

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
