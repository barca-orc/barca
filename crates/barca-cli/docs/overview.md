# Barca overview

Barca is an embedded asset orchestrator. You write plain Python functions, decorate them,
and run `barca` anywhere in the project: it finds every file that imports barca
(`barca docs discovery`). A Rust binary parses the source statically, builds a DAG,
computes stale assets and caches their results. `partitions(<expression>)` evaluates
Python to resolve its keys and can import the pipeline module during loading.

Discover commands with `barca --help`; use `barca <command> --help` for concise usage,
`barca <command> --examples` for the full example collection, and `barca docs` for the
topic index (`--json` for machine-readable discovery). Load only the topic you need.

## Mental model

- `@asset` — a cached function. Same code + same inputs → served from cache.
- `@task` — a step that always runs (deploy, notify, migrate). Never cached.
- `@sensor` — a root that observes external state and returns data or a change signal.
- `@sink` — publishes an asset to a tracked destination.
- Dependencies are declared with `inputs={"param": upstream_fn}`. The parameter receives
  the upstream function's output.
- Every step's output is fully materialized to a file under `.barca/artifacts/` (json,
  pickle, parquet or CSV). That file is the cache checkpoint; nothing lazy crosses a step.

## Smallest working example

```python
from barca import asset


@asset()
def numbers() -> list:
    return [1, 2, 3]


@asset(inputs={"nums": numbers})
def total(nums: list) -> dict:
    return {"total": sum(nums)}
```

```bash
barca list pipeline.py           # discover nodes and dependencies
barca get total pipeline.py      # run only what `total` needs; JSON on stdout when piped
barca get total pipeline.py      # second time: everything is a cache hit
```

## Commands

| Command | Purpose |
|---|---|
| `barca get [target] [files...]` | Get assets and print their artifact paths; cache-aware, runs only what is stale. No target: every asset and sensor, never tasks. `a,b` gets several in one run. |
| `barca run task [files...]` | Run a task (always re-runs) and its dependency cone. `a,b` runs several in one run. |
| `barca list [files...]` | List nodes with kind, freshness and dependencies (`--json`, `--limit`/`--all`, `--fields`; `barca docs agents`). |
| `barca status [target] [files...]` | Per node: cache state and why, last run, artifact rows/columns (`barca docs status`). |
| `barca logs [RUN_ID]` | A run's recorded step stdout and stderr, without progress messages; the most recent run without an id, `-f` to follow one (`barca docs logs`). |
| `barca history` / `barca stats` | Past runs; timing and cache statistics (`--json`, `--fields`; history takes `--limit`/`--all`, and `RUN_ID --keys` lists the result each step and key of a run resolved to). |
| `barca sql "<query>" [files...]` | Query cached results with DuckDB; each asset is a view (`barca docs sql`). Experimental. |
| `barca pin [target] [--previous \| --run-hash H \| --versions]` / `barca unpin target` | Hold an asset at an earlier materialization: every run reads it and none recomputes it until unpinned (`barca docs pins`). |
| `barca doctor [files...]` | Check project, Python, cache, metadata and stores without running steps (`barca docs doctor`). |
| `barca graph SOURCE TARGET...` | Plan, run or explicitly submit a JSON graph document (experimental). See `barca docs graph`. |
| `barca evaluate target... --given NODE=VALUE` | What the targets would be if NODE had VALUE: the assets that read it are computed, you supply every other input, and nothing is recorded in the project (experimental). See `barca docs evaluate`. |
| `barca plan [files...]` | Emit the tiered execution plan as JSON. |
| `barca gc [--dry-run] [--max-size SIZE]` | Evict cached results to keep `.barca/` under `[cache] max_size` (default 10% of the filesystem; barca also does this after every `get` and `run`) (`barca docs disk`). |
| `barca state backups` / `barca state restore` | List the metadata backups, or put one back in place of the local database (`barca docs backup`). |
| `barca serve [files...]` | HTTP API, cron scheduler and the web UI (`/ui/`). `--server` on get/run/status/list/history/stats runs them there (`barca docs server-mode`). |
| `barca tokens bootstrap` | On the deployed host, print a one-use bootstrap code for opt-in project token access (`barca docs server-mode`). |
| `barca cancel RUN_ID --server` | Request cancellation of a queued or running run (`barca docs server-mode`). |
| `barca queue [pause\|resume] --server` | A server's run queue: the runs running and waiting, kept across restarts; pause it before a deploy (`barca docs scheduling`). |
| `barca pause [target] --server` / `barca resume` | Hold back an asset (and what is below it, or a whole file) from scheduled runs until resumed (`barca docs incidents`). |
| `barca docs [topic]` | This manual. |
| `barca version` | Print the installed version (also `barca --version`). |

`files...` are optional everywhere: without them barca reads every file in the project that
imports barca; with them (files or directories) it reads only those (`barca docs discovery`).

In a terminal, `get`/`run`/`list`/`history`/`stats` print human-readable output; piped or run
from a program they print JSON. `--json` and `--pretty` (or `BARCA_OUTPUT=json|pretty`) override
that; see `barca docs agents`.

## Topics

Getting work done:

- `barca docs discovery` — which files make up a project: the root, walks, `[discovery]`, node ids
- `barca docs assets` — decorators, inputs, freshness, retries
- `barca docs tasks` — tasks and `barca run`
- `barca docs partitions` — fan-out over keys, fan-in with `collect`
- `barca docs batched-partitions` — `batch=`: one call of a partitioned step computes many keys
- `barca docs cache` — what is cached and what reruns after a change, cache states, environments
- `barca docs refresh` — forcing a recompute: `--refresh`, `--refresh-all`, `--no-cascade`, `--dry-run`
- `barca docs external-data` — data that changes in place (a `@sensor`), and `@asset(cutoff=True)`
- `barca docs artifacts` — what a run reports per step, byte checks, and a cached result whose file
  is gone
- `barca docs hashing` — which code and decorator arguments a run hash follows, and what it does not
- `barca docs disk` — the size limit for `.barca/`, what `barca gc` evicts and in which order
- `barca docs layout` — the project root, the `.barca/` directory, concurrent and killed runs, upgrading
- `barca docs types` — how outputs are stored and read (json, pickle, parquet, CSV; pandas, polars, pyarrow, duckdb)
- `barca docs duckdb` — duckdb 1.x and 2.x: what a pipeline must change for duckdb 2
- `barca docs big-inputs` — large inputs: lazy types load only the columns and rows a step needs
- `barca docs sinks` — export outputs to local or remote paths
- `barca docs status` — one view of cache state, last run and artifact shape per node
- `barca docs status-fields` — each node's fields in `barca status`, its JSON document, limits and disk usage
- `barca docs logs` — a run's recorded step output (stdout, stderr, tracebacks), following a live run
- `barca docs evaluate` — what assets would be for values given in place of other assets,
  without recording anything in the project (experimental)
- `barca docs sql` — query cached results with DuckDB while debugging, without writing a step
- `barca docs doctor` — prerequisite checks without running steps, and a copyable local-only debugging profile
- `barca docs groups` — organizational groups and nesting in the UI and CLI
- `barca docs scheduling` — freshness, cron schedules, `barca serve`, its run queue and restarting it without losing work, HTTP/Python client setup
- `barca docs serve-ops` — operating `barca serve`: the run queue, stopping and restarting without losing work, the stop grace, a shared capacity, the run timeout
- `barca docs incidents` — containing an incident: `barca pause` / `barca resume`, what scheduled runs and requests do with a paused asset
- `barca docs server-mode` — one `barca serve` as the team's ledger: `--ledger` runs read cache hits from it and post what they compute; `--server` runs `get`, `run`, `status`, `list`, `history`, `stats` there; `--local` leaves it out
- `barca docs remote` — this machine's backup and read-through cache (S3, GCS, Azure), set with a few environment variables; sharing means a server (`barca docs server-mode`)
- `barca docs backup` — metadata backups in the store, `barca state backups` / `barca state restore`, a server's backups
- `barca docs telemetry` — report runs and steps to Datadog (`BARCA_TELEMETRY=datadog`), and
  JSON log lines from `barca serve` (`BARCA_LOG=json`)
- `barca docs slack` — post to Slack when a job starts failing, recovers or is still failing a day
  later (`BARCA_SLACK_WEBHOOK_URL`)

Examples and reference:

- `barca docs examples` — runnable example pipelines (`examples/duckdb`, `examples/partitions`, ...)
- `barca docs agents` — output contract, exit codes and workflows for scripts and AI agents
- `barca docs skill` — the short agent skill (also `SKILL.md` in the repo): start here if you are an AI agent
- `barca docs contract` — the CLI contract: every command, flag, environment variable, exit code and
  JSON schema, marked stable or experimental, and the policy for changing them

Run `barca docs` for one-line summaries of every topic.

See also: `barca docs examples`, `barca docs skill`, `barca docs contract`.
