---
title: Server API Endpoints
description: Every route of barca serve's HTTP API, with inspection, health, state, the run queue, stopping, read-only mode, scheduling and limits.
---

The routes of `barca serve`, by area. Starting, following and cancelling a run, the Python
client and errors are on [Server API](/reference/server-api/), which also has a `curl` quick start.

## Endpoints

The normative [OpenAPI 3.1 contract](https://github.com/barca-orc/barca/blob/main/specs/interfaces/server-api.openapi.yaml)
defines the current routes, bodies and statuses and is checked against the real router and
Python Client. This page explains that contract; it does not advertise proposed RFC routes.

Responses are JSON, except the event stream, a run's output and the UI. Every error body is the
CLI's error envelope (see [Errors](/reference/server-api/#errors)). Axum request-extractor errors (for example, an
invalid `/runs?limit=`) can instead return `400` plain text. GET routes also accept HEAD and
return the corresponding headers without a body.

**Runs.**

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/runs` | Start a run of `barca get` or `barca run` on the server. Body: [`RunRequest`](/reference/server-api/#starting-a-run). `202 {"run_id", "status", "position", "waiting_for"}` (the run joins the [run queue](#the-run-queue): `running` when it started at once, or `pending` and its place, 1 = next; `waiting_for` is `"restart"` while the server [drains](#stopping-the-drain), else `null`), or `200` with the `--dry-run` JSON when `dry_run` is set. |
| `POST` | `/evaluate` | Experimental. What the `targets` would be if each node of `given` had the value in the request: `{"targets": [...], "given": {node: value}, "files", "queue", "timeout_seconds", "wait", "reason"}`. The assets that read a given value are computed in a scratch state; every other input is read as recorded and never computed. `200 {run_id, status, elapsed_seconds, steps_executed, values, targets, warnings}`, also when a step failed (`status: "failed"`); `202` with `"wait": false`. `400` a request that cannot be evaluated, `403` read-only, `"queue": "first"` not allowed, or a node not listed in `[server] given`, `404` an unknown name, `409` an ambiguous name or cancelled, `413` over 64 MiB (16 MiB a value), `503` shutting down, `504` the timeout. See [barca evaluate](/reference/cli/evaluate/#over-http). |
| `GET`  | `/runs/{run_id}` | The run: what started it, its status and, once finished, its [outcome](/reference/server-api/#outcomes), with its steps and captured lines. Survives a restart. At most 1000 steps (`?limit=N`, `?offset=M`, `?all=true`; failed steps first), with `steps_page: {total, truncated, next_offset?}`; why it executed what it did (`plan_reasons`), who asked and why (`principal`, `trigger_reason`), `retries`, and for a cancelled run `cancellation`. |
| `GET`  | `/runs/{run_id}/events` | Server-sent events, each with an `id:`: `run_started`, `line`, `log`, `step_finished`, `run_finished`. |
| `DELETE` | `/runs/{run_id}` | Cancel a pending or running run; the run records who cancelled it and whether it had started (`cancellation`). |
| `GET`  | `/runs/{run_id}/output` | The final artifact's bytes of a successful single-target run. |
| `GET`  | `/runs/{run_id}/logs` | What the run's steps wrote (stdout and stderr), so far while it runs: `{run_id, status, logs}`. `?step=` and `?stream=stdout\|stderr` filter as `barca logs` does. |
| `GET`  | `/runs?limit=100` | Durable runs joined with queued and live server runs: the runs in progress first, whatever `limit` lists, then the newest. With them `activity`: the runs started in each of the last 24 hours (UTC), by status and by trigger, with each hour's median time and leading failure, counted over every recorded run of the window (`barca history --activity --json`). The filters are `barca history`'s, applied by the database to the list, `total` and `activity`: `?status=failed,error` (`not_successful` is every status of a run that ended without succeeding), `?triggered_by=api`, `?not_triggered_by=schedule` (leaves a schedule's runs out and keeps the runs that recorded no trigger; `activity.excluded` counts what it left out), `?since=` and `?until=` (a window of start times; `activity` stays the last 24 hours) and `?search=` (text in the run id, target or job). `?status=running` alone lists the runs in flight, each with `active_steps` and `now` (the nodes executing, how many wait, keys done, the same by group and in one `line`). |
| `GET`  | `/logs/{run_id}` | A run's captured output lines, persisted after it finishes. |

<a id="the-ledger"></a>**The ledger.** What a local `barca get` on another machine talks to ([Server Mode: a Shared Ledger and --server](/reference/server-mode/)).

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/ledger/lookup` | Body `{"hashes": [{"node_id", "run_hash"}]}`. Answer `{"results": [...]}`, one per pair in order: `{"node_id", "run_hash", "exists": true, "path", "format", "size_bytes", "digest"}` for the latest successful result the ledger holds, or `exists: false`. By run hash only. A body is at most 2 MiB (`413` with the error envelope beyond it); a client asks about more pairs in several requests (`barca` sends at most 4,000 pairs in one). |
| `POST` | `/ledger/runs` | Body: one finished run, `{"run": {run_id, command, files, target, status, steps_*, started_at, finished_at, elapsed_seconds, host}, "steps": [{node_id, run_hash, status, path, format, size_bytes, digest, ...}]}`. Every successful step must name an object in this server's store with its SHA-256 `digest`; the server checks each (a directory store by digest, an object store by size), then records the run as `triggered_by: client` with `client_run_id` and answers `201 {"run_id", "bytes_changed"}`. A missing, foreign or mismatched object is `409` with the envelope naming the node, and nothing is recorded. A run hash the ledger already holds with the same digest adds nothing; with another digest the ledger keeps its row and lists the step in `bytes_changed`. A repeated post of the same `run.run_id` answers with the run already recorded, unless it names a step that is not one of that run's (`409`). A body is at most 2 MiB (`413` with the error envelope beyond it). A larger run is sent as several requests with the same `run` and consecutive slices of `steps`, each with `"partial": true` except the last (`barca` sends at most 1,000,000 bytes and 2,000 step rows in one): each request is checked and recorded on its own, a `partial` request records its step rows and no run, the request without it records the run under the `run_id` every request answered, a refused request records nothing of itself, and a request sent again adds nothing. A request may carry `"part"`, its number among the requests of its run, from 1 to 1,000,000 (`barca` numbers them; 0 or a larger number is `400`): the last request with `part` n is `409` with `reason: "ledger_parts_missing"` unless the server holds requests 1 to n - 1, and until the run is recorded a request naming a step its run already recorded with another outcome, run hash or digest is `409` ([a run in several requests](/reference/server-mode/#a-run-in-several-requests)). `400` without a store, `403` read-only, `503` while shutting down. |

**Inspection.** The body is the CLI command's `--json` output, built by the same function, so a
client prints it as it would print the local command's.

| Method | Path | Same as |
|--------|------|---------|
| `GET`  | `/list` | `barca list --json --all` |
| `GET`  | `/nodes?targets=a,b&sample=N` | `barca status --json --all`, for the server's ledger |
| `GET`  | `/history?limit=N&all=1` | `barca history --json` (`-l N`, `--all`); with `status=running`, each run in flight carries `now` as on `GET /runs?status=running` |
| `GET`  | `/stats/{name}` | `barca stats --json` |
| `GET`  | `/sql/views?files=a.py,b.py` | Which result each `barca sql` view reads in the ledger: `{"views": [{name, node, kind, partitioned, format, files: [{path, partition, content_hash}], stale, run_hash, fallback_keys?, absent_keys?}], "missing": [{name, node, kind, partitioned, command, keys_unknown?}], "duplicates": [{name, ids}]}`, by the function a local `barca sql` uses: a partitioned asset's key at the result for the run hash the deployed code gives it, else at its latest successful one (`fallback_keys` counts those files; `absent_keys` the current keys with no result). The client runs the query: the server never runs SQL over results or files. |
| `POST` | `/sql/query` | One `SELECT` over barca's own tables (`barca.runs`, `barca.materializations`, `barca.nodes`, `barca.schedules`, `barca.ticks`, `barca.queue`), run by the server: body `{"query": "select ...", "limit": 1000}` (`limit` defaults to 1000, at most 10000), answer `{columns, rows, total, truncated, hint?, notes?}`, the document `barca sql --json` prints. A read: served by a `--read-only` server, and behind a token with `--auth token`. `400` (usage envelope) for a result view or any other relation, a file or URL, a statement that is not a `SELECT`, a second statement, a write inside a `SELECT` or a SQL error; An answer holds at most 4MB of rows (more is a `400`, refused before the rows are read to the end). `408` when the query has not finished within 5 seconds (it is cancelled); `429` with `Retry-After` when four queries are admitted already (one running, three waiting); `503` when the server's Python environment has no DuckDB or the query helper stopped. The query runs in one long-lived helper process whose in-memory DuckDB holds only those tables, with external access off (no file, network or extension), in a read-only transaction, in an empty directory outside the project and without the server's credentials. Its tables hold the error text of failed steps and artifact paths, like the other read routes: see [server mode](/reference/server-mode/). `barca sql --server` sends a query that names only barca's tables here. |
| `GET`  | `/materializations?limit=N&offset=M` | Step results, newest first: `{"materializations": [{node_id, partition, run_id, run_hash, status, created_at, elapsed_seconds, cpu_seconds, max_rss_bytes, attempts, format, size_bytes, artifact, content_hash, error_type, error_message, rows}], total, limit, offset}` (`rows`: a tabular result's row count, `null` when not counted); `limit` defaults to 1000, at most 10000. `barca sql`'s `barca.materializations`. |
| `GET`  | `/project` | The deployed tree: `{api_version, root, env, deployed_at, commit, files: [{path, sha256}], telemetry: {datadog_url}}` |
| `GET`  | `/health` | Liveness (or `draining`), `api_version`, `env`, the artifact store (`store_uri`), read-only, scheduler, `graph_stale` (whether configured sources changed since graph load, or `null` during loading), `watch: {directories, unwatched}` with `--watch` (how many directories the watcher needs to watch and how many of them it does not; experimental), load diagnostics, the cache size against its limit, `started_at` (changes on a restart) and `queue: {paused, queued, running, max_runs, capacity}` (`capacity: {total, in_use, waiting}` with `--capacity`, else `null`). |

**The served graph and the UI.**

| Method | Path | Description |
|--------|------|-------------|
| `GET`  | `/state` | Every node: its `barca status` entry (with `health`, `last_check`, what the last tick that checked it found, `refresh_path`, the schedule whose tick will refresh it, and `stale_since`, `expected_fresh_at` and `recheck_at`, since when it is out of date and when it is expected fresh or only rechecked) plus typical durations, next run and the run working on it now. |
| `GET`  | `/state/rollup` | Experimental: the rows of `/state` summed into one tree (root, groups, files, nodes), each level the exact sum of its children, in nodes and in assets, with the failing nodes and what each holds. What `barca status --rollup --json` prints and the web UI's health map, bars and failures list render. Same scope as `/state` (`?targets=`, `?files=`). |
| `POST` | `/state/reset` | Start the metadata database over, as `barca state reset`: it moves aside to `metadata.db.reset-<UTC>`, nothing is deleted. See [Resetting the database](#resetting-the-database). |
| `GET`  | `/groups` | Organizational groups as `[{id, name, description, members, output}]`; separate from execution edges. |
| `GET`  | `/assets` | Every node as `barca list --json` shows it. |
| `GET`  | `/assets/{name}` | One node's `barca list --json` entry with its `barca stats --json` body, the run working on it now, and `failure` when its latest execution failed: the project line that raised (`raised_at`), the failed run hash and the last success to compare it with. |
| `GET`  | `/assets/{name}/schema` | Selected node and direct inputs as `NodeStatus[]`, with artifact shapes inspected on demand. `?sample=N` adds up to 20 first rows of json/csv/parquet artifacts as `shape.sample`. |
| `GET`  | `/assets/{name}/partitions` | A partitioned node's keys with a recorded attempt, each with its latest (`?status=failed`, `?q=`, `?limit=`, `?offset=`) and the `rows` it wrote (`null` when not counted), and its failed keys' errors grouped. Experimental. |
| `GET`  | `/assets/{name}/partitions/grid` | Every key of a partitioned node in one compact body: the dimensions and their values, each key's state (fresh, stale, never run, failed, or blocked behind the same key of a failed input), its latest attempt's time, duration, size, rows (`rows`, `null` where not counted) and run, how many keys last wrote no rows (`counts.empty`), and the failed keys' errors grouped. Decided across the node's chain, the partitioned nodes it shares its keys with. Experimental. `barca status NODE --grid --json` prints it, and `--keys` lists it key by key. |
| `GET`  | `/assets/{name}/partitions/key?key=` | One key (`?key=day=2026-01-01,region=apac`, `?sample=`): its state in each node of the chain, whether a run computes it (`needs_run`), its latest attempts (each with its `rows`), and the shape and first rows of its result and of what it read (the same key of each input in the chain). `404` for a key the node does not have. Experimental. `barca status NODE --key KEY --json` prints it. |
| `GET`  | `/assets/{name}/partitions/keys` | One page of the keys of a partitioned node that match a query, filtered, ordered and counted by the server: `?state=failed,blocked`, `?needs_run=1` (the keys a run computes), `?empty=1` (latest attempt succeeded with zero recorded rows; unknown counts excluded), `?value=region=apac,emea` (repeat for another dimension), `?range=day=2026-01-01..2026-01-31`, `?error=0` (an index into `errors`), `?q=` (text over the key), `?sort=key\|state\|attempted\|elapsed\|size\|rows`, `?limit=` (default 100, at most 1000) and `?offset=`. Every filter given must hold. The body has the page of `keys` (each with its `values`, `state`, latest attempt and grouped `error`), `total` and `needs_run` of what matches, `counts` of every key, `truncated`, `offset` and `selection`: the keys that match as `POST /runs` takes them in `partition`, `null` past 5,000 scattered keys unless the query is `needs_run` with dimension filters only. `400` for a filter the node does not have. Experimental. `barca status NODE --keys` with the same filters prints it. |
| `GET`  | `/assets/{name}/partitions/overview` | The keys of a partitioned node in one picture: `counts` by state and `needs_run`, `issues` (each error of the failed keys, then the blocked, stale and never-run keys, with how many keys, where they are in each dimension and their `selection`), and `rows`: the grid along its longest dimension (`along`), one string of state characters per combination of the other dimensions' values. `?limit=` bounds the rows; without it as many as fit 200,000 cells (`rows_total`, `truncated`). What the web UI's key explorer draws. Experimental. `barca status NODE --overview --json` prints it. |
| `GET`  | `/assets/{name}/versions` | The asset's recent successful materializations (one per run hash, newest first, `?limit=N`, default 20) and its pin, as `barca pin <name> --versions --json`. Experimental. |
| `POST` | `/assets/{name}/pin` | Pin the asset to `{"run_hash": "..."}` (or a unique prefix) or `{"previous": true}`, with an optional `"reason"`, as `barca pin`; `pinned_by` is the request's token name. `403` read-only. Experimental ([Pinning and Rollback](/reference/cli/pin/)). |
| `POST` | `/assets/{name}/pin/upload` | Pin the asset to the request body (a file's bytes), as `barca pin --from-file`: `?file_name=` (its extension gives the format) or `?format=json\|parquet\|csv\|pickle`, and `?reason=`. At most 256 MiB (`413`); a body that does not load is `400`; `403` read-only. Experimental ([Pinning and Rollback](/reference/cli/pin/)). |
| `DELETE` | `/assets/{name}/pin` | Remove the asset's pin, as `barca unpin`. `403` read-only. Experimental. |
| `GET`  | `/pins` | Every pinned asset: `{pins: [{node_id, run_hash, pinned_at, pinned_by, reason, run_id, upload}]}`. Experimental. |
| `GET`  | `/plan` | Execution plan (phases and streams) as JSON. |
| `GET`  | `/schedule` | Configured schedules, including on a read-only server, with next fire time, last run, last skipped tick and pause, and how long each schedule's ticks typically wait for a run slot and run (`typical_queue_wait_seconds`, `typical_run_seconds`, `queue_bound` when the wait exceeds the interval). |
| `POST` | `/schedule/{id}/pause` | Hold one schedule back, optionally `?until=` a duration from now (`2h`) or an RFC 3339 time, as `barca pause --schedule`. |
| `POST` | `/schedule/{id}/resume` | Let a paused schedule fire again, as `barca resume --schedule`. |
| `GET`  | `/pauses` | The paused assets (`barca pause`) and the paused schedules: `{total, paused: [{id, paused_at, via}], schedules: [{id, paused_at, until}]}`. Scheduled ticks skip them (step reason `paused`) until resumed. Experimental. |
| `POST` | `/pauses` | Pause `{"target", "downstream"}`: a node, a node and everything below it, or a `file.py`. Answers `added` and every pause; `403` read-only. A `POST /runs` naming a paused node is `400` unless it sends `"allow_paused": true`. |
| `POST` | `/pauses/resume` | Resume `{"target", "downstream"}` or `{"all": true}`. Answers `removed` and every pause; `403` read-only. |
| `GET`  | `/queue` | The [run queue](#the-run-queue) (on a read-only server, `max_runs` is the writer’s recorded limit or `null`): `{paused, paused_at, draining, max_runs, running: [...], queued: [...], capacity}`, each run `{run_id, status, position, command, target, triggered_by, schedule_id, queued_at, started_at, estimated_start_at, wait_seconds, waiting_for}` (`estimated_start_at`: when a run slot is expected to free for a waiting run, an estimate; `waiting_for`: `"restart"` for a queued run while the server drains, else `null`; experimental); `capacity` is `{total, source, in_use, runs: [{run_id, weight}], waiting: [{run_id, node, weight, waiting_seconds}]}` with `--capacity`, else `null`. |
| `POST` | `/queue/pause` | Hold every queued run back until resumed; runs in flight go on. Kept across restarts. Answers the queue; `403` read-only. |
| `POST` | `/queue/resume` | Let queued runs start again, in order. Answers the queue; `403` read-only. |
| `GET`  | `/`, `/ui` | Redirect (relative `Location: ui/`) to the web UI. |
| `GET`  | `/ui/` | The web UI, compiled into the binary. |

## Inspection, state and operations

### Inspection in the CLI's shapes

`/list`, `/nodes`, `/history` and `/stats/{name}` answer with the `--json` body of
`barca list --all`, `barca status --all`, `barca history` and `barca stats`, byte for byte: the
server builds them with the same functions. A `--server` client applies `--limit` and
`--fields` itself. `/nodes` reads the server's ledger; `root` is the server's project root.
`next_fire` in `/list` is in the server machine's local time, as `barca list` prints it there.

`GET /project` describes the deployed tree: `api_version`, `root`, `env`, `deployed_at` (when the
server started), `commit` (read from `.git` at the root, `null` outside a git checkout) and each
served file with its `sha256`, hashed on each request so an edit shows at once. `telemetry.datadog_url`
(experimental, 0.41.0) is the Datadog web app a run step's `trace_id` opens in
(`{datadog_url}/apm/trace/{trace_id}`), or `null`; `GET /runs/{id}` gives a step that ran or
failed in a run traced with `BARCA_TELEMETRY=datadog` its `trace_id` and `span_id`
([Telemetry](/reference/telemetry/)).

### Health

```
GET /health
```

```json
{ "status": "ok", "version": "0.42.0", "api_version": 1, "env": "default", "store_uri": null,
  "read_only": false, "scheduler": true, "scheduler_enabled": true, "metadata_error": null,
  "load_errors": [], "cache": { "size_bytes": 1830000000, "limit_bytes": 20000000000 },
  "capabilities": { "event_resume": 1, "ledger_post_bytes": 2097152, "with_upstream": true },
  "started_at": "2026-11-09T20:02:23.000Z",
  "queue": { "running": 0, "queued": 0, "paused": false, "max_runs": 16, "capacity": null } }
```

`status` is `ok`, `degraded` for a stalled or unexpectedly exited scheduler, or `draining` from the first SIGTERM or SIGINT until the server exits (see
[the drain](#stopping-the-drain)); the response is `200` in each case. `queue` is the run queue as
`GET /queue` reports it, `started_at` when this server started, and `capabilities` the optional
protocol features it supports (`event_resume`: run event streams resume from `Last-Event-ID`;
`ledger_post_bytes`: the largest body `POST /ledger/runs`, `POST /ledger/lookup` and `POST /ledger/refresh` read, reported
by a server that takes a run in several requests; `with_upstream`: `POST /runs` takes
`with_upstream`, absent from a server that does not, experimental).
With `--auth token`, `/health` needs a bearer token like every other API route.

`api_version` is the major version of this API (`1`); a client refuses another, and additive
fields do not bump it. `env` is the environment the server runs in. `store_uri` is the artifact
store the server writes to (`null` when artifacts stay on its machine), so a client can refuse
a mismatched `[remote]`.

`sinks_mode` (from 0.64.0, experimental) is the mode every run of this server writes its
`@sink`s in when that is not as declared: `{"mode": "off"}` or `{"mode": "local", "dir":
"/srv/app/out"}`, from `BARCA_SINKS` or `sinks` under `[env.<name>]` in the server's
barca.toml, read when it starts. It is absent when sinks are written as declared. The CLI
compares it with the mode set on the client's machine and sends no `get` or `run` when they
differ; a request carries no mode. Once the server's settings say another mode than the one
it started with, it starts no run until it is restarted
([Sinks](/reference/sinks/#redirecting-or-disabling-sinks-for-a-run)).

`cache` (from 0.25, experimental) is `.barca/` against its size limit as the server last
measured it, after a run or on its once-a-minute check (see
[Cache size](/reference/config/#cache-size)); `null` before the first measurement, with
`[cache].max_size` off, and on a `--read-only` server, which deletes nothing. A run result
gains `cache: {size_bytes, limit_bytes, evicted_files, evicted_bytes}` when the check after it
found `.barca/` over its limit.

`scheduler` is `true` when this server fires `Schedule(...)` nodes: on by default, `false` with
`--no-schedule` or `--read-only`. `scheduler_enabled` (from 0.28) is the same, and `false` while
stopped on a metadata error. It returns to true after a successful restart.

A writable scheduler publishes the experimental `scheduler_liveness` object on
`GET /health`. Request `GET /schedule?include_liveness=true` for the same object
beside the `jobs` array. The default `GET /schedule` response is the jobs array.
`heartbeat_at_ms` and `operation_started_at_ms` are absolute Unix milliseconds;
the loop publishes its heartbeat every 20 seconds. Subtract the operation start from the
current time to measure how long `operation` has waited. The normal wait for the next
cron second leaves `operation` null.
`last_due_slot` and `last_enqueue` are Unix seconds. Values are null until observed.
Health returns HTTP 200 with `status: degraded` and a liveness `reason` during
restart backoff or after 60 seconds without a loop heartbeat (120 seconds during
startup). Retries start one second after an unexpected exit, double up to sixty
seconds, and reset to one second after ten minutes of uptime. `restart_count` and
`last_exit_reason` survive task restarts within the process. Draining takes precedence.
Servers without a local scheduler omit liveness on health and return null in the schedule envelope.

`metadata_wal` is the last periodic checkpoint on the writable server, or null before
the first sample. Every minute it runs PASSIVE and attempts TRUNCATE when the WAL exceeded
64 MiB. `over_threshold` describes the file before the check; `wal_bytes` is its length
afterwards. `measured_at` is the UTC time of the sample. `frames`, `checkpointed`, `busy` and `blocker` describe the last attempt.
Read views have a 30-second SQLite execution budget. A full node-age index scan that reaches
this budget retries against a private database copy. A read-only observer running older
code or an external reader may keep truncation blocked until its transaction ends.

`metadata_error` (from 0.28) is why the metadata DB cannot be used, while it cannot, and `null`
otherwise. A writer server sets its database up before it binds, and exits 3 when it cannot,
so on a writer it is set only when the scheduler stopped on a database error later. A
`--read-only` server whose database is unusable (empty, not SQLite, a newer format, a malformed
schema) keeps serving and reports it here; it goes back to `null` once a read succeeds again.

`load_errors` is an additive array of `{file, error, affected_nodes}`. `file` names
an unloaded source, `error` describes the failure, and `affected_nodes` names the
actual excluded node IDs (empty if syntax failure prevents identifying definitions).
Healthy source/definitions and their schedules remain available; unrelated nodes
in a valid file with a blocked dependent are retained. `/state` keeps its array
shape and contains only loaded nodes, with no synthetic error rows. These are
source/graph diagnostics; arbitrary Python import/execution failures remain run
errors. `--watch` repairs and removals refresh source diagnostics and scheduling.
A run of every asset refuses an empty loaded asset/sensor set with 400; excluded targets are
404. The UI displays these diagnostics above the normal healthy graph.

### State

```
GET /state             → [NodeState, ...]   (dependency order)
GET /state?targets=a,b → [NodeState, ...]   (only those targets and their upstream dependencies)
GET /state?targets=group:a.py:g_raw → [NodeState, ...]   (every node in that group, and upstream)
GET /state?files=a.py  → [NodeState, ...]   (every node a.py defines, and upstream)
```

`targets` and `files` are experimental. `targets` takes comma-separated names, full node ids or
group ids (`group:FILE:NAME`, as `GET /groups` lists them; a group stands for every node in it
and its nested groups). `files` takes comma-separated source files, as they appear before the
last `:` of node ids, and adds every node they define. Absent or empty, both mean
every node. Unknown groups and files answer `404`. Unknown targets answer `404`; ambiguous names answer `409`. Status and duration queries are limited
to the selected cone; clients can render `/assets` and `/groups` before requesting it.

Each `NodeState` is a `barca status --json` node (`id`, `name`, `kind`, `inputs`, `partitioned`,
`cache`, `health`, `health_reason`, `signals`, `measured`, `partitions`, `last_materialization`,
`shape`, `env`) plus `durations` — `{ median_seconds,
p95_seconds, samples }` over the last 20 successful runs, or `null` — and `next_run`, the next cron
fire time in unix seconds for scheduled nodes, with `prev_run`, the most recent fire time at or
before now, and `late_since`, the first slot after its schedule's newest tick when one has
passed (`null` while on time, paused, or never fired). A scheduled node also has `schedule`, the
block `barca status --json` prints (`last_fired`, `last_run_id`, `last_status`, `late`,
`late_since`, `next_fire`, the failure count and the pause, times as RFC 3339): the same values
as its `GET /schedule` entry. `health` is the node's health word
(`failing`, `blocked`, `suspect`, `behind`, `undecided`, `never_run`, `ok`) and `health_reason`
the rule that decided it, classified per response
([Health](/reference/cli/status-fields/#health)); `measured` says whether an asset's rows were
counted (`null` for a task or sensor), so an empty `signals` on an unmeasured asset says
nothing about its data. `signals` lists what the node's recorded
results say about its data: `empty` (its latest result wrote no rows; `empty_keys` of `keys` for
a partitioned node, with `previous_empty_keys`), `rows_changed` (a row count moved by more than
half against the previous result of the same key: `rows`, `previous_rows`, `key`,
`changed_keys`) and `behind_input` (an `unknown` node whose latest result is older than its
input's newest one: `input`, `input_success_at`, `last_success_at`); `[]` when nothing does. See
[server mode](/reference/server-mode/#data-health). Experimental. `last_success_at` is when its newest successful
result was written (UTC `YYYY-MM-DD HH:MM:SS`, like `last_materialization.created_at`), or `null`.
`failing_since` is the first failed attempt after its last clean run, and `consecutive_failures` how
many runs in a row failed it; they are `null` and `0` unless its latest attempts failed. An attempt
is a run: one with a failed key is one failed attempt, even if other keys succeeded. `last_run` is
the node's newest run as a whole, the run `last_materialization` is from: `{ run_id, elapsed_seconds,
keys, calls, failed }`, where `elapsed_seconds` is summed over the rows that recorded one (a key's
`last_materialization.elapsed_seconds` is that key's share alone; `null` when every key failed before
finishing), `keys` how many rows the run recorded for the node, `calls` how many batched calls they
ran in (`0` when each ran on its own) and `failed` how many failed; absent until a run recorded a row
for it. `cache` is the `barca status` cache entry: `state` is `cached`, `unsynced`, `stale`, `never_run`, `partial`,
`blocked`, `unknown` or `always_runs`, with a machine-readable `reason` and a `detail` in words (see
[`barca status`](/reference/cli/status/)). `shape` is always `null` here:
reading artifact shapes starts a reader process, too slow for an endpoint the UI polls. The cache
check uses read-only connections to a compatible WAL metadata DB, or a private copy
when migration is needed; this endpoint never writes the original rows.

`running` is the run working on the node now, whoever started it, or `null`:

```
"running": {
  "run_id": "0eeee4d342ed",
  "triggered_by": "schedule",          // schedule, api, client, manual (a CLI run), or null
  "started_at": "2026-10-21T10:00:00.000Z",
  "step": "running",                   // or "queued"
  "partitions": { "running": 6, "done": 4, "total": 10 }   // null for an unpartitioned node
}
```

It covers this server's runs (the scheduler's, `POST /runs`, `barca get --server`) and the
`barca get` / `barca run` commands on the same `.barca/` whose process is alive. A server run
covers its targets and the nodes upstream of them; a node is `queued` while the run waits for a
run slot or for the node's upstream steps, and `running` once its step executes, until its
`step_finished`. A CLI run streams nothing to the server: it covers only its targets, as
`running`, until each records a materialization. For a partitioned node, `done` is the keys
with a result (cached, or finished by this run), `total` every key, and `running` the keys not
done yet while the step runs. When several runs work on one node, the one whose step is running
wins, then the oldest. `GET /assets/{name}` has the same `running` field. The UI polls this
endpoint every 2 s while any node is running (10 s otherwise) and shows the runs on every page,
whichever tab or client started them.

### Polling cheaply: what the server keeps

The inspection routes (`/state`, `/nodes`, `/assets`, `/assets/{name}`, `/list`, `/history`,
`/stats/{name}`, `/runs`, `/runs/{run_id}`, the log routes, `/schedule`, `/plan`, `/groups`,
`/project` and `/health`) answer every `GET` with an `ETag`, a digest of the body, and
`Cache-Control: no-cache`. A request whose `If-None-Match` names that `ETag` gets
`304 Not Modified` and no body while the body is the same. A browser does this by itself, so the
UI's polls of an unchanged project transfer nothing.

Between requests the server keeps what the answers are computed from, each with the evidence
that it is still right:

- the graph it decides cache states with, until a pipeline file, a helper module a step reads
  or a path an import was looked up at changes (or `--watch` sees an edit). A graph with keys
  from `partitions(<expression>)` is loaded again at least every 30 seconds, since the
  expression can read anything;
- nothing of the metadata DB itself: the routes read it in place, through read-only
  connections beside the runs that write it (SQLite's WAL mode), so a read never waits for a
  run and never holds one up, including under `--read-only`. A database this release would
  migrate first is read through a private copy, taken on the blocking pool again when the
  database changes;
- each `barca status` result (`/state`, `/nodes`, the `running` fields), until the graph or the
  database changes. An answer kept for more than 30 seconds is computed again in the
  background, which bounds how long an artifact deleted by hand, outside barca, still shows as
  `cached`.

A finished run, a run on this project by the CLI, a ledger post or an edit is in the next answer.
When deciding the cache states takes longer than a second (a graph with a million partition
keys takes several), a request after a change is answered with the last result after that
second while the new one is computed, and gets the new one once it is ready; the `running`
fields are always current. During a run the database changes many times a second, so a poll
waits at most that second instead of a whole computation. If computing the new result fails,
the next request computes it while it waits and answers the error.
A file is trusted to be unchanged only once it has been still for a moment (2 seconds for source
files, a tenth of a second for the database), so a request right after a write computes its
answer afresh. While a client polls `/state` (the UI does every 10 seconds while open), the
server computes it again in the background once a change has settled and no run of the server
is going, so the poll finds it ready.

### Resetting the database

```
POST /state/reset      → { database, moved_to, moved, undo }
```

What the web UI's **Reset database** button calls (on the error panel, only when the
server answers `metadata_unusable`), behind a dialog that says what happens and how to undo it. It works as `barca state
reset` does: under the database's lock, the metadata database and its `-wal` and `-shm` move to
`metadata.db.reset-<UTC>` (and `<that>-wal`, `<that>-shm`) in the same directory, and an empty
database takes its place, so the next request sees an empty history. Nothing is deleted;
artifacts are left alone. A database that cannot be opened or migrated (the case that makes
`/state` fail with `Database error: ...`) moves as it is. The server keeps no connection open
between requests, so the next one opens the new file; the paused schedules and the finished runs
it remembered are cleared with the database.

```json
{
  "database": ".barca/metadata.db",
  "moved_to": ".barca/metadata.db.reset-2026-10-20T18-02-11.482Z",
  "moved": [".barca/metadata.db.reset-2026-10-20T18-02-11.482Z", ".barca/metadata.db.reset-2026-10-20T18-02-11.482Z-wal"],
  "undo": "barca state restore --from .barca/metadata.db.reset-2026-10-20T18-02-11.482Z"
}
```

`moved_to` and `undo` are `null` when there was no database. Undo with `undo`, run with the
server stopped. `409` while a run is pending or running (this server's, or a local run's on this
machine), naming it, with nothing changed; `403` under `--read-only`; `503` while the server
drains. With authentication off (the default), anyone who can open the UI can reset; with
[project tokens](/auth/), only a token holder can.

### Logs

```
GET /runs/{run_id}/logs?step=report&stream=stderr
  → { "run_id": "...", "status": "running", "logs": [{ node_id, seq, line, stream, ts }, ...] }
GET /logs/{run_id}     → { "logs": [{ node_id, seq, line, stream, ts }, ...] }
```

The lines a run's steps wrote: `stream` is `stdout` or `stderr` (Python `logging`, warnings,
`sys.stderr`, and the traceback of each failed attempt), `ts` when the line was written (RFC
3339 UTC with milliseconds; `null` on lines recorded before 0.29.2). `GET /runs/{run_id}/logs`
is what `barca logs` reads: a run in progress answers with its lines so far, an unknown run is
`404`, and a `step` that matches nothing (or two definitions) or a `stream` that is neither is
`400`. The older `GET /logs/{run_id}` answers from the database once the run finished; an
unknown id is an empty list. A run in progress streams its lines as `log` events, each with its
`stream` and `ts`.

### The run queue

Every run the server accepts (`POST /runs`, the older trigger routes, the UI, a `--server`
client, a scheduled tick) is recorded in the metadata DB (`run_queue`) under its run id before
the server answers. Runs start in the order they were accepted, at most `--max-runs` at once
(`[server] max_runs`, default one per core), while the queue is neither paused nor draining; the
others are `pending` (requested runs ahead of scheduled ones, unless the request says `"queue": "last"`, see Serve Operations). A run leaves the queue once it has recorded how it ended; `DELETE
/runs/{run_id}` takes a queued run off it and records it `cancelled`.

`POST /queue/pause` holds every queued run back; runs in flight finish, new runs and scheduled
ticks still join the queue (one tick per node waits; the next are skipped as `in_flight`). The
pause is kept in `server_state`, so a restart keeps it. `POST /queue/resume` lets them start
again. `barca queue [pause|resume] --server` calls these routes.

When the server starts it resumes the queued runs, in order and under their run ids, before its
scheduler's catch-up (`[barca] resuming N queued runs`). A run the previous server had started
and never finished recording (it was killed) is not started again: it is reported on startup and
recorded as interrupted.

### Stopping: the drain

The first SIGTERM or SIGINT starts a drain. Until the server exits:

- No queued run starts. `POST /runs` and the older `POST /run`, `POST /run/{target}` and
  `POST /get/{target}` still accept runs (`202`, `status: "pending"`): they wait in the queue
  for the next server. `GET /queue` says `draining: true`, and the `POST /runs` answer, each
  queued entry of `GET /queue` and `GET /runs/{run_id}` say `waiting_for: "restart"`
  (experimental). A run accepted now waits for the whole drain, up to the drain timeout, plus
  the restart: a long drain timeout makes every request that arrives during a restart wait that
  long. With no next server it stays queued in the metadata DB until a server starts on it.
- `POST /state/reset` and `POST /ledger/runs` return `503` with the error envelope (`kind:
  infra`) and a `Retry-After` header: the drain timeout in seconds, at least 1.
- `GET /health` returns `200` with `"status": "draining"`.
- The scheduler stops; a tick that falls in the drain starts no run, and the next server's
  startup catch-up fires the job once.
- Reads, `GET /runs/{run_id}`, `/runs/{run_id}/events`, `DELETE /runs/{run_id}` and their
  older aliases keep working, and the runs in flight finish, artifact uploads included.

The drain lasts until every run in flight has finished (exit 0), for at most `--drain-timeout`
seconds (`[server] drain_timeout` in `barca.toml`, default 30). When the deadline passes first,
the runs left are stopped and put back at the head of the queue: the next server starts them
again from the beginning under the same run ids (at least once: a step that was interrupted runs
again), and the server exits 0. A second SIGTERM or SIGINT cancels them instead, as by `DELETE
/runs/{run_id}`, with `"error": "run cancelled: server shutdown"`, the line `[barca] run
cancelled: server shutdown` in their logs and `barca.reason: server shutdown` on their
`barca.run` span; the server exits 1. The queued runs are kept either way. Open `/events` streams
end once the runs are over, without `run_finished` for a run still queued; the CLI's clients
reconnect to the next server. See [Deploying](/reference/serve-ops/#restarting-without-losing-work) for
supervisor grace periods. The first signal marks the runs in flight `draining` in the queue: if
the server is killed before the drain ends (a grace period that ran out), the next server puts
them back in the queue, once, instead of recording them interrupted.

A run that takes longer than its run timeout (`--run-timeout`, `[server] run_timeout_seconds`,
or `Schedule(..., timeout_seconds=N)` for a tick; none by default) is stopped and recorded with
status `error` and `"error": "run timed out after Ns (<setting>)\n..."`.

### Read-only mode

With `--read-only`, every route that runs, cancels, pauses or resets (`POST /runs` other than a
dry run, `DELETE /runs/{run_id}`, the schedule pause and resume, `/queue/pause` and
`/queue/resume`, the asset pause routes under `/pauses`, the pin routes, `POST /state/reset`, and
the older trigger routes)
returns `403` and the scheduler does not start. A current WAL metadata database is read in
place through read-only connections, without writing rows, migrating or checkpointing it.
SQLite can create `-wal` and `-shm` beside it. A database requiring migration (or not in WAL
mode) is copied on the blocking pool and migrated privately; a missing DB stays missing.
Status warms once at startup even with an active external writer, then after settled
changes while a client polls.

### Assets

```
GET /assets            → [ListNode, ...]
GET /assets/{name}     → { "asset": ListNode, "stats": Stats, "running": NodeRunning | null, "failure": FailureFacts | null }
```

`ListNode` is a `barca list --json` node: `{ id, kind, freshness, inputs, env }`, with
`freshness` a lowercase word (`always`, `manual`, `schedule`) and, for a scheduled node, the
cron expression in `schedule` and the next fire time in `next_fire` (local time). `{name}`
matches by function name or full node id; an unknown name returns `404`. `Stats` is the
`barca stats --json` body: `{ id, total_runs, cache_hit_rate, avg_elapsed_seconds,
median_elapsed_seconds, p95_elapsed_seconds, max_elapsed_seconds, max_rss_bytes,
median_max_rss_bytes, recent_runs }`, each recent run with its `run_id`, `cpu_seconds`,
`max_rss_bytes` and `rows` (and `empty_keys` for a partitioned node); the timings are `null`
until the node has run.

### Plan

```
GET /plan              → { total_steps, pool_size, pool_source, capacity, capacity_source, weights, phases: [{ reason: {type, node_id?}, streams: [{ stream_id, steps }] }], warnings: [{ kind, node, param, message }] }
```

`warnings` is always present: the plan-time warnings for every step of the project, `[]` when
there are none (the same items as `result.warnings` above).

## Scheduling

`barca serve` runs a cron scheduler for nodes declared with `freshness=Schedule("...")`. It is
on by default; pass `--no-schedule` to turn it off.

Each second, every job whose cron matches triggers a run through the same run pool as the
`POST` endpoints. The run's targets are the scheduled node and every `Always` node below it; the
walk down goes past a `Manual` node, which is not updated, and stops at a node with its own
`Schedule`. Each target is brought up to date, not forced:

- **The scheduled node.** A sensor is polled; an asset and its upstream cone are checked
  against the cache; a task runs, reusing cached upstream assets as `barca run <task>` does
  (the older `POST /run/{task}` alias recomputes every upstream asset).
- **`Always` assets below** are computed when they have no cached result for their current run
  hash.
- **`Always` tasks below** run when their inputs changed since their last successful run (code,
  an asset input's result, a sensor input's value), when a task they read ran successfully
  since, or when they never ran.
- **`Manual` nodes** are read as they are, never run by a tick. When one has never been
  computed, the nodes that read it are reported as `skipped` steps with reason `blocked` (and
  as `blocked` targets), and the tick is not an error on that account.

A tick with `Always` nodes below its scheduled node is a multi-target run: its outcome in
`GET /runs/{run_id}` has a `targets` entry per target and `steps` for all of them. A failing
node stops only what depends on it; the other targets still run, and the run's `status` is then
`failed`, its error envelope naming the first node that failed. `POST /runs` reads a `Manual`
node as it is, as `barca get` and `barca run` do; the older `POST /get/{node}`,
`POST /run/{task}` and `POST /run` compute `Manual` upstreams as before.

Each scheduled run gets a `run_id`, is visible via `GET /runs/{run_id}`, and is written to
`.barca/metadata.db` (`barca history`), like a run requested over HTTP. Independent runs
execute in parallel, bounded by a run pool sized to the machine's CPUs. Timezone, catch-up
after downtime, skipped overlapping ticks and reloading are described in
[Scheduling](/scheduling/#caveats).

### `GET /schedule`

```
GET /schedule → [ScheduleEntry, ...]
```

Each `ScheduleEntry` is:

```json
{
  "id": "pipeline.py:daily_report",
  "cron": "0 5 * * *",
  "kind": "asset",
  "next_fire": 1780740000,
  "last_fired": 1780653600,
  "last_run_id": "1b942bb33182",
  "last_run": "1b942bb33182",
  "last_status": "success",
  "late": false,
  "late_since": null,
  "last_skipped": 1780657200,
  "skipped_for": "7c0d5e2a91f4",
  "skip_reason": "in_flight",
  "paused": false,
  "paused_until": null,
  "failures": 0,
  "max_failures": 5,
  "failing": false
}
```

`next_fire` and `last_fired` are unix epoch seconds. `next_fire` is the next match of the cron
expression in the zone the server evaluates cron in (`--timezone`), so it is when the job will
fire; `next_run` in `GET /state` is computed the same way. `barca list` cannot know a server's
zone and always uses the local time of the machine it runs on. `last_fired` is the schedule's newest tick, the slot of the newest run it started or queued
(`null` until one is recorded), `last_run_id` that run (`last_run` is the same id under its older
name) and `last_status` its status in the words of `GET /runs`
(`pending`/`running`/`success`/`failed`/`cancelled`/`error`/`interrupted`; `pending` while it
waits in the run queue). `late_since` is the first slot after `last_fired` that has passed, and
`late` whether that is further back than the schedule's grace plus its queue wait
([Scheduling With Cron](/scheduling/)). `GET /state` and `barca status --json` report the same
values in each scheduled node's `schedule` block; one function computes them for all three.

A tick is skipped while a run of the same node is pending or running, whether the scheduler, an
HTTP request or a `barca get` / `barca run` on the same project (`.barca/`, its process alive)
started it (a run of every asset and sensor counts for scheduled assets and
sensors, not tasks), and while the job is paused. `last_skipped` is the time of the last skipped
tick (unix epoch seconds), `skip_reason` why (`in_flight` or `paused`) and `skipped_for` the
`run_id` of the run that was in flight (`null` for a pause); they are `null` until a tick is
skipped, and a restart clears them.

`failures` (integer) is the number of consecutive failed ticks of the node, `max_failures`
(integer) its cap from `Schedule(cron, max_failures=N)` (default 5), and `failing` (boolean)
whether the count has reached the cap. While `failing` is `true` the node's ticks are skipped,
and the server logs `[barca] pipeline.py:inbox failing: 3 consecutive failed ticks
(max_failures=3); skipped until an explicit request or a change in its inputs`. The count is
kept in the metadata DB and survives a restart. It resets on a successful tick, and when the
scheduled node, a node that failed, or a direct input of a failed node succeeds in another run
(an explicit request or a change in its inputs). A tick skipped while the job is paused or while
a run of its node is in flight is not a failed tick and is not counted. A failing job that is
also paused reports `skip_reason: "paused"`.

Each scheduled run is recorded with `triggered_by: "schedule"`, the tick in `scheduled_at` and
the job's id in `schedule_id` (`GET /runs/{run_id}`, `barca history --json`).

### Pausing one schedule

```
POST /schedule/{id}/pause                       → the job's ScheduleEntry
POST /schedule/{id}/pause?until=2026-10-21T06:00:00Z
POST /schedule/{id}/pause?until=2h              (a duration from now: 45s, 30m, 2h, 7d, 2w)
POST /schedule/{id}/resume                      → the job's ScheduleEntry
```

`{id}` is the scheduled node's full id (percent-encode a `/` in it) or its name. A paused job's
due ticks are skipped with `skip_reason: "paused"` (a line on stderr, and a `barca.run` span with
status `skipped` and reason `paused` when telemetry is on) until it is resumed or `until`
passes; `paused` and `paused_until` (unix epoch seconds, `null` for a pause until resumed) report
it. The ticks skipped while paused are not caught up. Resuming a job that is not paused changes
nothing.

A pause is kept in the metadata DB (`schedule_state`), so a restart, such as a deploy, does not
resume it. `until` must be a duration from now (`2h`) or an RFC 3339 time in the future (`400` otherwise); an id that is not a
scheduled node is `404`, a name that matches several `409`, and a read-only server answers `403`.
When the scheduler has not published the job (`--no-schedule`, or still starting) the answer is
`{id, paused, paused_until}`.

## Limits

- No TLS, and authentication only if you turn on [project tokens](/auth/). The server listens on
  `127.0.0.1` by default; `--host` can make it reachable from other machines. Terminate TLS at a
  proxy.
- One server per project. Machines share results by pointing at it ([the ledger](#the-ledger));
  a second server on the same project, or a bucket on its own, shares nothing (RFC-0007).
- A run cancelled by a second shutdown signal is not restarted. Queued runs, and runs the drain
  put back, resume at the next start ([Restarting without losing work](/reference/serve-ops/#restarting-without-losing-work));
  a finished run's outcome is kept and `GET /runs/{run_id}` answers it.
- One machine: steps run in worker processes on the host that runs the server.

### Input and output schemas

`GET /assets/{name}/schema` reads a private metadata snapshot and inspects the
selected node and its direct inputs using the same reader as `barca status`.
It returns `NodeStatus[]`. Each node's `shape` contains `type`, `rows` and
`columns: [{name, type}]` when the artifact supports them. JSON objects report
field names and types, JSON lists also report `item_types`; pickle reports its top-level type without unpickling. Reader failures
appear in `shape.note`. No artifact or a failed latest attempt gives `shape: null`.
For partitioned nodes this describes the key `barca status` reports (the latest run's first key in sort order), named in
`last_materialization.partition`, rather than a union of every key's schema.
No sample values are returned unless `?sample=N` asks for them. Nested JSON fields report their container type (`dict` or `list`); this is not a recursive schema. Pickle types or constructors are identified from opcodes without executing them, and pickle column schemas are unavailable. This endpoint is available in read-only mode;
unknown and ambiguous names return 404 and 409 respectively.

## Scope and deprecated routes

**Scope:** this is the implemented `barca serve` API, including the run contract and
inspection routes of the [server-mode RFC](/rfcs/0007-server-mode/) (section 3.4), and its
[ledger](#the-ledger) (#402). The CLI is a client of these routes: `barca get daily_report
--server <url>` runs on the server and prints what a local run prints
([Deploying](/deploying/#running-commands-on-the-server-from-another-machine)), and with a
server configured (`[server] url` or `BARCA_SERVER`) a laptop's `barca get` reads and posts to
the ledger routes over `http://` or `https://`.

**Older routes, retained for Python `Client` compatibility.** They run on the same functions as
the routes above, and the `run_id` they answer with is the database run id. New integrations
should use `/runs`. The aliases remain deprecated, with no scheduled removal; removing them
requires migrating `Client` first and announcing the breaking change in a minor release.

| Method | Path | Use instead |
|--------|------|-------------|
| `POST` | `/run` | `POST /runs` with `{"command": "get"}` |
| `POST` | `/run/{target}` | `POST /runs` with `{"command": "run", "targets": [...], "refresh_all": true}` (the alias recomputes upstream assets) |
| `POST` | `/get/{target}` | `POST /runs` with `{"command": "get", "targets": [...]}` |
| `DELETE` | `/run/{run_id}` | `DELETE /runs/{run_id}` |
| `GET`  | `/status/{run_id}` | `GET /runs/{run_id}` |
| `GET`  | `/events/{run_id}` | `GET /runs/{run_id}/events` |
