# Changelog

Release notes for barca, newest first: each `## <version> (<date>)` section is published as that
version's [GitHub release](https://github.com/barca-orc/barca/releases) body, and changes not
released yet collect under `## Pending`. Releases 0.1.2 to 0.23.x have their notes only on
GitHub Releases, apart from the upgrade notes kept below for 0.10.0 to 0.20.0; the "0.1.2 to
0.8.0" summary below lists what the earlier of them shipped.

## Pending

- Sensors now default to `Always` in Python and graph documents. This changes
  the freshness reported by `barca list` for sensors without an explicit policy.
  On-demand polling and explicit schedules are unchanged. Cache cleanup keeps
  the last sensor observation when the store has no copy so an unchanged
  poll can return it.

### Breaking

- Asset consumers always use output digests. Remove `cutoff=False` in Python
  and `"cutoff": false` from asset graph documents. A change to the upstream
  code alone leaves consumers cached when the result bytes match.
- A running project server no longer receives unconfigured commands automatically.
  Select its socket with `--server=project`, pass a URL or configure a server.

- Move stacked `@sink("out.json")` below the function as
  `sink("out.json", asset=report)`. Stacked declarations now fail.
- Local `get` defaults to sinks off. Use `--sinks declared` or
  `barca.get("report", sinks="declared")` for local publication.
  Servers and `run` still publish by default.

- Keep the last available result of each upstream partition key during
  automatic cache cleanup, even after the key disappears. Explicit `barca gc`
  can still reclaim these results.

- Build against partitioned server inputs with `barca.deploy build --input`.
  Preserve per-key versions across cache hits and replay. CSV and Parquet keep
  their original formats. Pickle inputs require `--trust-pickle`.

- Store graph revisions across server restarts and report them at `GET /project/version`.
  Trusted operators can publish selected partitions of JSON, Parquet, CSV or pickle
  results on a managed host with `python -m barca.deploy publish` without activating
  code or changing pins.
- Run batches and publish local Parquet datasets in DuckDB graph documents without
  starting Python, including publication from cached artifacts.

- Allow `evaluate` to compute assets that have sinks. Evaluation keeps publication off
  for both newly computed and cached results, locally and on a server.

- Clarify content-based refresh and graph and destination holds in CLI help. Update the
  site, Python reference and examples to use sensor observations and order tasks explicitly.

- Pull snapshots, check receipts and apply reviewed patches over SSH with
  `python -m barca.deploy`. Reject managed graph loads, pulls and promotions after source drift.

- Run partitioned DuckDB graphs with Parquet collection and file sinks, and
  submit references to approved SQL files. Reject stale ledger writes, remember
  confirmed uploads to write-only sinks and support managed deployment restarts.
- Stream server artifacts to Python and return all listed partition keys from
  a single remote run, including cache hits. Use `partition=` for larger domains.
- Report a busy metadata file during scheduled WAL maintenance and retry on the next check.

### Breaking

- Partitioned SQL-only graph results now return Parquet artifact references for
  each key consistently, including when Python is installed.

- `barca list` shows deployed nodes by default with a configured server. Use `--local` for local files.
- A configured server now receives `evaluate` inputs by default, including values
  supplied from files. Use `--local` or Python `server=False` to keep them local.

- Upgrade both sides of `--ledger` together. Clients now require the server to confirm a matching graph digest. Older pending posts without a digest cannot be replayed.
- Asset consumers now use output bytes by default. Set `cutoff=False` for run-hash dependencies and same-phase planning. Existing downstream steps can miss once and predictions can be unknown until the producer completes.
- Scheduling-enabled servers refresh uncovered automatic assets every minute, including their eligible sinks. Use `--no-schedule` to disable automatic work.
- Sink declarations have their own publication identity. Changing them no longer invalidates the asset. Older publication records are checked again on first use.

- Task results cannot feed other tasks. Use an asset for data or an underscore input for ordering.

- `evaluate` now requires every input outside the computed slice, including cached and pinned inputs. Supply each with `--given` or Python's `given=`. A missing input exits 2 or returns HTTP 400.
- With `BARCA_SERVER` or `[server] url`, `get` and `run` now use deployed code by default. Use `--ledger` for local computation with shared storage, or `--local` for independent execution (`server=False` in Python).

### Features

- Use `sink("out.json", asset=report, server_only=True)` to limit publication to served runs. Stacked declarations continue to work.
- `python -m barca.deploy` supports trusted single-host release snapshots, emergency patches, stale-parent checks and rollback by redeployment.

- Local graph documents can run DuckDB SQL assets directly against Parquet inputs.

- `barca graph SOURCE --submit[=URL]` submits a JSON graph using deployed operations and prints its revision.

- `barca pause '*'` holds the graph across restarts. Server reads return existing values until `barca resume '*'`. `barca pause sink=PATH` holds one destination while its asset keeps updating. Python `get` and `run` accept `sinks=`.

### Bug Fixes

- Recomputation preserves equal sink bytes. Dataset sinks retain files when upstream keys disappear.

## 0.65.0 (2026-12-29)

### Features

- **`--queue first`: a requested run that starts ahead of every waiting run, where the server allows it (#1434, experimental).** A requested run starts ahead of scheduled runs, but among requests the order is the order accepted, so a short run a person waits on sat behind a large requested one. `barca get` / `barca run` with `--queue first` (`"queue": "first"` in `POST /runs`) is the opposite of `--queue last`: for a run slot it starts ahead of every waiting run (requested, scheduled, queued last), several in the order accepted, and when every slot is taken it may use the one extra slot whatever holds the others; for the shared capacity (`--capacity`) its steps are ahead of every waiting step, a scheduled step past `scheduled_max_wait_seconds` or owed its `scheduled_share` included, under either `admission` order. Nothing running is stopped; `[server] first_headroom = N` (a weight, default 0, needs a capacity) lets steps of first runs start while the weight in use and their own is at most the capacity plus `N`, which no other step may use. A server accepts the place only with `[server] queue_first = true` (default `false`): otherwise the request is refused with `403` naming the setting (exit 2), and `first_headroom` without it is a usage error. `queue` reads `"first"` in the answer of `POST /runs`, in `GET /queue` (`barca queue` ends the row with `queued first`) and in `GET /runs/{run_id}` while the run waits or executes; `capacity.waiting[].origin` has the new value `first`, `capacity` of `GET /queue` has the new key `first_headroom`, and `capacity.in_use` can exceed `capacity.total` by up to it. A replay keeps the place. As with `--queue last`, it is a usage error on a command that runs on this machine. Server API specification 41. (`barca docs serve-ops`, "Queue a run first".)

- **`barca evaluate`: what assets would be for values given in place of other assets (#1434, experimental).** A rule the pipeline applies to its data (a validation, a score) is often needed again where a person waits, such as a backend handling a submitted form, and is then written twice. `barca evaluate validated risk_score --given raw_form=@form.json` returns what the targets would be if `raw_form` had that value: the assets that read a given value on the way to a target are computed, every other input is read as the project last recorded it (stale or not, never computed; one with no recorded result refuses the request), and the given node is not computed. The answer is always JSON: `{run_id, status, elapsed_seconds, steps_executed, values, targets, warnings}`, `values` keyed by target; exit 1 when a step failed (the document is still printed), 2 for a refusal, 3 at `--timeout` (default 60 seconds). A value is `@file` (`.json`, `.parquet`, `.csv`) or inline JSON, at most 16 MiB; a table can be given as its rows. In Python, `barca.evaluate("validated", given={"raw_form": form})` returns the value, and a list of targets a dict. On a server (`--server`, `server=`, or `POST /evaluate` with `{"targets", "given"}`), the evaluation is a run in the queue that the request waits for (`"wait": false` answers `202`), it may be queued `first`, and a node can be given only if the server's barca.toml lists it: `[server] given = ["raw_form"]`; without the list every evaluation is refused (403). A failed step over HTTP is `200` with `"status": "failed"`. **What is recorded:** nothing in the project. The steps, their results and the given values go to a scratch state, `.barca/evaluate/`, which is never uploaded, never in the ledger or a backup, not counted or evicted by `barca gc`, and deletes itself by generations (an hour, 1 GiB), so a repeated value is a cache hit for at most an hour. A server records the run (`command: evaluate`, `triggered_by: evaluation`) without its values and leaves it out of run lists unless asked (`barca history --triggered-by evaluation`); the values stay in the server's memory, so an evaluation is not resumed after a restart and cannot be replayed. **What it leaves alone:** an evaluation writes no sink (not the sink of an input it reads as recorded either) and reports to no telemetry integration (Slack, Datadog). An input the project computed again since is read anew, whatever its code version; a `file://` store is read from and never written. **What is refused:** a node given twice, an integer JSON cannot keep exactly (outside the 64-bit range; pass it as a string), a `@file` that is not a regular file of a supported format and size, checked before it is read. `--given node=value` is split at the first `=`. A server answers the cheap refusals (read-only, draining) before it reads the body, holds at most 256 MiB of given values for evaluations that have not finished (`429` with `Retry-After` beyond it) and drops each value when its evaluation starts; the values of an evaluation a request waits for are in that request's answer only, not in `GET /runs/{run_id}` or the event stream (with `"wait": false` they are readable at `GET /runs/{run_id}` by whoever can read runs, for up to an hour). An evaluation a killed server was running is recorded `failed`. **Limitations:** unpartitioned assets only (no partitioned node, `collect()`, batched node, sink, task, sensor, `deterministic=False`, `Manual` or pinned node between a given value and a target); a node that writes pickle cannot be given; an input recorded only in a remote store is refused, not fetched; the answer does not say which inputs were stale; a server takes values as JSON only; every evaluation starts a worker, so it is not a serving layer (measured on one machine: 44-57 ms for a new value, 7-9 ms repeated). See `barca docs evaluate`.

## 0.64.2 (2026-12-25)

### Features

- **`[execution] memory_default`: what a step that has never been measured reserves of a memory budget (#1152, experimental).** Under a memory budget (0.52.0) a step with no recorded peak reserves nothing, so new steps start beside steps that already fill the budget. `[execution] memory_default = "2GB"` (or `BARCA_MEMORY_DEFAULT`, which wins) makes such a step reserve that size instead, against the run's `[execution] memory_budget` and a server's `[server] memory_budget` alike. Off unless set, and nothing changes without it or without a budget. A step with an estimate is counted at the estimate, below the default or above it; a default above the budget runs steps with no estimate one at a time; a sensor that is not counted against the capacity still reserves nothing. A waiting step says `[barca] mem_a waits for memory: no estimate, the default 6 GB, 6 GB of the 10 GB memory budget in use`. `barca get --dry-run --json` has `memory_default` beside `memory_budget`, and `steps[].memory` of a step that would reserve it is `{"bytes": ..., "observations": 0, "source": "default"}` (a new `source` value; `observations` was at least 1 before). `barca docs assets`, "A step that has never been measured".

### Bug Fixes

- **A cancelled run of `barca serve` keeps a step for a run that had no capacity to start it (#654).** Runs of one server compute a matching asset step once, and a cancelled run goes on with the steps another run is waiting for (0.64.0). A run counted as waiting only once it could have started the step itself: it looked for another run's claim as it leased the step to a worker. So with `barca serve --capacity 1`, a first run computing `shared` and a second run that needs `shared` too, the second run stood in the line for the capacity; cancelling the first run stopped `shared`, and the second run executed it again from the start. The same held for a run whose own capacity was full or whose workers were all busy, and is fixed for it only when the shared step is the next in its queue. A run now waits for another run's step from the moment the step is next in its queue, before it asks for capacity or a worker: the cancelled run finishes the step, the waiting run takes it as `cached`, and the function runs once. A run waiting this way is no longer listed in `capacity.waiting` of `barca queue --server --json`, starts no worker for the wait, and the next step in its queue takes its turn. Not covered, as before: a run that has not reached the step when the owner is cancelled (still planning, or computing something upstream of it) computes it again, and so does the run waiting for a step stopped in `parallel()`. Two cases of the fixed one are left and were not reproduced: a run whose shared step stands behind a step of its own that cannot start does not count until that step starts; and a run that had the step next in its queue before the other run started it, and has waited for capacity since, looks again only when capacity is released or the line moves. `barca docs serve-ops`, "Runs share the steps they have in common".

### Performance

- **A dry run over a large partition domain no longer fills a 32 MiB page cache (#656).**
  `barca get|run --dry-run` reads the metadata DB through the connection the process
  writes through, whose page cache may hold 32 MiB. A heap profile of a dry run at 200,000
  keys an asset (400,000 partition keys) shows that cache was what the dry run held: 41 of
  the 46 MiB allocated were SQLite pages, and the prediction's own state was 6 MiB, one
  window of 4,096 keys wide (2.5 MiB at 20,000 keys an asset, where a window is smaller).
  Keys decided a window at a time are read once, so their connection now keeps a read
  view's 2 MiB for as long as the prediction reads, and a writer's again afterwards; a
  prediction that holds every key reads as before. The JSON, the lock and the files beside
  the database are unchanged. A sensor and two chained assets, `fast` profile builds on
  one loaded laptop (macOS, the process's peak memory footprint, three runs each): a dry
  run at 20,000 keys an asset goes from 47-49 MiB to 16-18, at 200,000 from 60-67 MiB to
  26-28, at 400,000 from 66-67 MiB to 29-30, in no more CPU time (4.6-4.8 s against
  5.3-7.8 s at 200,000). With an unpartitioned asset, a `collect()` and a task at 100,000
  keys an asset: 59-67 MiB to 22-28. After a code edit the same: 63-67 MiB to 23-28 at
  200,000. `barca status` already read through a view and is unchanged: 28-30 MiB after
  a code edit at 200,000 keys an asset and 30-32 at 400,000. `BARCA_TRACE_TIMING`'s
  `dry run: decided` line now ends with the page cache its connection could fill, and the
  merge gate fails a windowed prediction whose connection could keep 4 MiB or more.
  Decision time still grows with the keys, 12 to 23 microseconds of CPU a partition key in
  these builds, and a dry run still holds the metadata lock while it decides.
- **A cold run over many keys holds less in the coordinator, and the size check after it no longer sets the peak (#655).** At 200,000 keys of a three-step chain (400,001 steps) the peak of the cold `barca get` went from 898-929 MiB to 603-647 MiB, and at 50,000 keys (100,001 steps) from 384-393 MiB to 339-355 MiB; an unchanged run straight after went from 158-168 MiB to 124 MiB and from 51 MiB to 40 MiB (`benchmarks/incremental_dag/bench.py`, cases `seed` and `proof`; Apple M4 Max, macOS, `fast` profile build, 4 workers, calls of 1,000 keys, load 5-6, two builds run in turn, two to three runs each). Four holders, found with a heap profile: the first size check of a day kept a path for every file under `.barca/` and for every recorded artifact (410 bytes a step, and the process's peak at 200,000 keys), and now keeps a 16-byte digest of each under the limit, walking `.barca/` a second time with paths only when it is over the limit and has an eviction to plan; each node of a chain read and hashed the same source artifact and kept its own copy of the per-key hashes and of the key order, which the nodes of one run now share; key preparation kept two tables for each waiting key and never returned the room of the keys it had taken, and now keeps one and shrinks as a node's keys leave; and the run hashes pinned against collection are held as 32 bytes each, not as 64-character strings. The run's JSON, the rows of the metadata database, cache decisions and exit codes are unchanged. Memory still grows with the number of keys (0.9-1.0 KiB a step between the two sizes, from 1.7-1.8): the key domain is expanded whole before the first step, and run hashes, the ids of expected steps and an intermediate asset's output references are held for every key.

## 0.64.1 (2026-12-25)

### Features

- **`barca.resolutions` in `barca sql`: two runs compared by the result every step and partition key read, cached or computed (#1387, experimental).** `barca history RUN_ID --keys` (0.64.0) lists what each step and key of one run resolved to; comparing two runs, for example two versions of the code, took writing each to a file and joining the files. The table has those lines as rows: the run's `run_id`, then `node_id`, `node`, `partition`, `status` (`computed`, `cached`, `failed`, `skipped`, `unknown`), `run_hash`, `artifact`, `format`, `size_bytes`, `content_hash`, `computed_by`, `computed_at` and `exact`, with the values `history --keys --json` prints. `barca sql "select node_id, b.artifact, a.artifact from barca.resolutions b join barca.resolutions a using (node_id) where b.run_id = '<run id>' and a.run_id = '<run id>' and a.run_hash is distinct from b.run_hash"` lists the steps and keys where two runs read different results, which a join of `barca.materializations` by run id cannot do (a run that took a key from the cache wrote no row for it).
  - **Name the runs.** The table holds the runs whose ids the query writes as strings in single quotes, and no other: its rows are runs times keys. A query over it that names no run is a usage error (exit 2) and loads nothing; `describe barca.resolutions` alone needs none. A query that does not name the table reads nothing of it.
  - A run that did not record what its cached keys resolved to (it failed, or ran on barca before 0.64.0) has no row: the steps it computed alone would read as the whole run. stderr says so, and `barca sql --json` has a new key, `resolution_notes`, always present: one object for each run the query names, with `recorded`, `reason`, `rows`, `unknown_keys` and `inexact_keys`.
  - It reads this machine's metadata database, as `history --keys` does: with a server (`--server`, or a configured one) a query that names the table is a usage error that says `--local`.
  - Measured at 100,000 keys of one node: one run in the table, 1.0 s and a peak of about 175 MiB; two runs joined, 1.7 s and about 290 MiB. The rows go to DuckDB through a temporary file, deleted when the query ends. `barca docs sql`, "Which result a run read".

### Bug Fixes

- **`--with-upstream` works on a barca server (#1390).** `barca get <target> --partition k=a --with-upstream --server` (and `run`, a configured server, the project's own `barca serve`, `barca.get(..., with_upstream=True, server=...)`) was a usage error on the client: a request did not carry the flag, so on a server a target below a fan-in could be computed for some keys only when everything it reads whole was already cached there. The request now carries it (`with_upstream` in the body of `POST /runs`, experimental), and the server applies the local rule from its own cache: without the flag, steps outside the selection must be cache hits or the command is the same usage error (exit 2) with the same count; with it they run; when they are all cached no flag is needed; `partition_selection.upstream_nodes` is in the result. `--dry-run --server` makes the same check. The flag stays with a run that waits in the server's queue, over a restart of the server, and with a replay of the run (`POST /runs/{run_id}/replay`; the recorded `scope` has `with_upstream`). `with_upstream` without `partition` or without a target is `400`, as the CLI refuses the flag. A server says it takes the flag in `capabilities.with_upstream` of `GET /health`; a server that does not (0.64.0 and earlier) is refused on the client with a usage error before anything is sent, instead of running without it. A client without the flag sends the request an older server knows. Scheduled runs are unchanged: a schedule has no key selection, so none carries the flag. `barca docs partitions`, "Selecting keys".

### Performance

- **Loading a chain with one pipeline file per directory no longer redoes each module's work for every directory (#1376).** Each `job_NNNN/pipeline.py` imports the asset of the directory before it. The check of each file's project imports shared its work only between the files of one directory, so with a file per directory it resolved, parsed and ran `realpath` on every module again from every directory after it. Files inside packages (an `__init__.py` in every directory down to the file) search the project root alone, and now share one walk across directories: `barca list --json --all` at 200 / 400 / 800 files takes 0.04 / 0.09 / 0.18 s of CPU where it took 0.64 / 2.5 / 9.9 s, and 0.40 s at 1,600, in step with the file count. Files in plain directories search their own directory before the root, so each directory still records where it looked for every module the chain before it imports (the files a server watches for the graph: about 640,000 paths at 800 files), and the load still grows with the square of the file count, with less work per path: a module is parsed and resolved once, a directory is listed once instead of being asked for each name, and the paths are sorted once. 0.16 / 0.58 / 2.2 s where it took 1.3 / 5.5 / 23 s, and 8.6 s at 1,600. What is loaded is the same: `barca list`, `barca plan` and `barca status --json` output and the files recorded for the graph were compared with 0.64.0 on 23 projects. Measured on an Apple M4 Max with the `fast` build profile, median of five runs, load average about 3; `benchmarks/file_chain` generates both layouts (`LAYOUT=packages` and `LAYOUT=dirs`).

## 0.64.0 (2026-12-25)

### Features

- **`barca history RUN_ID --keys` lists the stored result every step and partition key of a run resolved to, cached or computed (#1387, experimental).** A step a run takes from the cache writes no row, so `barca.materializations` and `barca get --json` past 1,000 keys showed only what a run computed, and a comparison of two versions of a pipeline that fell back to "the newest result of this key" for the cached keys read the other version's results. `--keys` prints one line per step and key with `status` (`computed`, `cached`, `failed`, `skipped`, `unknown`), `run_hash`, `artifact`, `content_hash` and the run that computed the result, one JSON object per line with `--json`, written as it is read; `--node NAME` narrows it to one node. A run hash, artifact, content hash or computing run on a line is the one the run used, or the line says `unknown`: a later `--refresh` that computes the same run hash again (with other bytes, for a step that is not deterministic) does not change what an earlier run is listed with; a key whose result the metadata trim deleted, or that a refresh running beside the run set aside, is `unknown`, never another result. Nothing is written per cache hit: a successful run records the highest result id when it opened and, once for all runs that resolved alike, its nodes, the keys each had and the keys that resolved to another result than the newest (two columns of `runs` and the tables `resolution_sets`, `key_sets` and `trimmed_results`, added to an existing database when it is opened; barca 0.63 reads and writes the database afterwards). The keys listed are the ones the run had: a key that has left a node's partitions is not listed. A run that did not succeed, ran on an earlier barca or against a server's ledger lists what it computed and says the rest was not recorded. Where a run could record only how many keys a node had, the keys with a result are listed and, when their number differs, every one of those lines says the listing is not exact (`exact: false`). Local only: `--server` is refused, and there is no `barca.resolutions` table yet (`barca docs cache`, "Which result a run read", shows the join of two runs' lines in `barca sql`).
- **A run can write no `@sink`, or all of them under a local directory, with no code change (#1389, experimental).** `barca get` and `barca run` take `--sinks off` and `--sinks local:<dir>`; `BARCA_SINKS` and `sinks = "..."` under `[env.<name>]` in `barca.toml` set the same for a shell or for every run of an environment (the flag beats the variable, which beats the file; `declared` is the default and overrides a lower setting). With `local:<dir>` a sink declared at `s3://bucket/a/b.parquet` is written at `<dir>/s3/bucket/a/b.parquet`, an absolute path under `<dir>/_abs/` and a relative one under `<dir>/_rel/`, so two sinks never share a path; dataset sinks keep their layout. The coordinator rewrites the run's sinks once, before planning, and the Python that writes sinks refuses any destination outside the setting, so a declared destination is not opened: the tests run with a tripwire on every filesystem write and an unreachable `s3://` target. Run hashes do not change with the setting. A cached result is still written under `<dir>` the first time a run redirects there, a redirected run never counts as having published the declared path, and a step computed with sinks off or redirected leaves its declared sinks owed: the next run that writes sinks as declared publishes them from the cache without running the step, and `barca status` says `sink_owed` until then. The mark is recorded with the step's result, so a run that is killed leaves it too. The run says what it did on stderr, and `sinks_mode` is in the JSON of `get`, `run` (and their `--dry-run`), `history` and `status`, in the `history` table and in `barca.runs` of `barca sql`. A `<dir>` that is a file, or that lies at or inside a sink the graph declares on this machine, is a usage error before any step runs, and with sinks redirected a symlinked key directory inside a dataset under `<dir>` is refused for writes and for pruning. `barca.sink_path(declared)` gives a step the path this run writes a sink to, to read it back. Limits: only sinks barca writes are redirected, not a path a function opens itself (use `barca.sink_path`); a request to a server carries no setting: a `barca serve` follows the `BARCA_SINKS` and `barca.toml` it read when it started, prints the mode at startup and reports it as `sinks_mode` of `GET /health`; a `get` or `run` sent to a server from a machine that sets another mode (`--sinks`, `BARCA_SINKS`, or `sinks` for that environment in the `barca.toml` there) is a usage error (exit 2) naming both, and a server whose settings no longer give the mode it started with starts no run until it is restarted; a run with sinks off or redirected uses no incremental proof, so it validates every step; a filesystem that folds case can merge two targets that differ only in case. `barca docs sinks`, "Redirecting or disabling sinks for a run".

### Bug Fixes

- **A key of a partitioned step that its upstream does not have always gets its input, and the same one (#1386).** A step partitioned on the same dimension as a partitioned input, with other keys (`second` on `q, a, x, z, y` reading `first` on `z, a, m, b, x`), reads its own key of the input where the input has it and the list of every key's value where it does not. That list was decided per chunk of the step's keys, and the keys are cut into chunks by pool size: when every chunk held a key the input has, the keys it lacks were handed nothing, and the function was called without the argument (`TypeError: second() missing 1 required positional argument: 'value'`). With the input already cached this failed every time at some pool sizes (five keys at `BARCA_POOL_SIZE` 1 and 2, six at 3); on a run from nothing it failed when the step's key source ended after the input, so rarely and by timing. It is in every release back to 0.20.0. The list is now decided for each key. Also fixed: with the input cached and no failure, such a key was handed only the input's keys the step also has (three of five above); it now reads every key, with the same run hash, at every pool size. **Upgrade note: results computed from the wrong input are not replaced.** A result 0.63.9 or earlier computed for such a key from part of its input is still served from cache until the input changes; run `barca get <step> <file> --refresh <step>` once for each step that has keys its input lacks. An input with no key at all (its `partitions_from` source returned none) is an empty list for each key of the step, whether or not the parameter has a default, with one run hash whether the input was found empty in this run or an earlier one; a second command over a cached input with no key failed with `cannot decide '<step>': upstream '<input>' has no registered expanded steps` (exit 3), for a `collect()` reader too, and now runs. With `batch=`, the input is a dict of the call's keys whatever they read (a key the input lacks with the list), where a call was handed one list or one dict by which key came first, and with both key lists written in the file and two or more workers the run panicked (`key_prep.rs`: `no entry found for key`) or ended with `the keys of ... were never prepared to run` (the planner's copies of a key, #1391 below); a lazy table annotation cannot hold such a key and fails the call naming it. An ordering-only input (`inputs={"_name": up}`) of a partitioned step is passed as `None`, as documented, where each key was called without it (`TypeError: ... missing 1 required positional argument: '_name'`). And a step whose declared input has no value when it is about to start is no longer called: the run ends with exit 3 and `internal error: step '<id>' has no value for its input '<parameter>' (from '<upstream id>')`; no documented case reaches it. A dry run and `barca status` predict the same: when results of the input are missing on disk, a key the input lacks counts every one of them as computed again, as the run does, whether the keys are decided in windows or held. Not fixed, and stated in `barca docs partitions`: under `--partition`, a key the input lacks is called with only the selected keys of the input (or, selected alone, ends with `the keys of ... were never prepared to run`) (#1403).
- **`barca sql` reads a partitioned asset at the results for the current code and inputs, not the newest ones (#1388).** A partitioned view showed each current key's latest successful result. After switching the code back to a version whose results were already cached, `barca get` reported every key cached (that version's results) while `barca sql "select sum(x) from p"` still returned the other version's total, so a query run after each switch showed no difference between two versions. Each key is now read at the result recorded for the run hash the cache-aware prediction gives it, which is the one `barca get` reuses (and the refreshed one after `--refresh`). A key with no such result is still read at its latest successful result, and stderr says how many, in one line per view: `barca: 'p': 2 of the 3 keys in the view have no result for the current code and inputs (stale): the view shows the latest successful result of each. Run `barca get p` to refresh them.` A second line counts current keys with no result at all, which have no row (`1 of its 4 current keys has no result and is not in the view`); a partitioned asset that is not up to date printed `'p' is stale ...: the view shows its last result` before, whatever the reason. The same holds for views a server resolves (`GET /sql/views`, by its deployed code; each view now carries `fallback_keys` and `absent_keys`). An unpartitioned asset already read its cache hit, a task's view is still its latest successful results, and `POST /sql/query` reads no result view. The prediction now hands `barca sql` the run hash of each key of the views a query can read; on an asset of 3,000 keys the time to resolve the views did not change measurably. A result recorded for the current code and inputs that a run would not take is not what a key is read at: one `barca gc` evicted, or one whose file was deleted (looked for in the views the query names). That key falls back too, and on a machine without an artifact store no view reads an evicted result (a key whose results were all evicted has no row and is counted with the keys that have none). `barca sql --json` and `barca.sql()` have the counts as well, in a new `view_notes` key that is always present: `[{"view": "p", "fallback_keys": 2, "absent_keys": 1, "current_keys": 4}]`, empty when every key of the partitioned views the query names is a result for the current code and inputs; a file of statements (`-f`) has it once, at the top of its document. A stale unpartitioned asset or sensor is still on stderr only. See `barca docs sql`, "Which result a view reads".
- **A command that waits for another run's uploads no longer waits for that run's whole backlog (#1364).** With a server, a command that needs results another run on the machine is uploading waits for them instead of computing them again. That run uploaded in the order it had taken the results and was not told which ones were awaited, so a command whose results were at the end of its queue waited for all of it: with 323 pending results held by one run, the three a `get report` needed queued last and a store that took 2 s an upload, the command waited 12.3 s, until the last upload. The waiting command now marks the results it needs (`pending_uploads.awaited_at`, a new nullable column that a database from an earlier release gains when a command opens it and that earlier releases ignore), the holding run looks for marks twice a second and its transfer helper sends those uploads next, up to 4 at a time, ahead of the others: the same command has its hits after 2.7 s, with 257 results still to upload. An upload that has started is not sent again and each result is still uploaded once. Not covered: a holding run of an earlier release does not read the mark; and with more than one helper process (a backlog of more than 512 small uploads) the request is passed to the process that has the upload, a path no test in the suite runs (run by hand: 3 processes, 1,700 small uploads, each uploaded once). The 4 are in addition to the helper's other limits: a process sends up to 68 small uploads at once, and up to 160 MiB of them, while uploads are awaited.
- **After `--refresh`, a server's ledger no longer keeps the digests from before the refresh (#1381).** With a server, `barca get X --refresh X` sends this machine's waiting posts (runs it could not post before), then tells the server of the refresh, computes, and posts its run. The server invalidated only the results it had recorded before the time the refresh command started, by the client's clock, so the results of a waiting post, recorded after that, stayed valid; the refresh run's rows for the same run hashes were then left out as held with other bytes. The ledger answered with digests the store no longer had (4,500 of 4,500 keys after a 4,500-key waiting post; none with 30 keys, which were posted within the second the command started in), and another machine got hits and `the copy at <path> is not the one this result was recorded with` for each. The server now invalidates every success it holds for the refreshed step ids when `POST /ledger/refresh` arrives, whenever each was recorded, and keeps the ids until the refresh run is posted (a new `ledger_refreshes` table in the server's metadata database): a result that reaches the ledger in between, from a post that was killed between its requests and is finished later or from another machine's run, is replaced by the refresh run's post when the store reports digests (a local directory) and the object has the post's, so the ledger's row is the one for the object in the store. An object store (S3, GCS, Azure) reports only a size, which does not say whose bytes it holds: there the refresh run's post replaces nothing, both results are invalidated and the next machine that needs the step computes it, so no row is left with a digest the server could not verify. The refresh has no cutoff: a result another machine posted after the refresh command started is invalidated too, a step the refresh never computes (it was killed) is computed by the next machine that needs it, and a refresh request sent again before its run is recorded invalidates again. The ids of a refresh whose run is never recorded are dropped after 30 days (when the server starts, with a refresh request and with a recorded run). A step the refresh did not name is handled as before (the ledger keeps its row and reports `bytes_changed`). `accepted_at` in the request is still required and no longer compared with anything; a refresh request of a run that is already recorded changes nothing. A client of 0.63.9 or earlier gets the fix from an upgraded server. A client from this release sends the time of the request as `accepted_at`, so against a server of 0.63.9 or earlier the results of its own waiting posts are invalidated too; such a server still keeps a result another machine posts between the refresh and the refresh run's post (`barca docs server-mode`).
- **A helper taken through a star import barca cannot read is an error instead of a wrong graph (#1373).** A file that imports its decorator from barca and takes `partitions`, `collect`, `Schedule`, `parallel` or another barca helper through `from shared import *`, where `shared` is a project module barca does not read (it uses `globals()`, has a star import of its own, ...), had the helper read as the module's own function: `@asset(partitions={"k": partitions(["x", "y"])})` was planned as one step without its partitions, `barca plan` and `barca list` exited 0 with nothing on stderr, and `barca get` then failed in the step with a `TypeError`. It is now the usage error (exit 2) a decorator in that position already was, naming the file and the line of the use, the star import and what in the module keeps it from being read: `a.py:per (line 5): cannot tell whether `partitions` here is barca's: this file does not import `partitions`, only `from b import *` (line 1) can bind it, and barca cannot read what it binds: b.py (line 3) uses `globals``. It applies where a node uses the name: a helper in a decorator's arguments, `@sink` or `@unsafe` on a node, `parallel()` in a node's body, a `group(...)` declaration, and `@barca.asset` in a file that never imports barca. **A file that loaded this way now stops** until the helper is imported from barca in the file (`from barca import partitions` below the star import), or by name from the module that defines it when it is not barca's. A helper the module binds to something of its own, and a name no node uses, load as before.
- **A walk reads a file whose only way to barca's names is a star import (#1374).** `barca list`, `barca list .`, `barca plan`, `barca status` and `barca serve` with no file kept a `.py` file only if a line of it started `from barca` or `import barca`, so a file with `from common import *` and `@asset` functions was never read: no nodes, no message, exit 0, while `barca list <file>` listed them. A walk now also keeps a file that has a decorator line or the word `group` and star-imports a project module with such a line, directly or through that module's own star imports, found on the file's import path without importing or parsing anything (the star import is found at the start of a line, after `;` or `:`, written with tabs, continued with a backslash, and after a byte order mark; a byte order mark before `from barca import asset` on a file's first line no longer hides that line from a walk either). **Such a file's nodes appear in a whole-project command on upgrade**, and the file is read as a named file is, so **a walk now stops (exit 2, no nodes printed; a server: the file in `load_errors`) on these layouts, which it passed over in silence with their nodes missing**: (1) the star-imported project module is one barca does not read, the error a named file has had since 0.63.8; (2) a chain of star imports two or more deep, `leaf.py` with `from m1 import *` and `@asset`, `m1.py` with `from m0 import *`, `m0.py` with `from barca import asset`, or a package that re-exports (`pkg/__init__.py` with `from .common import *`, `use.py` with `from pkg import *`): `... only `from m1 import *` (line 1) can bind it, and barca cannot read what it binds: m1.py (line 1) uses a star import of its own`; (3) a sibling module in a directory that is not a package, `jobs/common.py` with `from barca import asset` and `jobs/use.py` with `from common import *` and `@asset`: `... jobs/common.py' has conflicting import identities 'jobs.common' and 'common'`, as for a `jobs/use.py` with a barca line of its own (write `from jobs.common import *`); (4) a syntax error in the file itself, reported as for a file with a barca line; (5) a file that is not a pipeline, with a bare `@task` the file never binds, whose star-imported project module barca does not read (`fabfile.py` with `from common import *`, `common.py` with `import barca` and `from fabric.api import *`), or reads and finds `task` imported from barca in, with a star import of an installed module after it (`from common import *` then `from invoke import *`). One such file fails the whole command. The fix in each is in the file (import the name by name: `from barca import asset` below the star import, `from fabric.api import task`), or leave the file out of the walk with `[discovery] exclude = ["leaf.py"]` in `barca.toml`; naming the file still reads it. A walk still does not read a file whose star imports reach no project module with such a line, nor one with no decorator line and no `group` (`barca docs discovery`, `barca docs assets`).
- **A decorator or helper that only star imports can bind is reported when a star import of an installed or missing module stands beside the project module's, or the star import is inside a block (#1374).** A file barca reads with `from os.path import *` (or a module that does not exist) beside the star import of a project module barca does not read listed no nodes, exit 0 and nothing on stderr, because a module outside the project may bind anything; so did a file whose star import of a module that binds barca's name is inside a `try` or an `if`. Each is now the exit 2 above, naming every such star import: `... only its star imports can bind it, and barca cannot tell what they bind: `from os.path import *` (line 1): it is not a module of this project (an installed or a missing one); `from b import *` (line 2): b.py (line 3) uses `globals``. **Such a file now stops** where it listed no nodes. Star imports of installed or missing modules alone change nothing: a file with `from invoke import *` or `from fabric.api import *` and a bare `@task`, `from celery import *` and `group(...)`, `from dagster import *` and `@sensor`, or an installed library's `parallel(...)` in a node's body is read exactly as on 0.63.9 (the name is that library's; 22 such layouts give byte-identical `barca list --json` and `barca plan` output, walked and named).
- **Cancelling a run of `barca serve` no longer stops a step another run is waiting for (#654).** Runs of one server compute a matching asset step once (same node, partition key and run hash), and the run that reaches it second waits for the first. Until now, cancelling the first run (`barca cancel`, or its run timeout) stopped the step, and the waiting run executed it again from the start. A cancelled run now goes on with the steps another run is waiting for, and with nothing else: its other workers are stopped at once and none of its own steps starts. When the step finishes it is recorded, the waiting runs take it as `cached`, and the cancelled run ends `cancelled`. The step is stopped when nobody waits for it any more (the waiting runs were cancelled or ended, or the server stops). So a cancel no longer frees the run's place at once when another run is waiting for one of its steps: until the kept step ends (at most its own timeout) the cancelled run is still `running` in `barca queue` and holds its place under `--max-runs`, and cancelling it again changes nothing; to end it sooner, cancel the runs that wait for it. A step of the cancelled run that nobody waited for is stopped, and another run that wants it starts it as soon as its worker is gone, without waiting for the kept step. Not covered: only runs already waiting count, so a run that has not reached the step yet (submitted a moment before the cancel, or waiting for the shared `--capacity`) does not keep it going and computes it again, and a step stopped in `parallel()` is still executed again by the waiting run. Sharing between a server's runs stays experimental (`barca docs serve-ops`, "Runs share the steps they have in common").
- **A run that takes pending uploads over late has the whole `transfer_timeout` for them (#1371).** With a server, a command that waits for results another run on the machine is uploading gives up when nothing was settled for `transfer_timeout`, and computes them. Since 0.63.8 another run taking the results over did not restart that limit, so the command had only what the first holder left of it: with `transfer_timeout` 10, a holder killed 7 s into the wait and a second waiting command whose upload of the result took 6 s, the first command gave up 3 s after the takeover and computed the result again. A change of holder now restarts the limit once for each awaited result; a second change of holder of the same result does not, so runs that take results over from each other cannot keep a command waiting without end, and after it the command can still give up while the result is being uploaded. The limit is now the command's: a wait that follows another (a third command claimed the result first) goes on with what is left of it, where it started again every time. No result was lost either way; the cost was a recompute.
- **`barca serve --watch` on macOS no longer dies at a low open file limit, and says which directories it does not watch (#1380).** A server exited on SIGSEGV or SIGBUS after its first load, with nothing on stderr, when the directories it followed needed more open files than its limit: with soft and hard limit both 256 (`ulimit -n 256`) from 24 followed directories about 13 levels deep, and with a soft limit of 256 and no hard limit (a process started by launchd; macOS raises that soft limit to 2560 when the first file-event stream starts) from about 200 such directories. With shallower paths it ran and did not watch 10 or 11 of 30 directories, also without a word. On macOS each watched directory holds a descriptor for itself and for each directory above it (17 at 14 levels), the file-watching library counts directories and not descriptors, and when macOS then makes no event stream the library (notify 9.0.0, and 9.0.1) frees the stream's memory twice. The server now raises its soft limit to the hard limit when `--watch` starts on macOS, 8192 at most (`[barca] watch: open file limit raised from 256 to 8192`; macOS adds 2304 of its own to that when the first file-event stream starts, so the server and the workers that inherit its limit end at 10496, against 2560 through 0.63.9), spends at most half the limit on watching and never asks for a directory whose descriptors do not fit. The directories that are not watched, on macOS for lack of descriptors and on any system because the watcher refused them (Linux: `fs.inotify.max_user_watches`), are named in one stderr line that is printed again only when they change: `[barca] watch: 25 of 32 directories are not watched: h14, h15, h16 and 22 more (...). Edits there are loaded within 5 s, or by the next request.` The configured files' directories are watched first. A server whose hard limit is 256 too stays up with 7 of 32 such directories watched. On Linux, a server at the inotify watch limit printed nothing either and now prints that line; one that cannot make a watcher at all (`fs.inotify.max_user_instances`) still prints `[barca] watch disabled: ...`, now with what that means. Not fixed: the library's fault itself, which a stream refused for another reason would still reach.
- **`barca serve --watch` loads a change that no file event reported within about five seconds, and `GET /health` says how much it watches (#1362).** The watcher loaded for the file events it was given and for nothing else, so a change with no event waited for the next request that read the graph: with only `GET /health` asked, the schedule and `graph_stale` stayed as they were. That happens on macOS while the machine is very busy (it drops file events without a word: at a load average of 25 to 60 a second listener beside the server missed the same edits; at 25 and below neither missed any in 75 runs), in a directory that is not watched for lack of open files or inotify watches, and for a followed directory that is a symlink pointed at another directory, which was listed as not noticed. The watcher now also looks at the files of the loaded graph every five seconds (one `stat` each, nothing read) and loads when one changed; the symlink case was never loaded before (30 s waited) and is after 0.4 to 4.7 s now (8 runs). It looks at once when the system says events were lost (a full event queue on macOS, `fs.inotify.max_queued_events` on Linux), a notice it used to ignore. Idle cost with 200 followed directories on macOS: 0.27 s of CPU in five idle minutes (0.09% of one core) against 0.12 s without the look, about 2.5 ms a look, and 27 MB resident either way. After a load that fails outright it does not look again by itself. `GET /health` has `watch: {"directories": 32, "unwatched": 25}` under `--watch` (experimental; absent without a watcher): the directories the watcher needs and how many of them it does not watch, which only a stderr line said before; that line now ends `Edits there are loaded within 5 s, or by the next request.` Not covered: a server that could not make a watcher at all (`[barca] watch disabled: ...`) still loads on requests only, and filesystems that report no events (a network mount, a directory shared into a container) were not run. `barca docs discovery`.
- **A scheduler whose read of the jobs fails keeps its jobs and reads again (#1362).** A failed read emptied the schedule and counted as final. Without `--watch`, a server whose startup load was of files that were changing, and whose read five seconds later failed, scheduled nothing until it was restarted. The scheduler keeps the jobs it has, prints the failure once for as long as it stays the same and reads again every five seconds until a load succeeds; a server whose first load fails no longer goes idle.
- **`--partition` on a target below a fan-in computes the fan-in whole and then the selected keys, instead of refusing (#1390).** `barca get item --partition k=a`, where `item` reads a node that is below a `collect()` fan-in, was a usage error ("'item' depends on '...', which --partition skips, so it cannot be computed for a selection of keys"), which left building every key as the only way to get one. A target with a selected dimension now computes its selected keys, and what they read is brought up to date as a full run would: a node read across keys (a fan-in, an input partitioned differently) runs on every key of what it reads, so those nodes and everything above them keep all their keys, and a node partitioned like its reader computes the selected keys only. No fan-in is computed from some of the keys it collects: it has the value and run hash of a full build, and no other key of the target runs. When everything outside the selection is cached the command needs no flag and runs the selected keys alone. When it would run steps outside the selection it is a usage error naming the new `--with-upstream` (experimental, `get` and `run`) and counting them, e.g. `would run 3 steps outside the selection (base: 2 keys; total)`; `--dry-run --with-upstream` lists them. The JSON result names the nodes computed whole in `partition_selection.upstream_nodes`, and stderr prints one note. Unchanged: with no target, fan-ins are skipped with the note as before (`--with-upstream` without a target is a usage error, since it would apply to nothing), and a fan-in (or an unpartitioned node below one) named as the target is still a usage error; beside a target that has selected keys, the refusal of such a target no longer says the selection skips a node that runs (`'report' has no selected keys and depends on 'summary', which this run computes only for the selected keys of another target`). Limits: the check is one dry-run prediction before the run starts; a step that cannot be decided before the run (keys from `partitions_from` a list that has not run, a sensor never read) counts as one that would run; a server request does not carry `--with-upstream` yet, so on a server an upstream that is not cached is the usage error and `--with-upstream --server` is refused on the client. A partitioned sensor above the fan-in needs the flag on every run: a sensor is polled each time, so its other keys are never cache hits. Not covered, and not new: two nodes with the same dimension but different keys count as read key for key, so a selected key its input lacks is still computed from the selected keys of that input only (#1403). `barca docs partitions`, "Selecting keys".
- **A partitioned step chained under one with another number of keys runs each key once, at every pool size (#1391).** With `detail(k, day)` the only consumer of `base(k)`, `barca get detail` ran every key of `detail` once for each chunk the keys of `base` are cut into, and the chunks follow the pool size: 3 keys by 2 days were 9 steps at `BARCA_POOL_SIZE=1`, 15 at 2 (each key of `detail` called twice) and 21 at 3; 8 keys at pool 8 were 136 steps for 24. Every execution of a key wrote the same run-hash path, so the last one won, which a function that is not deterministic shows. At pool 3 and above the run failed in nearly every attempt (8 of 8 on 0.63.9 here) with `worker for detail[day=d2,k=c] exited with code 0`: a worker handed the same key twice in one batch reports two results under one step id, the coordinator's record of the batch refuses the second as a conflict and drops the worker, and the step it held is reported as a worker that exited. The planner copied a chained step whose key count differs from the first one's whole into every chunk; it now cuts each step of a chain into chunks by its own count, so a key is in exactly one. The same copying listed a key once per chunk in a dry run (`will_run_keys`) and counted it twice in `partition_selection.nodes[].selected` where `--partition` narrowed one node of a chain and not the one above it: `get join --partition k=k0 --with-upstream --dry-run` over 8 keys at pool 8 predicted 18 steps for the 11 that ran, and now predicts 11. Planning a 50,000-key chain of two steps with the same keys is unchanged (the dry run: 1.00 s of CPU before and after, peak 32 MiB). A second run of such a pipeline, with everything cached, failed with exit 3 on 0.63.9 at any pool size; that is #1405, below.
- **A step that reads a node and a fan-in below that node is planned and run (#1404).** With `base(k)`, `total = collect(base)`, `by_other(other)` reading `total` and `outk(k)` reading both `collect(by_other)` and `base`, `barca get` planned no step: it exited 0 with `status: success`, `steps: []` and nothing computed, and `barca plan` printed `total_steps: 0`. `outk` is the only step reading `base` key for key, so the planner joined the two into one chain, and that chain then read `by_other`, which reads `total`, which reads the chain; the chains of such a cycle, and whatever reads them, were given no phase and left out of the plan without an error. A step is no longer chained to its input when it also reads, through a `collect()` or a `partitions_from`, another step computed from that input, and chains that would still depend on each other are planned node by node while every other chain is planned as before. The nine steps run once each, at every pool size. Two chains that read each other through fan-ins had the same cause: with `a(k)` then `b(k)` and `x(d)` then `y(d)`, where `b` also reads `collect(x)` and `y` also reads `collect(a)`, beside an unrelated `p(k)` then `q(k)`, 0.63.9 exited 0 having run the 6 steps of `p` and `q` out of 16 (and planned no step without them); all 16 run now. A step that collects a step of its own chain (`score(k)` reading `clean` and `collect(raw)` under `raw(k)` then `clean(k)`) keeps the plan it had.
- **A cached run of a partitioned step that reads a step partitioned otherwise succeeds (#1405).** With `detail(k, day)` reading `base(k)`, the first `barca get detail` succeeded and every later run of the project failed with exit 3, "cannot decide 'pipeline.py:detail': upstream 'pipeline.py:base' has no registered expanded steps", at every pool size. So did a run after editing `detail`, a run of `detail` after `barca get base`, and a reader on one other dimension (`detail(day)`) once it was edited. No key of such a reader is a key of `base`, so each reads the whole of `base`; with `base` proven fresh by the earlier run, the run loaded only the keys of `base` named like the reader's own (`base[day=d1,k=a]`), which do not exist. It loads every key of `base`: the second run executes nothing and exits 0.
- **`--partition` on a key its same-named input lacks computes it from the whole input, as a full run does (#1403).** With `first` on `a, b, c` and `second` on `a, b, c, x` reading it, `barca get second --partition k=a,x` narrowed `first` to `k=a` because the dimension names match, and `second[k=x]`, which reads every key of `first`, was computed from that key alone (exit 0, under a run hash of its own); `--partition k=x` ended with exit 3 (`the keys of ... were never prepared to run`). Whether a node is read key for key is now decided from the keys: an input that lacks a selected key keeps every key, like what a fan-in above the target collects (#1390), so its other keys are cache hits, or run with `--with-upstream`, or the command is the usage error that counts them, and the key has the value, run hash and artifact of a full run. Selections of keys the input has are narrowed as before. With no target, a node with such a key is skipped like a fan-in. An input whose keys are known only once a `partitions_from` list ran is read whole by a reader that does not take its keys from the same list, for any selection: such a command now needs the input cached or `--with-upstream` (`barca docs partitions`, "Selecting keys").
- **A key that reads its upstream whole is computed again when any key of that upstream changes (#1410).** A partitioned step that reads a partitioned input on the same dimension with other keys (`same` on `a, d` reading `up`, whose keys `a, b, c` come from a sensor) reads the whole input for a key the input lacks: `same[k=d]` is called with every key's value of `up`. When one key of `up` was computed again (`b` changed in the sensor's value), the run computed `up[k=b]` and nothing else: `same[k=d]` stayed cached with the list of the old values, where a run from nothing gives the new list. The same happened when `up` gained or lost a key, with `batch=`, and with a reader that takes its keys from another source. The run reused its record of what was fresh (the freshness proof) for `same` and passed down only the changed keys of `up`, none of which `same` has. It now decides every key of the reader that the input lacks whenever any key of the input changed, was added or was removed; a key that reads its own key of the input is decided only when that key changed, so steps with the same keys cost what they did (a 50,000-key chain's unchanged run and one-key update measure the same coordinator CPU and memory). `--dry-run --poll-sensors`, `barca status` and `--refresh 'up[k=b]'` already decided such a key through the cache and were right; the run now agrees with them. It is in 0.63.9 and earlier. **Upgrade note.** The first run after the upgrade decides every step through the cache once (proofs recorded by earlier releases are not read), which recomputes a key left stale this way: nothing to do. Also fixed, and not repaired by that run: when the keys of `up` come from a source that returns a dict and a run found only keys removed from it, `up` was decided as an asset with no key, so what read it whole in that run (a `collect(up)` too) was recorded under the run hash of an empty `up`; a second removal in a row was served the result of the first (`[10, 20]` after `c` and then `b` were removed from `a, b, c`), and such a result is still served when `up` later has no key at all. **If keys were ever removed from such a source, run `barca get <reader> <file> --refresh <reader>` once for each step that reads the asset whole** (a `collect()`, or a step with keys the asset lacks).
- **`collect(upstream)` is the list of every key's value for a reader partitioned like `upstream` too (#1411).** `score(k)` with `inputs={"allraw": collect(raw)}` and the keys of `raw` was called with its own key's value (`a:97`), not the list (`a:[97, 98, 99]`) the manual describes and that an unpartitioned reader or a reader on another dimension receives. A reader with some of the upstream's keys got its own value for the keys the two share and the list for the others; `inputs={"own": raw, "allraw": collect(raw)}` got the key's value twice; and a `batch=` reader got a dict of the call's keys. The run hash of such a key covered its own key of `raw` alone, so a change, a `--refresh` or a new key of `raw` left the other keys of the reader cached. Every reader now receives the list, sorted by key as text, at every pool size and whether `raw` ran in the run or was cached; each key's run hash covers every key of `raw`, and `--dry-run`, `barca status` and a run that changes one key agree that every key of the reader runs. `--partition` on such a reader needs every key of `raw` (cached, or `--with-upstream`, or a usage error that counts the steps), as for any target that reads a fan-in. **Upgrade: this changes the results of every partitioned step (asset or task) whose `inputs=` has `collect(upstream)` of a step partitioned on the same dimensions, for each key the two share. The first run after the upgrade computes every key of those steps again, once (their run hashes change, also for a key the upstream lacks, whose result does not), and then what reads them; nothing has to be refreshed by hand, and no other step's run hash changes. A step that relied on receiving its own key's value reads it with a plain key-for-key input, `inputs={"x": raw}`, in place of `collect(raw)`. Each key of such a reader now loads every value of the upstream, N x N values for N keys on both sides: a cold run of 1,000 keys took 28 s where the key-for-key pipeline took 1.3 s, 3,000 keys took 217 s, and 10,000 keys had computed 1,507 of them after 8 minutes (10 s key for key); `barca docs partitions` has the alternative for large key counts.**
- **`barca get -o url` beside the run that computed its target no longer waits for that run's other uploads, and with a server no longer computes the target again (#1364).** A step is recorded when it is computed, and its run holds the upload until the store confirms it. `get -o url` of that step signs only an object the store holds, so it waits for that run's upload and uploads nothing itself. That run sent its own uploads in the order queued and moved ahead only the ones it had taken from earlier runs, so the command waited for everything queued before the step: with a run that had computed `total` behind 320 results of its own and a store that took 2 s an upload, `get total -o url` printed the link after 10.1 s, when none of that run's uploads was left. The run now looks for awaited uploads whenever the store has not answered for all of its uploads (twice a second, one read of the metadata database; a run with nothing to upload reads nothing), and its transfer helper sends an awaited upload next whichever run computed it: the same command prints the link after 3.2 to 3.4 s, with 191 of the 321 results still to upload, and each object is uploaded once. With a server configured the command then computed `total` again and uploaded a second copy to the location the run had just filled, because a run's results reach the server when it ends; it now signs the object from this machine's record of the result it waited for, and runs no step. Unchanged: when the run that holds the upload is killed, the command takes the result over, uploads it and prints the link; a holding run of an earlier release does not move the upload, and the command waits for that run's queue as before, exit 0; when the holding run settles nothing for `transfer_timeout` the command stops waiting, exit 3 without a server (`the result of <node> is not in the store yet`) and, with a server, the result computed again. Not covered: an upload of a step the holding run computed that fails stays that run's until it ends (one it took from an earlier run is given back at once); a result the holding run computed again while it was awaited goes in its turn; and with a server, a result whose upload a run still going had finished before the command started is computed again. The transfer helper's `first` request now names store locations (`remotes`) instead of request ids; the form with ids was in no release. `barca docs remote`, "When an upload fails after the steps succeeded".

### Documentation

- `barca docs backup` says what a backup in the store without its sidecar is (an upload killed between the database and the sidecar): listed with no digest, a whole copy still restores with `--from` after the usual check, changed pages are refused. The test that kills a backup at each point expected every such backup to be refused and failed when the kill landed there (#1383).

## 0.63.9 (2026-12-24)

### Bug Fixes

- **A killed barca stops its workers (#1352).** A `barca get`, `barca run` or `barca serve` that was killed outright (`kill -9`, the OOM killer, a supervisor's grace period running out) left its workers running: a worker went on with its step until the step returned, a process the step had started went on after that, a worker frozen while its `parallel()` branches ran stayed frozen, and a run of the same node on the next server, or on a second server that took the environment over, executed beside it (a 25 s task: the two overlapped for 20 s). A barca process that runs steps now has a guard, one child process (`barca __worker-guard` in `ps`) that holds a pipe whose other end only barca has and is told the process group of every worker. When barca is gone the pipe ends and the guard stops those groups as barca's own stop does (SIGCONT, SIGTERM, and SIGKILL 0.2 s later), then exits. From `kill -9` to the worker and a child of its step being gone: 2 ms median (54 ms at most) on macOS and 4 ms (5 ms) on Linux for a `barca run`, 2 ms (6 ms) and 4 ms (10 ms) for a server. There is one guard per barca process, started half a second after its first worker: a command that is over by then starts none, and `benchmarks/trivial` takes the CPU time it took (400 paired runs on macOS and 500 on Linux against 0.63.7: +0.1 ms, 95% interval -0.7 to +0.9, on macOS; -0.2 ms, -0.4 to +0.1, on Linux), while a run that lasts longer pays for the guard once: 2 to 13 ms of CPU on Linux and 5 to 9 ms on macOS over two sets of measurements, and about 5 ms of wall time on Linux. Barca ends its guard and waits for it when it exits, so nothing is left behind, also where process 1 does not reap: a server started as process 1 of a container had no zombie and one guard after 200 runs. Ctrl-C, SIGTERM and a normal end are unchanged. Limits: a barca killed within half a second of starting its first worker has no guard yet; a process a step started in a session or process group of its own is not reached; with its guard killed a barca is unguarded until it starts its next worker; a guard that is itself stopped (SIGSTOP, a debugger) when barca is killed acts when it is continued, and signals whatever process group then has a worker's id; a step is interrupted with no chance to clean up; the guard acts once the system has closed the dead barca's files, which waits for a thread that is in the middle of a write to disk (6 of 180 kills on Docker Desktop's disk took up to 3.6 s); and nothing holds a later run of the same node back until the killed run's processes are gone, the guard is only much faster than a restart or a takeover. `barca docs layout`, "While a run is going, and after one is killed"; `barca docs serve-ops`.

## 0.63.8 (2026-12-24)

### Bug Fixes

- **A run posted to a server in several requests is checked as one run, resumed where it stopped, and no longer read whole into memory (#1357).** Follow-ups to the posts in parts of 0.63.5 (#1343). `barca get --refresh-all` over about 70,000 keys failed with a plain-text `413` from `POST /ledger/refresh`: the client now names the step ids in several requests (at most 20,000 ids and 1,000,000 bytes each), and a body over the route's 2 MiB is answered with the error envelope. The requests of a run are numbered (`"part"`), and the server refuses the last one (`409`, `reason: "ledger_parts_missing"`) unless it holds every request before it; it also refuses (`409`) a request that names a step its run already recorded with another outcome, run hash or digest (until the run is recorded: a request for a recorded run that names only its steps is answered `201` and records nothing, whatever it says of them), and a request for a run that is already recorded when it names a step that is not the run's. A `"part"` of 0 or above 1,000,000 is a usage error (`400`) decided before the database is read, and the `409` for missing requests names the lowest five and counts the rest, so what the server does for a request does not grow with the number a client names. Before, the first recorded a run with a fraction of its steps, the second kept the earlier row and answered `201`, and the third answered `201` and recorded nothing. `GET /assets/{name}` no longer lists among `recent_runs`, or counts in `total_runs`, step rows under the id of a run that is still being posted, which `GET /runs/{id}` answers `404` to. The server finds a posted run by its client run id through an index (`idx_runs_client`, built when an older database is opened) instead of scanning `runs`. On the posting machine, a run that needs several requests is kept in `ledger_posts` as the run and where its step rows are (under 1 KB, whatever its size) and its rows are read from the database a request at a time: a command that computed and posted a 50,000-step run peaked at 349 MiB resident against 480 MiB with 0.63.7 (316 MiB for the same run with `--local`). A post that failed part way is taken up at the request that failed; the requests the server acknowledged are not sent again by every command. Limits: a client of 0.63.7 or earlier does not number its requests, so the server cannot count them and records such a run from the requests that arrived, as before; the server cannot tell an object that will never arrive from one that has not arrived yet, so a post whose object stays missing still waits `unsynced`, and each command sends the one request that is refused; a client that never sends its last request leaves its verified results in the ledger under a run id that names no run, and nothing removes them; `barca status` and a run that first uploads the results of a waiting post still read every step row of that post; after a downgrade to 0.63.7 or earlier a waiting post of the new form is skipped until the next upgrade; the 0.63.7 client skips it with no warning and its `barca status` reports `unsynced: 0`, until the client is upgraded again. See `barca docs server-mode`, "A run in several requests".
- **`barca serve --watch` loads again while a file keeps changing, watches a directory that is deleted and made again, and gives up the directories it no longer reads (#1362).** Since 0.63.7 the watcher follows the files the graph was read from. Defects in that: while such a file was rewritten and each load saw it change, the watcher waited for 250 ms without a write before it loaded, and did not load while every gap between writes stayed shorter than that. With only `GET /health` asked and a file rewritten every 100 ms, a change to another file was reported after 26 s and 33 s in two runs and not within 40 s in others; the watcher now waits one second at most (about 9 s in the same runs, with a load of 2 s). The set of watched directories only grew: a directory no file was read from any more stayed watched, on macOS with an open file descriptor for itself and each directory above it (16,246 descriptors for 120 helper packages eight directories deep, still held once the imports were removed; 46 now). A directory that was deleted, renamed away or not there at the last load was not noticed by the watcher: on macOS `rm -r` of one was often reported as the removal of the directory alone, which the watcher ignored, and on Linux a directory made again under the same name was not watched again. The watcher now loads when a directory the graph was read from, or one above it, is made, deleted or renamed, watches the nearest existing directory above a missing one (up to the project root; wherever it is for the directory of a file the server was started with, so `barca serve ../ext/base.py --watch` sees that directory deleted and made again), and after every load asks for each directory again. An edit made between a load and the moment the watcher watched the directories that load first read had no event and was not loaded until a request or another event (1 run in 30 on Linux, 1 in 52 on macOS); the watcher now looks at the graph's files once their directories are watched. A request's load that ended while the watcher was at work on its own was not followed until the next load. Requests loaded for themselves throughout, so answers were right in each case. A request that need not load now asks for the state of each file once and not two or three times: at 200 files on macOS, `GET /assets` 1.6 to 1.2 ms and `GET /health` 0.56 to 0.39 ms. Not fixed: on macOS at a low file descriptor limit (`ulimit -n 256`) the watcher stops watching some directories without a message, and with a few dozen followed directories many levels deep the server exits on a signal (#1380); a followed directory that is a symlink pointed at another directory later is noticed by the next request only. `barca docs discovery`.
- **A server that takes a project's run queue over leaves the runs of the other servers still running, opens the project socket and keeps the pause; a deleted `serve.lock` hands nothing over (#1358).** Two writing servers on one project remain unsupported (each schedules and queues on its own); this is what the takeover of 0.63.6 did around them. (1) A queue row did not say which server accepted it, so a server that took `.barca/serve.lock` took every row but its own: with three servers, the one that took over from a killed holder recorded the third server's executing run `interrupted` and started its queued run, which then ran on both. Every writing server now holds a lock of its own for its lifetime (`.barca/servers/<pid>.<ms>.lock`) and a queue row names its server; a server that reconciles the queue, as it starts or when it takes over, leaves the rows of a server whose lock is held and takes the others once (a row two servers try for goes to one). The server that acts as the holder looks at the other servers' files every 2 seconds and reconciles again when one is gone, so the runs of a server killed beside the holder no longer wait for the next server start: the holder records the executing one `interrupted` and starts the queued ones, with the lines of a startup. A row written by 0.63.7 or earlier names no server and is taken as before, which includes the rows of a 0.63.7 server still running beside newer ones (its queued run can start twice): upgrade a project's servers together. `barca gc` counts `.barca/servers/` as metadata, like `serve.lock`. (2) Deleting `serve.lock` while its holder ran made the waiting server create the file again, take it and take the live holder's queue. A server that has the lock while a live server still says it holds the environment now prints `[barca] warning: .barca/serve.lock was removed or replaced while the server that held it is still running (...)` once and waits for that server; a server started after the deletion does the same and leaves the holder's socket alone. Both servers must be on this version for that. A lock that cannot be opened while a server waits for it is now reported, once: `[barca] warning: could not take .barca/serve.lock (...) while waiting for the server that holds it`. (3) After a takeover the project had no socket, so `barca queue`, `barca queue pause` and `barca cancel` in the project exited 2 and `barca run` ran locally beside the server. The server that takes over opens `.barca/serve.sock` and prints its `[barca] project socket` line; for up to 2 seconds between the holder's exit and the takeover there is none. (4) The queue's pause is one recorded value and each server kept a copy that could disagree with it: a server started beside a paused holder ran its own runs, and a takeover replaced the survivor's pause with the recorded one. Every writing server now reads the recorded value as it starts, before it serves `POST /queue/pause` or `/queue/resume`, and every 2 seconds while another writing server runs on the project, so `barca queue pause` on either server pauses both, the other up to 2 seconds later (a run of its own can start in that time). A server alone does not poll. Limits: when a server's `servers/` file is deleted while it runs, its rows are judged by its pid on the same host (a pid in use by another process reads as alive and the rows wait) and count as a dead server's on another host. `barca docs serve-ops`.
- **Two commands no longer wait for each other over pending uploads, and the wait for another run's uploads ends when that run stops uploading (#1364).** With a server configured, a command that needs a pending result another run on the machine holds waits for that run's upload of it. Two things about that wait are fixed. (1) A command takes the pending results it uploads beside its steps only when nothing it needs is held by another run, but when a run ended between that claim and the command's next look at what earlier runs left, it then waited while it kept them, and two commands in that state each held what the other needed: both waited for the whole `transfer_timeout` and both computed their nodes again. (Reproduced only with each command stopped before and after that claim while two other runs ended with their uploads refused: both printed `still waiting for pending uploads` for 8 s, the `transfer_timeout` of that run, and each ran its step.) The command now gives those results back before it waits, as they were and with no attempt counted, and the next claim takes them: in the same run the first command to look uploaded them 0.2 s after both were let go and neither ran a step. (2) The wait gives up after `transfer_timeout` without progress, and anything that changed the number of results held on the machine restarted that limit: an upload of a run that holds none of the awaited results, a step such a run or the holder computed, another run taking the awaited results over. So a command went on waiting for a run that uploaded nothing while other runs came and went (with a second run recording and settling a result of its own every 0.3 s and `transfer_timeout` 1, the wait was still going after 6 s; it now ends after 1 s). The limit now restarts only when an awaited result is settled or the run that holds them settles another result it held (they may be behind it in that run's queue). Also run for the first time, and now documented: `get -o url` with a server configured beside a run that holds the result's upload. It waits for that run and prints the link without running a step; when that run settles nothing for `transfer_timeout` it does not exit 3 as it does without a server: the server does not have the result, so the command computes it again, uploads that copy and prints its link, and the other run keeps the earlier copy's upload pending with its `was computed again by another run` warning. Not changed: a command still waits as long as the holding run's backlog when the results it needs are late in that run's queue, and `get -o url` still waits for the holding run where 0.63.6 uploaded the result itself. `barca docs remote`, "When an upload fails after the steps succeeded".
- **A star-imported module that reaches `builtins` or `sys` under another name is no longer read as if it bound nothing (#1363).** A pipeline file with `from shared import *` below its import from barca listed its nodes when `shared` rebound a barca name through `import builtins as b; b.eval(...)`, `B = builtins`, `getattr(builtins, "exec")`, `__import__("builtins")`, `importlib.import_module("builtins")`, `s = sys`, `from os import sys as s`, `os.sys.modules` or `importlib.import_module(__name__)`, although Python had the name rebound. Such a module is now one barca does not read, like one that uses `eval` or `sys.modules` by name: a use of a barca name below the star import is the error that names the module's file, the construct and its line (exit 2). **This stops a project that loaded on 0.63.7 when the star-imported module binds `sys` or `builtins` to another name, even if it never rebinds anything**: `def f(s=sys)`, `mods = {"sys": sys}` and `y = x or sys` in `shared` are each exit 2 for a file that uses a barca name below `from shared import *`, because barca does not follow the name. The fix is one line: move the star import above the import from barca in that file (or import the names it uses from `shared` by name, or write `sys.<name>` where `shared` uses it). Only these forms are refused: the module (a name an import in `shared` binds to `builtins` or `sys`, or `sys` on `os` / `importlib`, `os.path` or `importlib.util`) followed by `.eval` / `.modules`; bound to another name (an assignment or a walrus, alone or in a list, tuple, set, dict, conditional or `or` / `and` expression, what a `for` iterates over, a parameter default, `with nullcontext(sys) as s`, a `match sys:` with a case that captures); fetched from with `getattr` and a literal such as `"exec"` or `"modules"`; or imported dynamically by a literal `"builtins"` / `"sys"` (also as `package=`) or by `__name__`. A module that loaded on 0.63.7 and does none of that loads as before: `sys.<name>` and `builtins.<name>`, `getattr(sys, "frozen", False)`, `hasattr(sys, "ps1")`, `getattr(builtins, "__import__")`, an attribute taken at once from a literal dynamic import of either (`__import__("sys").stdout.write(...)`, `importlib.import_module("sys").platform`; not `.modules`, `.eval` or `.exec`), the module passed as an argument or compared (`mock.patch.object(sys, "argv", [])`, `type(sys)`, `if sys is not None`), a name or parameter `sys` that no import binds, `cfg.sys`, and a dynamic import of any other literal or of a name computed at run time (`importlib.import_module(f"plugins.{name}")`). Not found, and stated in `barca docs assets`: a dynamic import or `getattr` with a computed name, `load = importlib.import_module` then `load("sys")`, the module passed to a function that uses it, `[sys][0].modules`, a module that imports itself by name and sets an attribute, `getattr(os, "sys")` and other fetches by string, `logging.sys`, a function's `__globals__`, a frame's `f_globals`.
- **A file barca reads whose decorator only an unread star import can bind is an error instead of a file with no nodes (#1363).** A pipeline file that does not import from barca itself and gets `asset` or `task` through `from common import *`, named on the command line (`barca list a.py`, `barca plan a.py`, `barca get a.py`), listed no nodes, gave an empty plan and reported success with no steps, with exit 0 and no message, when `common` was a project module barca does not read (`globals()`, a star import of its own, a computed `__all__`, a syntax error). A node decorator (`@asset`, `@sensor`, `@task`) written with a name the file never binds is now an error (exit 2) that names the file and line, the star import, and the module's file, construct and line, and says to import the name from barca in the file below the star import. The error is for a file barca reads: one named on the command line, or one a walk keeps because it has a line of its own that starts `from barca` or `import barca`. Limit, unchanged from 0.63.7: a file whose only way to barca's names is a star import has no such line, so `barca list`, `barca list .`, `barca plan`, `barca status` and `barca serve` with no file do not read it, list none of its nodes and report nothing, exit 0, whether `common` is read or not (`barca docs discovery`; #1374). A file is read as before, without its decorated functions and without a message, when the module binds the name to something of its own at its top level or inside a `try`, an `if` or a `with` there (`def asset`, `from invoke import task`, `try: from invoke import task` / `except ImportError: task = None`), when the file also star-imports an installed or missing module, and when it has no such decorator. A helper taken from such a star import (`partitions`, `collect`, `parallel`) is still read as the module's own, as before: an asset with `partitions(...)` from it is planned as one step without its partitions (#1373).
- **Two star-import messages are corrected (#1363).** The refusal for an `__all__` that is not one literal list named the line of the first `__all__` in the text (a docstring or a comment) and now names the statement's; and for a barca name imported under an alias (`from barca import collect as c`) that the module binds, the error said the module binds `collect` and suggested `from barca import collect`, and now names `c` and suggests `from barca import collect as c`.

### Performance

- **Loading a project whose pipeline files import each other in a long chain no longer takes time that grows with the square of the number of files (#1346).** Every command that loads the project checks each pipeline file's imports of project modules (one name bound to two files, one file imported under two names, a module that does not parse). It followed those imports from each file anew, so with 500 files that each take an input from the asset of the file before, each file's check read the imports of every file before it: 125,000 module visits, each resolving a path and parsing a file. The files that share an import path now share one walk, and each module's imports are read once for them. `barca list` on such a chain (`benchmarks/file_chain`, release build, CPU time on a machine busy with other builds): 50 files 81 ms to 30 ms, 100 files 284 ms to 50 ms, 200 files 0.94 s to 85 ms, 500 files 9.8 s to 0.2 s (wall 13.5 s to 0.24 s), and 1,000 files now 0.4 s where 0.63.7 took 32 s. What is loaded is unchanged: `barca list --json`, `barca plan` and the run hashes in `barca status --json` are the same on 0.63.7 and this build for the chain at three sizes and 10 benchmark and example projects. Not changed: a project with conflicting imports, or with a module that does not parse while its modules import each other in a cycle, is still checked file by file, at the earlier cost; and the walk is shared only by files in one directory, so a chain with one pipeline file per directory still takes time that grows with the square of the number of files.

## 0.63.7 (2026-12-24)

### Bug Fixes

- **Results an earlier run could not upload no longer hold the next run's steps back (#1323).** With an artifact store, a run that found pending uploads on this machine uploaded them and waited for every one before it started a worker, with no limit and one line on stderr. On a server that held every run: 262 results (1.8 GB) over a 3 MB/s link kept a restarted server's requeued run `running` for 11 minutes with `capacity.in_use` 0 of 8, and the scheduled ticks of that time were skipped. The run now takes those results and uploads them while its steps execute: `[barca] uploading 262 pending results to <store> from an earlier run (1.8 GB), beside this run's steps`. With 21 pending results and a store that answers after 20 s, the first step of a `barca get` started after 0.1 s where it started after 20.1 s (`timings.start_seconds` 0.07, was 20.0). What waits is the end of that run, with its own uploads, and it says for what: `[barca] uploading 264 artifacts to <store> (timeout 600s per attempt), 262 of them from an earlier run; waiting for confirmation of 201 (1.4 GB)`, then the `still waiting for artifact uploads` line on the progress interval. The run that takes them holds each until the store has answered for it or the run ends, so a second command on the machine, or a second run of the server, does not upload the same pending result; if it is cancelled the unconfirmed ones stay pending and it says how many, and if it is killed the next command takes them. A run whose step failed exits 1 without waiting for them: it waits for its own uploads and leaves the earlier results the store has not answered for pending, with the same warning. If another run computes a result again (a `--refresh`) while the first uploads the pending copy of it, the two upload to one store location at once and the earlier bytes can land last: the first run then does not count that result as uploaded, warns (`... was computed again by another run while this one uploaded the earlier copy ...`) and keeps the upload pending, `barca status` shows the node `unsynced`, and the next command that opens the store uploads the current file. Large ones go at most half of `transfer_concurrency` at a time in a queue of their own in the transfer helper, so they are never ahead of a fetch a step waits for; small ones (up to 8 MiB) share the run's small-upload queue in arrival order. Two uploads to one store location by one run are sent one after the other. Two commands still upload first, the objects they need and no others, and now print `[barca] still waiting for pending uploads ...` on the progress interval: `barca get -o url` the pending results of the node it returns, before its steps (it takes no other pending result: the rest stay pending for the next command), and a `get` or `run` with a server configured the pending results it needs for its cache hits, because the server's ledger decides them and reports a result only once it is in the store and its run is recorded on the server: those of the nodes it plans, and every pending result of an earlier run that has a result of a node it plans, since that run is recorded only when none of its results is pending (the rest go beside its steps, and the runs they held are posted when it ends). With a server such a command computes nothing that it would not have computed when every pending result was uploaded first. When another run alive on this machine holds results it needs, the command waits for that run's upload of them and of no other (`[barca] waiting for pending uploads to <store>: 3 pending results this run needs, held by run <id> on this machine, which has 304 left to upload`), and its steps are then hits. Commands started at the same moment do not each find the results free: taking them and seeing who holds them is one step, so one takes them and the others wait. The wait can last as long as that run's backlog (it uploads in the order it took them; the line says how many it still holds). A result whose upload fails in the run that took it is given back at once, not when that run ends, and the waiting command uploads it; it also takes them over if that run dies, and after `transfer_timeout` with nothing settled by that run it warns and computes them. A post held for its uploads no longer names a copy the store will not hold: a result a later run on the machine computed again with other bytes is taken out of it (`[barca] run <id>: pipeline.py:noisy left out of its post to the server: ...`; the server refused such a post on every later command), and a `--refresh` takes the earlier pending result out of its held post before the server is told of the refresh. `get -o url` of a result whose pending upload a run still alive on this machine holds waits for that run's upload of it, with a server or without, and then signs it (0.63.6 uploaded the result itself, beside that run, and signed it); when that run settles nothing for `transfer_timeout` it is exit 3 naming that run and saying to retry when it has ended. A command that waits for another run holds nothing it is not uploading: it takes the results it uploads beside its steps after the wait, so two commands do not each hold a result the other waits for (except when a run ends between that claim and the read after it: then the two can wait for each other until `transfer_timeout`), and its `still waiting` line names the run that holds the results now. The dry run's line reads `N pending uploads from an earlier run, uploaded beside the run` (`uploaded before the run's steps` for `get -o url`), and counts the ones the run would take: none that a live run holds. The JSON line of a `get` or `run` whose step failed has the `uploads` object when the run leaves results pending. The end-of-run line reads `; all confirmed` when the store has answered for every upload and none failed, and `; all answered, <n> failed` when some did (it read `waiting for confirmation of 0 (0 B)`). A run's `<n> pending results still not uploaded` counts the ones still pending that no other run has taken. A pending upload's `attempts` counts one per upload answered or abandoned, and the end-of-run line's `waiting for confirmation of <n> (<size>)` gives the count and size of the same uploads (it read `0 (28 B)` when every upload had failed). Limits: the end of a run that took a backlog and whose steps succeeded waits until the store has answered for all of it (each attempt within `transfer_timeout`, the whole wait unbounded), so that run stays `running` and a scheduled tick of a node it covers is skipped until then; nothing uploads pending results while no command or run opens the store, and a `get` a server answers from cache opens none; where two runs do upload to one location and the earlier bytes land last, another machine gets the earlier value with a warning until the next command on the first machine uploads the current file. `barca docs remote`, "When an upload fails after the steps succeeded"; `barca docs serve-ops`.
- **A server loads a file again when a file its load depended on appears or changes (#1334).** `barca serve` kept its graph while the files it was started with were unchanged. A file of `group(...)` declarations that named a member from a pipeline file added after the server started (`from pipeline.combos import combos`), or an asset that took an input from one, was reported once as `not loaded` and stayed so until a restart, because the server never read the new file; `barca get` through the server then failed where `--local` worked. The server now reads a pipeline file it was not started with for the nodes a loaded file takes as inputs or names in a group, as a one-shot command does for a file named alone, and keeps its graph only while every file it was loaded from is unchanged, including each path where a module was looked for and not found. The next request that reads the graph loads it again. Whether a file changed is read from its size, times and inode before the load read it and after, not from the clock, so a file dated in the future is not a changed file (`GET /state` still loads again on each request while a file its load read is dated ahead, as before). When a file changes, appears or is deleted while the graph is loading, the server loads once more before it answers; when files keep changing, the request is answered with the graph it has, which no route keeps and the scheduler does not keep its jobs from, so such files cost each request one load. With `--watch` those files are watched too, from the load that first reads them and under the name the filesystem has for them, so the schedule follows; a write to another file in their directories loads nothing. A node read this way is a node of the server's graph like any other: it is listed and its schedule or sensor runs, while the other nodes of its file are not loaded until a restart. A server follows only to files under its project root: an input or a member whose file is outside it (`asset_ref("../shared/x.py:up")`, an absolute path, a relative import that climbs above the root) is reported as not loaded, as before, and the message now says why; a one-shot command follows it, as before. A group file named alone (`barca list pipeline/groups.py --groups`) now brings its members' files along instead of stopping with exit 2. The message names the member as it is written, `unknown or ambiguous member combos (from pipeline.combos)`, where it printed `Imported { module: "pipeline.combos", name: "combos" }`. Unchanged: without `--watch` the schedule is the one loaded at startup. `barca docs discovery`, `barca docs groups`.
- **A pipeline file with `from module import *` below its import from barca keeps its nodes (#1345).** Such a file lost every decorated function without an error unless the module set a literal `__all__`: `barca get a.py` answered `no @asset, @sensor, or @task functions found`, or ran the other files without it. barca now reads the star import without running it when the module is a project module that never mentions `__all__` (its public top-level names) or sets it once to a literal list or tuple, and that uses no star import, namespace reflection (`globals`, `locals`, `vars`, `exec`, `eval`, `setattr`, `delattr`, `__dict__`, `__builtins__`), `sys.modules` or the string `"__all__"` itself (a method of another object named `eval` or `modules`, as in `model.eval()`, does not count); a function or group the module binds can be named as an input or group member, as if imported by name. A module that binds `asset`, `sensor` or `task` at its top level, outside any block (`def`, `class`, an assignment, an import), takes that name from barca, exactly as `from module import task` does; one that passes barca's own on, or does not bind it, leaves it barca's. Where the source does not say which, the load stops with exit 2 and an error naming the file, the decorator's line and the star import's line, instead of leaving the function out: a star import barca cannot read (a missing or installed module, a computed `__all__`, a module with its own star import), where for a project module the error also names the module's file, the construct and its line in it; a name the module only may bind (inside an `if`, a `try` or a loop, by a `global` in a function, or as a submodule of the package, `module/task.py`), where the error also names that line or file; and a star import inside a block of the file whose module binds the name. The same error covers every barca name the file uses where barca reads it, not only the node decorator: a helper in a decorator's arguments (`partitions(...)`, `collect(...)`, `Schedule(...)`, `Manual`), a decorator stacked on a node (`@sink`, `@unsafe`), a `group(...)` declaration and `parallel()` in a node's body. A file whose helper a star import may bind loaded on 0.63.6 and earlier where the module set a literal `__all__`, with the helper read as the module's (an asset without its partitions); it is now the error. **Two idioms that 0.63.6 and earlier answered by silently dropping the file's nodes now stop the load with exit 2** when the module cannot be read or binds a decorator's name: `try: from module import *` / `except ImportError: pass`, and `if TYPE_CHECKING: from module import *`. Import the name from barca again below the star import, or move the star import above the import from barca; a star import above it needs nothing, and a name the file uses in none of those places is not reported. **A file with no import from barca of its own now gets barca's names through a readable star import, so its nodes appear on upgrade**: with `from barca import asset` in `common.py`, the `@asset` functions of a file that has only `from common import *` listed no nodes on 0.63.6 and earlier and are nodes now, as in Python. An `inputs=` value `collect(upstream)` where the star import made `collect` the module's own says so and names the star import's line, instead of saying to write `collect(upstream)`. A star-imported module is read once per load for the pipeline files of one directory, however many of them import it. An input or group member the file does not define and no readable star import binds is an error that names the star imports that could supply it. `barca serve` loads a file again when a module read for one of its star imports changes. `barca docs assets`.

## 0.63.6 (2026-12-23)

### Bug Fixes

- **A `barca serve` started beside a live server on the same project no longer takes that
  server's run queue for a dead predecessor's (#1324).** A server reads the queue the
  metadata DB records when it starts: the queued runs are resumed and a run recorded as
  executing is ended `interrupted`. It did so whether or not the server that wrote the queue
  was still running, so a second server recorded the first one's executing run `interrupted`
  and started its queued runs a second time. The queue is now a predecessor's only when no
  server holds `.barca/serve.lock`; otherwise the new server resumes and interrupts nothing
  and prints `[barca] warning: another server holds this environment (...)`. It then tries
  for the lock every 2 seconds and, when the holder exits (drained or killed), takes it and
  does once what a server started at that moment does: the holder's executing run is recorded
  `interrupted`, its queued runs are resumed behind this server's own, and
  `[barca] the server that held this environment has exited; ...` is printed. Without that
  the queue of a holder that exited waited until some server was next started. A `--read-only`
  server holds the lock and no queue, so a writer started beside one resumes as before, and
  never takes the lock later. A `serve.lock` that cannot be opened or locked for another
  reason is now reported (`[barca] warning: could not take .barca/serve.lock (...)`); the
  queue is resumed as before. Two writing servers on one project remain unsupported, and a
  killed server's worker can still be executing a step when a new run of the same node starts
  (`barca docs serve-ops`). The restart after a
  killed server is unchanged and now tested with one run slot: the run that was executing is
  `interrupted`, the queued runs start in order, and each holds back its node's catch-up and
  ticks only until it has run. A resumed run that does not end still holds the runs queued
  behind it, as any run does with `--max-runs 1`.

## 0.63.5 (2026-12-23)

### Bug Fixes

- **A run or a plan too large for one request reaches the server's ledger (#1343).** With a
  server configured, `barca get` and `barca run` post a finished run to `POST /ledger/runs`
  and ask about a plan with `POST /ledger/lookup`, one request each, and the server reads a
  body of at most 2 MiB. A run of 3,000 to 5,000 steps, depending on the length of its node
  ids and store paths (2,919,188 bytes at 5,000 steps here), got `413`: the command exited 0
  with a warning that the server "could not be reached", the run
  stayed `unsynced`, every later command computed it again and failed the same way; at
  20,000 keys the lookup got `413` and the command ended with exit 3 before running anything.
  A client now sends a run as several requests of at most 1,000,000 bytes of step rows and 2,000 of them
  (`"partial": true` on all but the last) and a lookup as requests of at most 4,000 pairs.
  The server checks and records each request on its own: the results of an accepted request
  are in the ledger at once, the run row is written by the last request, a refused request
  records nothing of itself, and a request sent again adds nothing, so the next command
  repeats a run that failed part-way from its first request. A run of 50,000 steps is
  recorded (about 23 s for the report on a loaded laptop), and the server peaked at 81 MiB
  resident for 400,000 steps in 200 requests. The posting machine still holds the whole post
  in memory (about 3.3 KB a step). `GET /health` reports the limit as
  `capabilities.ledger_post_bytes`, and a `413` on these routes is now the error envelope.
  Compatibility: against a server of 0.63 or earlier a run that fits one request is sent as
  before and a larger one is not sent (the warning says to upgrade the server; the run waits
  `unsynced`); a client of 0.63 or earlier still gets `413` for a large run from any server,
  and sends it once it is upgraded. A `413` (also from a proxy) is named as such in the
  warning. The run id a server gives a posted run is now derived from the poster's run id.
  `barca docs server-mode`, "A run in several requests".

## 0.63.4 (2026-12-23)

### Bug Fixes

- **A key that a key list repeats is one key (#1342).** A `partitions_from` source that returned a list with a repeated key (`["b", "a", "b"]`), or a `partitions([...])` list that repeated one, kept the repeat in the key domain. A node without `batch=` ran the key once for each repeat and reported three keys where `barca status` counted two; a batched node below it did not return (`batch=3` over three keys), panicked (`key_prep.rs`, `coordinator/calls.rs`) or ended `success` with its keys unrun (`batch="all"`). The key is now read once, at its first position, by a run, `--dry-run`, `barca status`, the key views and a server alike; a number and its text are the same key. The source's own output is unchanged. Results recorded before the upgrade are served from cache: nothing is recomputed for the change. Until such a source is computed again, `barca get` still reports the count recorded with the repeats (`7 cached` where `barca status` and `--dry-run` say 4) for the nodes below it; `--refresh` of the source corrects it and reruns nothing below. Two waits that could not end now fail as internal errors (exit 3) instead: a run whose remaining steps nothing running can make ready, and a run that ends with keys it never prepared. `barca docs partitions`.
- **`sort_by=` sorts the table of a step without `batch=` (#1294).** A step that writes one
  file is stored in the order it returned its rows, and a DuckDB relation with no final
  `ORDER BY` returns them in an order that depends on its threads: the same code and inputs
  then give other bytes from run to run, so the artifact is uploaded again, sinks are
  rewritten and what reads a `cutoff=True` asset runs again for nothing. `sort_by=["col", ...]`
  was accepted on such a step and ignored. It now sorts the returned pandas, polars (LazyFrame
  too) or Arrow table or DuckDB relation by those columns, ascending with nulls last, before
  the artifact and its file sinks are written (a dataset sink, a path ending in `/`, is not
  written in that order); on a partitioned step without `batch=`, each key's table. A relation is sorted by DuckDB as it is written, within its memory limit: 2.5 million
  rows of 13 columns wrote in 0.4 s unsorted and 0.4 to 0.6 s sorted (peak 0.8 and 0.9 GiB),
  50 million in 5.1 s and 6.6 to 7.0 s (3.1 and 8.3 to 9.7 GiB; 1.3 and 2.8 to 3.0 GiB in 5.8
  and 9.4 to 17.8 s under `SET memory_limit='2GB'`). A list, a dict or any other value is not
  reordered, a column the table lacks fails the step, and the columns are the step's promise
  of a total order, as with `batch=`. **A step that declares no `sort_by=` is stored as
  before, in the order it returned: barca still does not sort by default** (a step that ends
  in `ORDER BY`, a top-N or a time series keeps its order). On upgrade nothing runs again and
  no cached result changes. A step that already declared `sort_by=` without `batch=` keeps its
  cached result and is stored sorted the next time it is computed: that one recompute warns
  that it produced different bytes, rewrites its sinks and uploads, and reruns what reads it
  if it is `cutoff=True`, once. `barca docs assets`, "Row order: `sort_by=`"; `barca docs
  artifacts` names row order and floating-point sums as the two usual causes of the
  different-bytes warning.

## 0.63.3 (2026-12-23)

### Bug Fixes

- **A run of a server that waits for a step another run is computing is given it only once that run's row for the step is recorded (#654).** Runs of one `barca serve` share the asset steps they have in flight. The waiting run was given the step when the computing run's worker reported it, before its row was in the metadata database: the waiting run could report the step `cached`, and compute what reads it, while no row recorded it, and a run that started in that moment found nothing cached and no claim and computed the step again. The claim is now held until the computing run's recorder has written the row (within about half a second of the worker's report), and a run that starts in between waits on it. A run cancelled after its worker reported a step records it as it ends and its waiters take it. A run that cannot record a step leaves it to a waiting run to compute: when its run ends, or once its writes have failed for 5 s (the time a connection waits for a locked database; not configurable), so two runs that each wait for a step the other reported end when no row can be written. A run whose step writes fail says so once on stderr, with the error, and once more when it releases steps other runs waited for. Still open: cancelling the run that is computing a shared step stops it, and the waiting run computes it again from the start. `barca docs serve-ops`, "Runs share the steps they have in common".

## 0.63.2 (2026-12-23)

### Performance

- **A partitioned node's key views and `barca sql` no longer hold every key while they are
  decided (#656, partial).** `barca status NODE --keys`, `--grid`, `--overview` and `--key`,
  the server's `GET /assets/{name}/partitions/grid`, `/keys`, `/overview` and `/key` (what
  the UI's page of a partitioned node reads) and the views of `barca sql` and
  `POST /sql/query` are handed every key of a node by the prediction, which kept each key's
  step, run hashes and cached output (1.9 to 3.4 KB a key) until it returned. It now decides
  the keys 4,096 at a time, as `barca status` does, and lists their ids afterwards; the
  answers are the same. With two chained assets of 200,000 keys each, an unpartitioned
  asset, a `collect()` and a task (release builds on one laptop):
  `barca status scored --overview --json` peaks at 339 to 359 MiB where it peaked at 799 to
  904 MiB, and holds 2 steps where it held 400,002; a server that has answered
  `GET /assets/scored/partitions/overview` peaks at 351 to 462 MiB where it peaked at 811 to
  964 MiB. The key views take more CPU for it (7.8 to 9.3 s of user time for the overview
  where it took 4.5 to 5.7 s) and, like a dry run, now write a scratch file under the temp
  directory (14 MB here) and fail with exit 3 when it has no room. What a key view keeps of each key (its state and latest attempt, across the
  node's chain) still grows with the keys. Also measured, and not changed: `barca status`,
  `--dry-run`, `GET /state` and `GET /nodes` hold no key in any case tried (as recorded,
  code edited, a failed key, a key added, after an unchanged run; with a `file://` store;
  against a server's ledger), and a new server's own peak at this size (346 to 415 MiB) is
  its first pass packing small results, not the prediction (29 to 52 MiB with
  `[cache] pack_small = false`). `benchmarks/RESULTS.md`, "Key views and the server's routes
  at 200,000 keys".

- The check of `.barca/`'s size after a command, and the pack pass after it, no longer hold
  every row of the metadata database (#655). Under the cache limit the first check of a day
  counts the rows 20,000 at a time, and a pack pass reads 16,384 rows of an asset's keys at a
  time. Measured on macOS arm64 with 4 workers: the peak of a first `barca get` went from 492
  to 365-393 MiB at 50,000 keys and from 1,401 to 811-900 MiB at 200,000, and that of the
  commands after it, once the results had settled and each packs for five seconds, from
  385-398 to 106-166 MiB at 200,000 keys. Memory during the run itself is unchanged and
  still grows with the keys. Each page of a pack pass closes its own pack files, so an
  asset read in several pages ends in more, smaller packs (34 where it was 26 for 100,000
  results), and a pass that finds nothing settled reads every page before it says so
  (about 1.1 s where it took 0.7 s for 100,000 rows).

## 0.63.1 (2026-12-09)

### Bug Fixes

- `barca.get()` and `barca.run()` with `server=` send `BARCA_SERVER_TOKEN` (or the URL's
  credentials) when they download the result. On a server with `--auth token` the step ran and
  the call then failed with 401.

## 0.63.0 (2026-12-08)

### Breaking

- Experimental `POST /dynamic` now puts the submitted graph into force and runs it, instead of
  only storing it. It answers 400 to a document the server cannot run: one on a server whose
  `barca.toml` lists no `[server] operations`, one calling anything but a listed file's public
  top-level functions, or one with sinks or a runtime other than `python`.

### Features

- Experimental: a graph submitted to `barca serve` joins the project's own nodes in one graph,
  so `barca.get("name", server=url)`, schedules, partitions, caching, history and the UI treat
  them alike. It survives restarts, an edited operation recomputes without a new submission, and
  a document with no nodes removes its graph. Documented in `barca docs graph` (#1304).

## 0.62.0 (2026-12-08)

### Features

- Link graph document contributions in a shared namespace and validate their combined DAG (#1316).

## 0.61.0 (2026-12-08)

### Features

- Submit versioned graph documents with `POST /dynamic` and retrieve their immutable revisions.

- Add a versioned graph document parser with named inputs, keyed partitions, batching,
  and validation against the shared DAG model (#1304).
- Plan or run an experimental local JSON graph with `barca graph`, using the same document
  from a file or stdin and selecting targets and partition keys on the command line (#1304).

## 0.60.0 (2026-12-07)

### Breaking

- **Store-backed environments now pack local copies by default (#1218).** The existing
  `pack_small = true` default also applies when an artifact store is configured. Set
  `[cache] pack_small = false` or `BARCA_CACHE_PACK_SMALL=0` to keep loose local files.
  Only confirmed local JSON and pickle copies are packed; pending uploads stay loose.
  Missing or damaged copies fall back to the store, and evicted copies are fetched loose.
  Restores do not reuse another directory's packs. Rows, backups, signed URLs and the
  server ledger keep naming one store object per result. Packs as store objects are
  deferred. `barca docs disk`, "With an artifact store".

### Bug Fixes

- Repeated aligned keys can no longer mark an entire upstream complete while another key
  still lacks a run hash. Each execution window looks up cache rows for its own keys (#655).

- Keep static and dynamic windowed inputs active until their final fragment finishes, so
  label batches with a size cap wait for the correct key prefix and regroup correctly after
  an input key fails. Propagate known failures through aligned inputs whose skipped items
  have not yet been collected, preserving healthy later keys. Failed and explicitly skipped
  executions also contribute to the reported maximum attempt count, including all-failed
  runs (#655, #1192).

### Performance

- Workers drop cached artifact values and keyed-source snapshots at 2 GB of resident memory.
  Local runs spill finished partition references after their readers finish and can stream
  those references from disk when reporting a target (#655).

- Skip returned-artifact recovery scans on local runs with no cached results. Checking
  whether a Manual node is stale copies only its direct inputs’ output revisions (#655).

- Summarize returned partition keys in one pass and skip building a second partition
  report when checking which returned artifacts need recovery (#655).

- Reserve count-batch call numbers once per node and register member IDs as each
  preparation window opens. Cached and blocked keys still take no place in the batch,
  and partial calls carry across windows in declared key order (#655).
- Keep one readiness entry per unresolved dependency and release it as soon as its
  readers can proceed. Refreshing an input visits only its remaining waiters (#655).
- Release scheduler call records once their last key leaves the coordinator, including
  calls divided for retry. Reuse completed execution-window slots while an earlier window is still running.
  Read sensor revisions directly from worker receipts during execution, avoiding a JSON
  copy of each completed artifact when checking downstream freshness (#655).

- **Partitioned sensors use prediction windows (#656).** Status and dry runs retain their
  revisions on disposable storage, including when `--poll-sensors` evaluates them. Polling
  stays after phase decisions, records nothing, and releases completed per-key scheduling
  estimates. Failed polls invalidate the whole sensor's predicted value; duplicate key
  positions share their successful polling result instead of reporting it missing. Output
  evidence preserves opaque partition IDs and revisions.

- **Partitioned cutoffs use prediction windows (#656).** Status and dry-run predictions
  retain output evidence on disposable disk and preserve exact cutoff tokens for aligned
  and collected readers. A cutoff predicted to run leaves its readers unknown; forced
  refreshes preserve key previews and change explanations.

- **Partitioned Manual assets use prediction windows (#656).** Status and dry-run predictions
  read prior output evidence for the current window and retain it on disposable disk.
  Aligned and collected readers preserve the existing output-sensitive hashes and explanations.

- Supported predictions with user pins now decide keys in windows, composing pin pruning with partition selections on disk while preserving counts, chunks, refresh errors and chosen materializations. Pin outputs leave memory after their chosen hashes and first artifact references are indexed; a needed missing pin remains an error. Request preparation, pruning and decisions share a disk-backed pin snapshot. When several partition sources are unavailable, the diagnostic consistently names the first missing dimension. Ordinary execution still retains expanded membership and decided pin outputs (#656, partial).
- Record finished partition scheduling estimates with progress and release their exact in-memory histories, while retaining active retry and sibling priors. Unwritten estimates still reach terminal persistence (#655).
- Avoid per-key readiness maps and copied key suffixes when an ordinary/count domain's inputs are already settled; consume its owned key locations through the same bounded preparation windows (#655).
- Limit ordinary and count-cut key-preparation fragments to one execution window while preserving complete fixed/label groups and count calls across fragments (#655). Full-domain registration and retained decisions remain unbounded.
- Prepare cold/new ordinary partitioned domains and full refreshes through those windows before cache decisions. Known ordinary freshness proofs keep the early sparse path; disjoint fragments preserve full-domain proof counts and count only their own cached keys (#655). Retained hashes and output references still grow with the domain.

- **Supported predictions decide expanded keys in windows (#656, partial).** `barca status` (and the server's `/state` and `/nodes`) after a code edit, a failed key or a change of the key set, in any project with an unpartitioned asset or a task, and every `barca get|run --dry-run` expanded each `partitions_from` node into its keys and kept about 2 to 3.4 KB for each while it ran. They now decide such a node 4,096 keys at a time and keep counts, the 20 least keys that would run and what changed for them; the JSON is the same. On one machine (release build, three runs each): at 200,000 keys an asset (400,000 partition keys) a `status` after a code edit goes from 735 MiB to 45 MiB and a dry run from 766-796 MiB to 75-77 MiB; with an unpartitioned asset, a `collect()` and a task at 100,000 keys an asset, `status` from 373 MiB and 2.3 s to 59 MiB and 1.2 s; on a generated project of 245,270 steps a dry run of one end output from 2.0-2.2 s and 295 MiB to 0.8 s and 55-60 MiB. Those measurements precede moving per-node run-hash digests to one anonymous scratch file with a shared 128 KiB read cache, and reading source artifacts one JSON entry at a time. Source keys and value digests now use a disposable SQLite index with one cached window per source; whole-reader hashes use bounded disk cursors with unchanged cache hashes and change explanations. Membership markers use paged anonymous bitmaps, and recovery enumerates their positions by window. Refreshes of whole assets or selected keys (including `--no-cascade` and `--refresh-all`) also use windows, with uniform forced roots retained once per node and per-key refresh and stale-cache evidence paged through the shared scratch file. Coordinate selectors are validated against the complete indexed source, preserving late-key matches and usage errors. Decision time and scratch space still grow with the keys. Polled sensor sources also use decision windows; a temporary replay retains their observations on disk so a prediction retry never evaluates them again. Compound source dimensions use an ordinal Cartesian view, keeping only dimension descriptors and current entries instead of expanding the product in memory. Literal partition products now remain ordinal ranges during prediction planning, preserving phase and chunk order without materializing the product. Repeated source and literal keys also stay in windows: objects retain the first position and last value, lists retain duplicate positions, and whole-input hashes keep one token per display id. Keys whose display ids parse as different coordinates also use indexed change explanations without retaining complete input hashes. Inputs with different partition domains also use disk-backed exact-id lookups and whole-input cursors, with missing-artifact recovery mapped by identity. Server-ledger predictions also load one answer window at a time, replaying earlier hits and misses from private disk. Partition selection also uses bounded axis projection and disk-backed sparse-tuple ordinals, preserving counts, skipped fan-ins, errors and chunk layout. Still holding every key: unsupported plan or decision shapes, the partitions grid, `barca sql`'s membership and cached-only value reads. `specs/behavior/performance.md`, "Predictions over many keys".

- Hash transient result receipts without cloning each receipt into a JSON tree and byte buffer (#655).

- Reduce duplicate per-key row evidence once the recorder owns it, and avoid loading every recorded row again at shutdown (#655). Output references and whole-domain decisions still grow with the domain; this is a bookkeeping reduction, not the completed cold-window bound.

## 0.59.0 (2026-12-06)

### Breaking

- Native Arrow/Polars batch results with string/integer dimensions now use their native Parquet writer; existing cached artifacts remain readable, but recomputed bytes and schema metadata can differ from DuckDB output.

- **Batched tables sort by partition key only (#1192).** New results no longer sort every
  value column or rewrite each key to impose that order. This matches individual partition
  execution. Row order can affect artifact bytes and content-based invalidation; use
  `sort_by=["column", ...]` to request a stable total order within each key. Existing cached
  artifacts remain readable.

- **`barca gc` packs small results by default (#1218).** `[cache] pack_small` is now `true`
  unless set: in a project with no artifact store and no server, `barca gc`, and the check
  after a `get` or `run` that computed something (and under `barca serve`) once an asset has
  1,000 of them recorded for a minute, moves the JSON and pickle results of a partitioned
  asset's keys that are at most 16 KiB into pack files (0.57.0 shipped this off by default).
  **To keep one file per result: `pack_small = false` under `[cache]` in `barca.toml`, or
  `BARCA_CACHE_PACK_SMALL=0`.** Nothing is computed again and every command reads a packed
  result; what changes is that a result's recorded place (`barca status`, `barca history`,
  `barca.materializations`, the server's `artifact_path`) can be
  `<pack>#<offset>+<length><ext>` instead of a file, and the path `barca get` prints for one
  is a copy under `.barca/sql-cache/unpacked/`. With a store or a server configured nothing
  is packed, as before. Going back: 0.57 and 0.58 read a packed project (seen with 0.57.0);
  0.56 and earlier compute packed results again and their `barca gc --max-size off` deletes
  the packs, and nothing unpacks, so set `pack_small = false` first in a project that may go
  back that far. Measured on 2 assets of 20,000 keys with a 20-byte result each (btrfs,
  NVMe): 40,000 files and 157 MB become 10 files and 6.1 MB in a `barca gc` of 5.0 s, with a
  cached `barca get` (0.1 s) and reading one value (0.06 s) unchanged; without `barca gc`,
  the first command that computes something a minute after such a run packs them and took
  3.1 s where it takes 0.85 s with packing off, once. Also fixed, found by running the test
  suite with the default on: with packing on (opted into on 0.57.0), `barca serve` started
  in a project with no metadata database left an empty one behind at startup and then
  refused every run with "the metadata DB ... is empty (0 bytes)".

- **A run excludes keys blocked by failed inputs from `steps[].partitions.total` (#1192).**
  Previously those keys were excluded only when the failure was known before the reader was
  prepared; failures discovered after loading the reader left them in the count. The count
  now follows the same rule in both cases. Consumers must allow it to be smaller than the
  declared partition domain after an upstream failure; it describes this run's report.

### Features

- **A dry run can evaluate sensors: `--dry-run --poll-sensors` (#1160, experimental).**
  `barca get|run --dry-run` still assumes recorded sensor values by default. The opt-in runs
  sensors on workers and predicts from their returned values, without computing assets or
  tasks. Sensor artifacts use a scratch directory; no observations, runs, logs, estimates,
  read stamps, transfers or backups are recorded, and `.barca` is left unchanged. A sensor's
  own side effects remain its own.
  Dry-run JSON gains `up_to_date` (also per target) and, when sensors exist, `sensors` with
  evaluated/recorded values, changes, failures, observation times and evaluation cost. A
  failed or timed-out sensor leaves its readers `unknown` with reason `sensor_failed`,
  including tasks and forced refreshes; the prediction is printed before exit 1. With a
  server, polling is a usage error (exit 2); the ordinary dry run reports recorded values.
  `barca status` has no polling flag. `barca docs refresh`, "Evaluating the sensors".

### Performance

- **Aligned readers prepare from their own settled keys (#1192).** Static, derived and
  inherited reader domains can start from the producer's first window, including readers of
  partitioned sensors and Manual/cutoff assets and ordinary chains below them. Count-cut
  calls consume actual cache misses in domain order across loads; fixed groups coalesce
  their selected members and retain one `all` call across windows. Strict ungrouped keys
  must prove cached or blocked before any reader call; label grouping validates every
  selected miss before any call, without waiting for unselected producer keys. Failed keys
  are excluded before calls form, including failures through folded intermediates. Open
  per-key preparation fragments are bounded by worker capacity. Whole-result reads retain
  their completeness checks: a `collect()` waits for all keys it reads and no unrelated
  step; `partitions_from(<partitioned step>)` inherits the domain and can read key for key.
  Missing-input recovery, cancellation, progress and artifact reuse retain their contracts.

- Split already grouped native batch tables into views sharing their value buffers; encode absent keys once per call.

## 0.58.1 (2026-12-06)

### Features

- **`barca sql -f queries.sql` runs a file of statements in one call, and a query that fails or
  lists the views no longer opens every file (#1220).** `-f` runs every statement of a SQL
  file (`-` is stdin) in order, in one process and one DuckDB, so a temporary table one
  statement makes is there for the next and the project is read once: six queries that take
  2.9 s as six calls take 1.9 s as one file. `--json` prints one document, `{statements,
  statements_total, failed, error}`, with one entry per statement that ran (the document of
  that query alone, with its SQL as `statement`). The first statement that fails ends the
  command with that query's exit code, after the results of the ones before it are printed;
  the ones after it do not run. With `-f` no query is typed, so every positional argument is a
  Python file. A query that fails is no longer run a second time over every view to list
  them: the error lists the project's nodes by name (`show tables` lists the views), and on a
  project of 840 nodes, 200 of them partitioned at 1,400 keys each, an unknown view is
  answered in 0.14 s where it took 81 s. `show tables`, a bare `describe` and the catalog
  (`information_schema`, `duckdb_views()`) open one file per view where they opened one per
  partition key: 4.0 s where it took 67 s, 3 s of it deciding the state of every node. For a
  partitioned view such a query does not name, the catalog's columns are those of one key's
  result. A query that can read a view it does not name (`query_table(...)`, `pragma`, `call`,
  `export`, `attach`) still opens every file (43 s there). There is no interactive prompt, and
  nothing is kept between two calls (`barca docs sql`, "What a query opens" and "Several
  queries in one call").

### Bug Fixes

- SQL catalog queries expose one result's columns for unnamed remote and packed views,
  as for local loose files. SQL script JSON errors match the stderr error message, and
  the generated script schema includes nullable success/parse-failure fields (#1279).

### Documentation

- Update the documentation site to Starlight 0.43.2 with Node prerendering and adjusted menu/sidebar styling.

## 0.58.0 (2026-12-06)

### Breaking

- **New metadata backup digests use `sha256-pages-v1:` (#1272).** Restore new changed-page
  chains with this version of barca or newer; older versions expect whole-file SHA-256.
  Existing backups remain readable. The digest field remains a string.

### Features

- **Opt in: return before the final metadata backup (#1272).** `[remote] defer_backup = true`
  (`BARCA_DEFER_BACKUP=true`, experimental, off by default) records a durable request after
  a successful local run has recorded results and uploaded its artifacts. The next local
  pipeline command retries it before starting workers; no background daemon is started.
  Failed uploads and cancelled retries retain the request. Reset/restore preserves its
  source ledger, and an older completion cannot clear a newer request. Failed/cancelled
  runs and server-owned runs retain their existing backup behavior. `barca docs backup`.

- **`barca gc --json` says what the metadata database is made of (#1272).** A new `metadata`
  array has one entry per environment: the file, its log and its free pages in bytes, the
  share the database may use (`allowance_bytes`), and every table, largest first, with the
  bytes of its rows, the bytes of its indexes and its row count, read from SQLite's own page
  accounting. `prune` says in words how it is made smaller (`barca gc` trims it to
  `[cache] metadata_max_size`; there is no command that deletes chosen runs).
  `barca gc --dry-run --json` reports it and changes nothing. Reading it takes every page of
  the database once, so only the JSON output computes it, and a pass a server ran answers an
  empty list. On one asset of 3,000 keys computed twice: 7.0 MB, of which
  `materializations` is 3.1 MB of rows and 2.5 MB of indexes. Not measured on a database of
  gigabytes. Experimental, like the rest of `barca gc`'s JSON. `barca docs disk`, "What it is
  made of".

### Performance

- **Consecutive metadata backups in one process copy and checksum changed pages (#1272).**
  A validated committed WAL prefix and an immutable copy-on-write base avoid a whole local
  copy, checksum and page comparison on each checkpoint. Missing evidence, a process
  restart or unsupported clone filesystem takes a full online copy. Whole-copy uploads
  independently verify the advertised root before publication, including a transport
  fallback when the store no longer holds a delta's base.
  In two release-profile commands each on 500 MB and 2 GB fixtures (2,000 keys, random
  ballast, four workers, one-second checkpoints), the final backup took 58–83 ms and sent
  1.5–1.9 MB of changed pages to a local `file://` store. Every store-only restore passed
  integrity and row-count checks. Metadata trimming was disabled to hold the workload
  fixed; these are not measurements of millions of history rows or object-store latency.

### Bug Fixes

- Backup integration tests verify the full-copy fallback on filesystems without COW cloning,
  while retaining changed-page assertions on clone-capable filesystems (#1272).

- Retrying a deferred metadata backup happens before recording the follow-up run. A no-op
  follow-up that skips its own backup no longer leaves a phantom `running` row in the store
  snapshot (#1272).

- **Restore verifies versioned metadata backup digests independently (#1272).** Whole copies
  and rebuilt changed-page chains carrying `sha256-pages-v1:` are checked against their
  actual pages before replacing the current database. Unknown tagged algorithms are refused.
  Existing unprefixed SHA-256 sidecars remain readable.

- **A waiting run is told when the moment the line's order changes moves (#1152).** On a server
  with a shared capacity and a share for scheduled runs (`scheduled_share`, on by default at
  25%), a run that is refused asks again at the moment the order of the line next changes by
  time alone. That moment was the one for the weights held when it asked. A step admitted at
  its first ask (a run starting a second step beside its first) or one taking its weight back
  after `parallel()` changes how fast each kind of work uses its share, and so that moment,
  and told nobody: the step then at the front could wait beside capacity it fit until another
  run released some, or a scheduled step reached `scheduled_max_wait_seconds` (120 s by
  default) and took the front for good. The waiting runs are now told and ask again. The
  sequence the issue describes (a scheduled step reaching its limit) was fixed in 0.47.1 and
  the share's own moment in 0.52.0; their tests still pass.
- **A metadata checkpoint during a busy run finishes, and the backup at the end of the run
  sends the pages that changed instead of the whole database (#1272).** Staging cleanup
  removes only recognized backup files and directories carrying its ownership marker,
  preserving unrelated temporary files and unmarked directories. Three causes, each
  measured on a 1.9 GB metadata database (ten from-scratch runs of 144,761 steps) with a
  `file://` store. A checkpoint's copy was started again at page one by every commit beside
  it (the run's own main thread commits at each phase; any other barca command on the project
  does too) and, after three restarts, taken in one step: `metadata backup restarted 1
  time(s)` up to `3 time(s); finishing in a single step`. It is now copied inside one read
  transaction, which is one snapshot of the database that no commit restarts. A checkpoint
  was copied and compared on the thread that records steps, so one that took 30 s was the
  only one a 65 s run finished; it now runs on its own thread, and one still uploading when
  the last step ends is waited for and built on instead of cancelled and started over. And a
  backup was sent whole when more than 25% of the pages had changed, which one from-scratch
  run over a long history does (4 to 32% between two checkpoints, 52% over the run): the
  limit is 50% for a checkpoint and 90% for the backup at the end of a command, which also
  extends a chain a checkpoint would restart (40 backups or twice the whole copy, against 20
  and once). Before, with another connection committing twice a second: 9 to 21 restarts, 1 to
  5 checkpoints confirmed during the run, and in two of three runs the backup at the end sent
  all 1.9 GB. After: no restart, 4 or 5 checkpoints, all as changed pages, and 39 to 75 MB at
  the end. On a `file://` store that last upload costs a second either way; at the 30 MB/s of the
  report it is the difference between a minute and two seconds (arithmetic, not measured: no
  object store was used). Every backup the store lists restores to the database as it was at
  one moment, after a `kill -9` of the run while it copies, between any two objects of an
  upload, or in a later checkpoint; the copy a killed backup left staged in
  `.barca/backups/` is removed by the next one. `barca docs backup`.

## 0.57.0 (2026-12-05)

### Features

- **Opt in: the small results of a partitioned asset are packed into pack files (#1218).** A
  partitioned asset writes one file per key; at 100,000 keys of a few bytes the cost is the
  files, not the bytes. With `[cache] pack_small = true` (or `BARCA_CACHE_PACK_SMALL=true`;
  **off by default in this release**, so nothing changes until you set it), a worker still
  writes one file per result, and `barca gc`, or the check after a `get` or `run` once an asset
  has 1,000 of them recorded over a minute ago, copies the JSON and pickle results of an
  asset's keys that are at most 16 KiB into `.barca/artifacts/<asset>/packs/<id>.pack`, points
  their rows at their place in the pack and deletes the files (the way git packs loose
  objects). Measured on 2 assets of 100,000 keys with a 20-byte result each (btrfs, NVMe):
  200,000 files and 782 MB become 50 files and 31 MB in a 14.8 s pass, `rm -rf` of the
  artifacts goes from 6.5 s to under 0.01 s, and a cached `barca get` of all of them (0.43 s,
  then 0.38 s) and reading one value (0.12 s) are unchanged. Nothing is recomputed and every
  command reads a packed result, with the setting on or off: steps, `barca get` (which writes a
  packed result out under `.barca/sql-cache/unpacked/` when it prints a path), `barca status`,
  `barca sql` and `barca.get()`. A pass killed at any point leaves every result readable,
  nothing is packed while another process has a run in progress, and a pack that cannot be
  written is a warning, not a failed `barca gc`. Evicting a packed result marks its row; a pass
  that evicts for space writes the pack again in the same pass, and the sizes it reports are
  what is on disk. `barca gc --json` has a `packs` object. Once packing is on, a recorded
  `artifact_path` may be `<pack>#<offset>+<length>.json`, which is not a file (shown by
  `status`, `history` and `barca.materializations`; use the path `barca get` prints), and a
  barca older than 0.57 on the same `.barca/` computes packed results again; this release
  ships the readers so that the default can change in a later one and going back one release
  stays safe. Not packed: an environment with an artifact store or a server configured,
  results of unpartitioned assets, parquet and CSV. Known cost: `barca sql` over a view of
  packed keys writes one file per key into `sql-cache/`. `barca docs disk`, "Small results are
  packed".

### Performance

- **A `get` with nothing to compute is measured again on a 200,000-step project, and held
  there (#1160).** On a generated project of the reported shape (40 sensors, 355 assets of
  which 148 are per-key partitions of 1,250 to 1,450 keys, 199,763 steps;
  `benchmarks/scale/generate.py issue1160`) an unchanged `barca get` of one end output takes
  0.15 to 0.2 s and 22 to 23 MiB on 0.56.0, with or without a `file://` store and with a
  1 GB metadata database, where #1160 reported about 20 s on 0.46.2 (with an object store
  and `capacity = 1`, which were not reproduced); one changed asset is 0.16 s, ten changed
  keys 0.5 s (release build, one machine, `benchmarks/RESULTS.md`, "The shape of #1160"). The
  run JSON's `timings` account for all of it but the 12 to 22 ms the process takes to start
  and exit. One thing changed: a worker now takes at most four sensors at a time. Sensors
  that had answered in milliseconds were sent to a few workers, up to half of them to one,
  so when each took half a second the 40 of this project took 10 s once, at any pool size;
  that run now takes 2.1 s on 32 workers (4.1 s on 8, where running them all takes 2.6 s),
  and an unchanged run 0.174 s where it took 0.160 s. The merge gate (`scripts/perf-gate.py`,
  `noop`) now fails when a run with nothing to compute decides, keeps or computes something
  for each key or step. Not changed: with a store, a run that computed anything still copies
  and hashes the whole metadata database for its backup, 1.7 to 3 s per GB here (0.75 s for
  273 MB), and uploads only the changed pages; `--dry-run` and `status` take about 2 s and
  515 MiB on this project; and no dry run evaluates sensors.

- **The first status read over a large partition domain no longer costs memory in
  proportion to its keys, and one missing artifact no longer expands every key (#656).** On a
  sensor and two partitioned assets of 200,000 keys each, the first `GET /state` of a server
  took 1.5 to 2.5 s and 89 to 145 MiB and now takes 1.0 to 2.1 s and 29 to 31 MiB, the same
  memory as at 5,000 keys; `barca status --json` went from 47 to 22 MiB. Most of it was
  SQLite's page cache: a read connection had 32 MiB and several read at once, and now has
  2 MiB, which changed the time of no read route measured. With one artifact deleted, status
  fell back to predicting every key: 5 to 6.6 s and 1.2 to 2.5 GiB, most of which the server
  then kept. It now looks at the files of the nodes whose results the command returns, as a
  run would, and reports the keys that are gone: 1.0 to 1.8 s and 21 to 29 MiB, with the same
  JSON as before. `GET /assets/{name}/partitions` counts keys as it reads them instead of
  holding every key (200 MiB less at 200,000 keys), and a server returns to the operating
  system what a long read freed. Not changed: after a code edit, a failed key or a change of
  the key set, and for any graph with an unpartitioned asset, a task, a cutoff, a remote store
  or a server's ledger, status still predicts every key (5 s and 1.2 GiB at 400,000 partition
  keys); the server no longer keeps that memory afterwards. The merge gate now fails a
  status read at 20,000 keys that expands the domain or peaks over 32 MiB. Release builds on
  one machine, `benchmarks/RESULTS.md`.

- **A cold run over many partition keys holds a third less memory and finishes sooner
  (#655).** A step of 200,000 keys was handed to the coordinator whole, and every key's item
  and result were kept until its node was over. A dispatch of more than 10,000 steps is now
  loaded a window at a time (at least 10,000 steps and twice as many independent groups of
  steps as the workers take at once; two windows held), and a window's items and results are
  released when its steps are over. A partition key's dimensions are one shared allocation
  instead of a map in each place the key is held, and the coordinator reads one weight for
  the keys of a batched call instead of adding up all of them each time it looks for a step
  to start. Measured on one machine (release builds, 4 workers, calls of 1,000 keys,
  `benchmarks/RESULTS.md`): 200,000 keys of a two-step chain from scratch take 43.5-46.5 s
  and 1,100-1,120 MiB of coordinator memory, against 51.7-55.7 s and 1,689-1,749 MiB; 50,000
  keys 350-362 MiB against 486-503. Outputs, run hashes, batch grouping, attempts, progress
  and what is recorded are unchanged, and so are warm runs (one changed key at 200,000 keys:
  15 ms of coordinator CPU, 15 MiB). Not fixed: memory still grows with the keys, by about
  2.5 KiB a step instead of 4.2, because each key's decision, result and terminal record are
  still held to the end of the run. For a dispatch cut into windows, a step of a later phase
  that reads the windowed node key for key starts when that node is over instead of beside
  it, and step weights are ordered within the windows loaded. The merge gate now fails when
  a cold run's peak grows by more than 3.8 KiB a step between 5,000 and 50,000 keys.

## 0.56.0 (2026-12-04)

### Performance

- **A run starts as fast as it did in 0.39.4 again, and a wide phase no longer ends on one
  worker (#1253).** The time barca adds to a run had grown since 0.39.4 without a check
  seeing it: a one-asset run from 47 to 57 ms, and 500 independent steps of 50 ms on 16
  workers from 1.75 to 2.18 s. Three releases added it. From 0.39.6 and 0.48.0 every worker
  imported `dataclasses` (with `inspect`, `ast`, `dis` and `tokenize`) and
  `concurrent.futures` (with `logging` and `traceback`) before its first step, 60% more work
  to start; it no longer does. From 0.46.3 the steps of a wide phase are ready together, and
  the last of them, under a second of work, were leased as a small workload of their own: one
  worker got ten 50 ms steps and ran them in turn while the others had nothing to do; a lease
  now counts the steps already dispatched as part of the workload. Measured: 49.8 ms for one
  asset and 1.755 s for the 500 steps (release builds, one machine, `benchmarks/RESULTS.md`).
  Plans, run hashes, output and what is recorded when are unchanged. Not changed: 0.46.4's
  record of which version last wrote the metadata costs about 2 ms a run, and a phase that is
  under a second in all is still packed into two pulls. The merge gate now fails on a worker
  start a quarter more expensive, on a module a worker newly imports to start, and on a
  fan-out whose busiest worker runs 15% more steps than the mean
  (`specs/behavior/performance.md`).

### Documentation

- Internal: the engine's coordinator schedules work it does not read (#1205, stage 1). What it
  asks of an item is a trait (`Schedulable`: weight, retries, backoff); a step's function, file,
  frame types, sinks and a sensor's last output are carried to the code that builds a worker's
  message and read nowhere else, and a test schedules work that is no barca step; no behavior
  change.
- Internal: what a step does is content the graph, the plan and the scheduler carry without
  reading (#1205, stage 2). A node's invocation is a runtime name (`python`) and a payload
  only that runtime's frontend and worker interpret; the file, function and frame types of a
  Python step are no longer fields of the graph or of a planned step. What barca reads stays
  typed beside it: where a node is defined, for messages, and which inputs it does not load
  whole. A test plans a graph of another runtime with no Python frontend. Plans, run hashes,
  output and the worker protocol are unchanged.
- Internal: the engine's loop drives a runtime through a contract and the Python worker pool
  is its first implementation (#1205, stage 3). A step goes to the runtime its invocation
  names (`barca_engine::runtime::Runtime`); starting `python -m barca._worker`, the worker
  socket and its frames, and the signals that freeze a worker in `parallel()` are behind the
  Python one, and the loop keeps leases, capacity, the memory budget, retries and groups. A
  plan with a step of a runtime the run does not have is refused before the run starts
  (exit 2); no graph barca loads today names one. The loop's tests drive a second runtime
  with no process through dependencies, a retry, a batched call and a `parallel()`-style
  request. Output, run hashes, the metadata database and the worker protocol are unchanged.

## 0.55.1 (2026-12-04)

### Performance

- **A run of many unpartitioned steps is no longer slower the more of them there are (0.54.0
  and 0.55.0).** Since 0.54.0 a step starts when the steps it reads are done, so the run reads
  each step's result as it ends; doing that walked every step still loaded, twice over, for
  each one that ended. A project of 50,000 unpartitioned assets run from scratch spent 38 s in
  its steps where 0.52.0 spent 5.6 s, and one of 100,000 spent 158 s where it had spent 16 s;
  at 20,000 it was 6.5 s against 2.3 s, and below a few thousand assets it did not show. The
  run now keeps the set of loaded steps as it changes: 2.5 s at 20,000 assets, 6.5 s at 50,000
  and 13 s at 100,000 (release builds, one machine, `benchmarks/RESULTS.md`). Partitioned and
  batched steps were not affected, since a step with 100,000 keys is one step here; which
  step starts when is unchanged, and so are plans, run hashes and output. The run now
  counts what it looks at to follow its steps (`BARCA_TRACE_TIMING` prints it as
  `run_loop_work`), and the merge gate fails when that is more than a few per step (#1237).

### Bug Fixes

- **A size check beside a starting worker no longer counts the metadata log and evicts a result
  that fit.** Before it measures `.barca/`, `gc` closes this process's connection to the
  metadata database so the log is folded into the main file, and it skipped that when the
  database's lock looked held. A child process that another thread was starting (a worker of
  `barca serve`) kept the lock of an operation that had already ended held until the child
  had started, so the log (about 150 KB in the tests) was counted and the eviction planned
  from that size could remove a current result. A hold of the lock now ends when its
  operation does. Nothing waits for this (#1249).

### Documentation

- Internal: the modules of barca-decide and barca-run have a checked dependency order and no longer form a cycle (#1239); no behavior change.
- Internal: the three functions over 500 lines (the CLI's `Request::of`, the cached read in
  barca-service and the engine's event loop) are split into named steps (#1239); no behavior
  change.
- Internal: the run orchestrator's `execution.rs` (2,660 lines) is split into submodules by
  what each part does, and the end of a run (`finalize_run`) into named steps (#1239); no
  behavior change.
- Internal: the engine and the run orchestrator (barca-engine, barca-run) no longer depend on
  the Python frontend outside their tests; a run is handed its loader, its reader of `Manual`
  nodes and its `batches_by` label evaluator by the service layer (#1239); no behavior change.
- Internal: `barca-store` no longer uses the Python frontend, the artifact transfer client and
  the large inline test modules are split into smaller files, and unit tests no longer fail on
  a loaded machine or leave a `.barca` in the source tree (#1239); no behavior change.

## 0.55.0 (2026-12-04)

### Bug Fixes

- **`barca serve --timezone <name>` follows the 2026 rules of the zones that changed.** Named
  zones were read from a copy of the IANA database from early 2025 (2025b); they are now read
  from release 2026f. Schedules in British Columbia, Alberta and Manitoba
  (`America/Vancouver`, `America/Edmonton`, `America/Winnipeg` and their aliases), whose rules
  changed in 2026, fired an hour off from November 2026 (in Vancouver, an hour late); Morocco
  (`Africa/Casablanca`), Cuba (`America/Havana`) and the hour of Moldova's changes
  (`Europe/Chisinau`) are corrected the same way. Every zone name accepted before is still
  accepted, with the same spelling, and every other zone has the offsets it had. `local` is
  unchanged: it asks the machine.

### Performance

- **Every `barca` process uses about 1.7 MB less memory.** The time zone tables for
  `--timezone <name>` were 28,000 pointers the dynamic loader relocated at the start of every
  command, 1.0 MB written and 0.7 MB of records read, used or not; named zones are now read
  from one table of bytes when a server asks for one. The coordinator's peak on a trivial
  run is 16.5-16.9 MiB where it was 18.0-18.9 (a `fast` profile build, same machine), and the
  CI gate is back at the 19,531 KiB of the <20 MB target, from the 20,480 KiB of 0.54.0 (#1231).

### Documentation

- **Benchmarks re-measured, and a scale suite (#1192).** `benchmarks/RESULTS.md` is now one
  pass on one machine (2026-12-03, release profile: main after #1217, and 0.54.0 for the scale
  suite) with the load beside each number; the earlier passes moved to `benchmarks/HISTORY.md`
  unchanged. `benchmarks/scale` generates projects of a chosen size (unpartitioned DAGs to
  100,000 nodes, partitioned assets to 1,000,000 keys, batched steps with empty keys,
  `partitions_from` and `collect()` fan-ins, the shape of the run in #1192) and records, per
  command, wall time, the coordinator's peak memory, the time outside the steps, file count
  and disk use. Fixed harnesses that no longer ran or measured something else: every
  `bench.sh` exited 1 on success; `transfer_hash` called a removed function; `tree_discovery`
  passed a shell redirect to hyperfine 2; the `asset_cutoff` and partitioned
  `keyed_partitions` sensors returned `(True, value)`, which now means changed on every run;
  `backup_cadence`, `read_routes`, `wide_partitions` and `serve_ticks.py` read run fields
  that moved. The results list what the numbers show and what was not re-run.

## 0.54.0 (2026-12-03)

### Features

- **`barca.toml` is read as TOML 1.1.** The `toml` parser moved from 0.8 to 1.x: an inline
  table may span lines and end with a comma (`storage_options = {` ... `}` over several
  lines), and strings take the `\e` and `\xHH` escapes; a file that parsed before parses to
  the same values. A malformed file is still a usage error (exit 2) with the line, the column
  and the offending line, but the parser words it differently (`key with no value, expected
  `=`` for `expected `.`, `=``; a repeated key is `duplicate key` under the underlined key,
  without the table's name), and with several unknown keys in one table the message names the
  first alphabetically, not the first in the file. Site: Configuration.

### Bug Fixes

- **`barca serve` answers 406 to a request that refuses every encoding.** The response
  compression layer (`tower-http` 0.6 to 0.7) follows RFC 9110: a request whose
  `Accept-Encoding` rules out the uncompressed body and names nothing the server has
  (`identity;q=0`, or `*;q=0`) gets `406 Not Acceptable`, where it used to get the body
  uncompressed. Requests with no `Accept-Encoding`, with `gzip`, or with `identity` are
  answered as before.
- **After a backup that did not upload, the next one no longer sends the whole database
  (#1160).** Changed pages were compared with the previous local copy even when the store
  had never received it, which the upload then noticed and replaced with a whole copy, every
  time until one whole copy got through. They are now compared with the newest copy the store
  confirmed, and that copy is kept on this machine (as a sixth, if need be) until a newer one
  is confirmed.
- **An upload to S3 asks whether the bucket is there once per run, not once per thread.** The
  first uploads of a run started together and each asked.
- **A key whose input failed no longer makes its node run once more without a key.** When one
  key of a partitioned asset failed and a node in a later phase read it key for key (a
  `batch=` reader of two inputs, for one), the reader's key was skipped as it should be, but
  with one key per worker the step left without keys ran as an unpartitioned step: the
  function was called once with no key (`TypeError: ... missing 1 required positional
  argument`, or the function's body with its default), the node was reported `failed` and
  listed twice in `steps[]` of `barca get --json`, and the run recorded a failed step
  (`<node>`, without a key) that `barca history` and `barca logs` showed beside the real
  failure. The step is now removed with its last key: the node is `ran` once, its blocked key
  `skipped` (`upstream_key_failed`), and nothing is called without a key.
- **Datadog: a step trace that did not reach the Agent is counted and said, whatever the
  reason.** Two losses were not reported. Step traces still queued 2 seconds after the run
  ended were dropped without a word, which an Agent that answers slowly (well inside the 3
  seconds a request has) causes on any run of many short steps: at 1 second a request, a run
  of 2,100 keys delivered 1,025. stderr now says so once (`telemetry 'datadog' dropped 1075
  step traces of run <id>: the Agent had not taken them 2s after the run ended`), they are
  dropped for good (under `barca serve` the sender no longer keeps working through the queue
  after the run), and the run span counts them in `barca.traces.dropped`. That metric now also
  counts the traces of every request that failed, where stderr names only the first such
  request. The bounds are unchanged: a step never waits, a request has 3 seconds, the end of a
  run 2. Manual: `barca docs telemetry`, Limits.

### Performance

- **A run no longer finishes one phase before it starts the next (#1192).** A
  `partitions_from` reader, a `collect()` fan-in, the reader of a sensor, `Manual` or
  `cutoff=True` asset, a reader of an input partitioned differently and a batched step
  (`batch=`) stay in a later phase than what they read, and waited for every step of the
  phases before them. Each now starts when the steps it reads are over, beside whatever else
  is still running; workers, weights, `concurrency` groups and the memory budget are shared
  by everything running. On `benchmarks/phase_barriers` with 4 workers, a sensor, a
  `partitions_from` stage, a batched step and a `collect()` beside an unrelated 4 s step take
  4.3 s instead of 5.7 s, the time of the longest chain by declared inputs. The plan, run
  hashes, cache verdicts and keys are unchanged. What still waited is the next entry. After a step fails whole, a run with one
  target starts no step of a later phase of `barca plan` than the failed step's, lets the
  steps of that phase and the earlier ones start and finish, and reports the failure of the
  earliest phase. Before, the steps of the failed step's phase finished and no later phase
  started; a step of a later phase that was already running when the step failed now also
  finishes. Not measured on a
  pipeline of the reporter's size (420 steps, 57 phases).
- **Key for key across phases, and preparation and recovery beside running steps (#1192).**
  Four waits were left. (1) A key of a partitioned step in a chain waited for every key of the
  step before it that shared its worker stream; it now starts when its own key is done. (2) A
  batched step waited for every key of its input before any call started; with `batch="all"`,
  `batches([...])` (not `strict`) and `batches_by(f)` (no `max_size`) each call now starts
  when its own keys are done. With `batch=N` above 1, `max_size=` or `strict=True` the calls
  are still formed once every key of the input is over, because which keys share a call
  depends on which keys run. (3) A step that became ready after a step it reads key for key
  had started waited for all of that step; it now starts key for key. (4) While a step was
  prepared (cache lookups, a `batches_by` or key resolver subprocess, a store fetch) finished
  workers were not read and got nothing new, and while a missing cached input was computed
  again no other step was prepared; both now happen beside the running steps (a step that
  reads the input being computed again still waits for it, as do the steps prepared together
  with the one that found it missing). On `benchmarks/phase_barriers`, a wide stage of 12
  steps over 8 keys with batched steps in it takes 5.2 s instead of 10.9 s with 8 workers
  (5.1 s by declared inputs) and 8.8 s instead of 18.7 s with 4 (8.1 s is the least 4 workers
  can take), and a chain beside a step whose `batches_by` labels take 2 s ends after 1.2 s
  instead of 3.4 s. A `collect()`, a `partitions_from` reader and the reader of a sensor still
  wait for the whole of what they read. One visible change: a node's `will_run` in
  `barca get --json` no longer counts a key that was skipped because its input's key failed
  during the run (it was left out only when the failure was known before the node started).
  Not measured on a pipeline of the reporter's size.
- **Small artifacts upload several times faster at the end of a run (#1192).** A run that
  writes many small artifacts to a store finished its steps long before its uploads: the
  transfer helper sent 16 small uploads at a time, of which an S3 store saw 10 (the client's
  connection pool), so its rate was 10 divided by the store's response time whatever the
  machine or the network could do, and one Python process signs and sends no more than
  several hundred requests a second in any case. Small uploads (up to 8 MiB) now go 64 at a
  time with at most 128 MiB of them in flight, the S3 connection pool is sized to the
  uploads, and when 512 uploads of up to 256 KiB are waiting the helper starts more processes
  of itself and shares them, up to `BARCA_TRANSFER_PROCESSES` (default a quarter of the
  cores, at most 4; experimental). What a run promises is unchanged: a result is reported as
  stored only when the store confirmed it, and what was not confirmed (a refused upload, a
  cancelled or killed run, a helper process that died) stays a pending upload that the next
  command sends without computing anything again. Numbers, against a stand-in store on one
  machine, are in `benchmarks/RESULTS.md`; a real object store was not measured.
  `barca docs remote`, "What happens during a run".
- **Recording a run's uploads no longer takes one transaction per statement (#1192).** Each
  confirmed upload was settled in the metadata DB by two statements that each committed on
  their own, and the end of the run settled every receipt of the run a second time, under the
  lock a `barca status` waits for. A batch of receipts is now one transaction with prepared
  statements, and the end settles only the receipts the recorder had not written.
- **A checkpoint's upload no longer stops the run's recording, and the backup at the end sends
  what changed since it (#1192, #1160).** A minute checkpoint had 10 s for its copy and its
  upload together, during which no step was recorded; a database too large to upload in that
  time failed every checkpoint, and the backup at the end then uploaded the whole database
  while the run waited. The copy is now taken between two writes (60 s at most) and its upload
  runs beside the run (10 minutes at most), one at a time. When the last step has finished
  and 1000 uploads or 256 MiB are still unconfirmed, one more checkpoint starts at once, so
  its upload shares the wait for the artifacts. A checkpoint still uploading when everything
  is recorded is stopped, and the final backup replaces it. Not changed: each backup still
  copies and hashes the whole database on this machine (about 4 s per GB measured here), and
  `barca serve`'s routine backup keeps its own budget. `barca docs backup`.
- **`barca sql` decides and opens only the views a query names (#1220).** Every call used to
  decide the cache state of every node and create a DuckDB view for each one, which opens
  every artifact: on a project of 840 nodes, 200 of them partitioned at 1,400 keys each, a
  `count(*)` over one table took 18 s for the reporter and 50 s on the benchmark machine,
  nearly all of it creating 200 views over 280,000 files the query never read. A query is now
  answered from the nodes it names and what is upstream of them (as `barca status NODE`), and
  DuckDB is given those views alone: 0.24 s for that query, 1.1 s over a partitioned view of
  1,400 keys, 1.6 s for an asset below all 200 partitioned ones (`benchmarks/RESULTS.md`,
  `benchmarks/sql_startup/`). Which views exist, their names, the stale note, the refusal for
  a partitioned asset whose key source must run and every error message are unchanged, and
  nothing is kept between calls: each one reads the files, the metadata DB and the artifacts
  as they are. Not faster: a query that can list the views (`show tables`, a bare `describe`,
  `information_schema`, `duckdb_views()`, `query(...)`) is still given every view, and a query
  that fails is run again over every view so that its error lists the views that can be read,
  so a typo costs what every call did. With a server the views are still all resolved by
  `GET /sql/views`; only the DuckDB on this machine is given the named ones. `barca docs sql`,
  "What a query opens".

## 0.53.0 (2026-12-03)

### Features

- **The end of a run says what it is waiting for (#1192).** After the last step a run with a
  store waits for the uploads the store has not confirmed, records its results and backs the
  metadata DB up; a from-scratch run of 174,000 steps spent minutes there with nothing on
  stderr but one line naming every upload of the run. The first line now also says how many
  uploads were still unconfirmed when the last step finished and their size
  (`waiting for confirmation of 6414 (154 KB)`), and every `BARCA_PROGRESS_SECS` (15 s) each
  phase prints a line: `still waiting for artifact uploads to <store> (<secs>s): <n> of <n>
  confirmed (<size> of <size>)`, `still recording this run's results in the metadata DB
  (<secs>s): <n> steps` and `still backing up the metadata DB (<size>) to <store> (<secs>s)`.
  The upload line used to come every 10 s with the seconds alone. A phase shorter than the
  interval prints no `still` line. Not changed: `barca history --status running` and the web
  UI still show a run in its last phases as `N waiting`. `barca docs agents`, "Long-running
  steps".
- **A batched step whose calls were divided says so at the end of the run (#1192).** When a
  call fails and its keys pass in smaller calls, the step ends successfully, and a failure
  that depends on the size of the call (a query that grows with the keys, a memory limit)
  went unseen. Each such node now gets a line before the end-of-run line, on stderr in every
  output mode and in `barca logs`: `[barca] batch:<node> 3 calls divided after a failure
  (failed with 8 down to 4 keys in 3 calls, 0.4s); 8 keys succeeded, 0 failed; first error:
  ... (the same in all 3 calls) | succeeded only in smaller calls: this may be a size-dependent
  failure`. `steps[].batch_execution.divided` in `get`/`run` JSON holds the same facts
  (`{calls, failed_calls, largest_failed, smallest_failed, failed_seconds, same_error_calls,
  keys_succeeded, keys_failed, first_error}`). How calls are divided does not change, nor does
  the exit code (`barca docs batched-partitions`, "Seeing calls").

### Performance

- **Partitioned results take half the inodes, and `barca gc` removes the directories it empties.**
  A result is now written to `.barca/artifacts/<asset>/<hh>/<run_hash><ext>`: every partition
  of an asset shares one directory, split in 256 by the run hash's first two characters, since
  the partition key is part of the run hash. Before, each partition key had a directory of its
  own holding one file, so 200,000 results were 400,000 inodes, 200,001 of them directories in
  one flat directory; now they are 200,515, and deleting them takes 2.7 s where it took 4.2 s
  (`rm -rf` on btrfs). Those
  directories were also never removed: `barca gc` evicted their files and left every one
  behind, empty. gc now removes a directory of the artifact tree that has been empty for 5
  minutes, which also clears the ones earlier versions left. Results recorded before are read
  where their row says they are; nothing is recomputed. A remote store gets the same layout for
  new results. Pinned uploads keep `<node>/<run_hash><ext>`. A `collect()` reader still gets
  its keys sorted by key, as before (now stated in `barca docs partitions`).

- **A small upload to S3, GCS or Azure is one request, not two (#1192).** Before every upload
  the transfer helper asked the store whether the bucket or container exists (`makedirs`),
  which doubled the requests of the many small artifacts of a partitioned run. It now asks once
  per bucket in a run, and again after an upload to it fails. Against a stand-in S3 server
  that answers each request after 20 ms, 1,000 one-line artifacts 16 at a time took 10.5-10.8 s
  instead of 13.2-13.4 s, with no `HEAD` request instead of 1,000. The helper is still one
  Python process, whose requests share one event loop: about 260 small uploads a second against
  that server, so a run that produces small artifacts faster than that still waits for some
  after its last step. Not measured against a real object store.
- **Recording a run's results no longer stops steps from starting (#1192).** `get` and `run`
  drive a run on one thread, and the recorder that writes finished steps to the metadata DB
  every 0.5 s ran on it. Its SQLite writes are synchronous, so while one lasted no finished
  step was read and no new one leased; the workers waited and then all started together. That
  is the reported rhythm of calls starting in bursts the size of the pool about every 2.2 s
  (0.5 s plus a write on a 2.4 GB database), and the minute backup, which ran in the same
  recorder, stalled the run for longer. The recorder now runs on a thread of its own. On a
  generated project of 12,000 one-key calls of 5 ms with 8 workers and a local store, the run's
  thread was held 92 s and 53 s in two runs (8.6 s at most at once), and the steps took 109 s
  and 61 s; now 3.6 s and 4.5 s (1.5 s at most), and 29 s and 36 s. A thread of the same
  process measuring the same way was never held, so the machine's load (16 cores, load 15-40)
  was not the cause. Not measured on a database of gigabytes. The thread builds its runtime
  only when its first write is due, so a run shorter than 0.5 s does not pay for it: the
  coordinator's peak memory on a warm one-key update of `benchmarks/incremental_dag` at 5,000
  keys is the same as without the thread.
- **A cold status read of a large partitioned node checks its artifacts on several threads
  (#656).** The first `GET /state`, `GET /nodes` or `barca status` over a validated
  partition chain checks that every key's selected artifact is a file: one `stat` per key, one
  at a time, which on a three-node chain over 200,000 keys was most of the read. Each page of
  1,024 keys is now checked on up to 16 threads, and a missing file still sends the read to
  the full prediction. A node's recorded value changes are kept once per second they were
  recorded in instead of once per key, the precision their readers compare at, so the server
  no longer retains a time per key of a partitioned node. Measurements in
  `benchmarks/RESULTS.md`.
- **A batched step installs each key with one rename, and its empty keys without reading them
  back (#1192).** A key a DuckDB split wrote was moved into a temp file beside its artifact
  and renamed again: three filesystem operations where one rename of the split's file does.
  A key with no rows was copied, hashed and its footer read; the call's empty table is now
  encoded once and each such key gets a copy with that size, hash and row count. Paths and
  bytes are unchanged (the same rows give the same bytes, one key per call or all in one). In
  a 1,000-key call of a 16-column relation, 20% of keys empty, the worker's write fell from
  1.21 to 0.63 ms per key (`benchmarks/batched_bookkeeping`). The split's DuckDB write of a
  file per key is unchanged and is now most of the remaining cost.
- **A step starts when its own inputs are done, not at the next phase (#1192).** The planner
  put every fan-in in a phase of its own, and a phase starts only when every step of the one
  before it has ended: a step whose inputs were done waited for any slow step that merely
  shared its upstream's phase, and a key waited for every key of the steps it reads. Now a step
  goes in its upstream's phase whenever the coordinator can order it there (both unpartitioned,
  or partitioned alike, read key for key) and starts the moment its inputs are done. On
  `benchmarks/phase_barriers` with 4 workers, a chain of diamonds beside an unrelated 4 s step
  takes 4.3 s instead of 7.4–9.2 s, and 6 layers of key for key fan-ins take 14.6 s instead of
  25–28.5 s (9.1 s instead of 24.2 s with 8 workers, from 2.4 to 6.3 steps running on
  average). A `partitions_from` reader, a `collect()` fan-in, the reader of a sensor, `Manual`
  or `cutoff=True` asset, a reader of an input partitioned differently and a batched step
  (`batch=`) still wait for the whole phase before them. Run hashes, cache verdicts and keys are unchanged; `barca plan` shows
  fewer phases. A step that fails whole still stops a single-target run at the end of its phase,
  which now holds more of the graph, so more unrelated steps may finish before it stops.

## 0.52.0 (2026-12-03)

### Breaking

- **Datadog: `DD_TRACE_SAMPLE_RATE` now samples step traces (#845).** It was ignored, and every
  step trace was kept. Set from 0 to 1, it keeps that share of the step traces, decided from
  the trace id as Datadog's tracers decide, so a step's Python spans follow its `barca.step`
  span (`_dd.p.dm:-3`, `_dd.rule_psr`). Every trace is still sent, the ones sampled out with
  priority -1, so the Agent's trace metrics per asset stay exact; run traces are always kept.
  An environment that sets `DD_TRACE_SAMPLE_RATE` for its other services now samples barca's
  steps too: unset it for barca, or set it to `1`, to keep every step trace as before. A value
  that is not a number from 0 to 1 is a warning and keeps every trace.

### Features

- **The metadata database's share of the cache limit and the CLI's waits on a server are
  settings (#1082).** `[cache] metadata_max_size` (or `BARCA_CACHE_METADATA_MAX_SIZE`) sets
  the metadata database's share of `max_size`, in the same values. Before, the share was fixed
  at 10% of the limit, at most 1 GiB, which is still the default, and a project whose
  retained history was larger got `nothing_eligible` trims that raising `max_size` could not
  fix. `disk_usage.metadata_trim[].allowance_bytes` in `barca status --json` reports the share
  in effect. `[server] request_timeout_seconds` (or `BARCA_SERVER_REQUEST_TIMEOUT`, default
  30) sets how long the CLI waits for one answer from a server, and
  `[server] health_timeout_seconds` (or `BARCA_SERVER_HEALTH_TIMEOUT`, default 5) how long it
  waits for this project's own `barca serve` to answer before running a command here. A server
  that does not answer in time is reported as one that "did not answer within N s", which
  "may be slow rather than down", with the setting that waits longer. Before, the error said
  only "the request timed out". An invalid value of any of these settings is a usage error
  (exit 2).
- **A served run reports its time in the queue and waiting for capacity (#951).** `timings`
  in the run JSON of a `barca serve` run gains `queued_seconds`, from the moment the server
  accepted the run to the moment it began, and `capacity_wait_seconds`, how long the run had
  a step ready and waiting for the capacity the server's runs share. Until now the first was
  visible only in traces and the second nowhere. `queued_seconds` is before the run and in no
  other span; `capacity_wait_seconds` is inside `steps_seconds`. Both are absent for a run no
  server hosts.
- **A server removes old history while its runs are active (#1082).** The automatic trim of
  the metadata database deleted old results, old runs and their logs only at a moment with no
  run running or queued, which a busy server never has, so the database stayed over its share
  until someone ran `barca gc` in a quiet window. Inside `barca serve` the pass now asks what
  the server's own runs hold before each batch and leaves it (the rows a running or queued run
  wrote, and the old results whose run hash a live run decided on), and removes the rest. It
  still waits when a `running` row is not one of the server's runs, or one of its runs has
  not planned yet. The file itself is shortened only by `barca gc`, as before.
- **`get` and `run` take several targets separated by spaces (#1160).** `barca get clean report
  pipeline.py` is now the same run as `barca get clean,report pipeline.py`: the words before
  the first file are targets, and the forms mix (`a,b c pipeline.py`). Before, the second word
  was taken for a file and the command exited 2. `--refresh` still takes one comma-separated
  list: a word right after its value (`--refresh a b`) is still a usage error that says to
  write `--refresh a,b`. A target after the files is an error that says to move it before them.
  `barca status` keeps one target argument.
- **Memory estimates, and an opt-in memory budget (#1152).** Each node now has a memory
  estimate from the peaks its earlier runs recorded: a recent peak that rises at once to a
  higher one and falls by at most a tenth per lower one, so it can come down again where the
  recorded `max_rss_bytes` only ever grows. `barca get --dry-run --json` shows it per step
  (`steps[].memory`: bytes, how many peaks it rests on). Off by default,
  `[execution] memory_budget` (`BARCA_MEMORY_BUDGET`) admits a run's step only when its
  estimate fits what the running steps leave of the budget, beside the `weight=` check, and
  `[server] memory_budget` (`BARCA_SERVER_MEMORY_BUDGET`, with `[server] capacity`) does the
  same across a server's runs; `GET /queue` shows each waiting step's estimate and whether it
  waits for weight, memory or its turn. A step with no estimate reserves nothing, a step
  estimated above the budget runs alone rather than never, a batched call counts its peak
  once, and a step stopped in `parallel()` keeps its memory counted. A step's own peak is
  known on Linux; elsewhere only for a step that raised its worker's peak, so estimates there
  are partial. Estimates start with this release: earlier rows have none.

### Bug Fixes

- **A run that takes over a step from a cancelled run no longer starts it beside the cancelled attempt (#654).**
  Under `barca serve`, when the run computing a shared asset step was cancelled (by a user, its
  run timeout or a drain), its claim on the step was released before its workers were stopped,
  so a waiting run could start the step while the cancelled attempt still ran, for up to the
  0.2 s a worker gets to stop (longer for a step's subprocess that ignores SIGTERM). The claim
  now ends once the workers have stopped. One waiting run then computes the step from the start
  and the others wait for it, as before; the cancelled run's work so far is still lost.
- **A server's drain lets the steps running finish before it stops its runs (#951).** When
  `drain_timeout` passed, `barca serve` cancelled every run in flight at once, so a step a
  second from done was lost and executed again after the restart. Now no step starts at the
  deadline (not the next step of a run, not another run's step waiting for capacity, not a
  `parallel()` branch), and the steps already running get a grace to finish: half of the time
  the runs have to stop, leaving them at least 2 s (5 s with the default drain timeout of 30,
  0.5 s at 5, none at 4 or less). A step that
  finishes in it is recorded and reused by the requeued run; one that does not is cancelled as
  before. The grace comes out of the existing stop budget, so the stop grace a supervisor must
  give is unchanged; a drain with a step still running ends up to the grace later.
- **A tick no longer recomputes a target whose file is gone and that nothing reads (#1129).**
  Under `barca serve` a scheduled tick treated each of its targets as an output returned to a
  caller, so a target whose artifact was evicted or deleted was fetched or computed again on
  the next tick, although no step read it. With a project larger than `[cache] max_size`,
  eviction and the next tick undid each other: ticks with no input change ran thousands of
  steps with reason `evicted`. A tick's target with a recorded result is now up to date; its
  artifact is computed again only when a step that runs reads it, as for an intermediate. A
  tick also no longer stamps its targets as read or protects them from the size limit, so
  what nobody reads is evicted first and stays evicted. `barca get` is unchanged: it returns
  a file.
- **A waiting run asks again when the scheduled share changes the order (#1152).** With a
  share for scheduled runs (`scheduled_share`, 0.51.0, on by default at 25%), a waiting
  scheduled step moves to the front when scheduled work falls behind its share and back when
  it has had it, and that happens with time alone. A refused run was told only the moment a
  step reaches `scheduled_max_wait_seconds`, so capacity that fit the step now in front could
  stay free until another run released some or that limit (120 s by default) passed. A
  refusal now also names the moment the share's answer changes, and the run asks again then.

### Performance

- **A backup after a small change uploads only the pages that changed (#1160).** With a store,
  a run that computed anything ended with a whole-database upload (604 MB in 23.7 s for a
  4-byte change). The store now gets `<name>.pages`, the SQLite pages that differ from the
  previous backup, when it holds that backup; a whole copy is still sent first, when more than
  a quarter of the pages changed, and after 20 changed-page backups in a row. `barca state
  restore` rebuilds such a backup from its chain and checks the whole file's digest; a missing
  or damaged link is refused with nothing changed. Pruning keeps every backup a kept one
  depends on, `barca state backups --json` adds `base`, and local copies stay whole. The local
  copy and its hash still read the whole database. An older barca sees only the whole copies
  (`barca docs backup`).
- **Datadog: a run's step traces go through one bounded queue, several to a request (#845).**
  Each step that ended opened its own connection to the Agent in a task of its own, with no
  limit, so a 20,000-key run against a slow Agent held thousands of connections and tasks.
  Step traces now wait in a queue of 16,384 per run, sent one request at a time with every
  trace waiting (up to 256), each request with 3 seconds. When the queue is full a step's
  trace is dropped and counted instead of waited for: stderr says so once, and the run span
  carries `barca.traces.dropped`. A run's end waits at most 2 seconds for the queue before
  sending its own trace, and sends it with any step the live path did not in one request.
  Measured with an Agent that never answers and ddtrace off in the workers: a 20-key run
  finishes 3 seconds after its steps, as before. `barca docs telemetry`, Limits.
- **Another run's unrelated result no longer makes the next run decide every step again
  (#951).** A run reuses the freshness evidence the previous run published instead of deciding
  each cached step, but any row another run recorded (a scheduled run on a server, another
  command, a failed run) discarded all of it, and a run that overlapped another published
  none. Evidence is now kept per node: it is discarded only when another run records a result
  for the node or for something upstream of it, and a run publishes the evidence of every
  node no other run touched. On a generated project of 40,310 steps, a no-op run after
  another run wrote one row for an unconnected node decided 1 step instead of 40,310 and took
  about 0.2 s instead of 1.1-2.9 s, as after its own run. Another run's sensor poll still
  invalidates everything below the sensor.
- **A cold run over many partition keys holds 40-45% less heap in the coordinator per step
  (#655).** The keys of one step now share their function, file, limits and types instead of
  each holding a copy; a key's keyword arguments and its dict `partitions_from` value are made
  from its key when it is dispatched; a finished step's result is kept typed until its phase
  ends, not as a JSON object; a batch's result receipts are kept as digests; and a phase's
  items are freed before its outputs are merged into the run's. On a sensor of 10,000 keys
  with two `batch=1000` assets (20,001 steps, macOS arm64, release build) the coordinator's
  peak heap fell from 172-176 MB to 98 MB, and its peak resident memory from 290-296 MB to
  213-237 MB; at 20,000 keys from 313-323 MB to 188-190 MB of heap and 464-525 MB to
  422-438 MB resident. Resident memory falls less than the heap: its peak now comes after the
  steps have run, while the run's results are written (`benchmarks/RESULTS.md`). Wall time
  and a run with nothing to do are unchanged. Running cold work in bounded windows, the rest
  of #655, is still to do.

## 0.51.1 (2026-12-03)

### Features

- **A batched call that is divided says why (#1181).** A call in which a key fails (it
  raises, times out, or returns `barca.Failed` or nothing for a key) has its failed keys run
  again in calls of at most half its size, down to one key. That printed nothing: now each
  such call prints `[barca] batch:<node> call of 1250 keys failed after 71.3s (<the first
  failure's first line>); 1250 keys run again in 2 calls of at most 625`, on stderr and in
  `barca logs`. `batch_execution` gains `retried_calls` and `retried` (the first 50, each with
  its keys, failures, seconds and error), and `abandoned_calls` and `abandoned_seconds` for
  the calls that wrote no key, whose time was in none of the phases; the `batch:` line names
  them. The manual said a failed call was not divided: it is, and now says so.
- **A returned relation's query, memory and plan are visible (#1183).** A batched step that
  returns a lazy DuckDB relation has its query run inside the split's copy, so the run showed
  seconds of compute and minutes of split. The copy is one streamed statement and its query
  cannot be timed apart from the write, so the run now says what the split was:
  `batch_execution.split_query_calls` counts the calls whose split ran the step's own query and
  the `batch:` line ends `| split includes the returned relation's query`. For a table DuckDB
  split, `split_duckdb_peak_bytes` (sampled about ten times a second) and
  `split_duckdb_memory_limit_bytes` say how close a split came to DuckDB's `memory_limit`,
  shown as `| DuckDB peak 700 MiB of 768 MiB`, and `peak_rss_bytes` is the worker's peak over
  a call where the platform gives one. `BARCA_BATCH_PROFILE=<step>` (experimental) writes
  DuckDB's JSON profile of each call's copy for that step, the plan as it ran with each
  operator's time, to `.barca/profiles/` and prints the path.
- **`sort_by=` on a batched step (#1184).** The split sorts each key's rows by every column so
  that equal rows give equal bytes. `@asset(..., batch=..., sort_by=["a", "b"])` (and `@task`)
  sorts by those columns only, for a step that can promise they order the rows of one key
  completely. Part of the run hash. Rows are still sorted, so there is no `ordered=True`:
  a key written as several files is put back together by sorting it.

## 0.51.0 (2026-12-02)

### Breaking

- **Scheduled runs get a share of a server's capacity (#1105).** With `[server] capacity` and
  the default `admission = "requested_first"`, a scheduled run's step now goes ahead of
  requested ones whenever scheduled work has had less than `[server] scheduled_share` (default
  0.25) of the capacity's time since the two began to compete. Before, a schedule behind a
  long request advanced one step per `scheduled_max_wait_seconds`. Nothing running is
  preempted. `scheduled_share = 0` restores the earlier order. `GET /queue` reports
  `capacity.scheduled_share` and `capacity.scheduled_share_used`. Experimental.

### Bug Fixes

- **A run that has just ended is read whole (#1164).** From 0.49.0, the first `GET
  /runs/{id}` after a run ended could say it had finished and leave out its per-node summary
  (`explanation.counts.nodes`, the nodes that never started): the server paired a database
  read that already had the outcome with a live state that did not. A run the server still
  holds as in progress is now reported as in progress until its end is known.
- **A server killed just after it began to drain requeues its runs (#628).** On SIGTERM the
  server reported `draining` in `GET /health` before it had recorded the runs in flight as
  draining, so a kill in between left them to be recorded `interrupted` by the next server
  instead of started again. The runs are now marked on disk first.
- **A read during `barca state restore` no longer fails.** The restore moved the current
  database aside and then moved the restored copy in, so for a moment there was no database:
  a command reading then (`barca stats`, `barca logs`) exited 3 with `failed to open DB`. The
  restored copy now replaces the database in one rename.
- **A server's run no longer repeats a step another of its runs finished meanwhile (#654).** A
  run that reaches a step after another run of the server computed it takes that result. The
  server remembered only the last 4,096 finished steps for this, so a run that overlapped a
  larger one executed some of them again; a finished step is now kept for as long as a run
  that was going when it finished is still going (up to 262,144).

### Documentation

- **RFC-0017, one artifact per batched call (#1104): a draft.** A design for a batched call
  that writes one sorted parquet file with each key as a row range, and what it would change
  for readers, hashes, eviction and the store. Not implemented and not committed to.

### Performance

- **A batched call's keys with no rows are encoded once (#1104).** They hold the same empty
  table: it is encoded for the first of them and its bytes copied for the others, the same
  bytes an encode of each gave. `batch_execution` gains `split_copy_seconds`,
  `split_reorder_seconds`, `split_reordered_keys` and `split_empty_keys`, which say what the
  split spent in DuckDB's write and in its second pass.

### Features

- **A batched call's keys outside the call: all named, and `extra_keys="drop"` (#668).** The
  error for a batched call that returns a result or rows for keys that are not its own now
  names those keys (the first ten, then a count) and the call's keys, not only the first.
  `extra_keys="drop"` beside `batch=` leaves them out with a warning instead of failing the
  call. Experimental (`barca docs batched-partitions`).

## 0.50.0 (2026-12-02)

### Features

- **A long `barca gc` says how far it is, stops on Ctrl-C and checks for space (#750, #754).**
  The metadata pass prints its step and the records cleared so far every five seconds, Ctrl-C
  stops it between two batches (exit 130, what it cleared is kept, the next `gc` goes on), and
  the rewrite of the file is not started when the filesystem lacks the space it needs, which
  the summary states (`barca docs disk`).
- **`barca history --reconcile all` (#1082).** Records every run still `running` whose owner is
  not seen alive as `interrupted`, in one command. `barca gc` now says when it is restricted by
  such rows (`<n> runs are recorded as running by an owner this machine cannot check`) instead
  of `run <id> is in progress`.

### Performance

- **Partition inspection reuses validated evidence (#656).** For local aligned partition
  chains, `barca status` and the server's `/state` and `/nodes` reuse the execution proof of
  the current generation, check the selected artifacts in bounded pages, and keep that
  availability evidence for five seconds. An unchanged observation no longer forces a
  per-key prediction, and uncounted history keeps one logical summary instead of every key.
  An unsupported or invalid proof still uses the full predictor. The memory target of #656 on
  a cold first read is not met.
- **A server `get` of a dynamic partition target skips the fresh-read preflight it could not
  use (#656)**, which lowers admission memory for large recorded domains.

### Bug Fixes

- **Cache eviction keeps up on a server that is never idle (#1054).** Older cache generations
  are checked again when the runs reading them finish, even while other runs are active: the
  10-minute pause after a pass that came up short no longer outlives what was protecting them.
  `barca gc`, the run JSON's `cache` and `GET /health` report the bytes active runs protect,
  the overshoot and the eviction work left, and a pass that ends over the target warns even
  when it could free nothing. `max_size` is an eviction target, not a disk cap
  (`barca docs disk`).
- **Metadata backups no longer hold back the write-ahead log (#1082, #1087).** A backup releases
  its SQLite reader between batches of 64 pages instead of pinning the database image until
  the copy is done. A writable server checkpoints the metadata WAL every minute, tries to
  truncate it above 64 MiB, and reports a blocked checkpoint in `GET /health` (`metadata_wal`).

## 0.49.0 (2026-12-02)

### Breaking

- **On a server, a request reads the sensors its scheduler polled (#1160).** Under `barca serve`
  with the scheduler running, a run someone asked for (`POST /runs`, the web UI, `--server`, a
  `get` or `run` beside the server) no longer polls a sensor that some schedule's ticks poll,
  when its last observation was recorded since one of those ticks was last due. The step is
  `cached` and the request sees the data as of the last tick. To poll, name something in
  `--refresh` or run with `--local`. Ticks, runs outside a server, `--no-schedule` servers and
  sensors no schedule polls are unchanged (`barca docs scheduling`).
- **Sensors are not counted against `capacity` (#1160).** A sensor without a `weight=` above 1
  takes nothing of a run's or a server's capacity, so `capacity = 1` no longer polls sensors
  one at a time: they are polled together on up to as many workers as the machine has cores
  (or the pool size, when it is set by hand). A sensor that must be counted declares
  `weight=2` or more; there is no way to make one count 1 (`barca docs assets`, "Heavy steps").

### Features

- **A step is recorded when it is computed, not when its upload is confirmed (#1006).** With an
  artifact store, each finished step is written to the metadata database at once, with its
  upload pending until the store confirms it. A run that is killed outright has lost nothing
  it computed: the next command uploads those results from this machine and runs only what
  was not finished. A command started beside a live run leaves that run's uploads to it.
  During a run, `barca status` can show a just-computed node `unsynced` until its object is in
  the store.
- **The sink staging limit is a setting (#1006).** `[execution] sink_staging_max_size` in
  barca.toml, or `BARCA_SINK_STAGING_MAX_SIZE`, sets how many bytes of prepared sinks may wait
  on local disk to be published before a step publishes its own sinks inside its slot. It was
  fixed at 8 GiB, which stays the default; `"off"` removes the limit. Experimental.

### Bug Fixes

- **A server's ledger reports a result only once it is in the store (#1006).** `POST
  /ledger/lookup` answered `exists: true` for a result the server had computed but not
  uploaded yet (a failed or pending upload), sending another machine to fetch an object the
  store did not have. It is now a miss until the upload is confirmed.
- **A finished run has its steps and logs (#1164).** `GET /runs/{id}` could answer with a
  finished status and, for a moment, without the run's last steps and log lines: the server
  read its database snapshot before the run's live status. It reads the status first, and a
  run's output lines are recorded before its terminal status.

## 0.48.0 (2026-12-02)

### Breaking

- **A sink that cannot be published no longer fails its step: it is owed (#1006).** From 0.30.0 a `@sink` whose destination refused it (a directory at a file sink's path, a dataset prefix holding files barca did not write or belonging to another asset, a store that denies the write) failed its step with a `SinkError` and exit 1. Now the step and the run succeed (exit 0), stderr has `[barca] warning: <n> sink(s) not published (<step> -> <sink>): <why>; ...`, the run's JSON gains `"sinks": {"owed", "error", "nodes"}`, `barca status` shows the node `unsynced` with the new reason `sink_owed`, and the next `get` or `run` that reaches the step publishes the sink from its cached result without running it, for as long as it takes. A cache hit whose sink cannot be republished is owed the same way. Replacement for a cron job or CI step that relied on exit 1: check `sinks` in `--json`. A sink that cannot be prepared (a dict as `.parquet`, an unsupported `serializer=`, a missing `partition_by` column) still fails its step. A step that reads another step's sink path from disk, instead of declaring the asset as an input, may now run before the sink is there. `barca docs sinks`, "Computed and published"; the artifact-formats specification (version 7).

### Features

- **A run says where its time went: `timings` in `get`/`run --json` (#1160, experimental).** A `get` that computed nothing took about 20 s on a project of 200,000 steps with an artifact store, and nothing said why. The run's JSON now has `timings`: `plan_seconds`, `start_seconds`, `steps_seconds`, `publish_seconds`, `record_seconds` and `backup_seconds`, six spans that follow one another and add up to about `elapsed_seconds`, with `sensor_seconds` and `sensors` (the sensors' own time, inside `steps_seconds`) beside them. Measured while studying the report, on a generated project of 201,042 steps with 41 sensors and everything cached: planning and deciding take under 0.1 s (0.46.2 and now); with a store, the run is 74 ms and the upload of the whole metadata database (265 MB) is 5 s against an emulator on the same machine, which is the reported cost (604 MB in 23.7 s to a real store). That backup is taken whenever a run records something new: an asset that ran, or a sensor that reported a change (`return True, value`); a no-op whose sensors return the same values takes none. Not changed in this release: the backup is still the whole file, sensors still run on every command, and with `capacity = 1` they run one at a time. A server that answers a `get` from its cached results starts no run and reports no `timings`. `barca docs contract`, "get and run: where the time went".
- A second target after a space (`barca get a b pipeline.py`) was refused with `'b' is not a .py file`. The error now says how to pass it: `barca get a,b pipeline.py` plans, polls the sensors and backs up once for every target, where one command per target pays that each time (#1160).

### Performance

- **No step waits for a sink's destination (#1006, #1158).** A step used to hold its slot until its sinks were written: a 2 s step with a slow export kept the next step waiting, and an asset with thousands of small dataset keys on an object store took tens of minutes at 0.0 s of compute, one key after another (about 11,500 files in 35 minutes with one worker). A step now prepares its sinks as local files and is done; one publisher process per run moves them to their paths while the steps go on, sinks of up to 8 MiB 16 at once and larger ones one at a time beside them, and the run waits for it at its end. This holds with one worker, and with or without `batch=`. A dataset prefix's marker is read once per run, not once per key. Against the Azure emulator on one machine, 2,000 keys in calls of 50 with one worker take 7.3 s instead of 29.5 s, and the calls' own `write` time is 2.6 s instead of 27.7 s; with 0.2 s added to each key's swap, 40 keys with one worker finish in under 6 s where one at a time is 8 s of swaps (`python/tests/test_sink_publication.py`). Not measured against a real object store. Limits: while more than 8 GiB of prepared sinks wait in `.barca/staging/`, a step writes its sinks itself, in its slot, as before; the budget is not configurable yet. The layout of a dataset is unchanged (`dim=value/part-0.parquet`).
- **Artifacts of up to 8 MiB are uploaded to the store 16 at once (#1158).** The transfer helper sent `transfer_concurrency` (4) files at a time whatever their size, so 150,000 small artifacts were bound by four requests in flight. Small uploads now go 16 at once beside the larger transfers, which keep `transfer_concurrency`. `barca docs remote`.

## 0.47.1 (2026-12-01)

### Bug Fixes

- `barca gc` and the size checks of `barca serve` now keep the current result of a paused node until it is resumed. Before, a cache over its limit evicted it, and a keyed step that reads the node as its partition source failed with `PartitionSourceError`.

- Under `requested_first`, a scheduled step that reached `scheduled_max_wait_seconds` could stay waiting beside free server capacity, with the requested steps behind it, until another run released, withdrew or ended. No run was told when the step moved to the front, so none asked again. A waiting run now also asks again at that moment. Workaround on earlier versions: `admission = "first_come"` (#1152).

- `barca resume X --downstream` (and `POST /pauses/resume` with `downstream`) no longer lifts a pause someone else set below `X`: it resumes `X` and, below it, only the nodes that the pause of `X` holds. A pause that names a node now takes it over from an earlier `--downstream` pause, so an operator's hold outlives an incident's resume in either order. To lift everything below `X` as before, resume those nodes by name or use `barca resume --all` (`barca docs incidents`, "Overlapping pauses").

- Compress served responses and poll visible asset rows, preserve readable health and schedule details, and expose empty results and row counts in the key explorer. Respect the OS theme and explain empty projects and worktree builds without the UI (#1044).

## 0.47.0 (2026-11-24)

### Breaking

- Run details (including the deprecated `/status/{run_id}` alias and Python `Client.status`/`Run.wait`) now use `{run, steps, steps_page, explanation}`: read execution status, outcome, scope, and control under `run`. Run-list rows use `run_id` instead of `id`/`handle`, and `failure: {node, error}` instead of `first_failure`. Local history timestamps now use RFC 3339 UTC.

- Run infrastructure and request failures now use `failed` instead of `error`, including restored outcomes and history filters. Error envelopes retain their cause and exit codes; use `--status failed` to include legacy error records. Activity status counts use `pending` and fold former `error` counts into `failed`.

- Schedule API timestamps (`next_fire`, `last_fired`, `last_skipped`, `late_since`, and `paused_until`, plus `/state` `next_run`, `prev_run`, and `late_since`, and `/pauses` schedule `paused_at` and `until`) now use RFC 3339 UTC strings instead of Unix seconds. Parse them as timestamps rather than multiplying by 1,000.

- Server requests now hold paused inputs even during hard refresh. `allow_paused` overrides paused targets only; paused inputs without a readable result fail instead of being recomputed (#937).

- Worker protocol version 6 adds explicit task-skip completions; worker helpers and coordinator must come from the same release (#811).

- `barca logs` and server logs now keep each multiline stderr write and failed-attempt traceback in one entry, with newlines in `line`, instead of one entry per physical line (#671). Stdout and old recorded logs keep their boundaries. Use `--pretty` when piping to a pager.

- Completed queued cancellation (`DELETE /runs/{id}` and `barca cancel --json`) now returns `status: "cancelled"`; running cancellations still return `"cancelling"` (#936).

### Features

- Run controls offer Including Manual (off by default) and explicit hard refresh with a scope confirmation. Server runs hold paused inputs across these options, dry runs, and queue recovery; an override permits only named paused targets (#937).

- Tasks can raise `barca.Skip(reason)` to record skipped work without retrying or producing a result. Scheduled skips preserve the failure streak; history, run outcomes and schedule inspection distinguish them from success and failure (#811).

- Read latest completed results without execution using `barca get --cached-only` and `barca.get(cached_only=True)`, locally or on a server. Disk then store lookup, strict `--cached-only=local`, typed `CacheMiss` (exit 1), and per-key outcomes preserve explicit selection.

- Run history and the run page retain the original worker-fatal cause and distinguish recovery after worker replacement from terminal retry failure, without hiding independent failures (#1106).

### Bug Fixes

- Run-log polling preserves live completion when the database snapshot is older. Toolbar refresh controls reserve their space during loading, preventing the asset table and graph from shifting.

- A refresh killed before recording a new result no longer leaves an incremental freshness proof that can serve pre-refresh data. Bulk incremental reads also exclude invalidated results.

- Older metadata databases migrate newly added tables before extending their columns, so databases predating schedule tick history remain readable.

- Accepted queued runs appear as `pending` in API and local CLI history before execution, survive restart, and retain one request identity through cancellation or requeue. Queue admission and history commit atomically (#943).

- Cache-aware retries after a failed refresh no longer revive pre-refresh downstream results. Invalidation survives restart and repeated failure, respects partition/cutoff/pin scope, and is acknowledged before computation against a remote ledger; remote refresh requires a server with this support (#939).

- Preserve the original partition, refresh, batch, pause and tick scope when replaying a run; retry task followers using their task kind (#938).

- The UI’s Run button for tasks now brings upstream assets up to date using the cache, like `barca run`, instead of implicitly forcing `--refresh-all` and recomputing Manual upstreams (#937).

- Cancel live server-owned runs directly from run-list rows, running and queued entries, run notices, and running badges. Unknown write access keeps Cancel visible but disabled with an explanation (#933).

- Run detail identifies cancellation ownership. CLI-owned and interrupted runs explain where to stop or reconcile them instead of offering a Cancel action that fails with “already finished (running)” (#934).

- Live runs report cached steps as phases are decided, including expanded partition keys; CLI, history and UI progress include them before completion without double-counting recovery (#942).

- Warn once per partitioned node when `--refresh --no-cascade` serves cached keys downstream of refreshed assets, including downstream fan-ins and dry-run reports (#940).

- Ordinary server gets of provably fresh cached targets now read independently of saturated pipeline capacity, using bounded I/O and GC-protected artifacts. Missing/stale results and explicit refreshes retain execution admission (#1133).

- Recover queue-owned predecessor runs even when their host or PID cannot be checked. Retain stopped executions and their logs across server requeues, link them from run detail, and keep local log followers waiting for the next execution (#930, #931).

- Cancel, drain timeout, forced stop and local SIGTERM now stop worker process groups, including inherited subprocesses and suspended `parallel()` callers. Children that ignore TERM are killed after the grace period even when their worker has exited (#935).

- Cancelling a run just requeued by server drain durably removes it so a restart cannot run it. Hanging partition-key and `batches_by` resolvers stop on cancellation, with a bounded subprocess shutdown (#936).

- Record a successful retry after a server requeue even when the same run id and run hash already have a failed step. Earlier failure evidence remains in history, and the successful result is cached (#929).

- Terminal Ctrl-C now drains server-owned workers instead of interrupting their running steps; the drain deadline requeues remaining work and a second signal still cancels it (#926).

- A server refresh resumed after a drain/restart reuses completed assets and partition keys whose current-hash success was recorded since the original request was accepted. Tasks can still repeat, including side effects (#928).

### Documentation

- Set `KillMode=mixed` and an explicit stop timeout in the systemd recipe so stopping the service lets Barca drain its workers; clarify container signal delivery (#927).

### Performance

- Compile CLI and run orchestration for smaller resident code, restoring incremental coordination memory headroom without changing performance budgets or worker parallelism.

## 0.46.4 (2026-11-22)

### Bug Fixes

- Warn when metadata was last written by a newer barca, and have `barca doctor` check the running version against `pyproject.toml`'s barca dependency (#672).
- Warn once per sensor per CLI/server process when `(True, value)` supplies a non-`None` value: it always counts as changed. Return the value alone for comparison or `(True, None)` for a silent explicit change (#673).
- Refresh locked OAuthLib, OpenTelemetry API and Astro dependencies to their patched versions (#1112).

### Performance

- Share transactional metadata writer-version trigger programs and move doctor requirement parsing into its finite Python helper, reducing coordinator memory without external Python dependencies.

## 0.46.3 (2026-11-22)

### Bug Fixes

- Prevent DuckDB 1.x from hanging while binding batched inputs that read multiple remote Parquet files.
- Wait for observed server queries in the Runs UI filter test, so loading rows cannot race its request assertions.
- Generate UI bindings in one library-only Cargo invocation, avoiding duplicate feature builds and unrelated integration binaries that exhausted release CI disk (#1121).
- Make the overlapping-refresh release check respect the five-minute store-check window before requiring repair, and cover the deferred repair and changed-bytes warning against real object stores.
- A loopback server refuses foreign HTTP Host names before dispatch, preventing DNS rebinding. Trusted reverse proxies can list exact DNS names in `[server] allowed_hosts`; loopback CLI/UI access and the owner-only project socket keep working (#998).
- Pinning an asset no longer removes unrelated partitioned nodes from status prediction: their cache state and partition counts remain visible (#1069).
- Make the owner-server and estimate checks wait for observed progress on loaded runners, measure estimate error against recorded completion, and keep interrupted event streams scoped to deliberate server stops (#1096).
- Batched nodes split across worker streams no longer stall when the planner packs multiple chunks of the same node or chain into one stream (#1100). Stream adjacency no longer makes unrelated work depend on each other; declared input dependencies and batch boundaries are preserved. This fixes cold runs and explicit refreshes at larger pools, including small pools with several partitioned chains.
- Preserve input types for remote-only and batched parquet reads: Dataset inputs are fetched locally, and batched DuckDB/Polars readers use Barca's filesystem and credentials. Optional annotations such as `list[ds.Dataset] | None`, `Optional[T]` and `Union[T, None]` retain the inner reader; `pa.Table` also selects Arrow rather than pandas (fixes #1103 and #814).

## 0.46.2 (2026-11-22)

### Bug Fixes

- A batched node (`batch=`) is never called with a single key (fixes #1099; affects 0.32.0 to 0.46.1). A worker lease that started with a step of another node could take the first keys of a batched call into it: the lease was sent without the call, so the function got a bare key where it takes a list, and those keys were written empty (or wrong) with no batch id while the rest of the call ran normally. A lease now never mixes keys of a call with other steps. As further guards, every key of a batched node that is loaded without a planned call gets a call of its own (and the run warns that the plan gave it none), and a worker that is handed a step of a batched node with no call runs it as a call of its one key. On 0.32.0 to 0.46.1, `weight=2` on a batched node avoids the problem (a step with a weight above 1 is leased alone).

  It can happen on a cold first run, with no cache eviction and no warm cost estimates.

  **Upgrading does not repair results already written.** A key written empty under an unchanged run hash stays a cache hit, and so do the consumers that read it.

  To find affected keys, query the project's metadata database:

  ```sql
  select run_id, node_id, batch_id from materializations m
  where status = 'success' and rows = 0
    and exists (select 1 from materializations p
                where p.node_id = m.node_id and p.run_hash = m.run_hash
                  and p.id < m.id and p.status = 'success' and p.rows > 0)
  ```

  This misses a key whose first run was empty (no earlier non-empty row) and a wrong result that is not empty. Also check `rows = 0` on any node that must never be empty, downstream nodes included, and `batch_id is null` on batched nodes.

  To repair, refreshing only the batched node is not enough: its consumers stay cached on the empty results. Refresh the batched node and run every final target that reads it:

  ```
  BARCA_POOL_SIZE=1 barca get <final target> --refresh <node> --batch <node>=all
  ```

  Keep the pool at 1 (on a server, capacity 1, which is one worker) because of the known issue below.

  Known issue, not fixed in this release: a run that contains a batched node split across two streams can stall on a pool of 14 or more workers (pool size 2 in one pipeline). A pool of 1, and a server at capacity 1, do not stall. See #1100.

## 0.46.1 (2026-11-21)

### Bug Fixes

- The scheduler bounds metadata waits and coalesces delayed live slots to one run per schedule. A queued scheduled run and its restart cursor are committed together (#1087).

- A writable server restarts its scheduler after an unexpected exit. Health and the optional schedule summary report scheduler progress, the current wait and restart history. Health reports degraded during restart backoff or when the loop stalls (#1087).

- Metadata trim no longer burns time and holds the metadata lock while freeing nothing. Inside `barca serve`, automatic trim keeps the used size under the share; the file shrinks on `barca gc`: a pass works to the pages that hold data, never runs a full `VACUUM` or a checkpoint under the lock, and waits at most 250 ms for each lock before it stops (`busy`). On a server that is never idle, automatic trim does not remove history (old results, old runs and logs): while any run is running or queued, of any owner (a failed check counts as running), it clears component records and run reports only and reports `live_run`; run `barca gc` in a quiet window. Safe online history removal is planned for 0.46.2. A CLI command (`barca get`, `barca run`) trims as before, compacting when no run is alive. A database from an older format that lacks an index the online pass needs is skipped (`needs_gc`) instead of failing every command. A pass that freed nothing backs off from one minute up to 30, starting sooner when the file and its log grow by a tenth, 200 more runs finish, or `barca gc` runs; the backoff and the last outcome survive a survey and `barca gc`. The last pass is in `disk_usage.metadata_trim` of `barca status --json` and the server's status (bytes before and after, used bytes, records cleared per tier, the longest lock hold, and `reason`: `busy`, `needs_gc`, `live_run`, `nothing_eligible`, `vacuum_deferred` or null) (#1082, #1087).

- Cache lookups now reset their prepared SELECT when the lookup ends, so a read-only observer releases the SQLite read snapshot as soon as it has its result (#1087).

- A worker whose DuckDB database is invalidated (after a DuckDB fatal or internal error, every later statement in the process fails with `FatalException: database has been invalidated`) is replaced, and the step that hit it is tried once more in a fresh worker, whatever its `retries`. The worker used to stay in the pool and every DuckDB step it was given next failed the same way: one fault became 1,462 failed steps in one run (#1083).

## 0.46.0 (2026-11-20)

- Internal: `barca-core` is dissolved into crates that match its layers (`barca-store`, `barca-decide`, `barca-run`, `barca-analysis` and `barca-service`, the one crate the CLI and the server import), with child processes and the socket protocol in `barca-proc`, the Python frontend in `barca-python` and the graph in `barca-model`; `barca-decide`, `barca-analysis` and planning (`barca-compile`) take a graph and do not depend on the frontend (`docs/engineering/crate-split-2.md`, #1056); no behavior change.

- Internal: before that split, the layers were made real inside the crate (#1056): helpers and types moved to the layer that owns them, the storage modules name no higher layer, the dry-run prediction and run sizing moved out of the run orchestrator into the decisions layer, the read models (status, health, rollup, estimates) depend on each other in one checked order, and the renderer is named by nothing below it (a run's progress lines live with the run orchestrator). The wrong-way module edges went from 42 to none and the largest dependency cycle from 38 modules to none; each crate keeps a layering test. No behavior change.

- Internal: barca-compile's modules have a checked dependency order and no longer form a cycle (#1056); no behavior change.

- Internal: barca-server's modules have a checked dependency order (`docs/engineering/server-layering.md`, #1056): the 13-module cycle is gone, the server's state is seven sub-states in place of 26 fields and a handler takes the one it uses, and `handlers.rs` is split by route family. Its unit tests no longer create `.barca` in the crate's source directory. No behavior change.

- Internal: the graph barca plans is an intermediate representation of its own (`barca_model::ir`: a node is its declaration, an opaque definition fingerprint, how to invoke it and the frontend's findings), produced by the Python frontend and no longer the parser's type; the graph and planning modules of barca-compile name no frontend module, and a test shows a graph written as JSON and read back plans and hashes identically (`docs/engineering/ir.md`, #1056). No external format, no behavior change.

- Internal: the CLI turns a command into one checked request and decides in one place where it runs (this machine, a named or configured server, this project's `barca serve`), from one table of where each command can run that the `--server`/`--local` usage errors and `barca docs server-mode` are held to; its modules have a checked order with no cycle (`docs/engineering/cli-layering.md`, #1056). No behavior change; `barca docs server-mode` now lists every command `--server` and `--local` apply to (`queue`, `pause`, `resume`, `cancel`, `pin`, `unpin` and `gc` were missing).

- Internal: the web UI's unit tests and kit page read what the server computes from files a Rust test generates from a fixture project (`ui/src/lib/testdata/served/`, regenerate with `BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca-service ui_fixture`) instead of from values typed by hand, and the fixtures' own table from a health to a reason and a cause is gone (#1056); no behavior change.

- Internal: run detail, the run list, the run queue, a schedule's entry, pauses, pins and a server's health are typed views computed in one place (`barca_service::served`, #1056). `barca history RUN_ID` and `GET /runs/{run_id}` read one function, the server passing the runs it holds in memory as an overlay; `GET /runs` is `barca history`'s list with that overlay on top. `GET /health`, `/schedule`, `/pauses`, `/pins`, `/project`, `/auth/status`, `/auth/tokens`, `/runs/{run_id}/logs`, the `202` of `POST /runs` and the answer of `DELETE /runs/{run_id}` are structs in place of hand-built JSON, byte for byte what they were (a test compares each with the old body); the CLI renders `barca queue`, `barca pause` and `barca resume` from them and the web UI imports their generated TypeScript in place of 12 hand-written copies. No route's keys, types or words change; a schedule's times stay unix seconds in `GET /schedule` and RFC 3339 in `GET /state`.

- Internal: the Python helpers Rust starts share one envelope (request, stdout guard, lifeline, exit), `barca sql` and the server's query helper share one tables module, and the worker's single-step and batched runners share one step lifecycle; no behavior change (#1056).

### Breaking

- **In a project where `barca serve` is running, `barca get` and `barca run` are submitted to that server's run queue instead of running in the command's own process (#1056, #1054).** The server now listens on a Unix socket in its project, `.barca/serve.sock` (`.barca/envs/<env>/serve.sock` for a named environment), and a command typed there finds it. Before, the command knew nothing of the server, opened the same metadata database and waited on its lock; behind a server recording runs that wait could end after 60 seconds in `timed out ... waiting for .barca/metadata.db.lock`. Now `get` and `run` wait for a run slot, the server executes its deployed files (not an edit it has not loaded), and the result prints as with `--server`; stderr says once `[barca] server .barca/serve.sock (this project's barca serve; --local runs on this machine)`. **Replacement: `--local`** runs the command in its own process as before (`barca get total --local`). `status`, `history`, `stats`, `logs`, `sql`, `queue`, `pause`, `resume`, `pin`, `unpin` and `cancel` are answered by the server the same way; with a `--read-only` server the reads are answered and a write is refused with a pointer to `--local`. With no server nothing changes and the check costs one or two `stat` calls. `barca docs server-mode` ("In the server's own project") has the table.

### Features

- A requested run can queue last (experimental): `barca get` / `barca run` with `--queue last` on a server (`--server`, or in the project a `barca serve` is running in), or `"queue": "last"` in the body of `POST /runs`, joins the run queue behind every waiting run, the scheduled ones included, and is ordered with scheduled work from then on: for a run slot (the scheduled runs and the runs queued last start in the order accepted; no slot past `max_runs`) and for the shared capacity (its steps wait as a scheduled run's do, `scheduled_max_wait_seconds` included). For starting a large backfill by hand without delaying the schedules. The default is unchanged: a requested run still starts ahead of waiting scheduled runs. `queue` is `"last"` in the answer of `POST /runs`, on the run's entry in `GET /queue` and `barca queue --json` (the table says `queued last`) and in `GET /runs/{run_id}` while the run waits or executes; the place survives a restart while the run waits. `--queue` is a usage error (exit 2) on a command that runs on this machine. See `barca docs serve-ops`, "Queue a run last" (#1056).

- **A node's last attempt and typical run time, and what a pause would cover, are served; the web UI stops working them out (#1056).** `barca status --json`, `GET /state` and `GET /nodes` rows gain `last_attempt` (`never_run`, `success` or `failed`: `failed` when the last materialization failed or any key last failed) and `typical_run_seconds` (the median of the node's recent successful executions, times its number of keys for a partitioned node; `null` with none on record). `barca pause TARGET [--downstream] --dry-run` pauses nothing and prints what the pause would cover (`covers` in its JSON, `GET /pauses?target=&downstream=`): the nodes the target names, the nodes below them, and the schedules whose ticks reach them, each with how (`self`, `target`, `input`, `downstream`), found by the scheduler's own walk. The web UI reads these in place of its own arithmetic and graph walk, so its "Blast radius" lists the schedules the scheduler would actually hold back: a schedule above a `Manual` asset is no longer said to reconcile it, and a schedule elsewhere whose tick computes a node below the asset is now listed. All three are experimental (`barca docs status-fields`, "Last attempt" and "Typical run time"; `barca docs incidents`, "What a pause would cover"). The check that the UI only renders (`scripts/check-ui-layering.py`) now also reads run, step, queue and materialization statuses, what each kind of `ui/src/lib` module may import, and requires every count, order or produced word it can see to be registered with a reason.

- **`barca serve` listens on a project socket, owner-only and without a token (#1056).** `.barca/serve.sock` serves the same HTTP API as the TCP address. The file is mode `0600`, and a request over it needs no `BARCA_SERVER_TOKEN` even with project tokens on: whoever can open it can already write the database beside it. The server removes it when it stops; a killed server's socket refuses connections, is ignored by commands and is replaced by the next server. A project path too long for a Unix socket leaves the server without one, with a warning at startup. Specified in `specs/behavior/execution.md` ("A command beside a server"), `specs/behavior/server-authentication.md` and `specs/interfaces/dot-barca-layout.md`.

- **`POST /gc`, and `barca gc` beside a server is run by the server (#1054, #1056).** The eviction takes its turn with the server's own writes, and the server protects what its runs in flight hold result by result instead of holding back every current result. `barca gc --local` evicts in the command's own process; `barca gc --server URL` asks a server to evict its own cache. `--server` and `--local` are now accepted by `gc` (and named in the error for commands that take neither).

### Performance

- **A barca process keeps one connection to the metadata database, and the read commands do not take its lock (#1056, #1054).** Every database operation opened the database twice and closed it, and the read commands (`status`, `history`, `stats`, `logs`, `doctor`, what `sql` reads) queued on the lock with every writer. A process now keeps one connection for its lifetime, still taking the lock for each operation, and checks under the lock that the files at the path are the ones it has open (a restore or reset gets a new connection); the read commands read the database in place, as a server's routes do. Measured on release builds: a trivial `get --refresh-all` opens the database 4 times, down from 16, with coordinator CPU 8.0 ms against 10.6 ms (median of 40) and the same peak memory; `scripts/perf-gate.py`'s 5,000-key incremental run 9.4 to 10.0 ms of CPU against 15.0 to 23.3 ms. `BARCA_TRACE_TIMING=1` prints how often and how long a command held the lock, and each `VACUUM`. After a read command, an empty `metadata.db-wal` and a 32 KB `metadata.db-shm` stay beside the database until the next command that writes ends (a read-only connection cannot remove them; `barca docs layout`). Design and safety tests: `docs/engineering/metadata-owner.md`.

### Bug Fixes

- **`GET /runs` stays prompt on a server that has finished many runs (#1056).** A server remembers the runs it finished in the last hour, and the run list asked the database about each of them on every request: a page of 50 took 0.8 s beside 2,000 finished runs on a server doing nothing else (0.4 ms a run; 0.41.0 measured the same). It now asks only about a run that is still going or never wrote its row: 5 ms for the same page. A finished run whose row the metadata trim has deleted is no longer listed again from the server's memory.

- **A run list never counts fewer runs than it lists (#1056).** `GET /runs`, `GET /history` and `barca history` count the runs and then list them, each read at its own moment beside a server that is recording; a run recorded between the two was listed without being counted, so a response said `"total": 18` over 19 runs with `"truncated": false`. Found by holding a real `barca serve` up for ten minutes beside CLI processes (`tests/simulation/owner_serve.py`, new); the total is now at least the number of runs listed.

- **A process waiting for the metadata lock gets a turn (#1054, #1056).** A process that took the lock again right after releasing it (a trim's batches, a run recording step after step) left gaps of microseconds, and waiters, which poll, found one only by chance. A waiter now marks the lock file (its modification time; the file stays empty) and the holder leaves the lock free for 8 ms before its next operation. On a 5.2 GB metadata database (`benchmarks/metadata_lock/fixture.py`), `barca gc --local` trimming it beside a loop of `barca get --local`: 37 runs finished and none failed, the longest wait for the lock 11.8 s (one `VACUUM`); before, 7 finished, one failed after the 60 s wait, and the longest wait was 57.7 s. The trim's run deletions hold the lock for at most about 100 ms a batch (up to 1.1 s before) and eviction marks are recorded 1000 at a time. `VACUUM` remains one hold (3.4 to 4.8 s on that database), and runs only when no run is alive.

- **A number the CLI reads from a server is printed as the server sent it (#1056).** `barca history --server --json` and the other commands that read a server's answer into a typed value could print a float one unit in the last place off (about one value in fifteen), so the same run's `elapsed_seconds` read differently here and through a server. JSON floats are now parsed exactly.

- **`barca history RUN_ID --json --limit N` says where the rest of a run's steps start, as a server does (#1056).** `steps_page.next_offset` (the position of the first step not listed) was set only when the run was read through a server; the same run read from this machine's database had `truncated: true` and no `next_offset`. Both read one function now. The key is absent, as before, when every step is listed.

- The web UI reads four more answers from the server in place of working them out (#1056): a
  grouped page's `N running` is its scope's `running` in the rollup, a partitioned node's
  waiting keys on the graph are its served `behind` and `blocked`, the Schedules page reads a
  schedule's standing, next slot and pause from `GET /state` alone, and a failing row's error
  line on Assets, Tasks and Sensors (and a blocker's in the node panel) is its root's `detail`.
  A node declared in several groups now counts as running only under the group the rollup
  counts it in, as the health bar beside it already did. Code with no importer is gone.

- **`barca status` and a server compute health, schedule standing and estimates from one implementation, and agree on a typical duration (#1056).** The server rebuilt what `barca status` builds, and the two took a node's typical duration differently: over an even number of recent successful runs the server took the lower of the two middle values, `barca status` their mean. For a node with runs of 0 s and 12 s, `GET /state` estimated it fresh 5 s after its schedule's next tick and `barca status` 10 s after. Both now fill one inputs type in barca-core and read the mean of the two middle values, as schedules' typical times already did. What changes on a server for a node with an even number of samples (at most 20): `durations.median_seconds` of `GET /state`, and what is made of it there and in `GET /nodes`, `GET /state/rollup` and `barca.nodes` (`expected_fresh_at`, a root's `action.estimated_seconds`). `durations.p95_seconds` is unchanged (nearest rank), and so is everything `barca status` printed. No key or type changes.

- **The error after 60 seconds of waiting for the metadata database's lock names the process holding it (#1054).** `timed out after 60.0s waiting for .barca/metadata.db.lock: another barca process is holding the metadata DB (held now by pid 4312 (barca serve --port 8274))`, read from the kernel's lock table on Linux (elsewhere it says the holder could not be named), with a pointer to the server in the project. `BARCA_TRACE_TIMING` prints how many of a run's lock acquisitions waited, their total and the longest. One read of the kernel's lock table can skip a lock that is held while other locks are taken and released (about one read in a hundred with four threads doing so), and the table identifies a file by an inode number that another filesystem repeats. The table is now read up to five times, a process is named only if it has the lock file open, a lock found free meanwhile is taken instead of reported, and a holder the table does not list (outside this container, or on another machine) is reported as that.

### Documentation

- **CI's merge tier runs the Rust tests a change can affect, not the whole workspace (#945, #1056).** `scripts/ci-rust-tests.py` maps a diff to the crates that own the changed files, the crates that depend on them (read from `cargo metadata`) and the tests that read a changed file from outside their crate (site pages, specifications, UI fixtures, the guards that scan every crate), and prints the reason for each crate in the `changes` job. A change inside `barca-server` runs 300 of the 1,578 tests and a site page 95; a diff no Rust test reads runs none. The root manifest, `Cargo.lock`, the CI workflow, `python/barca/` and any path the script does not know still run everything, as does a release (the full tier) and a pull request labelled `ci-full`. `scripts/check-fast.sh` uses the same selection; `--rust-all` runs every Rust test. A test broken by a change the selection considers unrelated is found by the next release's full tier, not at the merge.

## 0.45.0 (2026-11-19)

- Run counts reflect active worker steps. Queue and history rows summarize multi-target runs, the queue explains its extra requested-run slot, and run details distinguish attempts, steps, planned nodes and unreached work (#1042).

### Breaking

- **On a server with a shared capacity, a requested run's steps go ahead of a scheduled run's (#1003).** With `[server] capacity` (or `barca serve --capacity`), steps were admitted first come, first served across runs, so a run someone asked for that overlapped a scheduled run took turns with it step by step: at `capacity = 1`, a request of 85 steps that took 43 s alone took 202 s beside a scheduled run of 110 steps. Now a step of a requested run (`POST /runs`, the web UI, a `--server` client, an agent: anything a schedule's tick did not start) is admitted before a step of a scheduled run, and the request takes 44 s; the scheduled run's own wall time was unchanged in the runs measured. Requested runs are admitted in the order they first asked, not interleaved with each other, and scheduled runs likewise. Nothing running is stopped. A scheduled step that has waited `[server] scheduled_max_wait_seconds` (default 120) goes next, so requests cannot starve a schedule; the bound is per step, so under requests that never stop a scheduled run advances about one step per bound. A run now gives back the weight of a step that ended in the same call that asks for its next step, so another run cannot take it in between. `[server] admission = "first_come"` restores the old order. `GET /queue` `capacity` gains `admission`, `scheduled_max_wait_seconds` and an `origin` (`requested` or `scheduled`) on each waiting step, and the web UI's waiting steps show it. `barca docs serve-ops` ("A capacity shared by every run") and the resources specification (version 3) state the rule.

### Features

- Freshness rollups put roots that need someone first, label aggregate gap in node-time, and show a one-time command for unscheduled chains. Group tables put actionable groups first and root panels show what they hold (#1041).

- Status reports cause counts, filters by cause, health or root, scopes groups by name and reads a server rollup at the current second with `--now`. Use `barca cancel RUN_ID` to cancel server work (#1043, #932).

- **The key explorer renders served keys, and the graph view and the sidebar use the health
  map's words and colours (#1036).** `barca status NODE --keys` takes the explorer's filters
  as flags, all of which must hold: `--state`, `--needs-run` (the keys a run computes),
  `--value DIM=V[,V]` (repeatable), `--range DIM=FROM..TO` (a stretch of a dimension, in its
  own order), `--error N` (one error group's failed keys) and `--match TEXT`; `--sort
  key|state|attempted|elapsed|size|rows` orders them and `--offset N` pages them with
  `--limit`. Its JSON gains `offset`, `needs_run` (how many of the keys that match a run
  computes), `selection` (what matches as `barca get --partition` takes it: a rectangle when
  the keys form one, a list of keys otherwise) and each key's `values`; the table prints how
  many keys match and the `barca get` line that computes them, and numbers the error groups.
  `barca status NODE --overview` is new: the counts, what is wrong and where (each error of
  the failed keys, then the blocked, stale and never-run keys, with the dimension values they
  sit in and the commands that list and run them) and the grid's rows. A server answers both
  itself, with the function a local command uses: `GET /assets/{name}/partitions/keys`
  (`state`, `needs_run`, `value`, `range`, `error`, `q`, `sort`, `limit` up to 1000, `offset`)
  and `GET /assets/{name}/partitions/overview`; `--server` prints the same text and JSON, and
  reads page after page for `--all`. The web UI's key explorer draws these two answers and no
  longer downloads and decodes the whole grid: a filter, an order or a scroll asks the server
  for a page of 200 keys, so a node with 100,000 keys costs the browser about 45 KB a filter
  (the grid it read before was 2.3 MB) and the route 1 to 25 ms; its column headers order the
  keys. `GET /assets/{name}/partitions/key` and `barca status NODE --key --json` gain
  `needs_run`. The graph view's cards, a group's card, the legend and the sidebar's lines for
  files and groups read as the health map does (`failing`, `overdue`, `no refresh path`,
  `queued`, `undecided`, `catching up`, `fresh`), each a dot in the map's colour, in place of
  the cache-state and health words; a node a failure upstream holds reads `failing` and its
  tooltip names the failing node. Each entry of `files` in `barca status --rollup --json` and
  `GET /state/rollup` gains `causes` and `fresh`, which the sidebar reads. The layering table
  holds three exemptions fewer. Fixed on the way: `GET /assets/{name}/versions` and `barca pin
  --versions` refused a key of a node with several dimensions in most processes (`name exactly
  one key with every partition dimension`), because the dimensions were compared in the order
  a hash map held them, so the explorer's key panel often had no Versions section.
- **The assets table's filter chips, row order and key counts come from the server (#992).**
  The chips of the Assets, Tasks and Sensors pages are the health map's parts (`failing`,
  `overdue`, `no refresh path`, `queued`, `undecided`, `catching up`, `fresh`): a row falls
  under its served `cause`, and with no other filter a chip's count is the rollup's own, read
  from the new `kinds` (`asset`, `task` and `sensor`, each `{nodes, fresh, causes}`, for the
  whole scope and for each entry of `files` in `barca status --rollup --json` and
  `GET /state/rollup`); under a search or another filter it counts the rows listed. Rows are
  ordered by the served order of the causes, what alarms first, instead of a rank of cache
  states. "N keys wait on X" and the key bar read counts instead of a state's `detail`
  sentence: a partitioned node's `partitions` gains `blocked` and `blocked_on` (the keys that
  wait on the failed keys of an input, and that input's id) and `behind` (the missing keys a
  run computes), in `barca status --json`, `GET /state` and `GET /nodes`; a node entry's
  `keys` in the rollup gains `cause`, which colours the band of its keys that are behind.
  Links written with the old chips still open (`failed=1` and `blocked=1` read
  `state=failing`, `state=cached` reads `state=fresh`); other `state=` values of the old
  vocabulary are ignored. Every exemption the layering guard held for this issue is removed.
- **Every place the web UI shows a state says when it will be fresh, or why there is no
  estimate (#968).** A node's row and panel read `fresh ~15:05` (the server's
  `expected_fresh_at`, to the minute and rounded up), `rechecked 15:00` where a tick will only
  look (`recheck_at`), or `no estimate:` with the reason; the panel adds the cause in the
  health map's word, the root that holds the node with a link to it, the root's fact and what
  clears it, how many ticks missed the node and what the last one found. A group's row reads
  `all fresh by ~15:02`, `152 with no estimate`, or both, from its rollup entry, in place of
  "Last success · oldest member", and the State column, its bar and the page header's bar use
  the map's cause words and colours (`1 failing · 84 catching up`, `all 116 fresh`), so a page
  has one legend; "worst first" orders rows by the served `weight`. The Schedules page takes
  late from the server alone and shows each schedule's next slot, its typical queue wait and
  run time, and `queue-bound` with what to do, late and queue-bound schedules first; a
  waiting run in the queue says `starts in ~40s`. One field is new: every node carries
  `no_estimate`, why a node that is not fresh has no `expected_fresh_at` (`failing`, `paused`,
  `scheduler_off`, `no_path`, `undecided`, `missed`, `queue_stopped`, `no_scheduler_here`,
  `not_promised`; `null` for a fresh node and one with an estimate), in `barca status --json`,
  `GET /state`, `GET /nodes` and as a `barca.nodes` column (`barca docs status-fields`,
  "Times").
- **Roots rank by how far what they hold is from fresh, and that distance is served (#1028).**
  The to-do list put every root holding a node with no estimate first, by node count, so a
  `never run` root whose action is "wait" outranked a change holding four times as many nodes,
  and a failing node with what it blocks could sit below the first three. A root now carries
  `weight`: each node it holds counts 6 when someone has to act (`failing`, `overdue`,
  `no refresh path`) and 2 when it will be fresh without anyone acting or barca cannot say
  (`queued`, `catching up`, `undecided`). `roots`, and every entry's `held_by`, are ordered by
  it, the most first, a failure first among equals, then nodes, gap and id. A rollup entry
  carries the same measure as `weight` (a fresh node counts 1, so a fully fresh scope weighs
  its node count) and `weights` (by cause, and fresh); the web UI's health map sizes and
  colours its segments from those two fields and no longer holds a weight table, so the map,
  the list and the CLI order things by one rule. `barca status --rollup` prints `Distance from
  fresh: 1728 (weighted nodes); 698 when every node is fresh` under the gap line and `weight N`
  on each root; `--json`, `barca status --json` (`rollup`) and `GET /state/rollup` carry the
  fields (`specs/behavior/health.md`, "Distance from fresh").
- **The Runs page filters on the server, and `barca history` has the same filters** (#969,
  experimental). On a server that ticks every minute the page was filtering the 100 runs it had
  loaded: a status chip, the search and a click on a bar of the chart all missed what was not
  on the page, and "Hide schedule runs" also hid the runs recorded before barca stored what
  started a run. Now each of them is a query of `GET /runs`, by the name of the matching
  `barca history` flag, and the list, its `total` and the chart are of the runs the filters
  keep in the whole history: `status` (now a list, as `--status`; `not_successful` is every
  status of a run that ended without succeeding), `not_triggered_by` / `--not-triggered-by`
  (an exclusion, so a run with no recorded trigger stays), `since` and `until` / `--until` (a
  window of start times: a bar of the chart is its `at` and `until`) and `search` / `--search`
  (text in the run id, target or job). The database keeps the runs, each filter from an index,
  so `barca history --triggered-by` and the other filters no longer read every run: on 500,000
  runs a status, a trigger or a window answers in a few milliseconds and a text search in about
  a tenth of a second (a new index, `idx_runs_search`, built in about two seconds when a
  database of that size is first opened). The page hides a schedule's runs until asked and says
  under the chart how many that is in the last 24 hours and how many of them did not succeed
  (`activity.excluded`); the browser remembers the choice. `activity` (and
  `barca history --activity`, which now takes `--status`, `--not-triggered-by` and `--search`)
  gives each hour its `until`, the median time of its finished runs (`median_seconds`) and what
  most of its unsuccessful runs say went wrong (`failure`), which a bar's tooltip shows; the
  chart states the time zone its hours are in. Runs in progress come first in `GET /runs`
  whatever `limit` lists, so a long backfill no longer drops off the page behind a hundred
  newer runs (#941). A step served from cache no longer reads as executing in a run the server
  started, nor the node after it as queued (`now`, the `running` field of `GET /state`): a
  cached node the run has not touched counts as done unless the run was asked to refresh. A
  finished run's panel lists its slowest steps.
- **A run accepted while `barca serve` drains says it waits for a restart (#1011).** A draining server still accepts runs and queues them for the next server, but its answer looked like any queued run's, though the run waits for the whole drain (up to `[server] drain_timeout`) and the restart. `POST /runs`, each entry of `GET /queue` and `GET /runs/{run_id}` now carry `waiting_for`: `"restart"` for a queued run while the server drains, `null` otherwise. `barca get|run --server` prints `[barca] run RUN_ID is queued behind a restart (position N): the server at URL is draining and starts no run; it starts when the next server is up` on stderr in every mode, and the web UI's queue marks such a run `after restart`. A run accepted during a drain with no server started after it stays queued in the metadata DB until one starts. Experimental; `barca docs serve-ops`, "Stopping the server".

### Bug Fixes

- Read-only servers report the writer’s schedules, run slots, queue timing and freshness estimates. A stopped scheduler appears once at the top of the rollup (#1039).

- **A run's detail and an accepted run read the same wherever they are read.** `barca history RUN_ID` on this machine counts the run's planned nodes as a server does (`8 steps planned over 6 nodes`, `counts.nodes` in `--json`), when the files it ran still plan what it ran; before, only a server's answer had them. In the web UI, a node whose run was accepted reads `queued` until the run reports on it, where it read `running` before 0.45 and nothing after #1042.
- Health estimates respect paused dependencies, keep the first input change as the stale time, and disregard ticks that preceded an upstream recovery. Schedules report failure holds and in-flight skips, and a brief queue wait preserves the underlying change as the cause (#1040).

- **An unchanged `GET /nodes` poll is a `304` again.** Its `as_of` was the server's clock to the second, so the body and its `ETag` changed every second and a conditional poll was answered in full. It is now the start of the current minute, the instant `gap_seconds` is read at; the nodes are still classified on the clock to the second.
- **The transfer helper's connection no longer breaks or stalls under load (#1001).** With a remote artifact store, a run over a `collect` of a few thousand cached keys could fail with exit 3, `could not fetch N cached artifact(s) ... transfer helper exited`, and a large run could leave its uploads undone with the same message. When a new request reached the coordinator while a reply from the helper was only partly read, the bytes read so far were discarded, the next read began inside the reply, and the connection was given up. The coordinator now keeps a partly read frame and finishes it after handling the request, on the transfer helper's socket and on each worker's socket, which had the same defect under lighter traffic. With that fixed, the same runs exposed a second defect: the coordinator stopped reading replies while it waited to write a request, and the helper stopped reading requests while it waited to send a reply, so the run hung with both directions of the socket full. The coordinator now reads replies while a request waits to be written, and the helper sends a reply without holding the lock its request reader needs. Against an Azurite emulator, 3,000 cached keys failed 3 runs of 3 before and passed 15 of 15 after.
- **A server restart no longer recomputes a step that finished while its upload was in flight (#1002).** With a store, a step is recorded once its upload is confirmed. When a run was cancelled before that (the drain timeout of a stopping `barca serve`, which puts the run back in the queue, or a Ctrl-C), the upload was abandoned and the step left out of the record, although its artifact was complete on this machine, so the requeued run, or the next command, executed it again: a 3 s step with a 120 MB sink cost about 10 s to redo after a restart. A cancelled run now records such a step and keeps its upload pending, as it does for a failed upload (#390): stderr has `[barca] warning: 1 result not uploaded to <store> (...): the run was cancelled before the upload was confirmed; those steps finished, ...`, and the next run uploads it from `.barca/artifacts/` before its own work and takes the step as a cache hit. Changed for a Ctrl-C too: `barca docs remote` used to say a step whose upload was in flight is not recorded and runs again; it is now recorded, `unsynced` (local only) until the upload is done. A step stopped in the middle of its function is not recorded, as before.
- **A file sink is a copy of its artifact: a returned relation runs once, and the sink has the artifact's bytes (#1005).** A `@sink` file in its asset's artifact format (from `serializer=`, else its extension, else the artifact's) was written by encoding the step's result a second time. A returned DuckDB relation or Polars LazyFrame therefore ran its whole query again for each sink (a relation of about 8.5 s with a 12 MB local sink took 16–22 s instead of about 9), and a DuckDB aggregate could come out in another row order than its artifact. The worker now copies the bytes it wrote for the artifact (the pinned upload snapshot with an artifact store, else a private link taken before the artifact path was published), so the sink is byte-identical to the artifact; this covers json, pickle, parquet and csv, each key of a partitioned asset, a key of a batched call, symlinked sink paths and remote sink URIs. A cache hit that republishes such a sink copies the cached bytes without reading the value, so it holds what it held when the step ran. A sink in another format and a dataset sink are encoded from the result as before; a value that fell back to pickle still fails a `.parquet` sink. Sinks are still written inside the step and a failed sink still fails it. `barca docs sinks`, the artifact-formats specification (version 5).
- **Sink time is reported beside each step's time (#1004).** A step's sinks are written after its duration is taken, so the time they held the worker was in no step: a 355 MB sink left several seconds between steps that nothing accounted for, and a step's `barca.step` span ended before its sinks while the worker's `barca.execute` span went on. Steps now carry `sink_seconds`: in `steps[]` of `barca get --json` and `barca run --json` (summed over the keys that ran, and a new `--fields` value), in `barca history RUN_ID --json` and `GET /runs/{run_id}` (a new `materializations.sink_seconds` column; each sink's own time is `seconds` in the step's `sinks_json`), as `barca.sink_seconds` on the `barca.step` span, whose duration now ends after the sinks, and as `+ 9.5s sinks` beside a step's time in the web UI's run panel. `elapsed_seconds` is unchanged and stays the step's own time, so a step's time with its sinks is the sum of the two (`barca docs contract`). The worker reports the new fields within protocol version 5, as additive optional metadata.

### Performance

- **A run no longer reads every key's whole history to say why it ran (#1009).** At each phase boundary the plan-reasons lookup added in 0.43 read every row each missed step ever wrote, to use only the newest row and the newest success, so its time grew with the age of the database. It now reads those two rows of each step by index seeks. Measured at 300 partition keys that all miss, median of 5 runs, on a loaded 32-core machine: with the `fast` profile 1.7, 135 and 873 ms per phase boundary at 1x, 200x and 1000x history (0.5, 50 and 254 MB databases, up to 300k rows) became 1.7, 2.4 and 3.3 ms; with `--release` 1.2, 95 and 711 ms became 1.0, 3.0 and 2.6 ms. It takes a new partial index, `idx_mat_node_rest`, holding only failed rows and successes without an artifact (a ledger post's): opening an older database builds it, about 80 ms and 1 MB for 300k rows of which one in seven failed, and older binaries ignore it. CI's performance gate gains a `history` check: 300 keys with 200 times their history, the lookup under 25 ms.
- **`barca serve` no longer hashes an unchanged cached input again in every run (#1010).** With an artifact store, a cache hit's local copy is hashed against its recorded digest before a step reads it, and a server did that in every run for every cached input it read. It now remembers, for its lifetime, the copies it found to match (by path, device, inode, size, mtime and ctime to the nanosecond) and hashes one again only when one of those changed, so an edited, truncated, replaced or `touch`ed copy is still found and fetched again, whatever its size. A copy written less than 2 seconds before its check is checked once more next time instead of being remembered, a restarted server starts with nothing remembered, and the memo holds at most 131,072 files. Measured with Azurite on a loaded machine, a run that reads 300 cached inputs spent a median of 12 ms (10 to 14) in the check and now 1 ms (0.9 to 1.4), with no requests to the transfer helper; and with 3 inputs of 200 MB (a plain-directory store; the hash is of the local file whatever the store) 135 ms (133 to 137) and now none after the first run, the run taking 0.31 s instead of 0.41 s. `barca get` is unchanged: each command checks the inputs it reads once. Not detected, as before for the step's own read: bytes changed below the file system, or a clock set back by more than 2 seconds. `barca docs remote`, "Checking a local copy against the store".
- **Mid-size uploads to S3 go in parallel parts, and a sink's large files to Azure in parallel blocks (#1007).** s3fs put a file under about 105 MB as one request on one connection, so it uploaded at one connection's speed. Barca now sizes the parts itself: a file of 10 MiB or more goes as a multipart upload of 5 to 50 MiB parts, 10 at a time; a smaller one is still one request. Against MinIO behind a modelled 20 MB/s per connection (+10 ms), 32 MiB uploads in 0.59 s instead of 2.13 s and 96 MiB in 0.78 s instead of 5.24 s; at 5 MB/s, 96 MiB in 2.3 s instead of 20.3 s. On Azure, the files of a `@sink` (a multi-file put, which adlfs sent one block at a time) now go 64 blocks at a time: a 400 MiB sink file in 4.2 s instead of 27.1 s at 20 MB/s. A single Azure upload is limited to 64 blocks in flight instead of tens of thousands, so an artifact larger than 64 MiB holds at most 256 MiB in memory instead of the whole file (404 MB for a 400 MiB file before, 259 MB now), at the same speed. Which Azure files go in blocks is unchanged (over 64 MiB): smaller blocks measured faster behind the throttle and slower against Azurite unthrottled, and wait for a run against real Azure. GCS is unchanged. `barca docs remote`, "What happens during a run".

### Documentation

- **A proposal to separate a step being computed from its output being published (#1006), and a corrected drain rule.** `specs/proposals/computed-and-published.md` is an unapproved draft from the measurements of #951: a step is recorded and gives its capacity back once its artifact is complete locally, and the store upload and sinks are publications the run settles before it completes. Nothing in it is implemented. `specs/behavior/operations.md` (version 4) now states what a draining server does with a new request: it accepts and queues it, and the next server runs it. Version 3 said to reject it.

## 0.44.0 (2026-11-17)

### Breaking

- **`barca status` decides a node below a `Manual` or pinned node as a run does (#985).** A run (`get`, `run`, a scheduled tick) reads a `Manual` node, and an asset pinned with `barca pin`, as it is and never recomputes it; `barca status`, `GET /state`, `GET /nodes`, `barca.nodes` in `barca sql` and a node's partition grid predicted a recompute of it instead. So below a stale `Manual` node they said `stale` / `upstream_stale` (health `behind`), or `unknown` / `cutoff_pending` behind an `@asset(cutoff=True)`, for nodes that `barca get --dry-run` called `cached` and every tick found up to date. `cache.state` of those nodes changes: a node that is up to date against the held node's current result is now `cached` (reason `materialized`, health `ok`), with the run hash a run gives it, and its `detail` names the nearest stale held node above and the command that recomputes it (`up to date against 'baseline' as it is: ...`). The held node itself still reads `stale` when its code or inputs moved on, and a held input is no longer a cause of `upstream_stale`. A status scoped to targets now lists the nodes above a pinned asset too, and decides the pinned asset for its current code and inputs as the unscoped one does. No value was added or removed. To find what is held back, select the `stale` `Manual` or pinned nodes; there is no replacement for the old answer, which described a recompute no run performs. A node paused with `barca pause` is read as it is by ticks only, so status still says what a request would do there (`barca docs status`, "Cache state").
- **A tick rebuilds the `Always` nodes below every sensor it polls (#978).** Until now a tick's targets were the scheduled node and the `Always` nodes below it; a sensor that a target only reads was polled, its new value recorded, and the `Always` nodes below that sensor stayed out of date through every tick (#952). Now, when the sensor is `Manual` (the default) or `Always`, those nodes are targets of the tick too, and so are the nodes below the sensors they read in turn. A sensor with a `Schedule` of its own is unchanged: what is below it follows its own ticks. The walk from a polled sensor follows the existing rules: it passes a `Manual` asset or task without updating it and stops at a node with its own `Schedule`. The targets are fixed by the graph, so a poll that returns the same value still costs only cache checks. What changes for a deployed server: `Always` assets that sat stale beside a scheduled node are now computed by its ticks, an `Always` task below a polled sensor now fires when the sensor's value changes (in each run, when two schedules that poll the sensor fire in the same second), a failure in one of them counts as a failed tick of that schedule, and `GET /runs/{run_id}` and the `barca.run` span name the wider target list. To keep such a node off the faster ticks, give it a `Schedule` of its own or make it `Manual`; there is no switch for the old rule. `barca_core::freshness::tick_reach` reports these nodes as `Target` (it and `tick_targets` are new in this release, for the refresh path of #961). `barca docs scheduling` ("A sensor a tick polls"), the scheduling page and the freshness specification state the rule.

### Features

- **The health map is sized by how far a scope is from fresh and coloured by what is inside it (#966).**
  A segment's angle on the Assets page's map was its asset count and its colour its worst
  member's, so a group with 13% of its nodes behind was one solid colour. The angle is now the
  scope's distance from fresh in weighted nodes: every node counts 1, a node that needs someone
  (`failing`, `overdue`, `no refresh path`) counts 6, and one that will be fresh without anyone
  acting or that barca cannot decide (`queued`, `catching up`, `undecided`) counts 2, so the
  room a group takes is how big its problem is and a fully fresh group stays on the map, small
  and green. A segment is drawn in the colours of the causes inside it, stacked by that weight;
  each cause has one colour, `undecided` is the one grey and the one word for it ("not known
  yet", "waiting" and "needs attention" are gone from the map). The centre says the scope in
  the terms of the gap ("15 failing · 173 no refresh path · 40 undecided"), with "fresh within
  about 16h" and how many nodes have no estimate under it. The map, its centre, the line
  beside it and the list count nodes and say so; assets are stated beside them. Sizes come
  from the rollup's own counts with a display weight per cause (`specs/behavior/health.md`,
  "The web UI's overview").
- **Causes are a ranked to-do list, and a scope's list is served (#967).** The list beside the
  map is the open scope's roots as the server ranks them: what each is and which node it is
  about, why, what it holds there (nodes and assets, by cause), the gap it holds or how many of
  its nodes have no estimate, and what to do, with the command to copy and the compute it
  takes. Every node that is not fresh is under exactly one entry, so no node is listed twice
  (the old list appended one entry per behind node after the roots); failures with one error
  are one entry that opens to the others, and data signals (empty output, rows changed, a node
  older than its input) are a section of their own. The top three roots and how much of the
  scope they hold ("The first 3 roots hold 392 of 422 nodes that are not fresh") show without
  scrolling at 1440×900; "N more" opens the rest in place instead of the Failures tab, which
  said "Nothing has failed here". Picking a root lights what it holds on the map and in the
  table; its node's name opens the node. For this, every entry of `GET /state/rollup` and
  `barca status --rollup --json` (and `rollup` of `barca status --json`) carries `not_fresh`
  and `held_by`: the roots that hold its nodes, each with `nodes`, `assets`, `causes`,
  `gap_seconds`, `unbounded` and `cumulative_nodes`, ranked like `roots` over what is held in
  that scope, so a group's list is its own entry and nothing is filtered or counted in the
  browser. `barca status --rollup` prints "The first 3 hold N of them." above a list of more
  than three roots. Experimental, with the rest of the rollup.
- **`barca sql` has the schedules, the ticks and the run queue as tables, and the manual ships
  the health queries** (#965). `barca.schedules` is one row per scheduled node (its `schedule`
  block from `barca status --json`, with `interval_seconds` and the `targets` of one tick),
  `barca.ticks` one row per recorded tick (what the scheduler decided, the run it started, how
  many targets ended each way and, for a schedule's newest 20 fired ticks, each target's
  outcome), and `barca.queue` one row per run in a server's run queue (`barca queue --json`,
  with `state` and the tick's `scheduled_at`). They work in `barca sql` on a machine (the
  queue is a server's: there the table is empty and stderr says so), through `POST /sql/query`
  and with `barca sql --server`. `barca docs sql` ("Health queries") gives eight short queries
  to adapt, each run by the tests as written: the freshness gap as one number, the gap by
  source file, the top roots by nodes held and gap, the nodes with no refresh path, the
  overdue nodes with how many ticks missed them, the queue-bound schedules with their typical
  wait, the tick outcomes of one node over time, and the runs per hour by trigger. Times are
  text in every table, so cast one to compute with it (`now() - stale_since::timestamptz`).
  `barca.nodes` has no group column: the gap by group is `barca status --rollup`.
- **The server answers queries over barca's own tables: `POST /sql/query`** (#972, experimental).
  A browser cannot run DuckDB over a server's records, so the web UI had no way to ask an
  aggregate question. The route takes `{"query", "limit"}` and answers the document `barca sql
  --json` prints, for one `SELECT` over `barca.runs`, `barca.materializations` and `barca.nodes`.
  It is a read (a `--read-only` server serves it, and `--auth token` applies), limited to 1000
  rows by default and 10000 at most, and to 5 seconds, after which the query is cancelled and
  the answer is `408`. `barca sql --server` sends a query that names only those tables to the
  route, so that machine needs no DuckDB for it; a query that names a result view runs on the
  client as before. The server still never runs SQL over results or files: the query runs in
  one long-lived helper process whose in-memory DuckDB holds barca's tables only, with file,
  network and extension access switched off, in a read-only transaction, without the server's
  environment variables, so a result view, `read_parquet('/etc/...')`, `COPY ... TO`, `ATTACH`,
  `INSTALL`, a second statement or a write hidden in a `SELECT` is a `400`. An answer holds at
  most 4MB of rows (more is a `400`), and four queries are admitted at once (one more is a
  `429` with `Retry-After`), so a query cannot take the server's memory or the route. A server whose
  Python environment has no DuckDB answers `503` naming `uv add 'barca[sql]'`, and the CLI then
  runs the query itself. `barca docs sql`, "Queries the server answers".

- **Every node has a health, computed once in barca (#954).** `barca status --json`, `GET /nodes`, `GET /state` and `barca.nodes` in `barca sql` now carry `health` (`failing`, `blocked`, `suspect`, `behind`, `undecided`, `never_run`, `ok`, most severe first) and `health_reason`, the rule that decided it (`last_attempt_failed`, `upstream_failing`, `schedule_late`, `stale`, ...). The rules moved out of the web UI's TypeScript into `barca-core` without change of meaning, so the CLI, the API and the UI say the same word, and a node below a failure reads `blocked` in `barca status` too. The table prints the words under the cache counts (`Health: 1 failing, 1 blocked, 2 ok`). The UI's `waiting` is now `undecided` everywhere. Experimental; `barca docs status-fields`, "Health".
- **Data signals are on every status node, with how much was measured (#957).** `signals` (`empty`, `rows_changed`, `behind_input`) moves from `GET /state` only to `barca status --json`, `GET /nodes` and `barca.nodes` as well, beside `measured`: whether the asset's latest result has a recorded row count (`null` for a task or sensor). `data_coverage` in status JSON counts it (`{"assets": 556, "measured": 7, "suspect": 0}`), the table prints `Data: 7 of 556 assets measured`, and the web UI states the coverage of the open scope instead of implying that unmeasured data is fine. Experimental; `barca docs status-fields`, "Data signals and coverage".
- **One rollup of health, for the CLI and the web UI (#955).** `barca status --rollup` and the server's `GET /state/rollup` (same scope as `GET /state`: `?targets=`, `?files=`) answer one tree of everything in scope: the root, each group, the source file of the nodes in no group, and each node. Every level is the exact sum of its children (a node in several groups is counted under the first by group id), in nodes (`nodes`, `health`) and in assets (`assets`, `asset_health`), with a partitioned node's `keys`, the run work underneath (`running`) and the scope's `data_coverage`; `roots` lists each failing node with how many nodes it holds (itself and every node it blocks) and the error group it shares. Each status node (`barca status --json`, `GET /nodes`, `GET /state`) gains `root`: the failing node that explains a failing or blocked one. The human form prints groups and files worst first, with nodes and assets side by side. The web UI's health map, health bars, group rows, causes and failures list now render this response instead of adding rows up in TypeScript, so they and the CLI state the same numbers and each count names its unit: the map counted assets while the bars counted every node. The server sums the status result `GET /state` already keeps; no status is computed for the rollup. In the UI, a failure's "Waiting on it" column (every node downstream) is now "Nodes held" (itself and the nodes it blocks), a panel names the one failing node that blocks a node instead of every failed node upstream, and a bar shows run work beside the healths instead of in place of them. Experimental: causes, the freshness gap and other root kinds join the same document in later releases. See `barca docs status` ("The rollup") and `barca docs status-fields`.
- **`barca serve` records what each scheduled tick decided (#960).** A new bounded table in the metadata database, `schedule_ticks`, holds one row per due tick of a schedule: whether it fired, was paused, was skipped for a run in flight (named) or was held back as failing; for a fired tick the run, when it started, how long it waited in the run queue and how it ended; and what that run did with each of the tick's targets (`rebuilt`, `up_to_date` for a cache hit, `failed`, `not_reached`). Until now a tick that found everything up to date, and one that was skipped, left no record. The scheduler writes values it already holds (one write per decision, one at the run's start and one at its end) and keeps the newest 1,000 ticks per schedule, none older than 14 days, with per-target outcomes for the newest 20 fired ticks. Nothing reads it yet: node health and the `barca.ticks` table of `barca sql` build on it. A plain CLI run and a `--read-only` server write nothing. Known limitation: a polled sensor is recorded `rebuilt` whether or not its observation changed.
- **A run's explanation is computed once, in Rust, for the CLI and the web UI (#956).** `barca history RUN_ID --json` and `GET /runs/{run_id}` carry `explanation` (experimental): the steps grouped by the reason they ran (`why`), retries counted apart from each step's first attempt, the targets as a list and what became of each, and for a run in progress how far it is with an ETA. `barca history RUN_ID` prints the same words and the web UI renders them instead of deriving its own. Three wordings change with it: a run of 29 steps that retried nothing says `29 steps, no retries` (it said `29 attempts`); `why:` names the reasons (`29 steps ran: 27 sensors (always run), 2 never run`, where it said `29 steps of 29 nodes were not cache hits`) and lists each reason's rows under its label; and a reason whose nodes each ran one step is counted in nodes with an example (`27 nodes, e.g. poll_inbox`), where the UI read as one sensor of 27 steps. The run panel lists a run's targets one to a line. `run.plan_reasons`, `run.attempts`, `run.retries`, `run.cancellation` and `run.target` are unchanged.
- **Every node says which schedule will refresh it, or that nothing will (#961).** `barca status --json` (and `--fields`), `GET /nodes` and `GET /state` carry `refresh_path`: `{"schedule", "next_tick", "paused", "live", "missed_ticks"}`, the schedule whose tick has the node as a target, when it next fires, and how many finished ticks had the node as a target and did not leave it fresh; `null` for a node no tick targets (a `Manual` asset or task, an `Always` node with no scheduled node or polled sensor above it, a sensor only polled as an input) and for a paused node or pinned asset. `barca.nodes` gains `refresh_schedule`, `next_tick` and `missed_ticks`. Membership is the scheduler's own target list, walked once per loaded graph. A paused schedule and one no scheduler fires (`live: false`: `barca status` without a server, a `--read-only` or `--no-schedule` server, a schedule held after `max_failures`) are still the path, with no `next_tick`. `missed_ticks` is read from the tick record, so it is bounded by the newest 20 fired ticks of each schedule and is 0 without one. The `barca status` table adds `next tick 15:05 UTC by inbox`, `inbox is paused`, `inbox is not firing` or `no refresh path` to the `WHY` of a node that is not fresh, and the web UI's node panel shows the same. Experimental; `barca docs status-fields`, "Refresh path".
- **Every node that is not fresh says since when, and when it will be fresh or only rechecked (#962).** `barca status --json` (and `--fields`), `GET /nodes`, `GET /state` and `barca.nodes` carry three times, RFC 3339 UTC or `null`: `stale_since` (the earliest recorded time from which the node has been out of date: a failure's first failed attempt, the changed input's or sensor's result, a late schedule's first missed slot; for a code change or a node never run, the source file's modification time, which is never before the change but moves forward with a later edit to the file; `null` for an environment change, which nothing dates), `expected_fresh_at` (an estimate rounded up to 5 seconds: the start of the run that will compute the node, plus the typical durations of the steps before it over the worker pool; the start is a running run's latest progress, a queued run's estimated start, or the next tick of the node's refresh path plus the schedule's typical queue wait) and `recheck_at` (the next tick that reaches the node). Where a run cannot be promised to leave the node fresh (failing or blocked, undecided, below a stale `Manual`, paused or pinned node, already missed by a tick, a paused run queue) only `recheck_at` is given, and every surface keeps "fresh" and "rechecked" apart: the `barca status` table adds `fresh ~15:05 UTC` or `overdue 16h` to the `WHY` of a node that is not fresh, and the web UI's node panel shows `expected fresh about in 3m` or `rechecked in 3m`. A rollup entry gains `fresh_by` (the latest estimate underneath) and `unbounded` (nodes underneath that are not fresh and have none). `GET /queue` and `barca queue --json` give each run `started_at`, `estimated_start_at` (when a run slot is expected to free for a waiting run) and `wait_seconds`, and the `barca queue` table a `START` column; `GET /schedule` and a node's `schedule` block give `typical_queue_wait_seconds`, `typical_run_seconds` and `queue_bound` (the typical wait exceeds the interval), read from the tick record, so a schedule whose run history was trimmed keeps its typical wait. `barca status` on a machine with no server gives `stale_since` only: no scheduler fires there. Measured on a server with one run slot and two schedules ticking every 10 seconds: estimates were 2 to 4 seconds later than the time each node became fresh. A run's startup, retries and capacity weights are not modelled. Experimental; `barca docs status-fields`, "Times".
- **Every node that is not fresh says why, and what explains it; the rollup lists what to do (#963).** `barca status --json` (and `--fields`), `GET /nodes`, `GET /state` and `barca.nodes` (`cause`, `root_id`, `root_kind`, `root_node`, `gap_seconds`) carry `cause`, one of `catching_up`, `queued`, `no_refresh_path`, `overdue`, `failing` or `undecided` (`null` exactly for a fresh node), `root`, the upstream fact that explains the node (`sensor_value`, `code`, `env`, `input`, `never_run`, `no_schedule`, `schedule_paused`, `scheduler_off`, `failure`, `queue` or `undecided`, at the node it is about), and `gap_seconds`, how long the node has been out of date plus how long until it is expected fresh. Roots are found by walking up from a node to the change that started it, so a few of them explain hundreds of nodes: on a 698-node fixture shaped like the audit that prompted this, five roots hold all 422 nodes that are not fresh and the top three hold 392. A rollup entry gains `causes`, `asset_causes` and `gap_seconds`, and `roots` in `barca status --rollup --json` and `GET /state/rollup` is now every root, ranked, each with the nodes it holds by cause, its gap, how many have no estimate, and `action`: `{kind, command, estimated_seconds}` with kinds `wait`, `run`, `add_schedule`, `resume_schedule`, `start_server`, `fix_failure` and `raise_max_runs`, the `barca` command that clears the root when one does, and the typical compute time of what it holds. `barca status` prints a `Gap:` line (`14 overdue · 152 no refresh path · 180 catching up (nodes); about 180 fresh within 5m, 166 with no estimate`), `barca status --rollup` the ranked roots with what to do about each, and `barca status --json` has `as_of` and `rollup` (the scope summed) beside `summary`. A `--read-only` server, and `barca status` beside a server, read from the tick record whether a scheduler is firing instead of calling every schedule unfired. The web UI's causes list shows the new roots. Experimental; `barca docs status-fields`, "Cause", "Root" and "The rollup".
- **Status names the run queue when ticks wait for a run slot (#973).** With one run slot and schedules whose runs overlap, a schedule fired on time while its nodes came up to date late, and nothing said capacity was why. A node on a refresh path whose schedule's typical queue wait exceeds its interval, or whose newest tick is waiting for a slot, now has `cause: "queued"` and the root `queue` at the scheduled node; the root says the wait, the interval and the setting (`pulse's ticks wait about 2m for a run slot, every 1m: max_runs is 1`) and its action is `raise_max_runs` (more run slots, or spaced schedules). Nothing new is recorded: the wait is the tick record's. `barca docs scheduling`, "When ticks wait for a run slot"; what a run costs outside its steps is #951.

- **A run list's words and a file's health are computed once, for the CLI and the web UI (#959).** Each run of `barca history --json` and `GET /runs` has `line`, the run in the words of one row (`steps`: `7 ok · 1 failed · 0 cached`; `failure`: `stopped at orders · KeyError: 'region'`, or `demand_forecast: 7 keys failed · ...` for a partitioned node), and `GET /runs?status=running` has `now`, the nodes a run is executing, how many wait and the same by group. The rollup (`barca status --rollup --json`, `GET /state/rollup`) gains `files`, each source file's nodes summed with its `worst` health, and `also_in` on an entry declared in several groups. The web UI prints these instead of working them out: its run list, a run's "Executing now" and "By group", the sidebar's state per file and the file headers of the assets table. A node declared in several groups is now listed where it is counted, with a note naming its other groups, so a group's list and its count are the same nodes; a file's state in the sidebar is the most severe health among its nodes. All experimental (`barca docs contract`).
- **Runs in flight and the last day's activity from the CLI, computed once in barca (#991).** `barca history --status running` now says what each run in progress is working on: a `now: executing 3: orders, clean, report · 12 queued · 240/900 keys` line under its row and `now` in JSON (`running`, `queued`, `keys`, `groups`, `line`), the object `GET /runs?status=running` serves, against a server (`GET /history?status=running`) and for a `barca get` in progress on this machine (which streams no steps, so every node of its job without a result since it started counts as executing and none as queued). `barca history --activity` (experimental; `--json` is `{activity}`) prints the runs started in each of the last 24 hours by status and by trigger, and `GET /runs` serves the same `activity`: it is one grouped query over the runs of the window, answered from a new index, so the Runs page's strip covers the whole day instead of the 100 runs it had loaded (the strip's median duration and the failure text in a bar's tooltip are gone with the TypeScript that derived them). `GET /runs?triggered_by=...` filters the list, its `total` and the activity as `barca history --triggered-by` does, and the Runs page has "Hide schedule runs" (`triggered_by=manual,api,client`). `barca history --server` now prints each run's `line` as the server computed it (it recounted the steps without the failed ones). The metadata database gains the indexes `idx_runs_started` and `idx_runs_trigger`, built when an older database is opened.
- **`barca pause --schedule` and `barca resume --schedule` pause and resume one schedule on a server (#989).** The web UI could hold one scheduled job back (`POST /schedule/{id}/pause`, `.../resume`); the CLI could pause only nodes and the run queue. `barca pause --schedule NODE --server` pauses the schedule of a scheduled node until `barca resume --schedule NODE`, or with `--until` until a duration from now (`2h`, `7d`) or an RFC 3339 time has passed; `--json` prints the schedule's `GET /schedule` entry, as the routes answer. `?until=` of the route takes a duration too. `barca pause --json` and `GET /pauses` now also list the paused schedules, under `schedules` (`[{id, paused_at, until}]`). Experimental (`barca docs scheduling`, "Pausing one schedule").
- **`barca status NODE --keys`, `--grid` and `--key KEY` show a partitioned node's keys (#990).** `barca status` printed a partitioned node's key counts; the keys themselves were only in the web UI's key explorer. `--keys` lists every key with its state (`failed`, `blocked`, `stale`, `never_run`, `pinned`, `fresh`), latest attempt, rows, size, run and grouped error, filtered by `--state` and bounded by `--limit` / `--all` (`total`, `truncated`); `--grid` prints every key's state, one character each, a row per value of the shorter dimensions, and with `--json` the document `GET /assets/{name}/partitions/grid` answers; `--key KEY` shows one key along its chain, its attempts, what it wrote and what it read, and with `--json` what `GET /assets/{name}/partitions/key` answers. The same output on this machine and with `--server`: the decoding of the grid into keys, the state filter and the grid's rows are computed in `barca-core`. Experimental (`barca docs partitions`, "Listing keys").

### Bug Fixes

- **Two runs of a server that start together no longer compute the same asset step twice when it is quick.** Runs of one `barca serve` already shared an asset step while one of them was executing it (#654). A run that looked for the result before it existed and reached the step just after the other run finished it found no claim and executed it again. It now takes the result the other run finished, when it was already going at that moment; a run that starts later looks in the cache as before. Two ticks that fire in the same second and have a target in common are such runs (#978).
- **A node that every tick finds up to date no longer reads as undecided or behind (#964).** `barca status` and a server's `GET /state` predict what a request would do without running anything, so below a cutoff asset they say would run (for example under a paused node, which ticks read as it is and a request recomputes; below a `Manual` or pinned node status decides as a run does, #985) a node's state is `unknown`, however many ticks found it up to date: on a `--read-only` server such assets read `waiting` or `behind` for days while a tick checked them every five minutes. Each status node now carries `last_check` (`{at, outcome, schedule}`: what the newest finished tick that had it as a target did with it, from the tick record), in `barca status --json`, `GET /nodes`, `GET /state` and as `last_check_at` and `last_check_outcome` in `barca.nodes`. A node whose state is `unknown` and whose last check found it up to date or rebuilt it is `ok` with `health_reason: "checked_up_to_date"` while that check stands: until the next tick of its schedule is overdue, the node is edited, a newer check fails or does not reach it, or something above it is recorded by another run. The node panel of the web UI and the `WHY` column of `barca status` read `checked 3m ago, up to date`. The tick record is read once for the whole scope, and by a server once per change of the metadata database. `barca docs status-fields`, "Last check", states the rule and what it does not see; experimental with the rest of health.
- **A node read while paused is rebuilt after `barca resume` (#988).** When an input of a paused node changed during the pause (a scheduled sensor above it returned a new value), the ticks that read the node as it was recorded it as proven fresh for the new inputs, and after `barca resume` every tick reported it and the nodes below it `cached` until the input changed again. A run no longer records a freshness proof of a node it reads as it is because of a pause or a pin, and `barca resume` forgets the recorded proofs, so the next tick that reaches the node computes it and the `Always` nodes below it; nothing is recomputed when nothing changed during the pause. The defect predates 0.44.0 (pauses are new in 0.41). `barca unpin` and `POST /schedule/{id}/resume` were not affected: a pin already forgot the proofs, and a paused schedule runs no tick.
- **Rough edges in the web UI (#970).** A node's panel no longer reads `success · in 20774d` while its group's state loads: a time is never measured from a `now` that is not known yet (it is read against the clock), and a zero or absent time is a dash. The Last success column is drawn with its rows when their state is already known, and otherwise holds its place with a skeleton instead of painting blank. The grouped page's header no longer cuts its breadcrumb, contents (`399 assets · 49 tasks`) and health summary to fit one line: only the crumbs between the root and the heading are shortened (whole in their tooltip), and the view switch wraps to a second line when the rest does not fit.
- **One definition of a late schedule (#958).** An every-minute schedule on a busy server could read "late by 2m" on the Assets page, "last run 10h ago" and not late on the Schedules page, and "just now" on the Runs page, because each was derived separately: lateness from the `runs` table, which has no row for a tick whose run still waits in the run queue; the last run from the scheduled node's own last result, which a tick that finds the node up to date does not write; and the grace in two places in the web UI. One function (`barca_core::schedule_standing::standing`) now decides a schedule's last tick, the run it started, its next slot and whether it is late, from the run queue and the runs the schedule started, and `GET /schedule`, the `schedule` block of `GET /state` and of `barca status --json` (`GET /nodes`) and the web UI all read it. A schedule is late when a slot after its newest tick passed longer ago than its grace (60 seconds, or half the interval below two minutes) plus its queue wait (the median of its newest 20 runs or, when longer, its newest tick's own), so a tick waiting for a run slot is not late. New keys: `late`, `late_since` and `last_run_id` on `GET /schedule` entries and in the `schedule` block, which `GET /state` rows now carry; the Schedules page shows the last tick and its run's status and sorts late schedules first. Changed: `last_status` uses the run list's words on every surface (`success` where `GET /schedule` said `complete`, `pending` for a queued run) and is filled without a running scheduler; `last_fired` is the newest tick a run was started or queued for, `null` until there is one (`GET /schedule` used to report the server's first start for a schedule that never fired).
- **`barca get --dry-run` no longer calls an asset pinned with `barca pin` `unknown` when it reads a sensor (#985).** A run does not plan anything above a pinned asset, so the dry run found no recorded output for the sensor it reads and reported the asset and everything below it `unknown` (`sensor_output_unknown`), where the run serves them from cache. The dry run now says `cached`, as the run does.

### Documentation

- **Health, causes and the freshness gap are specified (#953).** `specs/behavior/health.md` (implemented in this release; each section has an "As implemented" note where the code differs from the intent) fixes what the series builds: the health words and how each follows from a node's state, one cause for every node that is not fresh (catching up, queued, no refresh path, overdue, failing, undecided) with the upstream change or missing schedule behind it, the refresh path, `stale_since`, `expected_fresh_at` versus `recheck_at`, the freshness gap, the rollup (`GET /state/rollup`, `barca status --rollup`), what a tick records, the `barca.schedules`, `barca.ticks` and `barca.queue` tables and a read-only `POST /sql/query` over `barca.*` tables. DIRECTION.md's UI decision is amended: health words are barca vocabulary defined once in Rust and shown by the CLI and the UI alike, in four layers (records, classification, aggregation, presentation).
- **The web UI's layering is checked on every pull request (#959).** The UI and the CLI only render: every derived answer is computed in `barca-core`. `scripts/check-ui-layering.py` (a prek hook, so it runs in every CI tier and in `scripts/check-fast.sh`) fails when the UI calls a server route that is not mapped to the CLI command printing the same answer, when a module of `ui/src/lib` has no declared kind (fetch, types, display, format, layout, page), or when a health or cache-state word is compared or produced in TypeScript outside a display module; `cargo test -p barca ui_layering` holds the same table (`crates/barca-cli/ui-layering.json`) to the real CLI and the server's router, and the UI's test fixtures take their health words from `health::classify`. What is still derived in TypeScript is listed there by name with the issue that removes it (#932, #962, #989 to #992). How to extend the table: `contributing/ui-layering` on the site.

## 0.43.1 (2026-11-17)

### Bug Fixes

- **The health map reads like a disk map, and healthy assets are green.** A segment's size is now how many assets are under it (a partitioned asset counts once; tasks and sensors colour their group but take no room), matching the page's asset counts, so the map is the project's shape: groups keep the worst health inside, and members too thin to draw one by one become bands sized by the assets inside them in each colour, so mostly healthy groups read mostly green instead of all yellow. Zoom in and a partitioned asset shows its keys in a ring outside it (failed, not up to date, ok), with a few failed keys among thousands still visible. The map is drawn as flat pastel segments parted by hairline gaps, rings that thin outward up to six levels deep, and one number at the centre (how many are in the worst health, as the page header counts them); the line under it names the segment under the pointer, whose branch lights up while the rest dims.

## 0.43.0 (2026-11-17)

### Features

- **The web UI shows what is wrong, and where (#925).** The Assets page opens on a health map of the open scope (project, group or file) beside its causes. The map's slices are sized by how much is wrong under them (failed keys of a partitioned asset, otherwise nodes) and coloured by the worst health inside (red failing, yellow needs attention, green ok); clicking one opens it, and the whole page follows. Causes list what is wrong once per cause, biggest first: failures that share an error are one entry, with their failed keys and the nodes they keep from running. Every count for a scope (the page header, group rows and panels, group cards on the graph, the map) now counts one health per node, so they agree: `failing`, `blocked`, `suspect data`, `behind`, `waiting`, `never run` or `ok`. A node keeps its precise state; `unknown` reads `waiting`, and a node waiting on a cutoff below a failure reads `blocked`.
- **barca records row counts and raises data signals.** Every successful tabular result records its row count (pandas, polars and pyarrow frames in any format; polars lazy frames and DuckDB relations written to parquet; each key of a batched call): `materializations.rows`, `last_materialization.rows` and `partitions.empty` in `status --json`, `rows` in `history RUN_ID --json`, `stats --json` and `barca sql`. `GET /state` reports, from those facts only, `signals` per node: `empty` (it wrote 0 rows; for a partitioned asset, how many keys did), `rows_changed` (more than half up or down against its previous result) and `behind_input` (a node barca cannot decide on whose input has a newer result). The UI shows them as `suspect data` and `behind`, in the causes list and the node's panel, with each run's rows in its history.
- **A run explains itself.** A run records why it executed what it did, aggregated by reason as it plans (never run, code or an input changed and which, new partition keys, a forced refresh, a retry of a failure, an evicted result), who asked for it (`principal`: an API token's name) and an optional `reason` given to `POST /runs`, and why it was cancelled (`cancellation`: by whom, whether it had started, which runs it waited behind and which did the same work). `GET /runs/{id}` and `barca history --json` carry `plan_reasons`, `principal`, `trigger_reason`, `retries` and `cancellation` (experimental), and `GET /runs/{id}` pages its steps (`?offset=`) and shows a live run's newest log lines. The run panel opens with a Run overview: why, who, attempts and retries, and for a live run its progress, what executes now, by group, and an estimate of what is left.
- **Schedules say when they are late.** `GET /state` reports `prev_run` and `late_since` (the first cron slot no run has started for); the Schedules page shows `late by 12m` instead of counting down to a slot the schedule will miss, and puts late schedules first.
- **The web UI's queue is visible everywhere:** while runs wait, the sidebar shows how many run and wait and the oldest wait, linking to the Runs page.
- **The sidebar can be resized** by dragging its edge or with the arrow keys on it (the width is remembered), lists no file with nothing of the page's kind, and shows one project state when collapsed.

### Bug Fixes

- **A large run opens at once.** A run's logs and steps rendered every line (a run of 30,000 log lines and 5,000 keys built 167,000 elements and stalled the tab); they now render what is in view, and a node's keys are one row until opened.
- **The Runs page keeps its history in view.** A long queue took the whole page and left the run history and the run's panel a 50-pixel strip. The queue scrolls inside a bounded strip and folds to one line, the run panel has the page's full height, and the filters visibly change the list. The queue lists the running run first, with how long it has run, and a filtered count over the runs loaded says it is partial ("21 not successful in the latest 100").
- **The graph is readable at any size.** A fit never zooms below the size where a card's smallest text is 11 px (it centres on the selected, failing or running node and the rest is a pan away), edges no longer cross cards, cards keep their last known state while a scope loads instead of showing "Checking…", the top level shows the same groups as the list with the edges between them, opening a node's panel pans the graph to keep the node in view, and a group card leads with its failures.
- **Counts agree across the UI.** A failing streak reads "N failed runs in a row" and a total "N runs recorded"; a partitioned asset's last success says it is any key's; a run requeued onto new code no longer counts a key twice in a node's history, its `last_run` or the run's node summary; group rows count all their failing members; the page header counts assets, tasks and sensors and the groups they are in.
- **A read-only server reads as one.** `GET /health` on a `--read-only` server reports the queue the metadata DB records, as `GET /queue` does (it said 0 queued while 19 waited). The UI says read-only once, across the top, and shows no write buttons instead of dozens of disabled ones; the Schedules page says that schedules fire on the server that owns the scheduler.
- **Tasks and sensors show how their last run went** (`succeeded`, `failing` or `never run`) instead of `always runs` on every row, and the Tasks page opens unfiltered, as its filter says.
- **One time format:** every time in the UI is relative (`3m ago`, `in 5m`) with the exact time on hover; no timestamp is cut off.
- **The node panel leads with what matters:** a partitioned asset's keys (total, cached, wrote 0 rows, rebuilt and failed in the last run), then the error, then a folded summary of what changed (`code, 2 inputs, 15 helpers`); History folds identical consecutive failures into one line; the Data tab names the key it shows and why.
- **The command palette shows each result's state**, failing first; the Assets search lists matching members with their path instead of their ancestor groups; rows no longer move under the pointer while states load; pages have their own titles; a page that fails to render shows its error inside the app instead of a blank developer screen; the tables fit at a laptop's width without scrolling sideways.

### Performance

- **The UI polls less:** `/state` and the runs list refresh every 10 s when nothing runs (every 2 s while a run is live) and not at all in a hidden tab.

### Documentation

- **The Web UI page** describes the health map, the causes list and the health words, why a run ran, the queue in the sidebar and the read-only view. `barca docs status-fields` gains Row counts, `barca docs server-mode` Data health and `barca docs scheduling` A schedule that missed its slot.

## 0.42.1 (2026-11-14)

- Internal: barca-core split into barca-model, barca-compile, barca-db and barca-engine crates; no behavior change.
- UI-only PRs and merge groups run UI checks and browser tests without unrelated backend suites; releases keep full coverage.

### Performance

- **`barca serve` read routes stay fast while runs write results.** Every read route used to recompute from the whole history each time the metadata DB changed, which on a busy server is several times a second. On a copy of a real project's database (470k results, 645 nodes) with results written at its production rate and a run in flight, `GET /state` took 2.4 s and the asset, schema, partition grid and `GET /nodes` routes 0.5 to 1 s each; they now take 60 to 120 ms (p95), and `GET /sql/views` 70 ms instead of 1.5 s. Node ages, last materializations and typical durations are kept between reads and updated from the rows added since (rows deleted by `barca gc` or a reset make them be read in full again), and they share one count of the table while the database files are unchanged. `GET /history` without a limit (every run, 17k on that copy, 51 MB) writes each run straight to JSON, the same bytes, in 255 ms instead of 370. A dry run asks only about the missing results whether they were evicted instead of reading every evicted path, failed keys are read from `idx_mat_failed`, and `GET /sql/views` no longer re-parses the pipeline on each call. A new index, `idx_mat_run_node (run_id, node_id)`, is built when a database is first opened, under half a second for 470k rows. `benchmarks/read_routes/under_writes.py` measures every read route under that load.

### Bug Fixes

- **A requested run goes ahead of scheduled work on `barca serve`.** A run asked for over the API, the UI or a `--server` client starts before waiting scheduled runs, and when every `--max-runs` slot is held while a scheduled run executes, it takes one extra slot of its own instead of waiting. `GET /queue` positions follow the new order.
- **A run's progress no longer reads past 100%.** `steps_total` counted a dynamic `partitions_from` step as one step, from the plan, while `steps_executed` counted each of its keys (one run showed 2,560 of 316). The total is raised to the expanded count once keys are known, and never stays below executed plus cached steps.
- **A blank `BARCA_SERVER_TOKEN` counts as unset** for the CLI and the Python `Client`, instead of failing every server command with exit 2. Containers and `.env` files that export `BARCA_SERVER_TOKEN=` for an unauthenticated server work without unsetting it.

### Documentation

- **barca.sh deploys from main:** a merge that changes the site is live a few minutes later instead of at the next release, and a pull request that changes it gets a preview link in a comment (`.github/workflows/site.yml`; the release workflow no longer deploys the site). CI runs no clippy, wheel build, Python tests or performance tests for a change only to the site.
- **New manual topics, split out of the longest ones:** `barca docs hashing` (which code and decorator arguments a run hash follows), `barca docs refresh` (`--refresh`, `--refresh-all`, `--no-cascade`, `Manual` upstreams, `--dry-run`), `barca docs external-data` (data that changes in place, and `@asset(cutoff=True)`), `barca docs artifacts` (what a run reports per step, and a cached result whose file is gone) and `barca docs slack`. `barca docs cache` opens with an "At a glance" table of what runs again after each kind of change, `barca docs server-mode` with what one server does for a team, and `barca docs status` with its output. Topics open with what they are for, and Disk Use and Metadata Backups have section headings.
- **barca.sh is organized by task.** The sidebar groups pages as Start Here, Why Barca and How It Works, Writing Pipelines, Running and Caching, Commands (by Run, Inspect, Manage, Server), Servers: Guides, Servers: Reference, Storage and Configuration, Automation and Agents, Recipes, Worked Examples and Project. Every command has a page at `/reference/cli/<command>/` titled `barca <command>`; recipes are at `/recipes/` and worked examples at `/examples/` under readable names. Every old address redirects (301).
- **New pages on barca.sh:** Why Did (or Didn't) It Run? (`/troubleshooting/`), Server Overview (`/serve/`, which server page answers which question), Authentication and Tokens (`/auth/`), The Web UI (`/web-ui/`), Release Notes (`/releases/`, the top bar's Changelog link) and All Pages (`/all-pages/`, A to Z).
- **barca.sh's homepage says who barca is for and shows it working:** a two-asset pipeline and its two runs (the second runs 0 steps), measured numbers against Dagster, and where to go next. It has a menu on phones. Three diagrams show a run from parse to record (Architecture), partitions fanning out and collected (Guide) and a team setup (Share Results With a Team).
- **Search on barca.sh** puts the page that answers a question first, including whole-sentence questions ("asset didn't rerun after csv changed"), suggests fewer words when nothing matches, and ranks contributor pages and RFCs last.
- **The Web UI page shows the UI:** screenshots of the Assets view, a failed run's panel and a partitioned asset's panel, with the button names as the UI shows them. Server API opens with a quick start (start a run with `curl`, follow it, read the result) and a table of where to look; Decorators API opens with a table of every name and what it is for; Remote Storage and `barca docs status` open with where to find what.
- **barca.sh navigation:** previous and next links stay within a sidebar section, the Commands section groups its commands (Run, Inspect, Manage, Server), Web UI screenshots are cropped to what the text describes, and the Release Notes search index skips unreleased notes.
- **Server API is two pages:** Server API (a `curl` quick start, runs, the Python client, errors) and Server API Endpoints (every route, inspection, the run queue, scheduling, limits). The Web UI's states table says what each state means, the Slack page says it is the only built-in alert, Server Mode points to the three-step setup, and search answers "environment variables", "clear cache", "exit code 3" and "run from python".
- **Shorter pages:** Getting Started ends after changing the code, with a short list of what else barca does; `barca docs status-fields` (site page barca status: Fields and JSON) takes each node's fields, the JSON document and the fine print out of `barca docs status`; Helpers API takes `partitions`, `collect`, `asset_ref`, `@sink`, `parallel` and the other exports out of Decorators API.
- **Release Notes opens with Highlights:** a few sentences per recent release in a user's words, with what is breaking, above every version's full notes; the release steps say to update it.
- **Exit Codes and Errors** (`/reference/cli/exit-codes/`) is a page of its own, the server pages are one Servers group with its reference pages nested, and search answers "schedule a job daily" and "run every hour" with Scheduling With Cron.
- **Barca vs Cron and systemd Timers re-checked on 0.42.0:** `barca list` output, catch-up after downtime, overlap skipping and retries were run on that release, and the page no longer carries a "not re-checked" warning.
- **Easier reading on barca.sh.** Cross-references are titled by the page and section they open (The Cache: Environment variables) instead of the terminal command. Terminal output keeps its columns on a phone, and long commands wrap under their first line. Barca vs Dagster and Barca vs Prefect open with a concept map and a "Choose Dagster/Prefect when" section.
- **barca.sh checked against barca 0.42.0.** An audit ran the site's examples and compared its claims with the code: `barca serve` is documented with its opt-in tokens, queued runs as resuming after a restart, and the Server API without a run time limit it does not have; the configuration example parses; flags, output samples, `/health` and `POST /runs` fields, the architecture's database (libSQL), Datadog's one trace per step, RFC statuses and the worked examples' claims match 0.42.0.

## 0.42.0 (2026-11-09)

### Features

- Cancel queued or active runs from their inspector, with confirmation and cancellation progress. Incomplete runs no longer claim unrecorded steps were cached or successful. Resume a paused pipeline directly from its Incident controls, with the affected file and count confirmed before resuming. Pauses in other pipelines remain in place.

- Retry exactly the partition keys shown or grouped under one issue, including scattered multi-dimensional combinations. `--partition` also accepts a JSON array of exact key objects; queued runs retain that scope across restarts.

- **Repair individual partition keys:** upload replacement data or pin an earlier version from the key inspector or `barca pin 'asset[dimension=value]'`. Pins hold only the named key through refresh, identify held keys in the explorer, and show the held version in previews. Confirmations accept a repair reason. Unpinning restores normal computation.

- **Web UI: calmer, less crowded layout.** Four type sizes (12/13/15/20px, 13 body) with weight for hierarchy and sentence-case column headers. Each page has one toolbar row (title and count, the state filter, search, the last-run filter, the List/Graph switch and Run); the "1 failing · blocks N downstream" banner is gone (the failing filter's tooltip says what it blocks). Asset, task and sensor rows are one 36px line under a foldable header per source file (its count and worst state); the path under each name is gone (the id is in the tooltip), Last run and Last success are one cell (`17m ago`, `failed 17m ago · last ok 2d ago`), Next run shows only when a node has a schedule and Typical only when a node takes 0.1s or more. The top bar no longer has a Run button: the page toolbar runs what is open (`Run all`, `Run billing.py`, the count in its tooltip), the node panel or graph inspector runs its node, and Ctrl/Cmd-K offers both. The side panel is 400px with plain sections instead of cards, a one-line title and id with the copy button inline, and a failure's error shown once (the asset panel's Last attempt and History, and the run panel's Run and Steps sections, no longer repeat it). Runs, Tasks, Sensors and Schedules follow the same rules.
- **Web UI: one navigation, in the sidebar.** The top tab bar and top bar are gone: the sidebar holds Search (Ctrl/Cmd-K), then Assets, Runs, Schedules, Tasks and Sensors with icons and muted counts (the open one on a neutral fill, runs in progress beside Runs), then the pipelines, then Docs, the connection, the time zone and the theme; collapsed, it keeps every icon. Each page's toolbar is its first line. A pipeline's count and glyph in the sidebar are now derived exactly as its file's header in the table (they could disagree, e.g. a file counting its tasks and sensors and showing a failed task's red glyph on Assets) and are of the open page's kind, labelled (`assets`, `tasks`, `sensors`). The asset search no longer takes focus on load. The graph fits the whole pipeline with 48px of room when it fits at 0.8 zoom or more, cards are one line (glyph, name, a task's or sensor's kind; the state's word is in the tooltip), edges are a neutral hairline that the selected or hovered node's edges strengthen, and the legend lists only the states on screen. Runs shows the last 24 hours as a full-width hourly chart with a one-line summary, and a run's facts are a two-column grid without a second status badge. Empty Tasks, Sensors, Schedules and Runs pages say what the kind is and how to add one; light-theme hairlines are 5/8/13% ink like the dark theme's.
- **Web UI: one toolbar for List and Graph, and quieter panels.** The graph view has the list's toolbar (count, state filter, search, last-run filter): a node the filter leaves out is dimmed, not removed. Zoom, fit and the layout direction are one row of controls at the canvas's bottom right, and a graph smaller than the canvas is placed a little above the middle instead of leaving a band of empty space over it. Run all is gone from pages with nothing of their kind (no tasks, sensors, schedules or assets). The run panel's actions are one row: Re-run failed (the failed steps and what is downstream of them; its tooltip says so), Re-run all, and copy incident summary as an icon; the log tools' Copy and Download are icons too, so they stay on one line. Node and step names are sans everywhere; mono is kept for run ids, hashes, file:line, code and logs. The asset panel and the graph inspector share one header (the name, its kind in muted words, the id muted with its copy button, Run), and sections with nothing to say collapse: no duration histogram placeholder before two successful runs, no chart or p95 for a single run, one line for a source node's inputs and for an empty blast radius, no Consumers section when nothing reads the node, Refresh and Upload replacement… at the right of their section's title. Every toolbar control is 28px, so the title sits on the same line on every page.
- **Web UI: one control style in the asset panel.** Incident controls are one row of the same quiet button (the confirmation still warns), and say `paused` only when the asset is; links inside text (open the run, All paused assets…) have a faint underline so they read as links; a version shows `latest`, `pinned`, `evicted` or `uploaded` as a small tag beside its hash and its details on one line, cut short rather than wrapped; the Consumers section is gone (Blast radius lists everything downstream; the direct readers are under Technical details); the state's explanation starts with a capital; and the time filter's chevron matches the other controls.
- **Every key of a partitioned asset in one request** (experimental, `barca docs server-mode`): `GET /assets/{name}/partitions/grid` answers with the dimensions and their values and, for every key, its state as `barca status` decides it (fresh, stale, never run, failed, or blocked behind the same key of a failed input) and its latest attempt's time, duration, size, run and error, in compact columns (about 230 KB for 10,000 keys, computed in under half a second and kept until the database changes). It decides the state across the asset's chain, the partitioned assets it shares its keys with, so the 83 keys of a 10,000-key downstream asset that wait on 83 failed keys read as blocked and the other 9,917 as fresh. `GET /assets/{name}/partitions/key?key=` answers with one key's state in each asset of the chain, its latest attempts, and the schema and first rows of its result and of the same key of each input. Failed keys' errors are grouped with each key value replaced by its dimension's name (`s3://raw/<region>/<day>.csv`), only where it is a whole word.
- **Web UI: a key explorer for partitioned assets** (`#/keys?node=<asset>`, `barca docs partitions`, "Exploring keys in the web UI"). Every key at once on a canvas, coloured by state, one block per value of the shorter dimension with each row's first value beside it (a day × region asset of 10,000 keys is four blocks of 2,500 days, and a bad week in one region is a red streak); filters by state, dimension value, error group and key text over a virtualized table of the keys they keep; one key's detail with its error, attempts, the schema and first rows of its result and of the same key of each input, and its state in every asset of its chain; and Run for the keys that are not fresh, of the values selected or of a Shift-click range. The asset panel links to it, its grouped errors open it filtered, and an asset list row says `6 of 360 keys failed` where it said only `failing`, and `83 of 10,000 keys wait on account_scores` where it said only `blocked`. ⌘K's key results open the explorer at the key. A partitioned asset's panel no longer says "No successful run yet" and "No successful materialization" when thousands of its keys succeeded, and the toolbar has one `blocked` chip where it could show two.
- **Web UI: partitioned runs and graphs at a glance.** A run's failed keys of one asset that failed the same way are one line in its summary (`account_scores · 83 keys · open in the key explorer`, with their error) where it listed five of them and "and 78 more below". A partitioned asset's graph node says how many keys it has (`10k keys`) and draws a thin bar of the share failed and waiting to run, with the counts on hover.
- **Web UI: the key explorer says what is wrong first, and never scrolls.** It reads top down: the keys counted by state; one line per problem (each error of the failed keys, then blocked, stale and never-run keys) with how many keys and where they are (`day 2023-03-01 → 2023-03-20 · region apac`), Show and Run; an overview of every key in a few rows of columns that fit the page, fresh quiet and problems loud, that zooms to a stretch you drag across; then the keys that need attention (or all) in a table that scrolls on its own. A key's detail leads with its error, then the key along its chain and what it read. The asset panel is in tabs (Overview, Data, History, Incident) under its state, so it fits a window; its Keys section names the failed keys' errors and links to the explorer instead of listing keys 100 at a time.

### Bug Fixes

- **Recovery actions together:** replacement upload and version pinning now live in the asset’s Incident tab beside pause/resume. The summary links to pin review instead of unpinning without confirmation.

- **Readable grouped tables and explicit graph fit:** mixed group/node tables preserve column widths and scroll instead of overlapping values. Fit to screen shows every graph node, including on laptop windows, and a delayed automatic fit no longer overrides the operator’s view.
- **Partition recovery feedback:** the key explorer’s primary run follows its visible filters without widening an inexact selection; completed retries report their outcome and refresh the open key. Retained results on failed or stale keys are labeled as the last successful output.

- Web UI: the graph fits once its nodes are measured and re-fits when the canvas changes size until you pan or zoom; switching from List to Graph could leave it unfitted at the canvas's top-left corner.

### Documentation

- barca.sh: attach the Worker custom domains in `site/wrangler.jsonc` and build the site in CI's fast tier so docs deploy fixes are validated without touching the release workflow.

## 0.41.0 (2026-11-08)

### Breaking

- Web UI: a node's state reads `fresh` where it read `cached`, and a node whose last attempt failed is `failing` everywhere, never also `never run` or `cached`; the state filters follow (a `state=never_run` deep link no longer lists failing nodes, which have their own filter). The CLI and JSON keep the `CacheState` values.

### Features

- Pin an asset to an earlier materialization for crisis data fixes (experimental, `barca docs pins`): `barca pin <asset> --previous` / `--run-hash <h>` (with `--versions` to choose and `--reason`), `barca unpin <asset>`, and `barca pin` to list pins. While pinned, every run (downstream steps, `barca get`, `barca.get()`, `--server` runs, scheduled ticks) reads the pinned result as step reason `pinned` and none recomputes the asset, not even `--refresh`; the result is never evicted. The pin, with when, who and why, is a new `asset_pins` table in the metadata database. `barca serve` adds `GET /pins`, `GET /assets/{name}/versions`, `POST` and `DELETE /assets/{name}/pin` (OpenAPI specification 19), and the asset panel of the web UI a Versions list with "Roll back to this" and a pinned banner with "Unpin", each behind a confirmation. Only unpartitioned assets; uploading a file as the pinned value is not supported yet.
- **The Runs page is a debugging and recovery surface.** A run's panel opens with what failed (each failed step, its error and where it raised) and its actions: "Re-run failed steps + downstream" (the same target cache-aware: steps that succeeded are cached), "Re-run whole run" (`refresh_all`), "Retry" on each failed step or partition key, and "Copy incident summary" (markdown with the run's link, target, trigger, timing and failed steps). The new run is selected at once. The logs filter by step (a step's "Logs" button or its name on a line), by text with matches highlighted, and to errors only; "First error" jumps to it, and the lines shown copy or download. All through the existing `POST /runs` and `GET /runs/{run_id}`; no API change.
- Web UI: one state per node, in plain words. A node whose last attempt failed is `failing` (red, with "last good 3h ago" or "never succeeded"); otherwise `fresh`, `stale`, `never run` and the other cache states, never a snake_case enum; filters and header counts use the same states, and every state badge has an icon beside its colour. Assets gets a failing summary ("1 failing · blocks 2 downstream nodes") and tinted failing rows; the asset and run tables no longer scroll sideways (low-priority columns leave as the table narrows; "Typical" is now "Typical duration"), and an inline error opens the side panel instead of expanding in the row. Errors read in the sans font with the traceback below in mono, its paths relative to the project root and wrapping at `/`. The Run button is on every tab, the connection reads `Connected`, Search has a visible label, counts are pluralized (`1 run`), the run panel's markup is valid HTML, and the light theme's faint text meets WCAG AA contrast.
- `GET /assets/{name}` has `failure` when the node's latest execution failed: `raised_at` (the last traceback frame inside the project, relative to its root), the failed attempt's `run_hash` and `run_id`, and `last_success` (`null` when it never succeeded). The asset panel's "Why it failed" box shows "raised at assets.py:136" beside the definition line (now labeled "defined at") and what changed since the last success, by run hash: the components that moved, the same run hash as the last success (the cause is outside the definition), or that the code moved on after the attempt.
- Contain an incident from the asset you are looking at. `barca pause <target> --server` (a node, `--downstream` for everything below it, or a `file.py` for every node of it) and `barca resume <target>` / `barca resume --all`, also `GET /pauses`, `POST /pauses` and `POST /pauses/resume`, hold assets back from scheduled and sensor-driven ticks until resumed: a paused target is a skipped step with reason `paused` (its detail names `barca resume`), and a paused node upstream of a tick's target is read as it is. Pauses are kept in the metadata DB (`asset_pauses`) across restarts. A run by hand that names a paused node needs `--allow-paused` (`allow_paused` in `POST /runs`, a confirmation in the web UI). The web UI's asset panel gains a Blast radius section (every downstream node, and the schedules that compute the asset or what reads it, with their next run) and Incident controls (pause the asset and downstream, its pipeline file, the related schedules and the run queue, and resume each, destructive ones behind a confirmation); the assets list labels paused assets and a banner says how many are paused, linking to them (`?paused=1`). Experimental; `barca docs incidents`.
- Web UI: a node a failing node upstream keeps from running reads `blocked` (amber, with a barred-circle icon) instead of `never run` or `stale`, with "by broken_report" linking to the failure, in the Assets list, the asset panel and the graph. The Assets header has a `blocked` chip (`?blocked=1`), and "blocks N downstream nodes" counts exactly those rows. Derived in the UI from the graph; the API is unchanged.
- Pin an asset to data you supply (experimental, `barca docs pins`): `barca pin <asset> --from-file <path> [--reason ...]` (also `--server`) loads a `.json`, `.parquet`, `.csv` or `.pkl` file with the reader runs use, stores it as a new artifact of the asset with a content-derived run hash, records it as a materialization marked as an upload (a new `asset_uploads` table: when, who, file name, reason) and pins it, with the semantics of any pin until `barca unpin`. `barca serve` adds `POST /assets/{name}/pin/upload` (the file as the body, `?file_name=`/`?format=`/`?reason=`, at most 256 MiB, `403` read-only); versions gain an `upload` key; the asset panel's Versions section offers "Upload replacement…" behind a confirmation naming the file and size, and the pinned banner names who uploaded the override. Only unpartitioned assets.
- Web UI: a pinned asset reads `pinned` (warning tone, pin icon) instead of `stale`, with "override from fix.json" or "rolled back to <run>" and who pinned it, in the Assets list, the asset panel ("Pinned: runs read this version until it is unpinned", with Unpin) and the graph; it outranks every state but `failing`, and a failure above it no longer marks what reads it `blocked`. The Assets header has a `pinned` chip (`?pinned=1`) and every page a banner "N assets pinned · runs read pinned versions" linking to them. `GET /pins` (and `barca pin --json`) entries gain `run_id` and `upload`.
- **View a step's Datadog trace from the Runs page.** A run traced with `BARCA_TELEMETRY=datadog` is recorded as traced (`runs.trace`), and each step that ran or failed gets `trace_id` (128-bit, 32 hex digits) and `span_id` in `barca history RUN_ID --json` and `GET /runs/{run_id}`, derived from the run and step as the trace was, so nothing changes in the worker protocol. `GET /project` names the Datadog web app in `telemetry.datadog_url`, from `DD_SITE`, else the new `[telemetry] datadog_site` in `barca.toml`, else `datadoghq.com` when the integration is on. The run panel shows "View trace" on each step row and failed step, and "Copy incident summary" links each failed step's trace; both are hidden without a site or a trace id. Experimental; `barca docs telemetry`.
- **Web UI: a calm, neutral palette; colour only on a state's glyph.** Both themes move to true neutral greys (the dark theme loses its green cast, the light theme its grey-green), with hairline borders and one muted indigo accent for focus and pinned assets. Every state is drawn by one 14px `StatusGlyph`, its own shape and a desaturated hue tuned per theme (failing a red cross, running a turning blue arc, fresh a green check, stale amber half-filled, blocked an orange barred ring, partial violet, unsynced teal, pinned indigo; never run, unknown, always runs, paused, queued, cancelled and skipped in grey), with its plain word beside it in the text colour. The glyph replaces the coloured pills, dots and icons in the Assets list, its header filters (now one neutral segmented control), the asset panel, the graph (whose nodes lose their coloured edge bar, duplicate dot and per-node kind icon), its legend (now telling blocked, stale, partial and unsynced apart), the Runs list and run panel, the Tasks, Sensors, Schedules and grouped pages and the sidebar. Failing rows are no longer tinted or barred, the failing summary and the error boxes are neutral, and error text reads in the text colour; a failure is found by its glyph and the default sort. Every text colour and state hue holds WCAG AA contrast (4.5:1) on every background of both themes, which `tokens.test.ts` now checks.

### Bug Fixes

- Web UI: a failed run's step count no longer reads "8 ran · 0 cached": the runs list and run panel say "7 ok · 1 failed · 0 cached" (and the skipped nodes, in the run panel). `barca get --json`'s `steps_executed` is unchanged (it counts executed steps, failed ones included, as the manual now says).
- Web UI: the asset panel's History for a node whose every attempt failed says so ("No successful run yet") and lists the attempts with their errors, instead of empty duration tiles and a full-height placeholder bar.
- Web UI: the asset panel's Blast radius names each downstream node's state in the assets list's words (`blocked`, `pinned`, `failing`), not its raw cache state (`never run`).
- Web UI: the copied incident summary links to the run through the UI's hash route (`…/ui/#/runs?run=<id>`); the link it gave before opened the Assets page.

## 0.40.0 (2026-11-05)

### Breaking

- Datadog: a step execution is the unit of a trace, not the run (#845). Every step that ran or failed is a trace of its own, rooted at `barca.step` (resource the asset's short name, the partition key in `barca.partition` and `barca.node_id`), with the worker's `barca.execute` and library spans inside it; the run is a separate one-span `barca.run` trace, and a run's traces share `barca.run_id`. Gone with the run-shaped trace: the `barca.partition` operation (a key is a `barca.step` of its own), the `barca.partitions.*` metrics and the 200-keys-per-node / 2,000-per-run caps (every key has a trace), the `barca.cached` tag and the zero-length spans of cached and skipped steps (they send nothing; `barca.steps.cached` and `.skipped` on the run span count them), and the per-node summing of `barca.bytes`, `barca.cpu_seconds` and `barca.max_rss_bytes`. Monitors and trace metrics on `barca.step` per `resource` and on `barca.run` keep working; `barca.attempts` is now on every step that ran or failed, keys included. `BARCA_LOG=json` lines about a step carry the step trace's ids.

### Features

- Datadog: a step's trace is sent the moment the step ends, in the background, instead of the whole run's at the end: a failure is in Datadog seconds after it happens, a run that is killed has sent every step that finished, and the coordinator holds no spans across the run. The run's trace goes at the end as before, and sends any step the live path could not. A delivery warning names what was not received (`did not receive step pipeline.py:orders`); it is still printed once per failure streak.

## 0.39.6 (2026-11-05)

### Features

- The Python stubs are typed: `asset`, `sensor`, `task` and `sink` have overloads for bare and parameterized use, `parallel`, `parallel_map`, `collect` and `Group` carry parameter and return types, so an IDE completes and checks decorator arguments without importing barca's runtime.

### Documentation

- The manual's long topics are split, each new topic with its own page on the site: `barca docs disk` (the size limit and eviction, from `cache`), `barca docs layout` (the project root, `.barca/`, concurrent and killed runs, upgrading, from `cache`), `barca docs backup` (metadata backups and restore, from `remote` and `server-mode`), `barca docs serve-ops` (the run queue, stopping, restarting, stop grace, shared capacity, run timeout, from `scheduling`) and `barca docs batched-partitions` (`batch=`, from `partitions`). `barca docs agents` points at the contract for the output envelope instead of repeating it.
- One owner per table: the exit codes are the generated table in `barca docs contract` (agents, the skill, the README and the site CLI page point there); the cache states and reasons are `barca docs status` (the site CLI page said `unsynced` had one reason and `unknown` one; both have four); the `.barca/` entries are `specs/interfaces/dot-barca-layout.md` (the manual and the configuration page had drifted: no lock files, no `.csv`, "SQLite" for libSQL). The experimental list in `barca docs contract` and the README's command table are generated from the CLI definition and `EXPERIMENTAL`, so they can no longer disagree with the stability column (they did: tokens, `history RUN_ID` and its filters, `--reconcile`, `list --groups`, `get`/`run --batch` were missing, and the README called `state backups` and `restore` experimental).
- The site mirrors the manual topics `agents`, `assets`, `cache`, `logs`, `partitions`, `sinks`, `status`, `tasks` and `types` as generated pages with an edit link, like the pages it already generated; the development page describes the worktree and fast-profile workflow, `scripts/check-fast.sh` and the merge queue. The server API page says how `Last-Event-ID` resume works (shipped in 0.36.0) instead of calling it future work. DIRECTION.md records 0.39.5 as shipped and the 0.39.6 cleanup list; its drain note gives the exit codes the server has (0 after the timeout requeues runs, 1 only when a second signal cancels them). The specifications say the sequential historical-selection fix shipped (0.34.0) and that a server's shared in-flight steps pass their conformance scenario, close out the architecture plan with what shipped where, and record the `CacheState` enum as the one spelling of a node's state. GLOSSARY.md gains the user vocabulary (the eight states, run hash, ledger, store, environment, cutoff, node, step, attempt, batch).
- CI's fast tier now runs the prek hooks on every pull request (ruff and ruff format at their pinned release, ty, `cargo fmt --check`, the version sync and `uv lock --check`), the same hooks `scripts/check-fast.sh` runs locally; the pins move to ruff 0.14.14 and ty 0.0.97, also pinned in pyproject.toml's `dev` dependency group. The release process refreshes `scripts/ci-test-durations.json` from the full tier's measurements (`scripts/release.sh`, the `durations` job), Dependabot proposes weekly grouped updates for Cargo, uv, the two npm trees and the actions, and `scripts/new-worktree.sh --linker` copies the trunk's linker settings into a new tree. `tests/README.md` describes the shell integration and simulation suites.

### Bug Fixes

- The server's `GET /runs/{run_id}/output` reads a final artifact's format from the same extension table as the worker and `barca sql` (`crates/barca-core/src/artifact_format.rs`, mirrored from `barca._artifacts.FORMAT_OF_EXTENSION` by a test): it took every extension other than `.json`, `.parquet` and `.csv` for pickle, where `barca sql` reports `unknown`. The `Content-Type` it serves is unchanged (pickle and unknown are both `application/octet-stream`); the two tables can no longer disagree.
- UI: every node state is one of the eight words `barca status --json` prints (`cached`, `stale`, `unsynced`, `blocked`, `never_run`, `partial`, `always_runs`, `unknown`), shown as the server says it with its `reason` verbatim; the UI no longer relabels them (no "Healthy", "Not run", "Stale (some keys)") or rewrites a state from the last run: a failed last attempt is shown as its own fact (`last attempt failed`) beside the state, `blocked` is not folded into `stale`, and a task stays `always_runs`. Health bars, group summaries, the graph legend, node colours, the sidebar dots and the state filters all come from one table keyed by the generated `CacheState`, so a state the server adds cannot be left out. Failure mutes (this browser's `localStorage`), the demo "Preview failed check" and the placeholder asset graph shown before the server answered are gone: the UI shows exactly what the server reports, and a loading state until it does.
- UI: the Playwright suites gate CI again (#807). Of the seven specs failing on main, six were stale after #753, #776 and #777 (`.barca-run-steps`, `executed`/`cached` counts, `21,950 / 28,404`, "Retrying" status, "Preview failed check", "Muted · 1") and one was the node panel crashing on a node definition without a `file` (stub data only; the panel now leaves the source line out instead). The grouped specs run against a project declared in groups (`ui/e2e-groups/fixture`), served for real, instead of stubbing `/groups` and `/state`; they also caught the grouped page writing a URL change (a search typed right after opening a group, or after going up a level) against the render's copy of the URL, which reopened the group: changes are now applied to the URL as it is.
- Stop metadata backups from holding up every other barca process: a `barca serve` with a store hashed and copied the whole database under its lock, so a CLI command beside it waited for the copy (about 6 s per command against a 1.5 GB database, now 0.02 s). Only the log fold takes the lock; a read transaction keeps the file still while it is copied.
- `scripts/check-fast.sh` in a tree without a `.venv` (or whose `maturin develop` failed) skips the Python tests with one line saying how to make the venv and exits 1, instead of running hundreds of tests against a missing binary.

## 0.39.5 (2026-11-04)

### Bug Fixes

- UI: one state vocabulary everywhere. A task or sensor shows its last execution (Healthy, Failed, Not run) in tables, as group health already did; Not run, Unknown and Always runs are grey wherever they appear, leaving the queued colour to queued run work; "State unknown" is "Unknown". Node, file and group names use the sans-serif instead of monospace, dark-theme borders and hover/selection backgrounds have more contrast, and table rows stack a name over its file at any width, with the table beside the node panel leaving out last success, typical and next run instead of squeezing every column.
- One `CacheState` enum (`crates/barca-core/src/cache_state.rs`) is the only spelling of a node's cache state: `barca status --json` (`cache.state`, `summary`), the `--state` filter, the server's node state and the UI's generated types all use its eight values (`cached`, `unsynced`, `stale`, `never_run`, `partial`, `blocked`, `unknown`, `always_runs`); a state from a newer server decodes as `unknown` instead of failing the client (#802). `specs/behavior/cache-decisions.md` records it.
- A `--read-only` server reading beside a writer no longer loses reads to `database disk image is malformed` (a cache lookup counted as a miss, a failed request). Its check of the database file's header closed a descriptor of the file, which drops every SQLite lock the process holds on it, so a writer in another process closing its last connection took the database as its alone: it checkpointed past the reader's snapshot and deleted the write-ahead log under the reader's queries. barca now reads the database file only through a descriptor it keeps open, as SQLite does. The same applied to a `barca serve` process's own reads during its metadata backups.

### Performance

- A run that executes a step writes its cost estimates in the ledger's transaction instead of a second one: one commit (a sync of the metadata log) fewer, about 0.7 ms of the one-asset pipeline's 38 ms on the benchmark machine (`benchmarks/RESULTS.md`, 2026-11-04).

### Documentation

- Measured 0.39.4 on the trivial pipeline: 31.7 ms from process start to exit (`benchmarks/trivial/bench.sh`: 42-43 ms, with its shell wrapper), against 26.3 ms for 0.1.5 and 60.3 ms for 0.28.0 on the same machine. The README and the framework comparison now give this number instead of 0.28's; `benchmarks/RESULTS.md` attributes the time per phase, and the manual gives the measured cost of sorting a streamed partition (about twice the unsorted write).
- CI's merge tier runs the performance budgets (`scripts/perf-gate.py`: the trivial pipeline's wall time, coordinator CPU and memory, and the `incremental_dag` coordinator budgets), so a regression fails the merge queue (`specs/behavior/performance.md`, "Gates").
- The deprecated HTTP aliases (`POST /run`, `/run/{target}`, `/get/{target}`, `DELETE /run/{run_id}`, `GET /status/{run_id}`, `GET /events/{run_id}`) and `barca.Client` have one stated lifetime everywhere, the manual, the CLI contract, the OpenAPI spec and `Client`'s `DeprecationWarning`: no scheduled removal; a removal migrates `Client` first and lands as a breaking change in a minor release.
- CLI contract: `partitions.failed` and `batch_execution` are marked new in 0.38.0 instead of "the next release"; a stale note promising a change to the `run failed:` line (shipped in 0.24.0) is gone; `steps_page.nodes[].status` and `blocked_by` (from `history RUN_ID` with a server) are listed as experimental, and `failing_since`, `consecutive_failures`, `steps_failed` and `first_failure` as HTTP-only.
- `BARCA_TRANSFER_RETRIES` is documented, and the configuration page now lists `BARCA_LOG`, `BARCA_SLACK_WEBHOOK_URL`, `BARCA_SLACK_NOTIFY`, `BARCA_UI_URL`, `BARCA_TRACE_LIBRARIES` and `BARCA_SERVER_TOKEN`. A test keeps every `BARCA_*` variable in the source documented in the CLI contract or named as internal.
- The landing page, Getting Started, Philosophy and Architecture no longer say barca never imports your source: it reads source statically, and a nonliteral `partitions(...)` or `batches(...)` expression and a `batches_by` function are evaluated in a resolver subprocess that imports the module.
- The cache reason `not_planned` (state `unknown`), which `status` could already report, is listed in the OpenAPI `Cache.reason` enum, the CLI contract and `barca docs status`; the contract's lists also gain the `blocked` state and the `upstream_failed` reason. Tests keep the code's states and reasons equal to the OpenAPI enums.
- The OpenAPI spec documents a skipped step's reasons, including `upstream_key_failed`, and `specs/README.md` states each owner's status for the current code (token auth and event replay shipped in 0.36.0).
- DIRECTION.md carries the 0.39 cleanup's order (#800), the releases 0.36.0 to 0.39.4, and the November decisions: the skipped cleanup weeks, shared in-flight steps kept on as experimental with the non-goal amended, the UI as a view of the ledger in the CLI's state words, and store inspection settled by 0.36.0.
- Sharing in-flight asset steps between a server's runs (0.39.4) is labelled experimental in `barca docs scheduling`, `barca docs server-mode`, the `serve` entry of `barca docs contract` and the specs, with its three known gaps (#654).
- `barca docs contract` lists which experimental commands graduate in 0.40.0 (`sql`, `history RUN_ID`, `doctor`, `state reset`) and which stay experimental and why, and moves `get -o json|pretty` and `run -o/--output` from the experimental items to a new "Deprecated compat flags" section: they keep working, and none is removed before at least one minor release after a notice naming the replacement.
- `barca docs partitions` ("When a consumer's keys are stale") and `barca docs cache` say what a refresh does not reach: a refresh recomputes its own target's cone, so after a refresh with another target that wrote new bytes, a consumer outside that cone stays cached on its old result and `barca status` reports it `cached`. `--batch` (`batch` over HTTP) groups keys and recomputes nothing on its own; name the consumer in `--refresh`. A test pins the refresh cascade to `partitions_from` consumers, batched and unbatched, on the CLI and under `barca serve` with an artifact store (#799, which is not reproduced).

## 0.39.4 (2026-11-03)

### Features

- Compute an asset step once when two runs of a `barca serve` need it at the same time: the second run waits for the first and reports the step `cached`. Tasks, sensors and differing run hashes stay separate (#654).

### Bug Fixes

- Record the steps a server run requeued by a deploy re-executes on the new code under their new run hashes, so the resumed run no longer serves and keeps the earlier attempt's results (#794).

## 0.39.3 (2026-11-02)

### Bug Fixes

- Automatically split failed partition batches into smaller calls, including after worker crashes, down to single partitions.

## 0.39.2 (2026-11-02)

### Features

- Add `barca.sql()` to the Python API for querying cached results with SQL.

### Performance

- Scope UI duration estimates to each node’s partition history, avoiding scans of unrelated materializations.

## 0.39.1 (2026-10-31)

### Features

- Refresh a key or set with `--refresh 'source[account=A],source[account=C]'` while retaining the complete target DAG, cached siblings, batching and full fan-in publication (#784).

### Bug Fixes

- A metadata database past its share of `[cache] max_size` no longer evicts artifacts that fit. Upgrading a 40 GB database could delete every current result during the trim, costing a recompute of each.
- `barca serve` no longer panics now and then as it exits after a drain. The exit code was already 0.
- A cache lookup the database cannot answer is a miss with a warning instead of a panic. A `--read-only` server beside a writer running `VACUUM` was seen to read `database disk image is malformed`; the database itself was intact.

### Documentation

- `contributing/testing.md` describes `tests/simulation/sim.py`, a seeded simulation of long server use with faults.

## 0.39.0 (2026-10-31)

### Features

- A failed partition key blocks only the keys that read it. A `partitions_from` consumer (or a
  node on the same dimensions) runs its other keys and skips its own key of the failure as a
  step with reason `upstream_key_failed` naming the failed key; a `collect()` fan-in, an
  unpartitioned node or a node on other dimensions is still skipped whole (`upstream_failed`).
  `barca status` and `GET /state` report such a consumer `blocked` (detail `39 of 39 missing
  keys wait on 'demand_forecast'`), `--state blocked` selects them, `summary.blocked` counts
  them, and the UI labels them `Blocked · N keys wait on upstream`. (#764)
- The run page lists every planned node with what became of it: ran (keys, failed keys,
  batched calls, compute time labelled as summed over the calls), cached, or skipped with the
  failed node that blocked it, and states the target's outcome at the top (`publish_plan did
  not run: upstream demand_forecast failed 7 keys`). Successful keys sit behind their count,
  failed keys open at once. The runs table's Steps column counts keys in one unit (`3,077 ran ·
  3 cached`) and a batched node's failure reads `demand_forecast: 7 keys failed · …`.
  `GET /runs/{id}` gains `steps_page.nodes[].status` and `blocked_by`, and `GET /runs`
  `steps_failed` (experimental). (#758)
- The node panel of a partitioned node is actionable: the key bar always shows its failed
  segment and the legend says `7 failed` in red; typical time is per run in the table
  (`~2.2s / run`) and per batched call in the panel (`0.4s / call · 5 calls`), never
  `0.0s / key`; last attempt and history come before the key list, which starts closed past 10
  failed keys; error lines are in the failure colour, wrap, and have a copy button; a key
  search that matches no failed key widens to every key and says so; each key row offers **Run
  this key** and shows its artifact path; the source path is project-relative with **Copy
  path**, and the editor link appears only for a root listed in localStorage
  `barca.editor-roots`. (#763)
- The command palette (⌘K) finds a partition key: a query that looks like one (`ra-02541`,
  `account=ra-02541`) asks every partitioned node and lists `demand_forecast ·
  account=ra-02541 · failed 2m ago` rows that open the node panel with that key searched; with
  an empty query, nodes and groups come before runs. (#759)
- The UI shows every absolute time in one zone, local or UTC, chosen with a toggle next to the
  theme switch and remembered like the theme. Every absolute time names its zone, relative
  times keep the absolute time in their hover title, and the runs histogram, log timestamps,
  next-run cells and schedule times all follow the setting. (#761)
- The graph is readable at fit-to-screen: a fit never scales cards below 1:1 (13px names, 12px
  state labels); a bigger graph is centred on the selected node, else on its failed nodes. A
  consumer that did not run says on its card which failure upstream blocked it. Arrow keys move
  the selection, Enter opens the panel, Escape closes it. (#767)
- Starting a run from any page (a node's Run button, the Failures view's Retry, the topbar)
  shows one line with the run id link, its progress, and its outcome (`succeeded in 2.3s`,
  `7 keys failed`), refreshing the rows it touched. A group's Contents reads `3 assets · 1
  task`; a node's Duration is its last run's time summed over its keys and batched calls, with
  the breakdown on hover. `GET /state` rows gain an optional `last_run`. (#766)
- The UI's tables are compact: 44px rows whose headers never wrap, and beside the node panel a
  table scrolls sideways instead of growing. A failed row's error is 13px in the failed colour,
  sub-labels are 12px, identifiers (node, file, key, run id, target, error) are in the mono
  font everywhere, and a name that does not fit is cut at its start but stays one piece of
  text, so selecting a row copies `demand_forecast`, not `deman\nd_forecast`. The grouped
  view's header fits a 1280×720 window on one line, and the connection dot is 12px with its
  text on hover or focus. (#765)

### Bug Fixes

- The Failures view heads a partitioned node whose keys failed with their most common key error
  (`BatchKeyFailed: … for <key>: …`, `7 of 3,077 keys` under it, `+N more errors` when they
  differ) instead of "failed, with no error recorded"; its cause headings show a real message
  instead of `#`-masked text; "Copy error" copies the key's error and "Open run" opens the run
  that recorded it. (#757)
- A page no longer stays on "barca serve is not reachable" after the server restarts: every
  query asks again every 5 s while its last fetch failed and refetches as soon as a health poll
  succeeds. While the server does not answer, a banner on every page says so, the connection
  badge is an amber pill, and every page in error has a Retry. Schedules no longer shows
  counts next to a "can't load" error and keeps the last loaded rows under a notice when a
  refresh fails. (#760)
- A `group(...)` call that is not assigned to a variable is registered (as
  `group:<file>:<name>`) instead of being silently dropped from `barca list --groups`,
  `GET /groups` and the Assets page. (#762)
- The Tasks page's default view also shows tasks that ran in the last 24 hours, its "Last run"
  counts include them, and zero-count state chips are hidden. (#766)

## 0.38.0 (2026-10-31)

### Features

- A batched run says how many function calls it made. Each batched node gets one line before the
  end-of-run line, also kept in `barca logs`: `[barca] batch:p.py:orders 7 calls, 3077 keys |
  import 0.1s, load 1.2s, compute 8.4s, split 3.1s, write 14.2s`, then `[barca] metadata 2.1s
  recording this run's results`. `get`/`run` JSON gains `steps[].batch_execution` and
  `metadata_seconds` (experimental). The per-key `step:` lines are unchanged.
- The UI works with partitions at scale. A node with failed keys reads `40 of 3,077 keys failed`
  instead of stale, and its panel shows cached, failed and stale keys, the errors grouped, and a
  searchable list of keys. A run lists its nodes with keys, failures and calls, failed first, in
  place of a flat list of keys. `GET /assets/{name}/partitions` is new; `barca status --json` and
  `GET /state` gain `partitions.failed` and `failed_keys`, and `barca history RUN_ID --json` gains
  `steps_page.nodes` (experimental).

### Bug Fixes

- `barca stats`, and the UI's history of a node, reported no runs for a partitioned node. It now
  counts runs, with time summed over the run's keys and `keys` and `failed_keys` on each entry.

## 0.37.1 (2026-10-30)

### Bug Fixes

- The metadata database no longer outgrows the size limit and pushes artifacts out. A production
  database had reached 41 GB against a 13 GB limit whose artifacts took 7 GB, 36 GB of it the same
  change digests repeated on every partition key's row. A definition's digests are now stored once
  (`definition_components`), and each database keeps to its own share of `[cache] max_size`, a
  tenth up to 1 GiB: past it, barca clears digests of old results and stored outcomes of old runs,
  then `VACUUM`s, and only if that is not enough deletes old results whose file is gone and all but
  the last 1000 runs, with their logs. On a copy of that database this took 1m44s and left 848 MB
  with every result and run kept. Digests recorded before this release are cleared the first time
  this runs, so those nodes say a plain `changed` until they next run (`barca docs cache`, "The
  metadata database").

## 0.37.0 (2026-10-30)

### Features

- The UI has a command palette (`⌘K`) for any node, group, file or run, plus Run and Open graph.
  The node panel says what changed (`Failed after a code change`, `Same code, new input`), links
  the definition (`billing.py:142`, opens in VS Code), copies the artifact path and shows the
  first rows. Runs filters and the graph direction live in the URL (`?status=`, `?q=`, `?hour=`,
  `?dir=`). The Run button counts assets and sensors, which is what a get runs.
- `barca list --json` and `GET /assets` gain `file` and `line`; `cache.change_causes` in `barca
  status --json` and `GET /state` splits a stale or failed node's change into `code_changed`,
  `inputs_changed`, `env_changed` and `upstream_stale`, and `cache.changed` is now also set on a
  failed node that once succeeded. `GET /assets/{name}/schema` takes `?sample=N` (at most 20).
- The UI's graph answers a question: All pipelines is a map of files (one weighted edge per pair
  of dependent files, drawn for the selected card when there are too many to read), a pipeline
  of one group opens that group, unconnected members lie in a grid, inputs from outside a group
  are faded ports, cards drop the `ASSET` label, and the legend clears the zoom controls.
- The UI spends its space on the table: title, breadcrumb and health share one row so a table
  starts within 120px of the top; run rows are one line; the queue appears only when something
  runs, waits or is held back; the server version moves to the tooltip of a connection dot in the
  top bar; List/Graph sits in the view it applies to. The sidebar collapses and lists each file's
  groups; long node names are cut in the middle. The node panel leads with the error, with one
  compact stat row. Tasks, Failures, Runs and the node panel show errors the same way (headline,
  traceback on expand), and faint text now meets 4.5:1 contrast. The grouped page's "Needs
  attention" filter is gone: Failures covers it.
- The UI's Failures view groups failures by cause (first line, numbers normalised) with their
  count and impact, biggest first, and each row can retry, copy the error, open its run, or be
  muted in this browser until the node recovers. `Waiting on it` shows `0` for a leaf and `?`
  while the graph loads. Grouped tables open worst first with a `?sort=` control, show Failures,
  Age and Duration instead of Output, and name rows by the distinct part of their id. Tasks open
  on what needs attention; **Show all** (`?state=all`) lists the rest.
- The UI uses one name and one meaning per state. Green means healthy only: links, selection and
  the primary button are neutral; red colours only the failed count, a column of states is dot and
  text (pills stay for failed and running). States read Healthy, Stale (`Stale (some keys)`),
  Failed, Running, Not run in every badge, legend, card and tooltip, and a check is `check`
  everywhere (a task named `check__*` or `validate__*`). `get` is gone from the buttons: **Run**
  names its target and size (`Run invoices_00`, `Run billing.py (506 nodes)`), works with nothing
  selected, and `Run all 8,070 nodes` asks first; the count is the assets and sensors a `get` runs.
- `GET /runs` rows have `first_failure` (`node_id`, `error`), and `GET /state` rows have
  `last_success_at`, `failing_since` and `consecutive_failures`. The UI shows them: asset, group and
  failure tables say how late each row is (Last success, failing since, runs failed in a row); a
  failed run with no run-level error names its first failed step and that error; Steps reads
  `21,950 / 28,404 · stopped at <node>`. Every time is relative with absolute UTC on hover, in one
  format. The Runs activity strip has an hour axis, a now marker, a tooltip per bar naming what
  failed first, and clicking a bar filters the list to that hour.

### Bug Fixes

- The UI's minimap draws its nodes (it was empty), appears only from 60 nodes and fits the graph
  beside it; names just over 10 characters also cut in the middle in narrow table columns.
- UI: Reset database shows only for a database barca cannot use, not on every page. Sidebar health
  dots use whole-project state and show no dot until a file's state is all known, instead of
  judging a file by the part in view. All pipelines → Graph fits every domain on screen with nothing selected.
  `#/?pipeline=…&show=failures` keeps its filters through the redirect to Assets.

## 0.36.1 (2026-10-30)

### Features

- The UI answers "what is broken, and why" on projects of thousands of nodes. Every view shows
  its scope's health as a bar (`77 failed · 2,111 stale · 7,912 healthy`), group rows show the
  same breakdown, and a Failures view lists every failure in scope with its error and how many
  nodes wait on it, most impact first. A node's panel leads with its error, traceback and run,
  or with the failed upstream nodes a stale node waits on, and counts what depends on it. Search
  reaches every node in scope, rows are one line, and a graph above 1,500 nodes draws the
  selected node's lineage instead of never finishing its layout; graphs open at a readable zoom,
  on the selected node, rather than shrunk to fit. The Runs page shows the last
  24 hours hour by hour with filters for runs that did not succeed, and each failed run's error.

- Experimental `GET /state` takes group ids in `targets` (`group:FILE:NAME`, every node in the
  group) and `files=` (every node of a source file). The UI scopes a group or pipeline that way:
  it listed every node id in the URL, which a server refused (`431`) for a pipeline or group of
  a few hundred nodes, leaving its states unavailable.

## 0.36.0 (2026-10-30)

### Breaking

- Server event IDs use an attempt epoch and one-based sequence. Replay is bounded to
  65,536 events or 16 MiB per run, 64 MiB across windows; expired replay returns 410,
  another attempt returns 409, and malformed/old numeric cursors return 400. CLI and browser
  clients resume acknowledged events; expired replay warns and follows the canonical outcome.
  `logs -f --server` exits 3 on an unfillable transcript gap. Older servers keep replay-count fallback.

- Served runs' end-of-run metadata backups now share the routine backup interval. Completion
  still records the run locally, but no longer promises an immediate remote metadata copy.
  Standalone final backups and the server's graceful-shutdown backup remain enabled.

- Status inspection can reuse cloud availability and remote shape observations for five
  minutes. Local file changes invalidate evidence immediately; required reads and ledger
  publication still verify directly. This bounds repeated inspection work without changing
  asset freshness rules.

### Performance

- Reuse bounded, file-identity-keyed digest and shape evidence across status requests and
  metadata refreshes; prefer verified local shapes. Keep at most 8 MiB/8192 entries per
  environment, limit individual values to 64 KiB, and bound cold inspection readers to eight.
  Refreshes, confirmed upload repairs and credential/import changes invalidate affected evidence.

### Features

- Resume CLI and browser run streams using attempt-scoped `Last-Event-ID` cursors. Replay
  retains at most 65,536 events/16 MiB per run and 64 MiB across runs. When replay has expired,
  execution clients show a gap notice and follow the accepted run's outcome without
  resubmitting work; `logs -f` reports incomplete output as an infrastructure error.

- Connect the UI with a bootstrap code or API token, manage named tokens, and show new
  secrets once with explicit expiry choices. Tab-scoped credentials cover ordinary requests
  and fetch-based event streams; disconnect/revocation clears the connection and UI cache.

- Opt into server-issued project bearer tokens with `[server] auth = "token"`,
  `BARCA_SERVER_AUTH`, or `serve --auth`. Local `tokens bootstrap` creates a one-use recovery
  grant; HTTP token creation/list/revocation works in read-only mode, stores digests outside
  metadata backups, and closes revoked or expired event streams.

- Send server bearer credentials from `BARCA_SERVER_TOKEN`, or Basic credentials from URL
  userinfo, consistently across execution, ledger, streaming and cancellation requests in the
  CLI and deprecated Python client. Reject mixed credentials and redirects outside the
  configured server origin/path, redact reflected credentials in HTTP errors, and keep the
  reserved bearer variable out of Python helper environments.

- Report local metadata backups outside the cache budget while retaining the five-copy
  rotation. Doctor and GC distinguish budgeted, backup and physical bytes; status adds an
  experimental project-wide `disk_usage` summary using maintained cache accounting without
  walking artifacts. Physical totals continue to include backups.

- Configure routine metadata backup cadence with `[remote] backup_interval` or
  `BARCA_BACKUP_INTERVAL` (default `"1m"`, or `"off"`). A shared per-database gate applies
  before copying, hashing and uploading, survives process restarts, and retains dirty
  recorder progress when a request is skipped.

### Bug Fixes

- Avoid retaining inspection evidence for files changed within the last second, preventing
  rapid delete/recreate identity collisions from preserving stale local values.

- Detect release merge groups from their checked-out commit so they run full emulator,
  DuckDB and integration gates even when the CI event context omits commit-message data.

- Restore a metadata file onto a fresh host by creating its destination metadata directory.
  Restoring ledger backups leaves project authentication state separate and unchanged.
- Validate token creation expiry while holding the auth-state lock, using the same private
  clock as bootstrap and validation; deterministic clock tests cover expiry boundaries and rotation.

### Documentation

- Record RFC-0016's accepted design for opt-in server tokens and attempt-scoped event-stream resume, including
  bootstrap, browser credential handling, revocation and bounded replay. The implementation adds bounded replay with CLI and browser recovery.

- CI runs in three tiers: a pull request runs the static checks, a merge group runs those plus
  the Rust tests, the wheel and the quick Python subset in `scripts/fast-tests.txt` (about two
  minutes), and a release PR and its merge group run everything, with the object-store
  emulators, the duckdb 1.x rerun and the minute checkpoint test on. `scripts/check-fast.sh`
  builds the venv's barca with the `fast` profile instead of `--release`, and runs the same
  quick subset. The release workflow builds the UI inside each wheel job from a cache keyed
  on `ui/` instead of waiting on a separate job, waits for the published wheel on PyPI once
  instead of in each verification job, and skips the barca.sh deploy with a warning when the
  Cloudflare secrets are missing instead of failing the run.

## 0.35.3 (2026-10-29)

### Bug Fixes

- A batched step's DuckDB, Arrow or polars table is split into keys sorted by every column, so
  a refresh that returns the same rows in another order keeps its `cutoff=True` consumers
  cached; before, a parallel producer's row order changed the artifact bytes and reran them.
  The first refresh after upgrading rewrites each key's artifact and reruns its consumers once.
  Values that compare equal but differ in representation (`-0.0` and `0.0`, distinct NaNs,
  strings under a case-insensitive collation) still need normalizing in the step.

### Documentation

- Record the accepted configurable metadata backup cadence and separate local-backup
  accounting design in RFC-0015 for #706. Runtime behavior is unchanged.

## 0.35.2 (2026-10-29)

### Features

- Make CLI help concise, group root commands by purpose, and add `--examples` on commands
  and nested commands for the complete tested example collection. Detailed behavior stays
  in the built-in manual; help and examples run without loading a project.

- Experimental `GET /state?targets=a,b` computes only those nodes and their upstream
  dependencies, including duration queries; omitted or empty targets keep the whole graph.
  This lets the UI request status for the open pipeline (#708, #710).

### Bug Fixes

- The release helper checks its changed-file allowlist in a fixed locale, so a valid
  version bump also passes on hosts whose filename collation differs from byte order.

- Server URL userinfo is omitted from CLI errors and announcements, ledger warnings, stream
  drop messages, SQL provenance and doctor output (including JSON and older recorded errors).
  Requests retain their URL credentials, and pending posts keep matching the same server
  (#706, credential masking).

- The grouped assets page now runs the selected node from the topbar in both list and graph
  views, and every node panel has the same action: cache-aware `get` for assets and sensors,
  `run` for tasks. Read-only servers disable both controls. Accepted runs show as running
  before the first stream event; their details are available through View run (#709).

- The assets page and sidebar render groups, graph layout and pipeline counts from metadata
  before status arrives. Cache state shows as checking and fills in without moving rows or
  graph nodes; a status error leaves the graph visible. Opening a pipeline or group requests
  only its upstream status cone, while All pipelines requests the whole graph (#710).

### Performance

- `barca serve --read-only` reads current WAL metadata in place, warms status at startup even
  with an external writer, and moves fallback copies, migrations and duration reads off the
  request threads. Latest sensor observations use indexed seeks per key; eviction checks
  group the eviction index before checking for a later restore. On the synthetic #708 fixture
  (`benchmarks/planning_pipeline/bench_status.py`: 27 files, 373 nodes, seven groups, 500,000
  observations, 1.15 GB DB), `/state` takes 0.42 s with a writer committing every 0.2 s;
  concurrent `/health`, `/assets` and `/groups` peak at 0.009 s (19 samples per route).
  This measures inspection of synthetic history, not the production deployment (#708).

### Documentation

- Simplify first-use documentation around cached assets, tasks, partitions and remote
  execution. Start with the base install; make SQL and shared-store setup optional, and
  distinguish server execution from local computation against shared server state.

- Bring DIRECTION.md through 0.35.1 and record the decided order after it: the
  0.35.2 server/UI fixes, 0.36.0 backup/credential/resume RFCs, then feedback cleanup.
  Keep unresolved partition costs open and distinguish approved direction from shipped behavior.

- Record reproducible overlap, bootstrap and inspection measurements for #654–656,
  including a synthetic 1,000-node/1.2-million-key workload. These gaps remain open;
  the benchmark records distinguish coordinator memory, worker costs and responsive
  health checks from expensive status recomputation.

## 0.35.1 (2026-10-28)

### Bug Fixes

- `barca serve` no longer stops starting runs while it measures `.barca/` against its size
  limit. A full walk (at start-up without `.barca/gc-state.json`, at least once a day, when
  over the limit) read every metadata row in one query under barca's lock and looked at the
  file of every row on one of the server's two event-loop threads: on a project with 465,000
  artifact files and 2.8M results, a run asked for at start-up was accepted after 209 s and
  took 232 s. The walk now reads 20,000 rows at a time under the lock, runs on a thread of its
  own, takes file sizes from the walk instead of looking at each row's file again, and a run
  that ends while it walks skips its own walk: the same run was accepted at once and took
  33 s. A full walk of a project with its artifact files in place (465,000 files, 2.8M
  results) takes 148 to 159 s instead of 280 to 290 s, and plans the same evictions.
- Runs with a remote artifact store no longer fail when planning takes longer than 10 s: the
  transfer helper's hello is answered as soon as it connects, instead of after planning finishes
  (#702).

## 0.35.0 (2026-10-28)

### Bug Fixes

- `barca serve` loads a `partitions_from` consumer in another file than its source when the
  source's keys come from an expression (`partitions(KEYS)`). The server evaluated the
  expression again for each consumer, in the consumer's module, and refused the node with
  `NameError: name 'KEYS' is not defined`; the CLI loaded it. Each expression is now evaluated
  once per module and load, so the server also starts in 0.3 s where a project of 1,000
  partitioned nodes took 19 s (960 interpreters started, now 10).

### Performance

- Deciding the cache state of many partition keys is faster again: `barca status` over 1,000
  nodes with 1.2M keys takes 7.5 s instead of 12.2 s, and so does `GET /state` and the
  decisions every run makes. Since 0.34.0 a one-key cache lookup compiled its SQL again for
  every key (the move from `turso` to libSQL lost the statement cache); a reader now compiles
  it once, and the keys of a partitioned step are looked up a few thousand to a query.
- `GET /runs` and `barca history` read each listed run's first failed step from a new partial
  index, `idx_mat_failed`, instead of every row of the run: 115k rows for a run of a 115k-key
  node, read again on each poll of the web UI's runs list. Opening an older metadata DB
  builds the index once, about ten seconds for 3M rows.
- The web UI stays responsive with a thousand nodes. The assets and groups tables render the
  rows in view only (26 instead of 1,000 on a 1,000-node project; with the CPU slowed four
  times, a poll during a run no longer blocks the page, where it held it for 1.8 s), and
  keyboard navigation and sorting work as before. A graph of 300 nodes or more is laid out
  off the main thread, and the minimap is left out above 400 nodes, where it was most of the
  cost of a pan.
- `barca serve`'s read routes no longer stall a run, or wait for one. They read the metadata DB
  in place, beside the run writing it (SQLite's WAL mode), instead of taking the lock the run
  needs and copying the whole database first (gigabytes for a long history, written in full
  on Linux). A `--read-only` server still reads copies. `GET /state` after a change waits at
  most a second for the new cache states and answers the last ones meanwhile (what is running
  is always current), and a failure to compute them is answered. On 1,000 partitioned nodes
  with 2.8M result rows (`benchmarks/wide_partitions`), the slowest read during a 115k-step
  server run polled as the web UI polls took 2.4 s instead of 53 s, and the run 58.5 s
  instead of 88.8 s (on a busy machine; 23 to 27 s on a quiet one).

## 0.34.0 (2026-10-27)

### Breaking

- A decorator value barca cannot read from the source is an error when the file is read (exit
  2, naming the argument, the file and line, and the form to write) instead of being read as
  "not written" (#665): the path of `@sink` (a path that was not a string literal declared no
  sink, so nothing was written), `name=`, `description=`, `inputs=` (not a dict literal, a key that is
  not a string literal, a value that names no step), `partitions=` (not a dict literal, a key
  that is not a string literal, a value that is not `partitions(...)` / `partitions_from(...)`),
  `serializer=` (also on `@sink`; not a string literal, or an unknown format), `freshness=`
  (not `Always`, `Manual` or `Schedule(...)`), `tags=` (not a dict of string literals),
  `timeout_seconds=`, `retries=` and `retry_backoff=` (not a number literal; these used to
  fall back to 300, 1 and 0.0). Replacement: write the value as a literal in the decorator
  (`barca docs assets`, "Values barca reads"); `None` still reads as not written. A
  `partitions([...])` list with an element that is not a string or integer literal is now
  evaluated by the resolver like any other key expression; that element used to be dropped.

### Features

- `barca[sql]` and `barca[test]` accept duckdb 2 (`duckdb>=1.4,<3`, #567); CI runs the
  DuckDB tests on 1.x and 2.x. The floor rises from 1.1 to 1.4: duckdb 1.1 to 1.3 already did
  not work (dataset sinks pass `to_parquet` arguments 1.1 rejects), and on 1.4 a remote CSV
  input read as a DuckDB relation failed with `Connection has already been closed`; it is kept
  open now. Barca no longer calls relation methods duckdb 2 removed or deprecated (`barca sql
  --limit` failed with `fetchone()`), and discards a result a step left unread on the shared
  connection, which duckdb 2 otherwise lets block writing the step's relation and the next
  step on that worker. Pipelines may need changes for duckdb 2
  (`rel.fetchone()`, unread `execute()` results, `->` lambdas), and a database file duckdb 2
  writes cannot be opened by 1.x: `barca docs duckdb`.

### Bug Fixes

- Preserve current partition results when a cache hit reuses an older materialization. Bound
  historical selection evidence per logical node and fall back to full validation on overflow.

- A `collect()` fan-in annotated `list[duckdb.DuckDBPyRelation]` no longer fails with duckdb 2
  ("connection is busy with another call"): the worker made the relations on its one shared
  connection from several threads at once. It now makes them one at a time (#663).

- A failure in barca's own code around a step (reading its inputs, splitting a batched call's
  result, writing its result or its sinks) keeps its full traceback instead of reporting
  `"traceback": null`, and the error says it failed in barca. Step errors carry a new `phase`
  (`load_inputs`, `user_code`, `split_output`, `write_output`, `sink`; `null` when unknown) in
  the error envelope, `barca.BarcaError.phase`, and as `error_phase` in `barca history RUN_ID`
  and `GET /runs/{run_id}` steps (#664).

- A sink is republished when its asset is served from cache under another run hash (#662).
  Barca records the run hash each `@sink` last published (per partition key for partitioned
  and dataset sinks, in a new `sink_publications` table of metadata format 1); a cache hit
  whose run hash differs writes the sink from the cached artifact without running the step,
  and one that matches writes nothing. Code A, then B, then A left the sink holding B.

### Refactoring

- Make freshness-proof replacement an explicit guarded transaction and cover interference,
  cache-only deletion and rollback; preserve the existing caller-held database locks.

- Give durable result history one internal owner across progress, terminal, legacy-cache and
  server-ledger writes, preserving their transaction, receipt and deduplication rules.

## 0.33.1 (2026-10-27)

### Refactoring

- Separate collected run results, attempt/timing evidence and ledger/report projections from
  execution decisions, preserving persistence, upload confirmation and cancellation ordering.

### Documentation

- Consolidate freshness, execution, inspection and performance contracts; separate approved
  design from implemented behavior and unscheduled ideas. Remove superseded plans and
  check specification navigation, invariant ownership and finite concurrency models in CI.
  Record approved first-use, terminal feedback, project resource and agent interaction bounds
  without prescribing implementation; include a synthetic navigation scenario. Capture
  freshness requests, retries, snapshots, drain/recovery and configurable artifact retention,
  with remaining requirements questions saved for resuming the discussion. Map current
  architecture ownership and stage refactors with explicit implementation acceptance gates.
  Separate approved behavioral specs, interface contracts, unapproved proposals and engineering
  notes; standardize behavioral sections, remove completed plans and enforce the structure.
  Record a pre-merge audit with separate unresolved decisions, implementation disagreements
  and specification defects, plus controlled baseline reproduction probes. Correct audit
  blockers in the declaration model, upload/digest/log contracts and multiline link checking;
  separate invocation retry intent from the unresolved physical retry policy.

## 0.33.0 (2026-10-25)

### Breaking

- Sensors now honor explicit change signals: `True` advances freshness even without data,
  `False` retains the previous observation, and `(changed, value)` also passes data.
  For content comparison, return the version value alone instead of `(True, value)`.
  Worker protocol 5 requires matching native and Python packages.

### Performance

- Default DAG runs reuse validated freshness per node before expanding partition keys.
  A changed key schedules only its affected chain; fresh keys keep their cache and history
  counts without coordinator objects for every key. Target selection also plans only its
  dependency cone. Workers compare source snapshots and report compact observations;
  scheduling priors and routine cache accounting avoid scanning every partition.
  The native coordinator uses the bundled, local-only libSQL driver and one CLI event loop.
  Existing SQLite-format history remains readable. Sensors still discover their keys,
  and changed fan-ins read all inputs. Explicit partition selections stream only requested
  source values into Rust, including cold runs and dry-run predictions.

## 0.32.0 (2026-10-24)

### Breaking

- Worker and transfer helpers now negotiate protocol 4. Protocol 3 helpers cannot execute
  a whole batch in one call and are refused before work starts, with an error asking to
  reinstall matching barca packages. The standalone stderr protocol stays at version 2.

- `barca run` and `barca.run()` on a partitioned task now return every key's value in a
  dict keyed by partition key, with tables as JSON rows, on the server too. Previously they
  returned only the first key's value. This also applies to a single `--partition` selection:
  read its value from the keyed dict. More than 1000 keys use the same bounded summary as
  `get`; select keys explicitly to read them all. Unpartitioned task output is unchanged (#643).

### Features

- Batched partitions (experimental, RFC-0013, #643): `batch=N`, `batch="all"`, `batches([...])`
  and `batches_by(fn, max_size=N)` on partitioned assets and tasks group stale keys into
  fewer function calls. Each key keeps its own run hash, artifact, cutoff and sinks.
  A batch function receives lists of keys and keyed inputs, and returns a keyed dict or
  a table split by its partition columns; `barca.Failed("reason")` fails one key alone.
  `--batch` on `get` and `run`, `barca.get(batch=)`, run requests and schedules override
  grouping. History groups the keys of each call, and dry runs describe the grouping.

### Bug Fixes

- Await kill/wait jobs for rejected and disconnected worker starts before shutdown
  returns, preventing a fast CLI failure from leaving its helper alive.

- Concurrent dataset sink writers no longer fail when another writer removes the empty
  shared staging directory while a new key starts writing.

- Reading a large metadata database no longer prints internal `WHOPPER_FIND_FRAME_PROBE`
  diagnostics on stderr. Update the Turso dependency to 0.7.0-pre.19 (#645).

### Documentation

- Retain deprecated HTTP route aliases for the public Python `Client`; remove the expired
  promise to delete them after one minor release. New integrations should use `/runs` (#606).

## 0.31.0 (2026-10-23)

### Breaking

- `barca serve` no longer stops a run after 600 seconds. That limit was fixed and undocumented,
  and it cancelled long partitioned rebuilds; runs now have no time limit by default.
  `barca serve --run-timeout 600` (or `[server] run_timeout_seconds = 600`) restores it (#628).
- A run of `barca serve` that times out is recorded with status `error` and the outcome `run
  timed out after Ns (<setting>)`; up to 0.30 it was recorded as `cancelled`. Automation that
  read `cancelled` as a timeout can match the outcome instead; a run cancelled with `DELETE
  /runs/{id}` is still `cancelled` (#628).
- A `partitions(<expression>)` that raises is a load error: `barca list`, `status`, `get`,
  `plan` and `doctor` exit 2 naming the node with the traceback, and `barca serve` reports it in
  `load_errors` and serves the rest of the project. Up to 0.30 it printed a warning and the node
  had no partition keys. Fix the expression, or make it return `[]` when there are no keys
  (#628).

### Features

- Production feedback from a pipeline under `barca serve` (#627, #628). Why a run failed is one
  field away: `barca history --json` runs gain the flat `failed_node` and `error` (beside
  `failure`), so `--fields run_id,failed_node,error` works, and `barca history RUN_ID` shows the
  last 20 lines a failed step printed (`steps[].output_tail`, without the traceback it already
  shows). Per-step memory: the worker resets the kernel's peak counter when a step starts, so
  `max_rss_bytes` is the step's own peak, not the worker's peak over every step it ran (Linux;
  elsewhere it is recorded only when a step raised the worker's peak), measured up to the end of
  writing the result, so a returned DuckDB relation counts. It is in `barca history RUN_ID`
  (`PEAK_RSS`, `steps[].max_rss_bytes` and `cpu_seconds`), in `barca stats` (`max_rss_bytes` and
  `median_max_rss_bytes`, and each `recent_runs` entry's `max_rss_bytes` and `cpu_seconds`) and
  in `barca.materializations`. Bytes DuckDB spilled are not recorded (DuckDB keeps no total).
  `barca stats` `recent_runs` entries gain `run_id`. A project setting makes `--env` required:
  `require_env = true` in `barca.toml` or `BARCA_REQUIRE_ENV=1`, and a command that touches an
  environment without `--env` or `BARCA_ENV` exits 2 naming the environments there are; without
  it, a command that names none in a project with several environments prints one note on
  stderr saying which it uses. `@asset(deterministic=False)` silences the "not deterministic"
  warning for an asset expected to return new bytes (caching and the run hash are unchanged);
  sensors never had it. `barca plan` accepts `--json` and `--pretty`, which change nothing (the
  plan is always JSON). OpenAPI specification 12: `GET /runs/{run_id}` steps gain `cpu_seconds`,
  `max_rss_bytes` and `output_tail`, `GET /stats/{name}` the memory keys and `run_id`, and `GET
  /history` runs `failed_node` and `error`.

- The worker pool follows the capacity (#628): without `BARCA_POOL_SIZE`, a run starts at most
  the cores or the capacity, whichever is smaller, so `[execution] capacity = 1` starts one
  worker, not one per core. `[execution] pool_size` in barca.toml sets the pool
  (`BARCA_POOL_SIZE` wins over it). `barca plan` adds `pool_source` beside `pool_size`, and
  `barca doctor`'s `capacity` check names the pool size and where it came from.
- A capacity shared by every run of `barca serve` (experimental, #628): `--capacity N` or
  `[server] capacity = N` admits the `weight=` of the steps of all runs against one budget, first
  come, first served across runs with the head reserved, so a light run proceeds beside a heavy
  rebuild while the heavy steps stay serialized, and a heavy step is never starved by light ones.
  `GET /queue` (`barca queue --json`) has `capacity: {total, source, in_use, runs, waiting}`,
  `GET /health` has `queue.capacity`, and the web UI's Runs page shows the weight in use and the
  waiting steps.
- The run timeout of `barca serve` is configurable (#628): `--run-timeout SECONDS`, `[server]
  run_timeout_seconds`, and per schedule `Schedule(cron, timeout_seconds=N)`, which wins for its
  ticks; 0 is no limit. A run that times out is recorded as `error` with `run timed out after Ns
  (<setting>)`.
- Under a supervisor (process 1 of a container, systemd, Kubernetes) `barca serve` prints the
  stop grace period it needs at startup: `[barca] stop grace: ... must allow at least Ns between
  SIGTERM and SIGKILL (drain timeout ...)`. With a drain timeout under 10 seconds the time it
  takes after the drain shrinks with it (half the drain timeout for stopped runs, at least 2 s;
  1 s for connections), so `drain_timeout = 5` needs 9 seconds and fits Docker's default of 10
  (#628).
- A run that was in flight when a supervisor killed the server during its drain (SIGKILL after
  SIGTERM) is put back in the queue by the next server instead of being recorded as interrupted,
  once per run. A server that dies without a stop signal (the OOM killer, a crash) still records
  its runs as interrupted, so a run that kills its server cannot loop (#628).
- `@asset(cutoff=True)` (experimental): what reads the asset folds in the SHA-256 of the bytes
  it wrote instead of its run hash, so when it reruns and writes the same bytes, everything
  below it stays cached. A global step that reruns with unchanged output no longer reruns every
  partition key below it; per key on a partitioned asset; a cutoff dict `partitions_from` source
  gives each key its own value. Its consumers are decided after it runs; until then `--dry-run`
  and `barca status` report them `unknown` with the new reason `cutoff_pending` (also in the
  `Cache` reason enum of OpenAPI specification 12). A `--refresh`
  cascade stops at a cutoff asset. Turning `cutoff` on or off reruns what reads the asset once
  (`barca docs cache`, "Early cutoff") (#628).

### Bug Fixes

- `partitions(<expression>)` imports the asset's module the way a worker does, with the project
  root on `sys.path`, so an expression that reads a project module from a file in a
  subdirectory works (#628). An expression that raises is a load error naming the node, with the
  traceback, in `barca list`, `barca status`, `get`, `GET /health` and `barca doctor`; up to
  0.30 the node silently got no partition keys.

### Documentation

- The workflow pages 01, 02, 03 and 06 were re-run on 0.30.2 and restamped (#606): their
  `--agent` samples show the `[barca] importing` line, page 06's `status` table agrees with its
  text, and page 03 now says a removed partition key leaves the `barca sql` view and that a
  failed key's fix that changes the code runs every key again.

## 0.30.2 (2026-10-23)

### Breaking

- A partitioned target of more than 1000 keys, returned without `--partition`, no longer lists
  every key in `final_output`: it is `{"_barca_partitions": {"keys", "computed", "cached",
  "outputs", "truncated", "hint"}}`, where `outputs` maps only the keys the run computed (at
  most 1000) to their pointers, values or links, and `-o path` prints those paths with a note
  on stderr. 1000 keys or fewer, and every `--partition` selection, are unchanged. To read
  other keys, select them with `--partition` (`partition=` in Python; `barca.get()` raises for
  the summary) or query them with `barca sql` (`barca docs partitions`, "Many keys"; #623).

### Bug Fixes

- `barca serve` no longer grows without bound under a schedule over many partition keys. At
  200k keys each tick wrote about 82 MB of run outcome to the metadata DB and kept about 400 MB
  more memory; with one key changing per tick it records a 2 KB outcome (the DB grows about
  50 KB a tick) and its memory stays flat. A run's outcome lists the keys it computed and counts the cached ones; finished
  runs are kept in memory under a 64 MB budget as well as for an hour, oldest dropped first;
  the server returns the memory a run freed to the system when it ends; `GET /runs/{run_id}`
  and `barca history RUN_ID` list at most 1000 steps (`?limit=N` / `--limit N`, `?all=true` /
  `--all`) with a new `steps_page: {total, truncated}`. Runs recorded before keep their
  outcomes and read as before (#623).

## 0.30.1 (2026-10-23)

### Bug Fixes

- A metadata DB written before 0.29.2 opens again (#629): 0.29.2 to 0.30.0 refused it with exit 3
  ("its `logs` table has no `stream` column") on every command, `barca serve` included,
  because the check that runs before the in-place migration did not know the `logs.stream` and
  `logs.ts` columns that migration adds. Opening it now adds them in place and keeps every row;
  lines recorded before read as stdout with no time. No `barca state reset` is needed. A test
  now opens a database written by a release of every minor from 0.20 with the current build.

## 0.30.0 (2026-10-23)

### Breaking

- A sink that cannot be written now fails its step, for every `@sink`: the step's error is a
  `SinkError` naming the sink, the run exits 1 with a `step_failed` envelope, and the step is not
  recorded, so the next run tries it again. Up to 0.29 a failed sink printed
  `[barca] SINK FAILED: ...` on stderr and the asset succeeded; automation that grepped stderr
  for that line can rely on the exit code instead (#621).

### Features

- Dataset sinks (#621): a `@sink` path ending in `/` writes a Hive-partitioned dataset, one
  directory level per partition dimension of the asset (`scored/retailer=r1/part-0.parquet`),
  that DuckDB and pyarrow read as one table
  (`read_parquet('scored/**/*.parquet', hive_partitioning = true)`). `partition_by=[...]` adds
  levels from columns of the returned table, `rows_per_file=` caps the rows of each parquet file,
  and `serializer="csv"` or `"json"` (JSON Lines) write one file per partition. DuckDB writes a
  returned relation (streaming), polars a polars frame and pyarrow a pandas frame or Arrow table,
  all with the same layout. A cached key writes nothing; a key that runs is staged and swapped in
  for its own directory; a key the asset no longer has is deleted after the run. The sink owns
  its prefix (`_barca_sink.json`) and refuses one holding files barca did not write, and a write
  that makes many directories or small files prints a warning. Works on local paths and on
  `s3://`, `gs://` and `abfs://`. `barca docs sinks`, "Dataset sinks" and "How to choose
  partition columns".

## 0.29.6 (2026-10-23)

### Features

- Keyed partition sources: `partitions_from(source)` where `source` is an unpartitioned asset
  or sensor that returns a dict uses the dict's keys as partition keys, passes each key its own
  value (as the parameter named after the source, or the `inputs=` key that names it), and
  folds only that value into the key's run hash. One sensor query that returns
  `{retailer: version}` for every retailer then decides which keys exist and which changed:
  only a changed or new key runs, through a chain of `partitions_from` assets, on `barca get`
  and on a `barca serve` tick. `--dry-run` and `barca status` say per key what changed
  (`partitions.changed`, experimental, with the new `value ID` entry), and the dry run's table
  names it. With one key changed, `barca get` of a two-asset chain takes 0.32 s at 10k keys
  against 3.3 s with a sensor partitioned by key (which makes one call per key), and a
  `barca serve` tick at 200k keys takes 4.3 to 4.6 s (`benchmarks/keyed_partitions`,
  `benchmarks/RESULTS.md`). `barca docs partitions`, "Updating only what
  changed, across many partitions".

### Performance

- A run over a partitioned node with many keys does less per key: the metadata DB keeps a
  32 MiB page cache (one pass over 200k keys' rows read the same pages from disk several times:
  2.8 s against 0.25 s), a key read within the last hour is not stamped again (a 200k-key run
  wrote 200k rows: 18 s), each returned key's artifact is checked once instead of three times,
  a key's run hash is computed on several threads, and a partitioned step's keys are not copied
  for each worker chunk. With 0.29.4's key lookups, a warm `barca get` of a 200k-key chain with
  one key changed takes 7 s (31 s before both).

### Bug Fixes

- An unpartitioned `@sensor()` or asset returning a dict into `partitions_from` no longer runs
  its consumer once with no arguments (`TypeError: keyed() missing 2 required positional
  arguments`). A source that returns anything other than a list or a dict, a dict key that is
  not a string or an integer, or a value JSON cannot write fails the source step with an error
  naming the key or the expected types; an empty list or dict gives no keys, and a `collect`
  over them an empty list.

## 0.29.5 (2026-10-22)

### Breaking

- `barca serve` no longer refuses or cancels work when it stops. During a drain (SIGTERM or
  SIGINT) `POST /runs` and the older trigger routes answer `202` (`200` for the aliases) and
  queue the run for the next start, instead of `503` with `Retry-After`. At `--drain-timeout`
  the runs in flight are stopped and put back at the head of the queue, to start again from the
  beginning after the restart (exit 0), instead of being recorded `cancelled` (exit 1); a second
  signal still cancels them (exit 1). A requeued run is executed at least once: an interrupted
  step or task runs again. A `--server` client and `barca logs -f --server` wait up to 60 seconds
  (`BARCA_SERVER_RECONNECT`, `0` for the old behaviour) for a server whose stream broke, instead
  of exiting 3 at once. `POST /runs` answers `{"run_id", "status", "position"}` (was
  `{"run_id"}`); `GET /health` gains `started_at` and `queue`.

### Features

- A durable run queue for `barca serve`: every run it accepts (`POST /runs`, `--server`, the UI,
  a scheduled tick) is recorded in the metadata DB before it answers, starts in order at most
  `--max-runs` at once (`[server] max_runs`, default one per core), and survives a restart: the
  next server prints `[barca] resuming N queued runs` and starts them under the same run ids.
  `barca queue [pause|resume] --server` (and `GET /queue`, `POST /queue/pause`,
  `POST /queue/resume`, a control on the UI's Runs page) shows the queue and pauses it, a pause
  that is kept across restarts; `--read-only` refuses it. `barca docs scheduling`, "Restarting
  without losing work", is the operator recipe, with supervisor grace periods.

## 0.29.4 (2026-10-22)

### Performance

- Inspection is fast at 300 assets with a 200k-key partitioned node and 2,000 runs
  (`benchmarks/read_routes`; numbers in `benchmarks/RESULTS.md`): the web UI's state view
  (`GET /state`) 76 s to 2 ms (2.2 s for the first request after a change), `GET /nodes` 72 s
  to 1 ms, `barca status` 76 s to 2.0 s, `barca status --server` timed out (exit 3) to 13 ms,
  `GET /history` 1.4 s to 42 ms, and `barca get` with every asset cached 14.1 s to 3.6 s.
  Queries that filtered node ids with `substr` or `LIKE` scanned the whole table once per node;
  they use the node id index now, with three partial indexes added within format 1
  (`idx_mat_changed`, `idx_mat_attempts`, `idx_mat_evicted`; built on the first open after the
  upgrade, about 4 s for 400k rows). The dry run reads a node with many keys in one pass. The
  server keeps its parsed graph, one copy of the metadata DB and its status results until a
  source file or the database changes, answers an unchanged poll with `304 Not Modified`
  (`ETag` and `If-None-Match` on every inspection route), and computes `/state` again in the
  background while the UI is open.

## 0.29.3 (2026-10-22)

### Breaking

- `--partition` narrows the whole planned cone, not only the target. Every partitioned node with
  a selected dimension computes only the selected keys, upstream and downstream: `barca get
  margin --partition region=apac` no longer brings every key of `sales` up to date, and
  `--refresh sales` with it recomputes only `sales[region=apac]`. A selected key has the same run
  hash and artifact as in a full run, so a later full run serves it from cache. A fan-in that
  `collect`s a narrowed node, and what is below it, is not run: the step reports it `skipped`
  with reason `partition_selection`, stderr names it in one note, and the run still exits 0. The
  old target-only behaviour is gone, with no flag to keep it; run without `--partition` for every
  key. This breaking change ships in a patch release (0.29.3) by choice.

### Features

- Debugging a failed job from the CLI, here or from a server. `barca history` takes
  `--status failed,...`, `--target NAME` (the run's target or job), `--triggered-by
  manual|api|schedule|client` and `--since 24h` (or an RFC 3339 time or a date); they combine
  with AND, and `--limit`, `total` and `truncated` count the runs they keep. A failed run's row
  ends with its first failed step and error (`clean: ZeroDivisionError: division by zero`), and
  JSON runs gain `failure: {node, error}`. `barca history RUN_ID` shows one run: its fields, the
  schedule tick and `client_run_id`, every step it recorded with attempts, time, run hash and
  artifact, each failed step's error, traceback and how a dead worker ended (`SIGKILL (possibly
  the OOM killer)`), and a hint naming `barca logs RUN_ID --step STEP --stream stderr`. Against
  a server the filters are `GET /history` query parameters and the detail reads `GET
  /runs/{run_id}`, whose steps gain `partition_key`, `attempts`, `run_hash`, the artifact,
  `error_type`, `error_message`, `error_traceback` and `worker_exit`, and which gains `job`,
  `attempts`, `client_run_id` and `failure`. A run only this machine has says `barca history
  RUN_ID --local`. Cached steps are counted, not listed (`barca docs status`, "Finding and
  reading a failed run").
- Debug a pipeline from the CLI, against a server too. `barca status --problems` keeps the
  nodes that need attention (every state but `cached` and `always_runs`, a task or sensor whose
  last run failed, a schedule that is paused or failing) and `--state <states>` the named cache
  states; the summary still counts every node and the JSON names the filter in `filter`
  (`GET /nodes?state=&problems=` over HTTP). The table's WHY column shows the first line of a
  failed node's error (`failed: ZeroDivisionError: division by zero`). A scheduled node has
  `schedule` in `status --json` (`cron`, `next_fire`, `failures`, `max_failures`, `failing`,
  `paused`, `last_status`, `live`) and a SCHEDULE column: from a server, its scheduler's view,
  the numbers `GET /schedule` and the web UI show; on this machine, what the metadata DB holds.
  `barca doctor` checks a configured server (or `--server <url>`; `--local` skips it): its
  version and API version, its store against this project's `[remote]`, draining, files it
  failed to load, its scheduler and failing schedules, and the runs this machine has not posted
  to it, each failed check with what to do. `barca docs agents` has a new "Debugging pipelines"
  section (`barca docs status`, `barca docs doctor`).

- `barca sql` works with server mode. With a server configured (`[server] url`,
  `BARCA_SERVER`) or `--server <url>`, the server says which result each view reads from its
  ledger (the new `GET /sql/views`: the current result per node, its store path, format and
  digest, and a partitioned asset's current keys) and the query runs on this machine over the
  store, so a teammate queries results another laptop computed. View names, stale results and
  partition rules are a local `barca sql`'s; `--local` queries this machine's own records; an
  unreachable server exits 3 naming `--local`, with no fallback; a result this machine has not
  posted yet (unsynced) is named, not mixed in. barca's own records are queryable as
  `barca.runs` (`barca history --json`), `barca.materializations` (one row per step result; with
  a server, the new paginated `GET /materializations`) and `barca.nodes` (`barca status --json`,
  flattened), locally and from a server (at most 10000 rows of each, with a note), and `show
  tables` lists them. The server never runs SQL: DuckDB reads and writes files and the API has
  no authentication (`barca docs sql`, "With a server" and "barca's own tables").

- `--partition` works without a target (`barca get --partition retailer=r1,r2`: every asset and
  sensor, for those keys), on `barca run`, on `barca plan`, with `--server` (`RunRequest.partition`,
  now accepted for `run` too) and in `barca.get(..., partition=...)`, including with `server=`. The
  JSON results of `get`, `run`, `--dry-run` and `plan` gain `partition_selection`: the selection,
  each narrowed node's `selected` and `skipped` key counts and the `skipped_nodes`. A value that is
  a key of no node with that dimension, or a dimension no node in the cone has, is a usage error.
  Selecting a few keys plans only those keys: at 200,000 keys on a three-asset chain, planning 10
  keys takes 71 ms and 99 MB, against 378 ms and over 850 MB for every key (`barca docs
  partitions`, "Selecting keys").

## 0.29.2 (2026-10-22)

### Features

- `barca logs` is a way to debug a live pipeline, here or on a server. Steps' Python stderr is
  recorded with the run as well as their stdout: `logging`, `warnings`, `print(...,
  file=sys.stderr)` and the traceback of each failed attempt, still shown live as before.
  JSON lines gain `stream` (`stdout` | `stderr`) and `ts` (when the line was written, RFC 3339
  UTC with milliseconds); `--stream stdout|stderr` keeps one stream and `--timestamps` puts the
  time before each text line. Lines are kept as the run goes, and `barca logs -f` follows a
  running run (without an id, the newest running one) and exits with its outcome: 0, 130 when
  cancelled, 1 otherwise. With a configured server (or `--server`), `barca logs` reads the
  server's runs through the new `GET /runs/{run_id}/logs` and follows them over
  `/runs/{run_id}/events`; `--local` reads this machine's. A run records at most 16 MiB of
  lines, then one `[barca] log cap reached` line. The web UI shows stderr lines muted and each
  line's time. Native writes to file descriptors 1 and 2 and subprocess output are still not
  recorded (`barca docs logs`, "Debugging a live pipeline").
### Bug Fixes

- In a terminal, a line printed while the progress bar is drawn (`checking artifact store`,
  `fetched N cached artifacts`, a warning) is written above the bar instead of onto its line,
  which left a stray `0/2` bar frame on screen.
- With a server configured (`[server] url` or `BARCA_SERVER`), `barca get` and `barca run` no
  longer back up this machine's metadata database, with or without `--local`: the server is
  the ledger and backs up its own. A client's backups went into the server's backup set
  (`<store>/<env>/state/backups`), rotated the server's own copies out and could be restored in
  place of the server's.
- `barca status` shows the shape of a result held in a store that is a directory (`file://`),
  as every result is in server mode with such a store, instead of `? (artifact file not found)`;
  `--json` `shape` is the shape instead of `{"note": "artifact file not found"}`.

### Documentation

- A new guide, [Share Results With a Team](https://barca.sh/team-server/), sets up server mode
  in three steps: one committed `barca.toml`, `barca serve`, and `barca get` as usual. Every
  output sample and error message in it was captured from a real run of 0.29.1.

- Sample output on the site is re-captured on 0.29.1 (#503): the `barca status`, `barca history`
  and `barca list` tables on the workflow pages, Pattern 01 and the cron comparison show times
  with `UTC` (local time for `NEXT FIRE`), and the execution-controls page shows the retry count
  (`attempts=3`), the timeout error naming the step, and the real elapsed time in the progress
  line. The `barca docs status` example of a changed-bytes line ends its time in `UTC`.
  `DIRECTION.md` says what shipped from 0.24.2 to 0.29.1 and what is next.

- The README opens with one headline, links to the docs, guide, changelog and contributing
  guide, a CI badge for `main`, a docs badge and a pre-1.0 status note; a terminal image of a
  cold run, a cached run and `barca status` after an edit; a "Why barca" list with the
  benchmark numbers from `benchmarks/RESULTS.md`; and a screenshot of the web UI with runs in
  progress. The images are in `site/public/readme/`, linked by absolute URLs so they render on
  PyPI. CI now also runs on pushes to `main`, so the badge has a result to show.

- The release workflow deploys the docs site, barca.sh, from each `v*` tag once the GitHub
  Release and the PyPI upload are done, so the site matches the latest release instead of the
  last manual `npm run deploy`. Nothing waits on the deploy, so a failure never blocks a
  release. It needs the `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID` repository secrets
  and fails naming whichever is missing.

## 0.29.1 (2026-10-21)

### Features

- Barca reports the environment variables a step reads without declaring them in `env=[...]`
  (#574). They are found statically, in the function and in the project helpers it reaches
  (`os.environ[...]`, `os.environ.get(...)`, `os.getenv(...)`, pydantic settings fields), and
  reported as one `[barca] warning:` summary line per command, an `undeclared_env` item per
  variable in the `warnings` array, and `undeclared_env` on each `get`/`run`/`--dry-run` step and
  `status` node (experimental). Run hashes do not change: switching such a variable still serves
  the cached result, and the warning names the `env=` fix.

### Bug Fixes

- With an artifact store, a `--refresh` killed after its upload and before its result was
  recorded no longer leaves the result `unsynced` (`mismatch`) with a warning on every `get`
  until another `--refresh` (#576). When a run fetches a store copy that is not the recorded one,
  the store's copy wins as before, and the run now also records its digest: the warning is
  printed once, and the next `get` and `barca status` find the result `cached`. With a server,
  its ledger keeps its record as before.

- A variable declared with `env=[...]` that is not set in barca's environment is now read from
  the project's `.env` (#575). A pipeline that loads `.env` at import (`load_dotenv()`) was
  hashed with the variable unset, so editing the value in `.env` served the old result; now the
  edit re-runs the asset, and `steps[].env` and the `--agent` line report the value from `.env`.
  The environment still wins over the file. Barca reads the file statically and does not set its
  values for the step.

### Performance

- A warm run with a store checks the store at most every 5 minutes (#593). A successful startup
  check is remembered in `.barca/gc-state.json`, per environment, store URI and storage
  options, and a `get` or `run` within 5 minutes of it starts no transfer helper unless it
  uploads or fetches something: no startup check and no check of its cached targets against
  the store. A run that does transfer starts the helper when it first needs it, and checks the
  store before its first fetch. A run after the window, another store or environment, pending
  uploads, `--refresh`, `--refresh-all` and `get -o url` check at startup as before, and a failed
  transfer ends the window. So a store object deleted behind barca's back is noticed within 5
  minutes rather than by the next run (`barca docs remote`, "How often the store is checked").
  On a 9-node project with two file sensors and a MinIO store on localhost (under `taskset`), a
  warm `barca get` took 216 ms with the store and 54 ms without before this change, and 43 ms
  and 42 ms after it: the store adds about 1 ms instead of 160 ms, with no helper started.

- A lazy input read from the store (`duckdb.DuckDBPyRelation`, `pl.LazyFrame`) fetches its
  byte ranges once per machine (#577). The ranges are kept in
  `.barca/range-cache/<run_hash>-<version>/`, keyed by the result's run hash and the store
  object's version, so a later run that reads the same ranges fetches nothing and a rewritten
  object is never served from stale bytes. The cache size limit counts the directories and
  evicts them with the leftovers, least recently used first.

### Testing

- The remote planning-pipeline test reads the whole-tree and largest-process peak RSS from the
  same /proc snapshots, so under load the largest process can no longer read above the tree
  (#595).

## 0.29.0 (2026-10-21)

### Breaking

- **Breaking:** `inputs=` keys and partition dimensions are checked against the function's
  parameters when barca reads the file (#549). A key that is not a parameter, or a parameter
  with no default that is neither an input, a partition dimension nor a `partitions_from`
  upstream, is a usage error (exit 2) naming the file, line, node and parameter, with "Did you
  mean"; `list`, `plan`, `--dry-run`, `get` and `run` all report it before any step runs.
  Before, it was a worker `TypeError` after the upstream steps ran, so a file holding such a
  step that was never run planned fine and now stops every command that reads it: fix the
  signature, or give the parameter a default. `**kwargs` takes any key; a `@task`'s parameters
  are not required (they are how `parallel()` branches get their arguments).

- **Breaking:** a retry after an exception may run in the same Python process as the failed
  attempt (#523): the worker that raised takes the retry, so module state (globals, caches,
  clients) carries over from the failed attempt instead of starting fresh. A step that needs a
  fresh interpreter per attempt should reset that state itself; a worker is still replaced after
  `sys.exit()`, `MemoryError`, a timeout, a failed module import, an unfinished `parallel()`
  exchange or a crash.

### Features

- Heavy steps can be kept from running all at once (experimental, #436). A new decorator
  argument `weight=N` (a whole number, default 1) on `@asset`, `@task` and `@sensor` says how
  much of the pool's capacity a step takes while it runs, and the steps running at once add up
  to at most the capacity: the pool size unless `[execution] capacity` in barca.toml or
  `BARCA_CAPACITY` sets it (the variable wins). Under a container's memory limit, three heavy
  assets with `weight=2` and a capacity of 4 run two at a time instead of three, and light steps
  still use what is left; outputs and cache decisions do not change (`weight=` is not part of
  the run hash). A step heavier than the capacity runs alone, with a warning. A heavy step
  waiting for room is not overtaken by lighter steps that became ready after it. Partition keys
  and `parallel()` branches take their node's weight. `barca plan` gains `pool_size`,
  `capacity`, `capacity_source` and `weights`, `--dry-run` gains `capacity` and `steps[].weight`,
  and `barca doctor` a `capacity` check. See `barca docs assets`, "Heavy steps", and
  `barca docs scheduling`, "Containers with a memory limit".

- "What did my last run do?" is one command (#555). `barca history` has a TARGET column between
  CMD and STATUS: the run's job by function name (`kpis`, `country_report,weekly_summary`), `all`
  for a run without targets, cut at 24 characters with `…`. History JSON gains `job` (additive):
  `all` or the resolved node ids, sorted and comma-separated, `null` for older runs; `--fields`
  accepts it, and `GET /history` carries it (OpenAPI specification 7). `barca logs` without a
  run id reads the most recent run and names it on stderr
  (`barca: logs of the most recent run: <run_id> (run notify, success, started ...)`).

- `barca status` and `--dry-run` say what changed in a stale node's run hash, not only that it
  changed (#558): `cache.changed` (status) and `steps[].changed` (dry run) list the parts that
  differ from the node's last successful materialization, `code`, `decorator argument NAME`,
  `decorator NAME`, `helper FILE:NAME`, `input ID`, `sensor ID`, `env NAME` or `kind`, and the
  WHY column and `detail` read `changed: helper pipelines/common.py:bucket_ltv (+1 more)`. Each
  successful materialization records a short digest per part in a new nullable
  `materializations.components` column (format 1, additive); a result recorded before keeps the
  plain `changed`.

- Backups say which machine took them (#553). Each sidecar records `host` and `project` (the
  project directory); `barca state backups` shows a HOST column and gains `host`, `project` and
  `mine` in JSON (`null` for a backup an older barca took, which is still listed and restored).
  Two machines backing up to one store, which is not supported without a server, now get one
  warning per command, on a backup or `barca state backups`, when another machine took a backup
  after this one's own, naming it and pointing at server mode. Pruning the store keeps the
  newest backup of every other machine taken in the last week (at most five), so one machine
  can no longer rotate out the other's last backup, and `barca state restore` without `--from`
  restores this machine's newest backup, saying so when newer ones came from elsewhere
  (`--from 1` is the newest). `barca state restore --json` gains `host` and `project`.

### Bug Fixes

- One byte formatter (#506): every size barca prints is in decimal units, as `[cache] max_size`
  is written (`KB` = 1000 bytes). The upload, fetch and backup lines, `barca state backups` and
  `barca sql`'s "fetched" note used binary units labelled `KB`/`MB` (`48.0 KB` for 49,152 bytes is
  now `49.2 KB`; `barca sql` printed `40 bytes`, now `40 B`). `barca status` shape samples now
  encode values as `barca sql` does: a NaN or infinite float is `null` (it made the shape reader
  fail), a datetime is ISO 8601 with `T`, a decimal a number, bytes hex, a duration seconds. One
  helper runs barca's JSON-in/JSON-out Python helpers, one runs a database transaction, and the
  Python file hash, identifier quoting and JSON conversion each have one copy; five unused
  functions are gone.

- A syntax error in a project helper module is reported when barca plans, not in the worker
  (#550). A command that plans a step of a file importing the module (directly, through other
  project modules, or inside a function: `get`, `run`, `--dry-run`, `plan`, `status`) exits 2
  before anything runs, with `syntax error in helpers.py: line 4, column 20: ...`, the step,
  and the source line with a caret; commands whose steps do not import it, and `barca list`,
  are unaffected. A `SyntaxError` the worker still meets on an import barca cannot see
  (`importlib.import_module`) shows the file, line and caret instead of importlib's frames.

- Naming one file of a package project works (#551): `barca run notify pipelines/reports.py`
  also reads the pipeline files the named file takes inputs from (`from pipelines.transforms
  import daily_revenue`, `asset_ref(...)`), transitively, and keeps only the nodes the named file
  needs from them, so `barca get pipelines/reports.py` does not run `transforms.py`'s other
  assets. Node ids and cache entries match a whole-project run. An absolute import in a file
  inside a package resolves from the project root, and an "is imported from" error names the
  file the import reaches, never a path like `pipelines/pipelines/transforms.py`. An input only
  the whole project can resolve (a bare name, a re-export through `__init__.py`) says to name
  the defining file or drop the file arguments.

- `barca state reset` and `barca state restore` no longer leak the cache (#552). The artifacts
  the old database named, which no record names afterwards, are now tier-1 leftovers: the cache
  size limit evicts them first and `barca gc --max-size off` deletes them (an unnamed file is
  kept while a run is in progress, or for a minute after it is written unless it predates the
  database). Before, any file under `.barca/artifacts/` that no result named was counted and
  never deleted, so the limit could never be met. The reset still deletes nothing: it says how
  much stays and how to delete it, and the undo works until the files are evicted (an evicted
  one is computed again). `barca gc --json` gains `held` (`what`, `bytes`, `evictable`: cached
  results, unreferenced files, metadata databases, the databases reset and restore moved
  aside, backups, other), and when it cannot reach its target it prints `held by:` instead of
  only "nothing to evict". The next check after a reset or restore measures `.barca/` again
  instead of trusting the last walk.

- A run held for its uploads and posted to the server later (#507) no longer prints "the
  function is not deterministic" for a hand-refreshed `Manual` asset when the server answers that
  it held other bytes: the held post keeps which of its steps barca checks for changed bytes, so
  the later post warns for the same steps as one sent at the end of its run. A post kept by 0.28
  or earlier still warns for every step it carries (#570).

### Performance

- A step that raises an exception no longer stops its worker (#523). The worker reports the
  failure with its traceback and takes its next step, so a failed partition key no longer costs
  a worker start (about 45 ms) and the rest of its batch is not sent again. With half of 10,000
  keys failing (`benchmarks/partition_scaling/`, `FAIL_HALF=1`, pool 8) a cold run takes 3.3 s
  instead of failing with "no workers available" after 96 s, and the coordinator sends 20,000
  steps instead of re-sending batches (570,000 by the time it gave up). A retry after an
  exception may now run in the same process, so module state carries over from the failed
  attempt. A worker is still replaced after `sys.exit()`, `MemoryError`, a timeout, a failed
  module import, an unfinished `parallel()` exchange or a crash, and a crash still names the
  exit signal.

- A warm run with a store no longer pays for work that changes nothing (#554). A sensor that
  returned what the store already holds at its location, by this machine's record of the
  confirmed upload, is not uploaded again. A run that recorded no new result takes no metadata
  backup at its end: nothing failed or was uploaded, every step it ran was such a sensor, and every
  earlier run is in a backup the store confirmed. Its run row goes with the next backup. The
  store is asked about all of a `get`'s cached targets at once rather than one by one. On a
  9-node project with two file sensors and a MinIO store on localhost, a warm `barca get` went
  from about 1.4 s to 0.5 s on a loaded machine (0.13 s without a store). What is left is the
  transfer helper's start and the startup check, which a `get` of a cached target still needs.

### Testing

- Three tests no longer fail by chance or by environment: the `barca state restore` refusal test waits for the server's lock to be released instead of assuming it is immediate (a child process started by another test briefly holds it) (#524); the Datadog parallel-span test counts each span once and only its own run's (ddtrace resends a payload it timed out on, and the fake Agent now serves requests concurrently) (#530); the coordination-socket tests build their fixtures under `/tmp`, so they pass when the runner's `TMPDIR` is long (#571).

## 0.28.3 (2026-10-21)

### Features

- The web UI shows which pipelines and assets are running now, whoever started the run (the
  scheduler, `POST /runs` from another client, `barca get --server`, or a `barca get` / `barca run`
  in a shell on the same `.barca/`): a running node pulses on the graph and the pipeline page,
  the assets list shows a Running badge with the elapsed time (keys done/total for a partitioned
  node) linking to the run, pipelines and groups count their running nodes, and the header shows
  "N runs in progress". `GET /state` and `GET /assets/{name}` gain a `running` field
  (`run_id`, `triggered_by`, `started_at`, `step`, `partitions`), and `GET /runs?status=running`
  lists the runs in flight with their `active_steps`. The UI polls `/state` every 2 s while
  anything runs (#534).

- A mistyped name gets "Did you mean ...?" (#556): a flag (`--refesh` -> `--refresh`), a
  subcommand (`statsu` -> `stats` or `status`), a target (`barca get amount` -> `amounts`), a
  `--refresh` name, a `barca sql` view and a `barca docs` topic, by the rule decorator arguments
  already used: the closest names within one edit (two for a name longer than four characters),
  the best match only, or two that tie. The suggestion starts the JSON envelope's `remediation`
  and has its own line in human mode; `error` and the exit code (2) are unchanged, and barca
  never acts on it. clap's misleading `use '-- --refesh'` tip is gone. This reverses the "no
  fuzzy suggestions" rule in `barca docs agents`.

### Bug Fixes

- Usage errors point at `barca list` only when the target is the problem (#492): an unknown or
  ambiguous target (and `barca run` without one) ends with ``Run `barca list <files>` ...``;
  every other usage error (positionals in the wrong order, `get` on a task, an unknown
  `--refresh` name, `-o url` without a cloud store, a removed setting such as `BARCA_STATE`, an
  invalid `barca.toml`) carries its own remediation instead. Through `--server` an ambiguous
  target's envelope now has the same remediation as a local one.

- Quieter first run (#496): the worker's `[barca] importing <module>` line is printed only under
  `--agent` (and in `barca serve`); the import time stays in the run JSON as `import_seconds`.
  The human tables of `status`, `history` and `stats` mark their timestamps `UTC`.
  `barca docs --pretty` is accepted (markdown, the default). `barca stats` labels its rate
  "Re-executed with unchanged inputs" and counts only the executions that repeated an earlier
  run hash; it was labelled "Cache hit rate" though cache hits are never recorded per asset. The
  JSON key is still `cache_hit_rate`.

- A run whose upload failed is posted to the server's ledger once a later command uploads it
  (#507). The run's post is kept `unsynced` (`barca status`: `not_in_ledger`) while its upload
  is pending, and the command whose retry uploads the results posts it before deciding its own
  steps, so that command and other machines get hits instead of computing it again. Before, such
  a run was never posted. A pending result dropped because its local file is gone is taken out
  of the post.

- A `Manual` node refreshed by hand now reaches what reads it (#548). Affects 0.28.0 and
  0.28.1: after `barca get fx --refresh fx` gave `fx` a new result for the same code and inputs
  (a reference table that reads external data, the documented use of `Manual`), an asset that
  reads it kept serving its old cached result, `barca status` said `cached`, and `barca serve`
  ticks did the same; only a `--refresh fx` with a target below it updated it. What reads a
  `Manual` asset now hashes its bytes as well as its run hash, as a sensor's consumers do, so
  it is `stale` after such a refresh and the next `barca get` or tick recomputes it; a refresh
  that gives the same bytes changes nothing below it. This holds for `--partition` and for a
  key of a partitioned `Manual` asset too. The run hash of every asset that reads a `Manual`
  asset changes once: each recomputes once after upgrading.

- Refreshing a `Manual` asset by hand no longer prints "produced different bytes for the same code
  and inputs; the function is not deterministic", and neither the run's `steps[].bytes_changed`
  nor `barca status`'s `last_bytes_change` reports it: a `Manual` asset is refreshed with the
  same code and inputs precisely to pick up new data (#548).

- A long `TMPDIR` (over about 80 characters, as CI runners and sandboxes set) no longer fails
  every run with `socket bind: path must be shorter than SUN_LEN` (exit 3). Barca's coordination
  sockets (workers, the transfer helper) now live in a private per-user directory,
  `$TMPDIR/barca-<uid>/` (0700), falling back to `/tmp/barca-<uid>/` when that path would exceed
  the platform's socket path limit (107 bytes on Linux, 103 on macOS); when neither fits, the
  error names the path, the limit and the fix. Sockets left by a killed coordinator are removed
  by the next run (#557).

- A sensor that returns a new value, or a task whose output changes, no longer prints "produced
  different bytes for the same code and inputs; the function is not deterministic", and
  `barca status` no longer keeps that event for it. The byte check now applies to assets only.

- The end-of-run line `[barca] N/M steps | done in Xs` shows the run's wall time. It showed the
  sum of the steps' times, so a run of parallel steps reported several times its real duration
  (`done in 8.2s` for a 1.9 s run).

- A failed step's message starts `Step '<node>' failed:` instead of `Worker failed:`, which read like
  a barca fault. Its remediation fits the failure: a timeout says to raise `timeout_seconds=`, a
  worker that died without a Python exception (`os._exit`, a native crash, SIGKILL) says so, and
  "see the traceback" appears only when there is one.

- Refusals that are not barca failures no longer end with "Not a problem in your code: barca or its
  environment failed. Retrying may succeed.": an unreachable or missing artifact store says what to
  check (URI, that the bucket exists, endpoint, credentials, `BARCA_REMOTE=off`), and
  `barca state reset` / `restore` refused under `barca serve` or a running run say what to do
  instead (the UI's Reset database button or `POST /state/reset`; stop the server; wait or
  cancel).

- A syntax error in a pipeline file names its line and column (`syntax error in pipeline.py: line
  5, column 18: Expected ':', found newline`) instead of a byte range (`at byte range 112..113`).

- `barca get` with no target names at most five of the tasks it skipped (`... and 37 more; barca
  list shows them`) and suggests `barca run <task>` without repeating every discovered file. On
  the 116-node fixture the line was 2,000 characters.

### Performance

- Small pipelines start faster (#560). Workers start together: when ready work has no idle
  worker, every worker it can use (up to the pool size) is started at once and each joins when
  it connects, where they started one at a time with a 30-40 ms wait for each; a one-step run
  still starts one. A worker is ready for its first step in about 25 ms instead of 50 ms: it
  imports `barca.api`, `barca.client`, `traceback` and `concurrent.futures` on first use, and
  hooks `logging` (to collapse repeated warnings) only once something imports it. Steps waiting
  behind the ready ones count when the batch size judges a workload trivial, so a fan-out whose
  streams start with a few cheap steps uses the whole pool from the start. A warm run (every
  step cached) opens the metadata DB once to start, once per phase and once to record, where it
  opened it eleven times for a three-phase pipeline: the run's start is one visit, the schema
  is read once per open, `last_read_at` is written in the ledger's transaction, unchanged cost
  estimates are not written back, and a run that wrote nothing skips the cache size check when
  the last check under the same limit passed. Pinned and interleaved, median of 15, before ->
  after: `trivial` 86 -> 47 ms, `deep_diamond` 297 -> 90 ms, `chain_100` 124 -> 97 ms,
  fan-out 500 x 50 ms 2.51 -> 1.82 s; warm `deep_diamond` 18 -> 13 ms. A worker's protocol
  hello now carries its `worker_id` (additive within protocol 3), and `BARCA_TRACE_TIMING`
  prints the metadata DB opens.

### Removed

- Committed junk and two broken examples (#497): the three `benchmarks/*/airflow/.venv`
  symlinks to macOS paths, the 0.1.5 macOS wheel under `benchmarks/partitioned_10k/wheels/` and
  `examples/chain_100/stderr.txt`. The Airflow harnesses take their venv from
  `BARCA_BENCH_AIRFLOW_VENV` (`benchmarks/README.md`); `examples/nested_tasks` and
  `examples/pathological_assets` load again (their `barca.toml` dropped the unsupported
  `[project]` table), and a test runs `barca list` in every example.

### Documentation

- `CHANGELOG.md` is the source of release notes (#504). The release workflow publishes the
  version's `## <version> (<date>)` section as the GitHub release body, from a `release-notes`
  job that the GitHub release and the PyPI upload both need, so a version without a section
  publishes nothing (`scripts/changelog-section.py`). `cliff.toml` and git-cliff are gone. Every
  section now uses `## <version> (<date>)` and the Breaking, Features, Bug Fixes, Performance,
  Removed and Documentation subsections, and the GitHub release bodies of 0.24.2 to 0.26.1 were
  rewritten from their sections.

- First-run pages show what barca prints today (#495): Getting Started, the Patterns pages and
  the CLI reference were re-captured on 0.27.0 (artifact paths with a small json preview,
  prefixed step output, no `importing` line outside `--agent`), their "run with barca 0.18.0"
  stamps are gone, `after=` and `when=` are documented as the usage errors they now are, and the remote
  store is described everywhere as this machine's backup and read-through cache, with sharing
  through a server.

- RFC statuses say what shipped (#502): the RFC template gains `Implemented (X.Y.Z)` and
  `Partially implemented (X.Y.Z)`; RFC-0007 is Implemented (0.27.0), with the route aliases'
  removal left; RFC-0008 is Implemented (0.28.0); RFC-0009, 0010 and 0011 are
  Implemented (0.26.0) and RFC-0012 Implemented (0.25.0); RFC-0006 is Superseded in part.
  `deploying.md` pins 0.28.0, and the guide, scheduling and core-constraints pages lose their
  0.18.0 stamps (re-checked, including a multi-file example that needed a qualified import).

- `barca docs` lists the manual in reading order (overview first, the contract last); the
  overview's Topics list and Commands table are complete (`logs`, `state`, `version`), and every
  topic, `cache` included, ends with its See also (#498).

- The README is the pitch, install, one example, the commands table and a "More" table that
  points at `barca docs <topic>` and the site; reference detail lives in the manual (#499).

- The guide's multi-file example imports `rows` as `from pipelines.sources import rows`; the
  bare `from sources import rows` it showed is refused (exit 2). The guide's sensor section no
  longer ends with a dozen paragraphs of dependency-tracking release notes, and the scheduling
  tables say that sensors are polled by every run that needs them, whatever their freshness
  (`Manual`, their default, does not pin a sensor).

- Benchmarks re-run on barca 0.28.0, Dagster 1.13.26, Prefect 3.9.0 and Airflow 3.3.2 on one
  Linux machine; `benchmarks/RESULTS.md` and the comparison pages carry the new numbers in place
  of the June ones, plus barca's trend across 0.1.5, 0.2.0, 0.24.2, 0.26.1 and 0.27.0 (#65).

## 0.28.2 (2026-10-21)

### Bug Fixes

- `barca[sql]` and `barca[test]` require `duckdb>=1.1,<2`. duckdb 2.0.0 (released 2026-10-21)
  removed `DuckDBPyRelation.fetchone()`, which `barca sql` uses to count rows, and refuses new work
  on a connection that has an unfinished result, which barca's shared worker connection and many
  pipelines that return DuckDB relations rely on. A fresh `pip install 'barca[sql]'` picked up 2.0.0
  and `barca sql` failed. Support for duckdb 2 is tracked separately.

## 0.28.1 (2026-10-21)

### Bug Fixes

- Concurrent `barca get` / `barca run` processes in one project no longer fail now and then with
  `Failed locking file '.barca/metadata.db'. File is locked by another process` (exit 3) (#537).
  Since 0.28.0, setting up the metadata DB released barca's cross-process lock before closing
  the database, so another process could open it while it was still held.

- An empty metadata.db is initialized, not refused (#537). A 0-byte `.barca/metadata.db` holds no
  history: a `touch`, a backup tool or a script that opened the path before barca created the
  database leaves one. `barca serve`, `get` and `run` now initialize it as a new database, with
  one line on stderr naming it (`[barca] note: the metadata DB <path> was empty (0 bytes);
  initialized it as a new database`), where a writer `serve` exited 3. A `--read-only` server
  reads it as no history yet and leaves it alone. A file that is not SQLite, a newer format or a
  malformed schema is still refused, and an empty `.barca/metadata.db` beside a named env's
  database still gets the stray-file warning.

## 0.28.0 (2026-10-21)

### Breaking

- **Breaking:** unscheduled `Always` nodes below a scheduled node, tasks included, now run at its
  ticks under `barca serve` (RFC-0008, #253): a tick of a scheduled node is one run that brings it
  and every `Always` node below it up to date. To keep a node out of its ticks, make it `Manual` or
  give it its own `Schedule`.

- **Breaking:** `barca get`, `barca run`, `POST /runs` (so `--server` too) and ticks no longer
  recompute a stale `Manual` node, upstream or the target of `barca get`, unless `--refresh` names
  it (RFC-0008, #253): they read its latest result and print
  `[barca] note: <name> is Manual and stale; ...`. Name it in `--refresh` (or use
  `--refresh-all`) to recompute it. A `Manual` node that has never been computed is a usage error
  (exit 2) naming that command. A `Manual` task named as the target of `barca run` runs. The older
  `POST /get/{target}`, `POST /run/{target}` and `POST /run` aliases are unchanged.

- **Breaking:** a writer `barca serve` whose metadata DB cannot be set up exits 3 before it binds,
  naming the file and what to do (upgrade barca, `barca state restore`, or `barca state reset`),
  where it used to keep serving with the scheduler off and one `scheduler disabled` line (#513).
  A database barca cannot use (empty, not SQLite, a newer format, a malformed schema) is now one
  error, `reason: "metadata_unusable"` in the envelope (new optional key; CLI and HTTP), instead
  of a raw SQL error such as `Parse error: no such column`; `get` and `run` on a 0-byte
  `metadata.db` now exit 3 instead of starting a new history in it. A `--read-only` server keeps
  serving and reports the error. `GET /health` gains `scheduler_enabled` and `metadata_error`.
  `serve`'s startup line is always printed and ends with `; metadata <path> (db format <n>)`, and
  a stray empty or invalid `.barca/metadata.db` beside a named env's database gets a warning
  naming both. A writer now waits for another process's DB lock (up to 60 s) before it binds.

### Features

- `barca serve` gives `Always` and `Manual` their run-time meaning (RFC-0008, #253). A tick of a
  scheduled node is one run with several targets: an asset is computed when it has no result for
  its current code and inputs, a task fires when its last successful run used other inputs (or a
  task it reads ran since, or it never ran). The tick's run keeps `triggered_by: schedule` and
  `scheduled_at`, and its `barca.run` span names every target. A failing scheduled node retries at
  every tick up to the new `Schedule(cron, max_failures=N)` (default 5), then is skipped and
  reported `failing` (`failures`, `max_failures`, `failing` in `GET /schedule`) until an explicit
  request or an input change; ticks skipped while a job is paused or still in flight do not count.
  Consecutive failures are kept in a new `schedule_failures` table, added in place within metadata
  format 1.

- **Reset the metadata database** from the web UI and with `barca state reset` (#508). A
  **Reset database** button on the "Can't load pipeline" panel and in the sidebar, behind a dialog
  that says what happens and how to undo it, calls the new `POST /state/reset`. The database and
  its `-wal` and `-shm` move aside to `metadata.db.reset-<UTC>` in the same directory and an empty
  one takes its place; nothing is deleted, artifacts stay, and a database that cannot be opened
  or migrated moves as it is. Refused with `409` (exit 3 on the CLI) while a run is pending or
  running, `403` under `--read-only`, `503` while draining. `barca state reset` asks in a
  terminal (`--yes` otherwise) and refuses while `barca serve` holds the environment. Undo with
  `barca state restore --from <the moved file>`: `--from` now also takes a database file's path.
  Experimental.

### Bug Fixes

- `barca serve` skips a cron tick while a `barca get` or `barca run` started from a shell on the
  same project (the same `.barca/`) is running the same node, as it does for a run started over
  HTTP (#479): the skip names the CLI run's id on stderr, in `GET /schedule` (`skipped_for`) and
  on the skipped `barca.run` span. A `running` row whose process is gone (a killed run) does not
  block. A run now records its job (`runs.job`) when it starts, not only when it ends.

### Performance

- Recording a run in the metadata database prepares each per-row statement once instead of
  re-parsing its SQL for every row (#460): the step rows the recorder writes during the run, the
  terminal ledger's success and failure rows, the read stamps (`last_read_at`/`evicted_at`),
  pending uploads, captured logs and the cost estimates, which now commit in one transaction
  instead of one per partition key. A cold three-level partition chain at 20,000 keys goes from
  12.0 s to 7.1 s, and the warm run from 3.3 s to 2.5 s. The rows written are unchanged.

- Skipping the dependents of failed partition keys no longer scans the ready queue once per
  skipped key (#461). When half of N keys failed while the rest waited, the coordinator touched
  the queue about N²/4 times (25 million at 10,000 keys); it now touches it about 3.5 N times.
  The ready queue keeps a membership set, so a skipped item is taken out in O(1) and its stale
  entry is dropped when it reaches the front. The skipped set is unchanged.

### Documentation

- The site's reference pages that are manual topics (CLI Contract, Discovery, Doctor, Groups,
  Remote Storage, Server Mode, SQL, Telemetry) are generated from `crates/barca-cli/docs/*.md`
  with `barca docs <topic>` references turned into links, and `cargo test -p barca` fails when one
  differs from its topic (#501). This brings back in step the pages that had drifted (`barca sql`
  reads CSV and evicts its `.barca/sql-cache/` copies; `get --json` always returns a pointer), adds
  Server Mode and Groups to the sidebar, and lists the Reference pages alphabetically.

- `barca docs cache` reads concept, behaviour, reference: what a run hash covers, what is not
  followed, the cached/stale/evicted/unsynced states, forcing a recompute, the size limit. Its
  0.18/0.19 upgrade notes moved to this file; its implementation guarantees to
  `specs/cache-decisions.md` (#500).

## 0.27.0 (2026-10-20)

### Breaking

- **Breaking:** `barca serve` drains on SIGTERM or SIGINT instead of cancelling its runs at once
  (#190). New runs get `503` with `Retry-After`, the scheduler stops, `GET /health` reports
  `"status": "draining"`, and runs in flight finish, uploads included, for up to
  `--drain-timeout` seconds (new flag; `[server] drain_timeout` in `barca.toml`; default 30). The
  server then exits 0. When the deadline passes or a second signal arrives first, the runs left
  are cancelled with reason `server shutdown` (in their logs, in `/status` `error`, and as
  `barca.reason` on the `barca.run` span) and the server exits 1, where it used to exit 0.
  For the old immediate cancel use `--drain-timeout 0` (it exits 1 when it cancels a run). Give
  the supervisor a stop grace period longer than the drain timeout (Docker's default is 10 s).
- **Breaking (HTTP API):** every error body is the CLI error envelope (`error`, `code`, `kind`,
  `remediation`, ...) instead of `{"error"}` alone (`error` is still there). `GET /assets` and
  `GET /assets/{name}` return the `barca list --json` node shape (`freshness` a lowercase word,
  cron in `schedule`) and the `barca stats --json` body (`id` instead of `node_id`).
  `GET /runs/{id}` returns the flat run view with its `outcome` instead of `{run, steps, logs,
  result}`. Run ids returned by the trigger routes are the database run ids. `POST /run`,
  `POST /run/{target}`, `POST /get/{target}`, `DELETE /run/{run_id}`, `GET /status/{run_id}` and
  `GET /events/{run_id}` stay as aliases for one minor release; use `POST /runs`,
  `DELETE /runs/{run_id}`, `GET /runs/{run_id}` and `GET /runs/{run_id}/events`. Event streams
  now end after `run_finished` and carry an `id:` per event.
- **Breaking:** Datadog dashboards and monitors need updating. The `<DD_SERVICE>-python` service
  is gone: `barca.execute` and library spans are in `DD_SERVICE`, and libraries are no longer
  patched unless opted in (`DD_PATCH_MODULES=<lib>:true` or `BARCA_TRACE_LIBRARIES=1`).
  `barca.run` resources use short names (`run publish`, was `run pipeline.py:publish`);
  `barca.step` and `barca.execute` resources are the node's short name (was the node id, with
  the partition key, and the job for `barca.execute`): filter by `@barca.node_id` or
  `@barca.partition` instead. The step tag `barca.node` is `barca.node_id`. Partition keys are
  `barca.partition` child spans of one `barca.step` per node. The `barca.serve.start`,
  `barca.serve.heartbeat` and `barca.serve.stop` traces are replaced by the `barca.serve.up`
  gauge (1, and 0 on stop) and its siblings: move monitors on those traces to the metric.
  Span `type` is `worker` (was `custom`).

### Features

- `barca serve` runs the server half of the `--server` run contract (RFC-0007 §3.4, #393).
  `POST /runs` takes the flags of `barca get` / `barca run` as JSON and answers with the run's
  database id at once (`dry_run` answers with the `--dry-run` JSON); targets are checked first,
  in the CLI's words. `GET /runs/{run_id}/events` streams every stderr line a local run prints
  (`line`, tagged `when: agent | always`), step output (`log`), step results (`step_finished`,
  with `cached: true` for cache hits) and `run_finished` with the outcome, each event numbered
  (`id:`); a slow or reconnecting reader receives every event once, and the stream ends after
  `run_finished`. `GET /runs/{run_id}` answers with the outcome (the exact `--json` body, or the
  failed-run body and error envelope) from the metadata DB, so it survives a restart;
  `DELETE /runs/{run_id}` cancels; `GET /runs/{run_id}/output` serves the final artifact.
  `GET /list`, `/nodes`, `/history` and `/stats/{name}` return the CLI's `--json` bodies byte
  for byte, `GET /project` describes the deployed tree, and `GET /health` adds `api_version`,
  `env` and `store_uri`. Runs record `triggered_by` (`manual`, `api`, `schedule`, `client`) and,
  for scheduled runs, `scheduled_at` and `schedule_id`, in `barca history --json`, `GET /runs`
  and the `barca.run` span (`barca.trigger`, `barca.scheduled_at`, `barca.schedule_id`, #434).
  The web UI uses the new routes and shows what started each run.
- `POST /schedule/{id}/pause` (optionally `?until=<RFC 3339>`) and `POST /schedule/{id}/resume`
  hold one schedule back without `--no-schedule` (#435). `GET /schedule` reports `paused`,
  `paused_until` and `skip_reason`; a paused job's ticks are skipped with reason `paused` (also
  on the telemetry span) and are not caught up. Pauses are kept in `schedule_state`, so a restart
  does not resume a paused job.
- `--server [<url>]` runs `get`, `run`, `status`, `list`, `history` and `stats` on a
  `barca serve` and prints the answer as the local command prints it: the same stdout JSON, the
  same stderr lines, the same exit codes, rendered by the same functions (#394, experimental).
  With no URL it uses `BARCA_SERVER`, then `[server] url` in `barca.toml`, and says so once on
  stderr; nothing configured is a usage error. `--local` ignores a configured server (and is a
  usage error with `--server`); `--server` on `serve`, `plan`, `sql`, `doctor`, `logs`, `docs`
  and `version` is a usage error. A run streams its progress and step output, and Ctrl-C cancels
  it on the server (a second Ctrl-C exits 130 at once). A server that cannot be reached, is not
  barca or speaks another API version is exit 3 naming its URL; a stream that drops mid-run is
  exit 3 naming the run id. A named file that differs from the deployed one prints a note.
  `get --server` prints the server's artifact paths (paths by default); `-o value` and
  `--partition` work as locally (`RunRequest.values`, `RunRequest.partition`), and `-o url` is a
  usage error with `--server`.
  `barca.get(..., server=True)` and `barca.run(..., server=True)` do the same from Python.
  `barca.Client` is deprecated in favour of them and warns when constructed. The binary now
  carries an HTTPS client (`reqwest` with `rustls`); `POST /runs` with `files` now reads only
  those files, as the CLI does. See `barca docs server-mode`.
- Server mode's ledger (RFC-0007 §3.4 and §4.1, #402), experimental. With `[server] url` in
  `barca.toml` (and `[remote]` pointing at the server's store), `barca get` and `barca run`
  still run on this machine but ask the server's ledger which run hashes exist
  (`POST /ledger/lookup`, one request for the plan), fetch the hits from the store, compute the
  misses here and, once their uploads are confirmed, post the run (`POST /ledger/runs`). The
  server checks every object in its store (a directory store by SHA-256, an object store by
  size) before it records the run as `triggered_by: client` with the laptop's run id in the new
  `client_run_id` (also in `barca history --json`); a missing or mismatched object is `409`
  naming the node and records nothing. A refused or undelivered post leaves the run a success:
  a warning names it, it stays `unsynced` in the new `ledger_posts` table and the next command
  against the server sends it again. A run some of whose uploads are pending (#390) is not
  posted. A run hash the ledger holds with other bytes prints the
  non-determinism warning once. A server that cannot be reached is exit 3; a different or
  missing store is exit 2. The ledger is reached over `http://` or `https://` with the
  `--server` client, from `[server] url` or `BARCA_SERVER`; `--local` runs against this
  machine's ledger and touches nothing on the server (error remediations name it). With a
  server configured, `barca status`, `barca history` and `barca stats` answer from the server
  (`[barca] server <url> (<source>)` once); `barca status` adds `local` per node (this machine
  has a copy) and shows a result whose post is pending as `unsynced` with
  `cache.reason: "not_in_ledger"` (`summary.unsynced` counts them). New manual topic:
  `barca docs server-mode`.
- `barca serve`: `BARCA_LOG=json` writes every line as one JSON object on stdout, with `ts`, a
  real `level` (`info`, `warning`, `error`), `msg`, the `run_id` and `node` it is about, and
  `dd.trace_id`/`dd.span_id` when the Datadog integration is on, so a container's logs join the
  run's trace and are no longer all filed as errors. A step's printed output becomes `info` lines
  of its run. Experimental; without it nothing changes, and `get`/`run` keep progress and errors
  on stderr (`BARCA_LOG` on another command prints a warning). `barca.step` spans gain
  `barca.upstream` (direct upstream ids) and, on a step that ran, `barca.digest` (#434).
- Datadog traces show the pipeline (#482). Every span reports as one service, `DD_SERVICE`
  (default `barca`), `type: worker`, `span.kind: internal`, with `env`, `version`,
  `barca.version` and `barca.project`. `barca.run` is named by the command and the targets' short
  names (`get daily_revenue`) and, on a failure, names the first failed asset and its error
  (`barca.failed_asset`, `error.type`, `error.message`). `barca.step` is one span per node, named
  by the node, with `barca.asset`, `barca.node_id`, `barca.file`, `barca.group` (nested `group()`
  path), `barca.freshness`, `barca.schedule`, `barca.cached` and outcome `skipped` for a planned
  step that did not run. A partitioned node is one step with `barca.partitions.total/executed/
  cached/failed` and a `barca.partition` child per key that ran (up to 200 per node, 2,000 per
  run) and per failed key. Python `barca.execute` spans are named by the node too. Library spans
  are opt-in: `DD_PATCH_MODULES`, `DD_TRACE_<LIB>_ENABLED`, or `BARCA_TRACE_LIBRARIES=1`
  (experimental). Trace ids are 128-bit (`_dd.p.tid`); traces go to the Agent's `/v0.4/traces`
  as JSON and are kept with sampling priority 2. `barca serve` reports `barca.serve.up`,
  `barca.serve.schedules`, `barca.serve.files` and `barca.serve.nodes` as DogStatsD gauges
  (`DD_DOGSTATSD_URL`, `DD_DOGSTATSD_SOCKET`, or `DD_AGENT_HOST`:`DD_DOGSTATSD_PORT`), with a
  Datadog event on start and stop.

## 0.26.1 (2026-10-20)

### Bug Fixes

- Metadata backups no longer overwrite each other when several directories back up to one
  store location in the same second (#487). A backup is now named by the UTC time to the
  millisecond plus a short suffix from the host name, the database's path and the copy's digest
  (`2026-10-14T18-02-11.482Z-3f9a1c2e.db`). `barca state backups` stays newest first and
  `barca state restore --from <name>` takes both these names and the to-the-second ones 0.26.0
  wrote, which are still listed and pruned.

### Removed

- Leftovers of the shared history: barca-core's `state_sync` module (its deadline and
  helper-error code moved to `helper_proc`; the WAL-fold wrapper only its own test called is
  deleted), and the cache manual's limitation about eviction marks in a pushed history. Docs,
  specs and comments no longer describe a shared-history push. No user-visible surface changes.

## 0.26.0 (2026-10-20)

### Breaking

- **Breaking:** a remote store fails soft once the steps are done (#390). When every step
  succeeded and only an artifact upload (or a metadata backup) failed, `get` and `run`
  exit 0 (was 3) with one warning, add `uploads: {pending, error, nodes}` to the run JSON and
  `--dry-run`, and record the results; `barca status` shows them `unsynced` / `local_only`
  (`summary.unsynced`) until the next command that opens the store uploads them first. Read
  `uploads` instead of exit 3 to detect unpublished results.

- **Breaking:** the shared history (`optimistic` mode) is removed (RFC-0009, #403; closes
  #243): `[remote] state`, `[remote] state_uri`, `[remote] push_retries`, `BARCA_STATE`,
  `BARCA_STATE_URI`, `BARCA_PUSH_RETRIES`, the pull before each run, the conditional push after
  it and the `metadata.db.prev` copy. A `barca.toml` or environment that still sets one is a
  usage error (exit 2) naming it and barca 0.26.0, even under `BARCA_REMOTE=off`: remove it. A
  single machine gets backups of its history with no setting (below); teams that shared history
  through a bucket move to a server (RFC-0007), and a wiped machine gets its history back
  with `barca state restore`. The old `state/metadata.db` object is ignored.

### Features

- With a remote store (`[remote] uri`), the metadata DB is backed up on the minute checkpoint
  and at the end of every `get` and `run`, and every minute it changed under `barca serve`, to
  `.barca/backups/` and `{uri}/{env}/state/backups/` (five copies each, with a `<UTC>.json`
  sidecar). New `barca state backups` lists them and `barca state restore [--from N|NAME]` puts
  one back after validating it, keeping the replaced database as `metadata.db.pre-restore`.
  A backup that fails to upload is a warning and `uploads.error`, never a failed run (#403).

- `barca status` with a store reports `unsynced` with `cache.reason` `store_only` and
  `mismatch` besides `local_only`, by comparing this machine's copy, the store object and the
  recorded digest; `barca get` repairs an `unsynced` target without running a step (upload,
  fetch, or re-upload with the changed-bytes warning and `steps[].bytes_changed`) (#403).

- `barca serve` runs with a remote store (it used to require `BARCA_STATE=off`) and backs its
  history up.

- Signed URLs (experimental, RFC-0011, #452): `barca.signed_url(uri, expires=3600)` returns a
  time-limited, read-only HTTPS link to any object in S3 (also R2 and MinIO), GCS or Azure, signed
  with the credentials barca already uses: SigV4 on S3, V4 on GCS (IAM `signBlob` when there is no
  key), and on Azure a service SAS with an account key or a user delegation SAS from
  `DefaultAzureCredential`. `barca get <target> -o url [--expires 30m|12h|7d|seconds]` prints one
  link per result (default 1 hour, at most 7 days); with `--json` each `_barca_artifact` gains
  `url` and `url_expires_at`. Links download as `<node>.<ext>`. The URL goes to stdout only.

- Slack notifications (RFC-0010, #450): set `BARCA_SLACK_WEBHOOK_URL` to an incoming webhook and
  barca posts when a job starts failing, when it recovers, and once a day while it keeps failing,
  for `barca get`, `barca run` and every run `barca serve` starts. `BARCA_SLACK_NOTIFY`
  (`changes`, `failures`, `all`) and `BARCA_UI_URL` (run links) tune it. A delivery failure is
  one warning that never names the webhook URL, and never changes a run's outcome. Runs now
  record their canonical job (`runs.job`) and the last post per job is kept in a new
  `notifications` table, both added in place within metadata format 1. The binary now carries an
  HTTPS client (`reqwest` with `rustls`), shared with the coming `--server` client. See
  `barca docs telemetry`.

- A cached result whose upload is pending is never evicted by the cache size limit, and
  `.barca/backups/` counts toward it but is never evicted. `barca get -o url` uploads a
  `local only` result before signing it.

## 0.25.1 (2026-10-20)

### Bug Fixes

- `barca status` reports a partitioned node's last materialization by a fixed rule: the latest
  run (by row id), and within it the first key in sort order. Before, it was whichever key
  finished last, so two identical runs could report different keys (#475).

- The release workflow's `verify-published-linux` jobs wait for the PyPI simple index to serve a
  new version before installing it, retrying every 20 s for up to 12 minutes (PyPI's CDN caches
  the index with `max-age=600`), so a release no longer needs a manual rerun for index lag (#480).

## 0.25.0 (2026-10-20)

### Breaking

- **Breaking:** `barca get` prints artifact paths by default (#404). In `--json` (and whenever
  stdout is piped) `final_output` is always the pointer `{"_barca_artifact": {"path", "format",
  "size_bytes"}}`, for json artifacts too, and a terminal shows the path with a small json value
  previewed under it. The old default, the value, is `-o value` (`-o value --json` for the JSON
  line); `-o path` prints only the paths. `barca.get()` still returns the value.

- **Breaking:** a partitioned target returns every key, sorted, never one key (#287):
  `final_output` is an object keyed by partition key (`"region=emea"`), and `barca.get()`
  returns a dict of key to value.
  `--partition region=emea,amer` (or a JSON object for compound keys) selects keys, computes only
  those and scopes `--refresh` of the target; `barca.get(..., partition=...)` does the same.

- **Breaking:** `.barca/` now has a size limit, `[cache] max_size` in `barca.toml` or
  `BARCA_CACHE_MAX_SIZE` (`"20GB"`, `"500MB"`, `"20GiB"`, bytes, `"10%"` of the filesystem, or
  `"off"`), defaulting to 10% of the filesystem `.barca/` is on. After every `get` and `run`,
  after every `serve` run and once a minute under `serve`, a cache over its limit is evicted
  down to 80% of it: leftovers (dead processes' staging, `*.moved-aside*` directories,
  `sql-cache/` copies), then superseded results, then local copies the artifact store holds,
  then the least recently read results; never the command's own outputs, results a run in
  flight holds, a storeless `Manual` node's current result, or the metadata databases. An
  evicted result is fetched or computed again under the same run hash when something needs it
  (step and status reason `evicted`). A project whose cache was larger than the limit sees more
  fetches and recomputes after upgrading; `max_size = "off"` restores the old unbounded
  behaviour. New, experimental: `barca gc [--dry-run] [--max-size SIZE] [--json] [--env ENV]`,
  the `cache` key on `get`/`run` results, the `cache_size` check of `barca doctor`, and `cache`
  in `GET /health`. `materializations` gains `evicted_at` and `last_read_at` (additive, metadata
  format 1); rows are never deleted (RFC-0012, #457).

## 0.24.3 (2026-10-20)

### Bug Fixes

- Open a metadata database last written by barca 0.21 to 0.23. Since 0.24.0, every command
  refused one with exit 3 ("its `materializations` table has no `bytes_changed` column"), and
  `barca status` failed with "no such column: bytes_changed". barca now adds the missing column
  in place, in one transaction, keeping every row; the older release still reads the result.

### Performance

- Cold runs of large partitioned pipelines scale linearly with the number of keys again: a
  three-level chain of 20,000 keys runs cold in about 9.5 s instead of about 245 s, with a
  0.55 GB coordinator instead of 5.3 GB (#345). Each key of a step used to wait on every key of
  the previous step in its stream through its own edge; one shared gate per step now keeps the
  same ordering. Dispatch also finds an upstream's output by id instead of scanning every
  output, and the end-of-run check no longer scans every item on each event.

## 0.24.2 (2026-10-20)

### Bug Fixes

- `barca serve`: a cron tick is skipped while any run of the same node is pending or running,
  including one started by `POST /get`, `POST /run/{task}` or `POST /run`, not only one the
  scheduler started (#432). The skip is logged with the run in flight, reported as
  `last_skipped` and `skipped_for` in `GET /schedule`, and sent to telemetry as a `barca.run`
  span with status `skipped` and `barca.reason: in_flight`.

- Refresh dependency lockfiles (`uv.lock`, `ui/`, `site/`, the dagster benchmark) to clear the open critical and high Dependabot alerts: PyJWT 2.15.1, aiohttp 3.14.5, cryptography 50.0.2, urllib3 2.8.0, oauthlib 4.0.0, astro 7.4.1, wrangler 4.151.3, react-router 7.18.4 and vitest 4.1.12, plus patched transitives.

- Failed `barca.step` telemetry spans now report their duration, from the first attempt to the
  permanent failure (retries included; a timeout reports about its timeout), instead of a
  zero-length span at the end of the run.

- A worker that dies while running a step (#433) now names how it ended instead of a bare
  `worker disconnected`: `worker for <node> exited with SIGKILL (possibly the OOM killer)`,
  another signal by name, or `exited with code N`, in the step error, the run JSON and the
  failure summary. `get`, `run` and `serve` print `[barca] env <env> (<source>); artifact store
  <store>` once on stderr at startup when `default_env` from `barca.toml` or an artifact store
  is in effect.

- Follow a project module reached through another module's `import` (`from wrapper import
  helpers` or `wrapper.helpers.f()` where `wrapper.py` does `import helpers`), and follow
  import chains at any depth instead of stopping six project modules deep; modules that
  import each other terminate. Editing such a helper now invalidates its consumers. Existing
  affected consumers may recompute once after upgrading.

## 0.24.0 (2026-10-15)

### Breaking

- **Breaking:** agent completion and permanent failure lines append `attempts=N` after
  retries. Allow this optional suffix when parsing those lines, or read the structured
  `steps[].attempts` field instead.

- **Breaking:** removed `barca get|run --no-cache` and `barca.get(no_cache=...)`.
  Use `--refresh-all` and `refresh_all=True`, respectively. The CLI alias is now an
  unknown-flag usage error (exit 2); Python rejects the removed keyword.

### Features

- Add `barca doctor` prerequisite checks, credential identity diagnostics and a documented local-only debugging profile.

- Run JSON reports executed-step durations and attempts, with slow module imports
  reported separately. History JSON totals recorded materialization attempts; stats
  retains per-materialization attempts. Timeout errors identify the step id.

### Bug Fixes

- Follow project helper references in exception handler types, including exception tuples
  and `except*`. Editing those helpers invalidates their consumers. Existing affected
  consumers may recompute once after upgrading.

- Follow project helper references inside set literals. Editing those helpers now invalidates
  their cached consumers. Existing affected consumers may recompute once after upgrading.

- Follow project helper calls in assignment receivers and indices, including annotated, unpacked, loop, context-manager and comprehension targets. Editing such a helper now invalidates affected cached assets.

- Follow project helper references in `for`/`while` `else:` blocks so edits invalidate affected cached assets.

- Follow project helper values, classes and mapping keys in `match` patterns so edits invalidate affected cached assets.

- Follow project helper references in ordinary function/class decorators, including nested definitions and decorator-factory arguments.

- Retain project-helper provenance for unpacked and augmented module constants, including aliases captured before later overwrites. Consumers conservatively hash the module source and static references.

- Track project star imports in ordinary helper modules conservatively, including functions/classes, captured constants, forwarded exports, multiple/conditional imports and transitive stars.

- Follow project helper references in function and lambda default arguments, including
  nested functions and keyword-only defaults. Editing those helpers now invalidates their
  consumers. Existing affected consumers may recompute once after upgrading.

- Retain project-helper provenance for names, functions and classes bound inside module-level `for`, `while`, `with` and `match` blocks. Consumers conservatively hash module source and static references.

## 0.20.0 (2026-10-08)

### Bug Fixes

- A run records the kernel it ran on (boot id), its pid namespace, its start time and a marker
  in `.barca/run-owners/`, and `barca history` reports it `interrupted` only on an observation
  that its process is gone (`specs/cache-decisions.md`); otherwise it stays `running`. A run
  started by 0.19.0 or earlier is still judged by its process id and host name, so in a
  container, on another machine or once its process id is reused it can stay `running`. 0.18.1
  reported a run killed by a restart of a machine whose project is on a network filesystem as
  `interrupted`, from the host name and process id; from 0.20.0 such a run stays `running`.

## 0.19.0 (2026-10-08)

### Breaking

- **Breaking:** the definition part of the run hash covers the decorator arguments that count
  (`barca docs cache`, "Which decorator arguments count") instead of the decorators' text as
  written. Up to 0.18 any edit there (a new partition key, a description, a comment, a
  reformat) re-ran the step for every key, and everything downstream (#283). Every step's hash
  is computed differently, so **every step recomputes once** on the first run after upgrading,
  in every project and every environment (`--env`); the run after that is served from cache.
  Results written by 0.18 stay in `.barca/metadata.db` and on disk under their old run hashes;
  0.19 neither reads nor deletes them. With an artifact store, 0.19 writes every result under
  its new run hash and leaves 0.18 results in the store alone; the two versions do not reuse
  each other's results. Run hashes in the JSON of `get`, `run` (also `--dry-run`) and `status`
  change value; no command, flag or JSON key changed.

## 0.18.0 (2026-10-07)

### Bug Fixes

- The run hash follows classes, imports inside function bodies, aliased `from` imports, modules
  used as values, and root modules imported from a subdirectory (#194). A step recomputes once
  after upgrading, with its downstream steps, if its function or a helper it reaches uses: a
  class defined in the project; a project module imported inside a function or class body;
  `from module import name as alias` of a project module; a project module as a value
  (`getattr(helpers, name)`, passing `helpers` along); from a pipeline in a subdirectory, a
  module in the project root; a helper module named like a pipeline file in another directory
  (both are hashed now); or, for a pipeline file inside a package, project modules imported as
  `from .helpers import f` or `from pkg.helpers import f` (these now resolve from the root, as
  they do when the step runs). A step whose helpers import the same name from two different
  modules outside the project (`from numpy import array` and `from jax.numpy import array`) had
  two possible hashes, picked at random on every run, and missed its cache about half the time;
  it now has one, and recomputes once if its last result was recorded under the other. Every
  other step keeps its hash and its cached results.

## 0.12.0 (2026-10-03)

### Features

- A sensor's output is part of the run hash of every asset that reads it (#188). Previously an
  asset reading a sensor was served from cache whatever the sensor returned. Assets that read a
  sensor re-run once after upgrading; pipelines without sensors keep their run hashes and
  caches. `--dry-run` and `barca status` predict from the sensor's last recorded output, and a
  sensor recorded before this version has none, so its consumers are `unknown` until it runs.

## 0.10.0 (2026-10-02)

### Breaking

- **Breaking:** `--refresh` cascades downstream by default: it re-runs the named assets and
  every asset downstream of them in the target's cone (#168). Previously it re-ran only the
  named assets and left their downstream assets cached; `--no-cascade` keeps that behaviour.

## 0.1.2 to 0.8.0 (summary)

### Breaking

- `barca run` is now cache-aware for upstream assets by default (same as `barca get`);
  the task itself still always re-runs. Previously every upstream asset was force-rerun.
  `--burst` is renamed to `--refresh <a,b>`; add `--refresh-all` (alias `--no-cache`) to
  restore the old default. Python API: `barca.run(..., burst=[...])` is now
  `refresh=[...]` / `refresh_all=True`.

### Features

- `--dry-run` on `barca get` and `barca run`: reports, for the exact command and flags, which
  steps are served from cache and which will run and why (`cached` / `run` / `partial` /
  `unknown`), without executing or writing anything. Real runs now report the same per step in a
  `steps` array (and `[barca] step:<id> cached` in `--agent` mode). The dry run and the real run
  share one decision function, and tests check that the predicted `will_run` equals the real
  run's `steps_executed`.

- `barca docs`: a manual compiled into the binary (concepts, output formats, caching, tasks,
  partitions, scheduling, runnable examples, conventions for scripts and AI agents). Every
  command's `--help` now ends with runnable examples, and `list`, `history` and `stats` take
  `--json`. Docs, help examples and JSON output are now part of the feature workflow
  (see CLAUDE.md); tests execute the manual's examples.

- DuckDB: steps returning a `DuckDBPyRelation` or a pyarrow `Table` are written as parquet
  without `serializer="parquet"` (a relation used to crash with "cannot pickle", a Table was
  silently pickled). Barca now owns one DuckDB connection per worker process and binds every
  duckdb-typed input as a view named after its parameter for the step, so SQL by name works
  in helpers without bind code; `barca.duckdb_connection()` exposes the connection for
  one-time configuration (extensions, credentials, settings). Steps that mix relations from
  their own `duckdb.connect()` with inputs still fail, but the failure now carries a `barca:`
  note explaining the conflict and the fix instead of only DuckDB's cryptic message.

- Sub-minute cron scheduling: `Schedule(...)` now accepts a 6-field cron with a
  leading seconds field (e.g. `*/15 * * * * *` — every 15 seconds); the `barca serve`
  scheduler evaluates at 1-second resolution. 5-field crons are unchanged (seconds
  pinned to `0`).

- Built-in cron scheduler in `barca serve`: enforces `@asset`/`@task`/`@sensor`
  `freshness=Schedule(...)`, timezone-aware (`--timezone`), durable catch-up on
  restart, self-overlap skip, and live status via `GET /schedule`; toggle with
  `--no-schedule`.

- Shared remote state and content-addressed artifacts: `barca.toml` config, `--env`
  environment separation, and remote artifact storage (Azure/S3/GCS/R2 via fsspec)
  with the metadata DB pushed/pulled as a blob.

- Minimal standalone scheduler example under `examples/scheduler`.

- Async-native core: the async runtime is owned by the caller, with cancellable runs.

- Centralized cron parsing behind a single `CronExpr::parse` helper so validation,
  the scheduler, and the `/schedule` handler share one grammar.

### Bug Fixes

- `--refresh` is no longer easy to misuse: a name that is not an upstream asset is an error that
  lists the valid names (it used to silently do nothing), `--refresh a b` says to use a comma
  instead of failing with "No such file", and barca warns when a refresh leaves cached assets
  downstream of it stale (run hashes cover upstream hashes, not outputs, so they stay cached).

- A step that runs for 15 s or more is now reported on stderr (`[barca] still running (45s): ...`,
  `BARCA_PROGRESS_SECS` to tune) in every mode, so a slow step no longer looks hung.

- Partitioned assets are now cached per key. Previously every partition re-executed on each
  run (a `TODO` in the coordinator); now unchanged keys are served from cache and only new or
  changed keys run, with the fan-in re-running only when its inputs change.

- Concurrent barca processes in one project no longer fail with `Failed locking file
  '.barca/metadata.db'. File is locked by another process`. Turso opens the DB
  single-process (its multi-process mode is experimental), and `barca get`/`run` held the DB
  open for the whole run. Barca now holds a short cross-process lock (`.barca/metadata.db.lock`)
  only while it reads or writes the DB and releases it while your Python runs, so processes
  queue instead of failing.

### Documentation

- Surface the task-scheduler workflow in the README and docs splash; new
  "Barca vs cron / systemd timers" comparison; sub-minute cron documented across
  the Scheduling guide and reference.

- Real `freshness=` (and other) keyword parameters on the `@asset`/`@sensor`/`@task`
  Python stubs for IDE autocomplete and type checking.

## 0.1.1 (2026-06-04)

### Features

- Correct __main__.py entry-point description in CLAUDE.md
- Clean up stale files from pre-Rust rewrite
- Polish: Result errors, default subcommand, versions, test isolation, README
- V0.1.1: Engine refactor + clap CLI + Python API

### Bug Fixes

- Fix 3 PR review issues: artifact key collision, binary caching, deterministic partition get

## 0.1.0 (2026-06-04)

### Features

- File-based artifact persistence: replace JSON-over-stderr with format-aware artifacts
- Require Python >=3.12, build wheels for 3.12/3.13/3.14
- Restore full release workflow from prior working config
- Use PYPI_API_TOKEN secret for PyPI publish (already configured)
- Engine hardening: refactor, protocol, first-class partitions, P0 fixes, CI/CD
- Rewrite gap tests: cross-file, sensor, partition (drop ops concerns)
- Add gap tests documenting known cache/staleness limitations
- Add cache fuzz tests: 100 random DAGs × mutate × verify staleness
- Add dependency cone analysis for staleness detection
- Implement `barca get` with cache-hit detection and staleness tracking
- Add cache/staleness integration tests (TDD: all currently fail)
- Add dagster server-mode partition benchmarks
- Add dagster/prefect for partition benchmarks, run full comparison
- Add partition benchmarks with partition-aligned stream assignment
- Implement dynamic partition eval and partitions_from resolution
- Implement static partition expansion and dynamic partition parsing
- Clean up DagNode duplication, remove dead code, tighten types
- Comprehensive planner tests documenting DAG shape → execution plan mapping
- Make parser pure: return Result, add 10 edge case tests
- Add integration tests for CLI behavior
- Add Airflow benchmarks: trivial, chain_100, deep_diamond, fan_out_500_50ms
- Complete benchmark fairness: server-mode dagster, parallel prefect
- WIP: Add server-mode benchmark scaffolding for dagster
- Address benchmark fairness concerns (ExSidius/barca#35)
- Add ETL pipeline, wide join, and incremental backfill benchmarks
- Add large_payloads, map_reduce, and multi_file_discovery benchmarks
- Add deep_diamond, wide_layers, and mixed_io_cpu benchmarks
- Wire up multi-process dispatch: workers communicate via stdout, Rust owns DB
- Add execution planner: Dag → decompose → Topology → plan → ExecutionPlan
- Add spaceflights, fan_out_500, and fan_out_500_50ms benchmarks
- Add benchmark results README
- Use SmallVec for inputs/sinks/partition_keys (stack allocation for small collections)
- Add comprehensive grammar spec tests, fix int parsing
- Rewrite barca as Rust binary with Python execution runner
- Add AGENTS.md (#33)
- Replace Datastar/Jinja2 UI with React + shadcn/ui (#31)
- Add comprehensive tests for multicore asset execution (#30)
- Add learning path to README, show artifact path after refresh, fix broken examples (#29)
- Replace plain text CLI output with Rich-formatted tables and panels (#28)
- Consolidate three packages into one + GitHub install instructions (#25)
- Update documentation with GitHub installation and CLI options (#24)
- Switch from sqlite3 to libsql as primary DB driver for MVCC concurrency (#23)
- Update documentation: reflect notebook workflow, add MkDocs, improve code docs (#22)
- Add notebook workflow helpers: load_inputs, materialize, read_asset, list_versions (workflow 7) (#21)
- Make sensors first-class nodes with dedicated CLI, API, and display (workflow 6) (#20)
- Add spaceflights benchmark: 10-asset diamond DAG adapted from Kedro (#19)
- Add test coverage roadmap with detailed spec for 100+ new tests (#18)
- Improve dependency tracking with codebase merkle hash, snapshots, and batch worker (#17)
- Add benchmark suite: Barca vs Prefect vs Dagster orchestration performance (#16)
- Refactor to align with barca.allium: freshness, sinks, run/dev/prune (#32)
- Release polish: metadata, changelog, serializer= parsing, __version__

### Bug Fixes

- Fix PyPI license metadata: use SPDX identifier instead of text table
- Fix all 11 PR review issues: CI, correctness, latent bugs, nits
- Fix all 3 staleness gaps: cross-file imports, sensor bypass, partition cascade
- Fix chain caching (ordered persist) + add cached benchmarks
- Fix run_hash consistency: 13/13 cache tests pass
- Fix: user print() statements no longer corrupt worker protocol
- Fix all clippy warnings, tighten idiomatic Rust
- Fix thread-safety in MetadataStore for concurrent per-thread usage (#27)
- Fix: make UI reactive to asset state changes after reset/reindex (#14)
- Fix: support bare @asset decorator (no parentheses) (#12)

### Removed

- Drop linux-arm64 from release matrix (simsimd NEON cross-compile failure)
- Remove dead code: plan.rs, NodeState, classify_shape, stats
- Remove AssetStatusBadge web component; use data-persist for dark mode (#15)

### Documentation

- Document Airflow 3 LocalExecutor limitations
- Document Airflow LocalExecutor limitation: requires PostgreSQL for parallelism
- Docs: fix datastar-reference for RC.8 syntax (#13)
- Docs: fix Quick Start so new users can actually run barca (#11)

## 0.0.3 (2026-03-14)

### Features

- Chore: use cross for Linux CLI builds in just release

## 0.0.3rc1 (2026-03-14)

### Features

- Ci: replace release workflow with local just release recipe
- Ci: use macos-latest for x86_64 macOS wheel (macos-13 unavailable)
- Chore: bump all crate versions to 0.0.3
- Ci: fix manylinux glibc compatibility for bundled CLI binary (#10)
- Init (#1)
- Initial commit

### Bug Fixes

- Fix: use command -v to check for cargo-zigbuild
- Fix: use uv tool install ziglang + symlink to zig in setup recipe
- Fix: ignore untracked files in dirty check
- Fix: handle PEP 440 rc versions in just release (convert to semver for Cargo)
