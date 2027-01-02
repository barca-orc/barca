# The `.barca/` directory

Status: implemented. Specification version: 9 (the scratch of evaluations in `evaluate/`, #1434; submitted graphs in `dynamic/`; store-backed local packs, #1218; #1272; durable deferred backup requests and disposable backup page index, #800; `serve.sock`, #1056; one artifact directory per asset, not per partition, and empty ones removed by gc).
Scope: every path barca creates under a project's `.barca/`, which process owns it (creates
and removes it), and whether `barca gc` and the cache size budget (`[cache] max_size`) count
it. What the files contain is owned elsewhere: the metadata DB by
[metadata-schema.md](metadata-schema.md), artifacts by [artifact-formats.md](artifact-formats.md),
backups by the backup manual (`barca docs backup`), disk use by `barca docs disk` and the
project root by `barca docs layout`.
Conformance: `python/tests/test_dot_barca_layout.py` (the top-level entries a pipeline run,
`barca sql`, `barca status` and `barca gc` leave are a subset of the table below),
`python/tests/test_project_socket.py` (`serve.sock`: created owner-only, nothing left of its
`.serve-<pid>/`, removed on exit),
`crates/barca-store/src/gc/tests.rs` (what `barca gc` evicts and measures).

`.barca/` is in the project root (`barca docs layout`). The default
environment uses `.barca/` itself; a named environment `<env>` keeps its own `metadata.db*`,
`serve.lock`, `serve.sock`, `servers/`, `artifacts/`, `backups/` and `live-logs/` under `.barca/envs/<env>/`, with the same rules.
Everything else is shared by the project's environments.

## Rules

- **Owner.** *Rust* is the `barca` binary (CLI, coordinator, `barca serve`); *Python* is the
  worker (`python -m barca._worker --daemon`) and the helpers the binary starts
  (`barca._sql`, `barca._transfer`, `barca._inspect`). Where Rust names a path and Python
  writes it, both are given, path owner first.
- **Budget.** The cache size budget measures every file under `.barca/` except
  `gc-state.json` (gc's own bookkeeping) and the backup files of `backups/`, which are
  reported separately (RFC-0015).
- **Evicted by `barca gc`** lists what eviction may delete (the tiers in `barca docs disk`). Everything else stays until its owner removes it or the user deletes it.
- A name not in this table is not written by barca. Tests may create other files; barca
  measures them (as `other`) and never deletes them.

## Cache eviction target

`[cache] max_size` is an eviction target, not admission control or a hard disk cap (#1054,
owner decision 2026-11-22). Unknown writes and protected bytes may overshoot without a fixed
bound. Over-target automatic passes reconsider all older superseded generations and current
protections, even with active runs and queued work; unchanged size is not evidence that an
old protection still holds. Deletion remains bounded per pass and respects the same safety
rules as manual GC. Both keep the latest sensor observation without a confirmed
store copy. A poll can report no change without supplying the prior value.
Automatic passes additionally protect the newest successful
result per `partitions_from` key without a confirmed store copy. A missing key may
never be computed again. Explicit GC may reclaim these results under its normal
eviction order. A later pass retries unfinished eligible work.

Completed passes expose `pressure` in GC JSON and the latest completed pass in server health
(`cache.pressure`, null initially). Budgeted bytes exclude backups. Protected reasons are
disjoint, while eligible bytes are the planning observation less actual deletions. Pending
bytes identify selected work left unfinished; overshoot measures remaining budget above the
configured limit. A completed pass still over the limit warns immediately even if it freed
nothing. The fields and meanings are documented in `barca docs disk`; the wire schema is in
[server-api.openapi.yaml](server-api.openapi.yaml). This changes no staging or reader ownership.

Conformance: `checkpoint_revisits_old_generations_when_busy_run_protections_change` and
`pressure_accounts_for_protections_and_unfinished_backlog` in the GC tests, and
`test_periodic_gc_revisits_released_generations_with_a_busy_queue` in
`python/tests/test_cache_limit.py` (real server, CLI, overlapping readers and live staging).

## Top-level entries

`<...>` is a placeholder for one path segment or a part of a name.

| Entry | Owner | What it is | Removed by | Evicted by `barca gc` | In the budget |
| --- | --- | --- | --- | --- | --- |
| `.gitignore` | Rust (`layout::ensure_env_dirs`); Python (`_sql.py`) writes it too when it is missing | `*`, so git ignores `.barca/` | never | no | yes |
| `metadata.db` | Rust (`db/`) | the local libSQL metadata database | the user (`barca state reset` moves it aside) | no | yes |
| `metadata.db.graphs/` | Rust (`barca_server::revision`) | private source and graph snapshots, numbered locally, plus the current receipt and writer lock | operator-managed history, separate from metadata backups | no | no |
| `metadata.db-wal` | Rust (libSQL) | the database's write-ahead log; a process that writes keeps it while it has the database open and folds it into `metadata.db` when its command ends. A read command (`status`, `history`, `stats`, `logs`, `doctor`, what `sql` reads) opens the database read-only and creates the file empty if it is missing | libSQL, when the last process with the database open closes it and that process is one that writes: a read command that closes last leaves the file (0 bytes when no write is in it) and `metadata.db-shm` until the next command that writes ends; `barca state reset` | no | yes |
| `metadata.db-shm` | Rust (libSQL) | the write-ahead log's shared-memory index (32 KB); created and removed with `metadata.db-wal`, so it too stays after a read command | libSQL, with `metadata.db-wal`; `barca state reset` | no | yes |
| `metadata.db.lock` | Rust (`db::acquire_file_lock`) | cross-process lock file, held for each operation a process makes on the DB (the read commands and a server's read routes read without it); a process waiting for it sets its modification time, which is how the holder knows to give way (#1056) | never (empty) | no | yes |
| `metadata.db.pre-restore` (or `metadata.db.pre-restore-<run-id>` when preserving a pending deferred source) | Rust (`barca state restore`) | the database a restore replaced | the user | no | yes |
| `metadata.db.reset-<UTC>` | Rust (`barca state reset`) | a database a reset moved aside, with its `-wal` and `-shm` | the user | no | yes |
| `artifacts/` | Rust names and records paths; Python writes the files | `<asset>/<hh>/<run_hash><ext>`: `<asset>` is the node id without its partition key, as one path segment (`barca_model::artifact_asset_dir`), and `<hh>` the run hash's first two characters; `<node><ext>` for a step without a run hash; `<node>/<run_hash><ext>` for a pinned upload (its run hash does not include the partition key); results of earlier barca under `<node>/<run_hash><ext>`, read where their row records them; `*.moved-aside*` directories, and a batched call's `.batch-<pid>-<call>/` split directory; `<asset>/packs/<id>.pack`, written by Rust only (`gc/packs.rs`, format in `artifact-formats.md`, "Pack files"), holding small results of the asset's keys that were files (with an artifact store: this machine's copies of results the store holds, their places recorded in the `mirror_packs` table relative to `artifacts/`, `artifact-formats.md`, "Packed local copies with a store"), and `<asset>/packs/.<id>.pack.tmp` while one is written; `<asset>/<hh>/.<name>.packed-<pid>`, a packed result's file for the moment between its being moved aside and removed | eviction; `barca gc`, which also removes a directory of the tree that has been empty for 5 minutes; a pack when no row that is not evicted names a place in it, or when it is written again | yes: results by tier (a packed result by marking its row; its pack is deleted or written again by the same pass), unreferenced files (a pack or `.pack.tmp` no row names among them) and moved-aside directories as leftovers | yes |
| `backups/` | Rust (`backup.rs`, `backup/cadence.rs`, `backup/local.rs`) | with a store: the five newest metadata backups (`<name>.db`, `<name>.json`, `<name>.unsent`) and `.admission.lock`, `.last-attempt`, `.covered-run`, `.deferred.lock`, `.deferred-db-<16 hex device>-<16 hex inode>.json` (durable source identity, alternate paths, requested run and completion nonce), `.deferred-request-<6 alphanumeric>.pending-write` (atomic request staging), `.backup-*.tmp` (with `.backup-<pid>.pages.tmp` and `.backup-<pid>.pages-json.tmp` while changed pages are staged); `.backup-page-index/` holds the disposable checksum index (`index.json`, `level-0` through `level-4`, `dirty`, `index.tmp` and `.barca-backup-index-owner`) | rotation keeps five copies; the process rebuilds the index after losing evidence; deferred requests remain until a confirmed upload and matching nonce, and interrupted request staging is swept under the DB lock; no unmarked directory is removed | no | no (reported as `backup_bytes`) |
| `live-logs/` | Rust (`run_logs.rs`) | `<run_id>.jsonl`, a run's output spooled while it runs | the run, once its lines are in the DB; a killed run's file stays | no | yes |
| `run-owners/` | Rust (`run_owner.rs`) | `<token>.fifo`, held open while a process has a run in flight | its process; a later `get`/`run` removes one an hour after no `running` run names it | no | yes |
| `serve.lock` | Rust (`barca serve`, `ServeLock`) | an exclusive OS lock (`flock`) held by a running server for its lifetime, released with its process however it ends. While it is held, `barca state restore` and `barca state reset` refuse to run, and the recorded run queue belongs to the holder when the holder writes ([operations](../behavior/operations.md)). Its text names the holder: `barca serve, pid <pid> on <host>, http://<address>`, followed by ` (read-only)` for a `--read-only` server; that suffix is read by other servers and decides whether the holder owns a queue. The text of a server that has exited stays until the next holder replaces it | never | no | yes |
| `serve.sock` | Rust (`barca serve`, `project_socket.rs`) | a Unix socket, mode `0600`, on which the server that holds `serve.lock` serves its HTTP API; a `barca` command in the project finds the server by it ([execution](../behavior/execution.md#a-command-beside-a-server)). While it is bound, `.serve-<pid>/` (mode `0700`) holds it for an instant | its server, on exit; a killed server's stays, refuses connections and is replaced by the next server | no | yes (0 bytes) |
| `servers/` | Rust (`barca serve`, `backup/presence.rs`) | `<pid>.<ms>.lock` per writing server: an exclusive OS lock (`flock`) that server holds for its lifetime, released with its process however it ends. Queue rows name their server by it, and a locked file is how another server knows that server is alive ([operations](../behavior/operations.md)). Its text is `barca serve, pid <pid> on <host>, http://<address>`, followed by ` (holds serve.lock)` for the server that acts as the holder of the environment; other servers read that suffix | the server that acts as the holder, once a file is no longer locked and its server's rows are reconciled (at startup, and every 2 seconds); the last server's own file stays until the next start | no | yes |
| `gc-state.json` | Rust (`gc/mod.rs`) | what the last measurement found; `gc-state.json.tmp` while it is replaced | `barca state reset`/`restore` clear it | no | no |
| `envs/` | Rust (`layout::ensure_env_dirs`) | `<env>/` per named environment, holding that environment's `metadata.db*`, `artifacts/`, `backups/`, `live-logs/` | the user | as for the default environment | as for the default environment |
| `dynamic/` | Rust (`barca_service::submitted`) | graphs submitted to `barca serve`: `<revision>` (the SHA-256 of the bytes) per accepted document, `active-<env>.json` naming the revision in force for each `graph_id`, and temporary files while one is replaced ([submitted graphs](../behavior/submitted-graphs.md)) | the user | no | yes |
| `evaluate/` | Rust (`barca_service::evaluate::Scratch`) | the scratch state of evaluations (`barca evaluate`, `POST /evaluate`): `g<unix seconds>/` per generation, each with its own `metadata.db*`, `artifacts/`, `given/<run_hash>.<ext>` (the given values), `lock`, `full` (once it reached 1 GiB), `run-owners/` and `live-logs/`; also under `envs/<env>/` ([evaluations](../behavior/evaluate.md)) | the next evaluation that opens the scratch deletes every generation no evaluation holds, once a newer one exists (a generation takes new evaluations for an hour or until it holds 1 GiB) | no: never walked | no, and no reported size includes it |
| `staging/` | Python (`_artifacts._staging_dir`) and Rust (`result_journal.rs`, `transfer::upload_snapshot_prefix`) | `<pid>/` per process: a worker's files in transit (uploads, downloads, sink staging) and the coordinator's result journals and upload snapshots | the next worker start (`_artifacts.clean_staging`) removes dead processes' directories | yes: a dead process's directory, as a leftover | yes |
| `branches/` | Rust names and removes (`io_loop.rs`); Python writes and reads (`_branches.py`) | `<run>-<pid>/<group>/<branch><ext>`, what `parallel()` branches returned | the coordinator, when the calling step ends and when the run ends; the next run sweeps dead coordinators' directories | no | yes |
| `inspection-cache/` | Rust names it (`config::inspection_cache_path`); Python writes it (`_inspection_cache.py`) | `<env>.json` with its `.lock` and `.epoch` files and temporary files while it is replaced: disposable `barca status` evidence | never; bounded at 8 MiB by its writer | no | yes |
| `sql-cache/` | Python (`_sql.py`); Rust names it (`sql::CACHE_DIR`) | copies of store artifacts `barca sql` downloaded, by URI, each with a `.version` stamp; `unpacked/<asset>/<pack id>/<offset>+<length><ext>`, a packed result written out as a file (Rust `barca_model::packs::as_file` for a path `barca get` prints, Python `_packs.as_file` for `barca sql` and lazy readers), with no stamp, its modification time set at each use | eviction | yes: copies unused for 5 minutes, as leftovers; a copy under `unpacked/` not while any run is in progress on this `.barca/` (a step may be reading it) | yes |
| `range-cache/` | Python (`_storage.py`) | `<run_hash>-<version>/`, byte ranges lazy inputs read from a store object | eviction | yes: directories unused for 5 minutes, as leftovers | yes |
| `.batch-<pid>-<call>` | Python (`_worker._run_daemon_call`) | with a remote artifact store: a batched call's split output before upload (a local store puts it under `artifacts/`) | the worker, when the call ends; a killed worker's stays | no | yes |
| `auth/` | Rust (`barca serve`, `auth.rs`) | owner-only server token state (`state.json`), shared by the environments | the user | no | yes |

## Legacy entries

`metadata.db.base`, `metadata.db.prev`, `metadata.db.pull-*` and `metadata.db.push-*` were
written by barca 0.25 and earlier. Current barca neither writes nor reads them.

## Gaps

- A killed worker's `.batch-<pid>-<call>/` at the top level and a killed run's
  `live-logs/<run_id>.jsonl` are measured but never removed by barca.
- `inspection-cache/` is never deleted by barca; its writer keeps it under 8 MiB.
- A killed server's `serve.sock` stays until the next server on that environment replaces it.
  Commands ignore it (the connection is refused).
