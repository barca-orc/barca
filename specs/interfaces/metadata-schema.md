# Metadata schema compatibility

Scope: metadata format compatibility, not the full table/DDL contract.
Status: implemented. Specification version: 2 (database versions are described below).
Conformance: `crates/barca-db/src/db/schema/ddl.rs`, `state_validate.rs`, and the tests in
`db/schema.rs` and `db/snapshots.rs`. See [boundary inventory](../README.md).

The metadata database contains durable run history, logs and schedules alongside
rebuildable cache/cost data. A version mismatch never permits deleting or
recreating it. Rust owns this boundary; no new CLI or Python configuration is
introduced. The local driver is bundled libSQL with its local core enabled. Existing
SQLite-format metadata remains readable. Compatibility is checked through a read-only
connection before opening a writer, so an unusable database is left untouched even when
the driver checkpoints on close. Reused prepared lookup statements reset as each lookup ends, including a hit that returns
before SQLite reaches the end of its result set.

## Version 1 and legacy databases

SQLite's built-in `PRAGMA user_version` identifies the format. Its default value
0 is the legacy additive schema; the first versioned format is 1. Negative and
future versions are refused with an actionable error. Reading that field does
not create a table, change data or add a configuration knob. SQLite salvage
preserves it along with the database header, unlike a separate version row that
can be lost while history rows remain recoverable. The check precedes writes,
including inspection's private snapshots and restore validation.

The version-0 to version-1 migration uses the existing additive table/column
definitions. It preserves every row, validates the resulting readable/writable
schema, and records the version last, all in one database transaction. Missing
columns are discovered explicitly; genuine DDL errors are not swallowed as if
they were duplicate-column errors. An error rolls the transaction back. A process
interrupted before commit leaves the old schema and its rows available; after
commit it leaves version 1. An already-current schema is checked without writing
to it. Inspection of an unversioned database does not migrate the source.

These additive changes need no new backup file: the transaction preserves the
original data on failure, and `barca state restore` keeps the database it
replaces as `metadata.db.pre-restore`. A future destructive migration must separately define and
test a recoverable backup before it is accepted; this policy does not authorize
one. Unsupported versions are refused in place and are never automatically
restored, downgraded or reset. Upgrade to a compatible Barca release to open them.

## Rebuildable freshness proofs

Format 1 adds `freshness_proofs(id TEXT PRIMARY KEY, generation INTEGER NOT NULL,
snapshot TEXT NOT NULL)` through the registered additive table migration. IDs include a
private payload version, refresh-invalidation revision, artifact-layout hash and logical node ID;
snapshots are JSON. The `freshness_revision` key in `metadata_info` stores a decimal counter
incremented in the same transaction as a refresh invalidates any results. That transaction clears existing
proofs. A late publisher retains its old revision in its proof IDs, so later readers cannot
accept it as current even when no materialization was appended.
Generation is the maximum materialization ID validated by that proof. Old generations are
removed when a successful run publishes new proofs. Missing or malformed payloads cause
normal cache validation, never loss of history. The table is disposable acceleration data;
older format-1 binaries ignore it and invalidate its generation when they write new
materializations. This addition changes neither `user_version` nor public JSON contracts.

## Sensor freshness revisions

Format 1 adds nullable `materializations.observation_hash`. It records a sensor's
freshness revision independently of `output_hash`, which remains the digest of actual
artifact bytes. Explicit change signals can therefore invalidate consumers without a
payload. Null revisions from older binaries fall back to their content digest. Ledger
posts optionally carry this revision; equal bytes can still establish a new observation.

Source freshness proofs contain only a key count, membership digest and artifact identity.
Their private payload version changes when their representation changes; incompatible
payloads fall back to ordinary validation. Scheduling loads logical-node priors at startup and exact partition estimates only for
work that will execute. Both are persisted without loading every historical estimate.

## Reading beside a writer

Every barca process that writes the database, and every read of the CLI, takes barca's
cross-process lock (`<db>.lock`) for the length of one operation. `barca serve` reads its
inspection routes beside the writers instead: through read-only connections to the database in
place, which take neither that lock nor the process-wide guard, so a read never waits for a run's
writes and never holds one up. This relies on WAL mode, in which SQLite lets readers in any
process see the last commit while one writer appends; a reader's query is its own transaction,
so checkpoints can progress between queries. Explicit transactions used for consistent
inspection snapshots cannot yield to other work. Live read-view transactions have a
30-second reader budget; an interrupted full node-age scan releases its connection and
rebuilds against a private database image. Explicit truncation tries return busy immediately
and restore the caller's busy timeout; their caller may retry within its deadline. Only a database this release reads as
it is, format 1 with every addition present and in WAL mode, is read in place, including
under `--read-only`; any other goes through a private copy, made on the blocking pool and
migrated instead of the original. Read-only connections can create `-wal` and `-shm`
beside the database; an empty
log holds nothing and is not a change.

Readers in place depend on SQLite's own locks, which are POSIX record locks: each connection
holds a shared lock on the database file while it is open, and a connection that closes and
finds no other lock checkpoints without regard to readers and deletes the log and its index.
A process loses every such lock on a file when it closes any descriptor of that file, so no
barca process opens and closes the database file outside SQLite. Its own reads of the file (the
header check before every open, the metadata backup's digest and copy, a private copy) go
through one descriptor per file that stays open for the life of the process.

## Backups, restore and older binaries

Metadata backups use SQLite's online backup interface in 64-page batches, releasing the
source reader between steps. After three detected restarts, the remaining copy finishes
in one SQLite step outside Barca's metadata lock. That step can delay checkpoints;
cancellation and deadlines are checked between calls. Completed copies preserve source
permissions and contain a consistent committed image.

Writable servers attempt a PASSIVE checkpoint every minute and TRUNCATE when the WAL
exceeds 64 MiB, with a 100 ms busy timeout. `GET /health` exposes the last sample under
`metadata_wal`, including its time, remaining bytes, threshold, frames and blocker. An
external reader can prevent truncation until its transaction ends. Conformance covers
external readers, writer contention, reusable lookup statements and checkpoints between
backup batches in `db/wal.rs`, and backup consistency in `db/mod.rs`.

The shared history (download, merge, replace) was removed in 0.26.0 (RFC-0009).
A backup restored by `barca state restore` is checked before migration or
replacement: a staged copy must pass the same validation, its schema version must
be supported, and only the staged copy is migrated. A refused copy leaves the
local history intact. Each backup's sidecar records its `db_format` (the
`PRAGMA user_version` of the copy). Compatible unknown nullable/defaulted columns
remain untouched; incompatible required columns are still rejected.

Version checks cannot make an already-published older binary enforce a marker it
does not understand. Version 1 therefore remains additive and compatible with
the previous release's schema. Later format changes must account for backups
written by older binaries and may need a deployment upgrade boundary.

## Verification and remaining scope

Regression tests cover legacy run/log/schedule/materialization preservation,
transaction rollback and reopening after an interrupted migration, negative and
future versions, refusal through inspection and cache readers, and refusal of an invalid backup
by `barca state restore` without touching the local history. Snapshot and
older-schema migration tests remain part of the acceptance suite.

Process protocol handshakes, plan JSON versioning and wire/batch conformance are
separate slices of issue #82. This change does not complete that entire issue or
merge the earlier destructive-reset proposal in PR #258.

An explicit `barca history --reconcile RUN_ID` may record a `running` row as `interrupted`
after the operator verifies the run stopped. It refuses positive live-owner evidence and
terminal rows, preserves materializations/progress, and records no invented end timestamp
or duration. Unknown-owner history reads remain conservative. CLI behavior belongs to
[the CLI contract](../../crates/barca-cli/docs/contract.md); executable recovery controls live in
[test_history_reconcile.py](../../python/tests/test_history_reconcile.py). This is a recovery
operation within format 1, with no schema change.

Materializations also carry `bytes_changed INTEGER DEFAULT 0`, an additive format-1
column. It records a byte mismatch when inserting a recompute with the same node/run
hash; legacy rows default to 0. See [materialization-digests.md](materialization-digests.md).

### Additions within format 1

- `runs.scope_json` (TEXT, nullable, 0.47.0): the execution request's scope, recorded with
  its initial history row and retained after queue deletion. Older rows remain null; replay
  must refuse to infer their missing options. This is additive within format 1.

Format 1 is additive: a release may add a nullable column or a table to it without a new
version number. A format-1 database written by an earlier release that lacks one gets the
same additive migration as a legacy database, in one transaction, keeping every row; an older
release keeps reading the result, because it leaves unknown nullable columns and unknown
tables alone. A backup being restored is accepted on the same terms before it is migrated.
`barca status`, which reads the newer columns, completes the schema first.

What format 1 gained since it first shipped, all listed in `db/schema/ddl.rs`
(`ADDED_COLUMNS`, which lists `MATERIALIZATION_COLUMNS`, `RUN_COLUMNS`, `SCHEDULE_STATE_COLUMNS`
and `LOG_COLUMNS` by table; `INDEXES`; `ADDED_TABLES`), which `init_db`, the check that runs
before the migration (`Schema::columns_fit`) and the additive migration (`additions_missing` /
`add_to_current_schema`) all read. 0.29.2 to 0.30.0 left `logs` out of that check, so they refused
every database from before 0.29.2 (#629):

- `materializations.bytes_changed` (0.24.0), the first such addition; 0.24.0 to 0.24.2 refused
  format-1 databases without it.
- `materializations.evicted_at`, `materializations.last_read_at` and the index `idx_mat_path`
  (0.25.0, the cache size limit; see below).
- `runs.job` (TEXT, nullable, 0.26.0): the canonical resolved job ids of a finished run, written
  with its outcome, and the index `idx_runs_job (job, id)`. Rows from earlier releases, and runs
  that never finished, keep `NULL`.
- `notifications (job, integration, posted_at, state, message_ref)` (0.26.0), primary key
  `(job, integration)`: the last post a notification integration (Slack, RFC-0010) made about
  a job. `posted_at` is UTC text in SQLite's `datetime('now')` format; `state` is `failing`,
  `still_failing`, `recovered` or `succeeded`; `message_ref` is empty for a webhook post and
  reserved for an integration whose posts have ids.
- `pending_uploads` (0.26.0, #390): one row per artifact-store object whose upload failed, was
  abandoned by a cancelled run (#1002), or (0.49.0, #1006) is still being made by the run that
  computed it (`error`: `the upload has not been confirmed yet`), after its step succeeded (`store_path` primary key, `node_id`, `run_hash`, `run_id`, `local_path`,
  `host`, `error`, `attempts`, timestamps). A database without it (opened read-only, or a copy
  being validated) reads as having no pending uploads. Only rows of this host are read, retried
  or shown. Older binaries ignore the table.
- `pending_uploads.awaited_at` (TEXT, nullable, #1364): when a command on this machine began
  to wait for the upload, which a live run holds (UTC text in SQLite's `datetime('now')`
  format); `NULL` when none has. The holding run uploads those rows next
  ([artifact-upload-receipts.md](artifact-upload-receipts.md), "Awaited rows go next"). A
  database from an earlier release gains the column in the additive migration, with `NULL`
  in every row. Older binaries ignore it: they name the columns they read and write, so a
  row they record again has `NULL` there, and a run of an older binary that holds an awaited
  row uploads it in its turn, as before.
- `runs.triggered_by` (`manual`, `api`, `schedule`, `client`), `runs.scheduled_at`,
  `runs.schedule_id` and `runs.outcome_json` (all TEXT, nullable, 0.27.0, #393): what started a
  run, the tick and schedule of a scheduled run, and the full outcome of a run `barca serve`
  started, so `GET /runs/{id}` answers after a restart. Rows written before have `NULL` there
  (`triggered_by: null`). From 0.30.2 (#623) a partitioned target of more than 1000 keys is
  stored as the `_barca_partitions` summary (the keys the run computed, counts of the rest), so
  the row's size follows what the run computed; rows written before keep every key and are
  read as they are. No migration.
- `runs.client_run_id` (TEXT, nullable, 0.27.0, RFC-0007 §4.1): on a server, the run id a laptop
  gave a run it posted to the ledger (`triggered_by: client`); a repeated post of that run is
  recognised by it.
- `runs.trace` (TEXT, nullable, 0.41.0): `datadog` when the run sent a Datadog trace per step
  (`BARCA_TELEMETRY=datadog` when it started), `NULL` otherwise and on older rows. Step trace
  ids are not stored: they are derived from the run id and the step id
  (`telemetry::datadog::step_trace_ref`), so `barca history RUN_ID --json` and `GET /runs/{id}`
  serve `trace_id`/`span_id` only for steps of a run with this set. Older binaries ignore it.
- `runs.principal`, `runs.trigger_reason`, `runs.plan_reasons` and `runs.cancellation` (TEXT,
  nullable, #925): who asked a server for the run (`token:<name>`) and the free-text reason its
  request gave; why the run executed what it did (`PlanReasons` JSON: `{nodes, steps, reasons,
  omitted}`, at most 64 reasons), written as each phase is decided and with the outcome; and for
  a run a server cancelled, `{by, principal, started, waiting_behind, same_as}`. `NULL` otherwise
  and on older rows. Older binaries ignore them.
- `runs.resolved_from` (INTEGER, nullable) and `runs.resolution_set` (TEXT, nullable), with
  the tables `resolution_sets`, `key_sets` and `trimmed_results` (0.64.0, #1387): see "What a run resolved
  to" below. Older binaries ignore the columns and the tables.
- `ledger_posts` (0.27.0, RFC-0007): on a machine that runs against a server's ledger, one row per
  run it posted or has yet to post (`client_run_id` primary key, `server`, the post `body` as
  JSON, `state` `unsynced` or `shared`, `server_run_id`, the last `error`, `attempts`,
  `created_at`, `updated_at`). Since 0.29.0 (#570) the body also carries `bytes_unchecked`, the
  post's base node ids whose changed bytes are not a warning (a `Manual` asset), so a post sent
  later warns as one sent at the end of its run; it is absent when empty and in older rows, and
  never sent to the server. Unlike the tables above it is created the first time a run is
  posted, never by a reader or by `init_db`; a database without it has posted nothing, and
  readers treat that as empty. Since #1357 the body of a post too large for one request (more
  than 2,000 step rows or 1,000,000 bytes of them) has no `steps`: it carries `run`,
  `bytes_unchecked` and `rows`, `{bases, left_out?, parts, through, bytes_changed?}`: the base
  node ids whose step rows are posted, the step ids left out, how many requests the server
  acknowledged, the `materializations.id` of the last step row those carried, and what they
  answered in `bytes_changed`. The step rows are read from `materializations` by the run's id
  when the post is sent. A release that does not know the form (0.63.7 or earlier) fails to read
  such a body and skips the row: after a downgrade the post waits until an upgrade.
- `ledger_parts` (#1357, on a server): `(run_id TEXT, part INTEGER, steps INTEGER, created_at
  TEXT, PRIMARY KEY (run_id, part))`, the requests of a run a client is posting in parts
  (`POST /ledger/runs` with `partial`) that were recorded; `part` is 1 to 1,000,000, or 0 for a
  request that did not say which it is. A row of a run id with no row in `runs` means the run
  is not recorded yet: the last request is checked against the rows and deletes them in the
  transaction that inserts the run, and `GET /assets/{name}` leaves the step rows of such a run
  id out of `recent_runs` and `total_runs`. A post its client never finishes keeps its rows. A
  row of a run that is in `runs` says nothing (a 0.63.7 server recorded the run's last request
  and does not know the table): readers ignore it, and the next request that records a run
  deletes it. Created by `init_db`; a reader of a database without the table (written by
  an earlier release, read as it is) leaves nothing out. Older binaries ignore it.
- `ledger_refreshes` (#1381, on a server): `(run_id TEXT, node_id TEXT, created_at TEXT,
  PRIMARY KEY (run_id, node_id)) WITHOUT ROWID`, the step ids a refresh on another machine
  named (`POST /ledger/refresh`; `run_id` is that machine's run id) until its run is posted.
  A post of that run verified against the store's digest replaces a success the ledger
  holds with another digest for such a step (one recorded after the refresh), where any other
  post leaves the held row; one verified by size alone (an object store) invalidates the held
  row and its own. The rows are deleted in the transaction that records the run. The rows of
  a refresh whose run is never recorded are deleted once they are 30 days old, when the
  server starts, by a refresh request and by a recorded post: a seek of the primary key for
  each refresh held, which is dated by its first row. Created by `init_db`. Older
  binaries ignore it: a server of 0.63.9 or earlier run on the database leaves the rows, and
  they say nothing once their run is recorded.
- `idx_runs_client (client_run_id) WHERE client_run_id IS NOT NULL` (#1357, a partial index on
  `runs`): the run a client's post was recorded as, looked up by every `POST /ledger/runs`,
  which scanned `runs` before. Only posted runs are in it. Opening an older database builds it;
  older binaries ignore it.
- `schedule_state.paused_at` and `schedule_state.paused_until` (INTEGER unix seconds, nullable,
  0.27.0, #435): a schedule paused with `POST /schedule/{id}/pause`; `paused_until` NULL means
  until it is resumed.
- `materializations.components` (TEXT, nullable, 0.29.0, #558): a JSON object with a short digest
  (16 hex digits of SHA-256) of each component of a successful row's run hash (`code`,
  `decorator argument NAME`, `decorator NAME`, `helper FILE:NAME`, `input ID`, `sensor ID`,
  `env NAME`, `kind`), which `barca status` and `--dry-run` compare to say what changed. Never
  part of a cache key. Older rows, failed rows and rows a server's ledger receives from a client
  keep `NULL`, and their nodes report a plain `changed`. From 0.37.1 a row holds only the digests
  that are its own (`input`, `sensor`, `value`, `env`) and names the rest with the key
  `@definition`, a node's definition hash.
- `definition_components (definition_hash, components)` (0.37.1), primary key `definition_hash`: the
  digests of a definition (`code`, `decorator ...`, `helper ...`, `kind`) as a JSON object, once. A
  starting run writes those it lacks. A row whose definition is not there reports a plain
  `changed`. An older binary ignores the table, and reads a newer row as having lost those
  components, so its `changed` lists them until the node next runs; digests decide nothing.
- `materializations.batch_id` (TEXT, nullable, 0.32.0, RFC-0013): the run-local call id
  shared by the keys computed in one batched function call. History groups these rows for
  display; cache lookup and run hashes remain per key. Unbatched and older rows have NULL.
- `materializations.error_phase` (TEXT, nullable, #664): where a failed row's step failed, as its
  worker reported it: `load_inputs`, `user_code`, `split_output`, `write_output` or `sink`. Only
  `user_code` is the step's own code; for the others `error_traceback` keeps barca's frames.
  Success rows, failures without a worker report (a worker that died, a step barca failed
  without running it) and older rows have NULL. Not sent to a server's ledger.
- `schedule_failures (node_id, failures, failed_nodes, mark)` (0.28.0, RFC-0008 rule 9), primary
  key `node_id`: the consecutive failed ticks of one scheduled node, the nodes that failed in the
  last counted tick (a JSON array), and the highest `materializations.id` when it was counted. A
  scheduled node with no failures has no row. Older binaries ignore the table.
- Partial indexes on `materializations` (0.29.3), each holding only a few rows, so reads that
  used to scan the table are index lookups: `idx_mat_changed (node_id) WHERE bytes_changed = 1`
  (a node's last change in bytes for the same run hash, `barca status`), `idx_mat_attempts
  (run_id, attempts) WHERE attempts IS NULL OR attempts != 1` (a run's attempt count, `barca
  history`: the run's rows counted by `idx_mat_run`, corrected by these) and `idx_mat_evicted
  (artifact_path) WHERE evicted_at IS NOT NULL` (the results the cache size limit deleted, every
  dry run), and, added after 0.34.0, `idx_mat_failed (run_id, id) WHERE status = 'failed'`
  (a run's first failed step, for every run `GET /runs` and `barca history` list; without it
  that read every row of each run). Opening an older database builds them, a few seconds for
  400k rows and about ten for 3M; older binaries ignore them. A node's partition-key rows (`<node>[...]`) are read as the range `node_id >=
  '<node>[' AND node_id < '<node>\'` of `idx_mat_node_run`.
- `idx_mat_run_node (run_id, node_id)` (added after 0.42.0, a full index): one node's rows in one
  run, which `GET /state` totals for each node's newest run, as two seeks (the node's own row,
  then its keys' range). With `idx_mat_run` alone that read every row of the run once per node.
  Opening an older database builds it, under half a second for 470k rows; older binaries ignore
  it.
- `idx_runs_started (started_at, triggered_by, status)` and `idx_runs_trigger (triggered_by, id)`
  (0.44.0, #991, full indexes on `runs`). The first answers the activity of `GET /runs` and
  `barca history --activity` (the runs started in the last 24 hours, counted by hour, status and
  trigger) as one range of the index, never the table: its cost is the runs of the window, not
  the history's length. The second answers `GET /runs?triggered_by=` (the run list without the
  schedule's runs) and its count. Opening an older database builds them, well under a second
  for 100k runs; older binaries ignore them.
- `idx_runs_search (target, job, run_id)` (0.44.0, #969, a full index on `runs`). A text search
  of the run list (`GET /runs?search=`, `barca history --search`) matches a substring, which no
  index can seek; it scans this one, which holds the three columns it reads, instead of the
  table, whose rows hold each run's stored outcome (about 50 ms against 250 ms for 500k runs).
  The other filters of the run list need nothing new: a status reads `idx_runs_status`, a
  trigger kept or left out `idx_runs_trigger`, and a window of start times `idx_runs_started`.
  Opening an older database builds it, about two seconds for 500k runs; older binaries ignore
  it.
- `materializations.rows` (INTEGER, nullable, 0.43, #925): the rows a successful tabular result
  holds, as its worker counted them (an in-memory frame's length, or the row count in a written
  parquet file's footer). NULL when not counted, on failed rows, on older rows and on rows a
  server's ledger received from a client. Read by `barca status`, `barca history RUN_ID`,
  `barca stats`, `barca sql` and the server's data-health signals; never part of a cache key.
  Older binaries ignore it. With it, the partial index `idx_mat_empty (node_id, id) WHERE rows = 0
  AND status = 'success'`: `barca status` counts a partitioned node's keys whose latest success is
  empty from these rows, a probe each. Opening an older database adds both; the index is empty
  until a result is counted.
- `idx_mat_node_rest (node_id, id) WHERE status != 'success' OR artifact_path IS NULL` (#1009, a
  partial index): the rows of a node that `idx_mat_node_latest` leaves out, failures and
  successes without an artifact path (a ledger post's). With the two, a node's newest row and
  newest success are a few seeks (`db::step_histories`, read at every phase boundary of a run
  to say why its steps ran), not a read of its history. Opening an older database builds it,
  about 80 ms for 300k rows; older binaries ignore it.
- `materializations.sink_seconds` (REAL, nullable, 0.45, #1004): the seconds a successful step
  spent writing its `@sink`s, after its own duration (`elapsed_seconds`, which excludes them) was
  taken. Each sink's own time is `seconds` in that row's `sinks_json`. NULL for a step without
  sinks, on failed rows and on older rows. Read by `barca history RUN_ID` and `GET /runs/{run_id}`;
  never part of a cache key. Opening an older database adds it; older binaries ignore it.
- `run_queue (run_id, seq, state, spec, queued_at)` (0.29.4), primary key `run_id`: the runs
  `barca serve` accepted and has not finished recording, in the order `seq`. `state` is `queued`,
  `running`, or `draining` (0.31.0: in flight when the server was told to stop); `spec` is the server's description of the run (JSON: command, targets, nodes,
  files, cache policy, trigger, partition selection, freshness rules, accepted time);
  `queued_at` is RFC 3339 UTC. A run leaves the table when it has recorded its outcome. A server
  that starts resumes the `queued` rows in order and records a `running` row (its server was
  killed) as interrupted; a `draining` row (its server was killed during its drain) is put back
  in the queue once, counted in `spec.kill_requeues`, and interrupted the next time. Older
  binaries read `draining` as `queued`. Only `barca serve` writes it; readers of a database without it find the
  queue empty, and older binaries ignore it.
  Admission now commits a `runs` row with status `pending` in the same transaction as its
  queue entry. The pending row has no execution owner or finish time; `started_at` is the
  acceptance time until execution replaces it with its start. Starting claims that same row,
  and pre-execution cancellation or refusal records a terminal outcome there. Requeueing
  archives execution evidence and restores a pending row under the original request id;
  requeueing an already-pending request creates no attempt. History filters, counts and
  activity therefore include accepted work even without a running server.
- `schedule_ticks (schedule_id, scheduled_at, action, skipped_for, run_id, started_at,
  finished_at, run_status, queue_wait_seconds, rebuilt, up_to_date, failed, not_reached,
  targets)` (0.44.0, #960, [health](../behavior/health.md), "What a tick records"), primary key
  `(schedule_id, scheduled_at)`, `WITHOUT ROWID`: what the scheduler of `barca serve` decided
  for each due tick of a scheduled node. `scheduled_at` is the slot (INTEGER unix seconds);
  `action` is `fired`, `paused`, `skipped` or `failing`; `skipped_for` the run in flight of a
  skipped tick; `run_id` the run a fired tick started. The run adds `started_at` and
  `finished_at` (REAL unix seconds), `queue_wait_seconds` (REAL, from `run_queue.queued_at` to
  its start), `run_status` (as `runs.status`) and, at its end, how many of the tick's targets
  were `rebuilt`, `up_to_date`, `failed` and `not_reached` (INTEGER) with `targets`, a JSON
  array of `[node id, outcome]`. Every column after `action` is NULL until its event. The
  writers bound it: per schedule the newest 1,000 rows and none older than 14 days, and
  `targets` only on the newest 20 fired rows of a schedule (NULL on older ones, whose counts
  stay). It has no index beyond its key. It is evidence, never read by a run: a database
  without it has no ticks, a plain CLI run and a `--read-only` server never write it, and
  older binaries ignore it.
- `server_state (key, value)` (0.29.4), primary key `key`: settings `barca serve` keeps across
  restarts. `queue_paused_at` (unix seconds) is present while the run queue is paused.
- `sink_publications (node_id, sink, run_hash, host, run_id, published_at)` (0.34.0, #662),
  primary key `(node_id, sink)`: the publication hash (step run hash and destination settings) each sink of a step
  (`<node>` or `<node>[<key>]`) holds, the host and run that wrote it, and when (UTC text in
  SQLite's `datetime('now')` format). A cache hit under another publication hash rechecks the sink
  ([artifact-formats.md](artifact-formats.md), "Sink publication"). A database without it reads
  as having no rows, so eligible publications are checked again. Older
  binaries ignore the table. From 0.48.0 (#1006) a `run_hash` of `''` records a sink that is
  owed: it was not published, matches no result, and is published by the next run that reaches
  its step. An entry of `sinks_json` has `status` `ok`, `owed` (with `error`) or, on a row of a
  run that ended before its publisher answered, `prepared`; a row with a `prepared` or `owed`
  entry does not stand in for a missing record.
  With the run's sinks redirected (0.64.0, #1389, experimental) the `sink` of a row is the
  redirected path, and an entry of `sinks_json` carries `redirected_from`, the declared path;
  a row with such an entry does not stand in for a declared path's missing record. A step
  computed with sinks off or redirected records each declared path as owed.
- `runs.sinks_mode` (TEXT, nullable, 0.64.0, #1389, experimental): `off` or `local:<absolute
  directory>` on a run that wrote no `@sink` at its declared destination; NULL on a run that
  wrote them as declared, on a run recorded without executing and on older rows. Additive
  column; older binaries ignore it. Read by `barca history` as `sinks_mode` `{mode, dir}`.
- `asset_pins (node_id, run_hash, pinned_at, pinned_by, reason)` (0.41.0, `barca docs pins`),
  primary key `node_id`: an asset held at the successful materialization with `run_hash`.
  `pinned_at` is RFC 3339 UTC; `pinned_by` (`user@host` or `token:<name>`) and `reason` are
  nullable. Every run reads a pinned asset as that materialization and never computes it; the
  cache size limit never evicts it. Writing or removing a row clears `freshness_proofs`. A
  database without the table has no pins; older binaries ignore it (and so do not honor pins).
- `asset_uploads (node_id, run_hash, uploaded_at, uploaded_by, file_name, reason)` (0.41.0,
  `barca pin --from-file`, `barca docs pins`), primary key `(node_id, run_hash)`: the successful
  `materializations` row of `node_id` with `run_hash` holds data an operator supplied, not a
  computation. That row has `run_id` NULL, `elapsed_seconds` 0 and the artifact the upload wrote
  at `{artifacts}/{safe_node_id}/{run_hash}{ext}`; `run_hash` is the SHA-256 of
  `barca-upload\0` followed by the file's bytes. `uploaded_at` is RFC 3339 UTC; `uploaded_by`,
  `file_name` (the base name supplied) and `reason` are nullable. A database without the table
  has no uploads; older binaries ignore it and read the row as an ordinary materialization.
- `asset_pauses (node_id, paused_at, via)` (0.41.0, `barca docs incidents`), primary key
  `node_id`: a node an operator paused. `paused_at` is unix seconds; `via` is the target the pause
  named (the node, the node a `--downstream` pause started from, or a file); a pause that names an
already paused node replaces it, and a `--downstream` resume lifts only the rows below its target
whose `via` names it. A scheduled tick does
  not compute a paused node. A database without the table has no pauses; older binaries ignore it.
- `logs.stream` (`stdout` / `stderr`) and `logs.ts` (RFC 3339 UTC, milliseconds), both TEXT,
  nullable (0.29.2): which stream a recorded line came from and when it arrived. Lines recorded
  before keep `NULL` in both and read as stdout with no time (`barca logs --stream stdout`
  includes them).

Conformance: `a_format_1_database_from_before_bytes_changed_gains_it_in_place` and
`a_format_1_database_from_0_24_3_gains_everything_added_since` and
`a_format_1_database_from_before_an_added_column_gets_it_and_keeps_its_rows` in `db/schema/ddl.rs`,
`the_table_list_is_exactly_the_schema_init_db_creates` in `state_validate.rs`, the job history
tests in `crates/barca-run/src/telemetry/history.rs`, and
`python/tests/test_upgrade_format1_columns.py`, and `python/tests/test_metadata_compat.py`, which
opens a database written by a release of every minor from 0.20 (legacy format 0) to the newest
(committed fixtures, rebuilt by `scripts/make-metadata-fixtures.py`) with `barca serve
--read-only`, `history`, `logs`, `status`, a cached `get` and `barca serve`.

## Packed results in `artifact_path` (#1218)

From 0.57 `materializations.artifact_path` may hold a place in a pack file,
`<pack file>#<offset>+<length><ext>` (`artifact-formats.md`, "Pack files"), where it held a
file's path, unless `[cache] pack_small` is turned off (it is on by default from 0.59, and was
off by default in 0.57 and 0.58). No column,
index or format version changed, so there is no migration: `barca gc` rewrites the value of a
row whose result it packs, and of every row that recorded the same file up to the newest it
read. A barca older than 0.57 opens the database as before and takes such a value for the path
of a file that is missing: it computes the result again when something needs it
(`artifact_missing`); its `barca gc` counts the pack files as `unreferenced` and deletes them
only when it evicts leftovers (over its limit, or `--max-size off`; seen with 0.56.0). A
database in which nothing was packed (packing turned off, an environment with a store or a
server, or no `barca gc` and no asset past 1,000 small results) has no such value.

### `mirror_packs`: packed local copies with a store (0.60)

In an environment with an artifact store `artifact_path` is the result's object in the store
and is **not** rewritten when the local copy is packed. The additive format-1 table
`mirror_packs` (in `ADDED_TABLES`; `crates/barca-db/src/db/mirror_packs.rs`) records where this
machine keeps the packed copy:

| Column | |
| --- | --- |
| `store_path TEXT PRIMARY KEY` | the store location the result's rows record |
| `place TEXT NOT NULL` | `<asset>/packs/<id>.pack#<offset>+<length><ext>`, relative to the environment's local artifact directory; never absolute, never with a `..` segment |
| `sha256 TEXT NOT NULL` | of the bytes at `place`, checked when they were copied |
| `through INTEGER NOT NULL DEFAULT 0` | the newest `materializations.id` at `store_path` when they were copied; a row recorded later is the result computed again, whose new file is not the packed copy |

`WITHOUT ROWID`, no other index. The table describes one machine's disk, like `evicted_at` and
`last_read_at`: it travels in a metadata backup, and a row is used only when its pack is under
the reading environment's own artifact directory, holds the range, and `sha256` equals the
`output_hash` of the row being read (`artifact-formats.md`, "Packed local copies with a
store"). Marking a result evicted deletes its row here; `barca gc` deletes the rows no live
result reads, those whose `place` is not a relative path, and those whose pack file is not
there. A database without the table (written by an earlier release and not opened for writing
since, opened read-only, a copy being validated) reads as having no packed copy. A barca older
than 0.60 ignores the table: it finds no file for a packed copy and fetches the result from the
store; its `barca gc` treats the packs as leftovers.

## Cache size limit columns (RFC-0012)

Materializations carry `evicted_at TEXT` and `last_read_at TEXT`, additive format-1 columns, and
the index `idx_mat_path` on `artifact_path`. `evicted_at` records when this machine deleted the
artifact file to stay under `[cache] max_size` (NULL while the file is kept); `last_read_at`
records when a step, `barca get` or `barca sql` last read the result. Both describe this
machine's disk: they are not in `STEP_COLUMNS` (a backup need not have them), and
schema validation treats them as nullable columns an older barca may lack. Rows are never deleted
by eviction.

## Bounded size

The database keeps to its own share of `[cache] max_size`, a tenth up to 1 GiB (`barca docs disk`,
"The metadata database"; `crates/barca-db/src/metadata_size.rs`). Past it, in order: `components`
of superseded rows and oversized older ones become `NULL`, `runs.outcome_json` becomes `NULL` but
for the last 100 runs, rows older than their node's latest success whose artifact is evicted or
which have none are deleted, and all but the last 1000 runs are deleted with their logs. A row
naming a file on disk, a node's latest success and later rows, and a node's newest `bytes_changed`
row stay. A `materializations.run_id` can therefore name a run that is gone, and a run's rows can be
gone while its `runs` row stays. Nothing a cache decision needs is lost: a deleted row costs a
recompute. Inside `barca serve` a trim pass (the check after a run, the minute checkpoint) works to the used size (the file less its free pages), without `VACUUM` or a checkpoint
under the lock; the file keeps its length. It deletes old results and old runs only when no run is
`running` or queued (any owner); otherwise it says `live_run`. It waits at most 250 ms for each
lock and stops with `busy`. `VACUUM`, the only way the file shrinks, runs only under `barca gc`
(no budget), with no run alive. `disk_usage.metadata_trim` reports `busy`, `needs_gc`,
`live_run`, `nothing_eligible`, `vacuum_deferred` or null. A CLI command trims as before. A pass that freed nothing backs off from 1 to 30
minutes. Eviction counts the database and its log as at most this share, so a large file never evicts
artifacts that fit. Connections set `journal_size_limit` to 64 MiB, so a checkpoint hands back a large log.
Conformance: the tests in `metadata_size/tests.rs`.

A version-1 database written by an earlier release that lacks an additive column or index of
this release (these, or `bytes_changed`) gains them when it is opened for writing
(`db::init_schema`): the missing columns and indexes are added and the schema validated in one
transaction, rolled back on error, with every row preserved and the version left at 1. A
database that already has them is only read. Conformance: the schema tests in
`crates/barca-store/src/gc/tests.rs` and `db/schema/ddl.rs`.

## Task skip history (#811)

Format 1 adds nullable `materializations.skip_reason` and `schedule_ticks.skipped` columns.
Read-only readers accept older databases without them; the writer adds them idempotently.
A `materializations` row with `status = skipped` records an executed task attempt, with
no run hash, output, artifact or observation. Cache/current-success queries must continue
requiring `status = success`. Such history is not a produced materialization. Tick counts
retain skipped outcomes after the bounded per-target list is trimmed.
## Requeued execution evidence

Format 1 adds nullable `runs.parent_run_id`, `runs.run_attempt` and `runs.stop_reason`,
indexed by `(parent_run_id, run_attempt)`. On requeue, one transaction moves the stopped
execution's existing run row, logs and materializations to a linked attempt ID and marks the
original queue entry queued. Updating the existing row preserves every diagnostic column,
including outcome, plan reasons, cancellation and worker diagnostics. Materialization
hashes and creation times do not change. Complete spool lines are persisted before reuse.
Repeated recovery without a new run row creates no extra attempt.

The queue retains the original run ID, ordering and acceptance timestamp. Each subsequent
execution records fresh results under that original ID. Archived executions are excluded
from logical run lists, activity and schedule counts. History retention selects logical
parents; deleting a parent removes its archived run rows and logs together. Ordinary cache
retention still applies to materializations. Older snapshots without these columns read as
having no archived attempts. Startup uses predecessor queue ownership to finish running
records without depending on host/PID liveness, preserving the existing killed-drain retry
limit. Conformance: run_queue tests, queue_routes tests, and `test_serve_queue.py` restart and
local follower cases.

Successful materialization `created_at` values written by step persistence include fractional
seconds (`YYYY-MM-DD HH:MM:SS.nnnnnnnnn`, UTC) to distinguish refresh acceptance within a
second. Readers accept legacy whole-second values too. No column or schema migration is needed.

## Last writer version

`metadata_info (key TEXT PRIMARY KEY, value TEXT NOT NULL)` is an additive format-1 table.
`last_writer_version` records the barca package version of the last metadata write, including
schema initialization/migration. Connection-local triggers update it with successful row
writes, in the same transaction, including when a server keeps its connection open. Reads
leave it untouched. Preexisting databases gain the table at the next schema initialization.
Older releases that predate this feature cannot update the marker.

Opening metadata last written by a newer semantic version prints a stderr warning naming
both versions. This is advisory; schema compatibility still decides admission. The warning
is deduplicated within a process. Missing or unrecognized writer versions do not block access.
Conformance: `python/tests/test_version_warnings.py` and the writer transaction tests in
`crates/barca-db/src/db/schema/writer.rs`.
## Worker-fatal diagnostics

Format 1 adds nullable `runs.worker_failures` JSON through the additive column migration.
It records each affected step's original error, its terminal retry error if any, and whether
it recovered. The terminal ledger writes it in the same transaction as the run outcome.
It is independent of successful materializations; no failure is fabricated for a recovered
step. Old databases and runs read as no recorded diagnostic. Run-history deletion removes it
with the run, and backup/restore includes it as ordinary metadata.

Worker-fatal diagnostics retain at most 64 affected steps per run and 8 KiB per error,
with a `[barca] diagnostic truncated` marker when error text is shortened. The list is
not exhaustive at its limit; ordinary step outcomes still report independent failures.

## Refresh invalidation

Format 1 adds nullable `materializations.refresh_invalidated_by` (TEXT), the run that first
superseded a pre-acceptance successful row. Ordinary cache lookups exclude non-null rows. Ledger posts may replace them, while
retaining the previous digest for non-determinism diagnostics. Historical inspection and explicit pins retain
access to the rows. A refresh of this machine's own database (a local run, a run a server
queued) marks, in one transaction, only the selected identities with `created_at` before
the refresh's original acceptance time, normalizing legacy whole-second timestamps; retries
leave later successes eligible. A refresh another machine asks a server for
(`POST /ledger/refresh`) marks every success held for the selected identities, whenever it
was recorded, except the rows of the refreshing run itself, and a row recorded between that
and the refreshing run's post is marked by the post that replaces it, or, when the store
gave no digest to verify that post with, together with that post's own row
(`ledger_refreshes`, #1381). The marker is independent of run retention and survives
backup/restore. Older snapshots gain the nullable column through additive migration.
Conformance: `refresh_invalidations_survive_reopen_and_agree_across_lookup_paths` and
`python/tests/test_refresh_failure_retry.py`.

## What a run resolved to (#1387)

A cache hit writes no row of `materializations`, and a node a freshness proof covers is not
expanded into keys, so a run cannot afford a row or a lookup per cached key. What a run
records instead lets a reader join the answer at read time (`barca history RUN_ID --keys`
and `barca.resolutions` in `barca sql`, both through `barca_analysis::resolutions`). The reader's rule: it answers with a row only when that row
is the one the run used, and otherwise that the result is not known.

- `runs.resolved_from` (INTEGER, nullable): the highest `materializations.id` when the run
  opened. A step the run did not write a row for resolved to the newest successful result of
  that step with an id at or below it, unless the set below names another.
- `runs.resolution_set` (TEXT, nullable): the `digest` of a row of
  `resolution_sets(digest TEXT PRIMARY KEY, body TEXT NOT NULL)`. `digest` is the SHA-256 of
  `body`; a body is written once for all the runs that have it. `body` is JSON,
  `{"v": 1, "nodes": {"<node id>": {"keys": N, "members": "<name>", "listed": [...],
  "selected": {...}}}}`:
  - `keys`: the number of keys of a partitioned node the run took whole, and `members` the
    `name` of the row of `key_sets` that lists them. `members` is absent when the run could
    not tell which keys the node had; a reader then takes them from the results recorded up
    to the run, checks their number against `keys` and marks every key it lists when the two
    differ.
  - `listed`: the keys (the text between the brackets of a step id) of a partitioned node the
    run decided without a proof of the whole (a `--partition` selection, a refresh).
  - `selected`: a key (the empty string for an unpartitioned node) to the result it resolved
    to, for the keys that resolved to something other than their step's newest successful
    result at `resolved_from`. The value is `<run hash>`: the newest successful result of
    the step at that run hash with an id at or below `resolved_from` (never one above it: a
    later refresh computes the same run hash again); or `<run hash>@<id>`: the row of
    `materializations` with that id, for a result another run wrote while this one ran. A
    reader that does not find the row answers that the result is not known.
  - An unpartitioned node has none of `keys`, `members` and `listed`. A reader refuses a `v`
    it does not know.
- `key_sets(name TEXT PRIMARY KEY, body TEXT NOT NULL)`: the keys of a partitioned node,
  `{"v": 1, "keys": [...]}`, sorted, each the text between the brackets of a step id. A row is
  written once for every node and run that had the same keys. `name` identifies the keys and
  is computed without reading them: `keys:<SHA-256>` over the keys in the order the run holds
  them (the node's declared keys, or the keys it decided), or
  `source:<membership hash>:<dimension>` for the keys of a partition source's output. A warm
  run names the key set of each of its nodes and writes nothing: a body in `resolution_sets`
  that is already stored has its key sets stored.
- Both columns are written in the transaction that records the run's terminal row, and only
  for a run that ended `success` or `skipped` and was not decided against a server's ledger.
  They are `NULL` on every other run and on older rows.
- A row of `materializations` with the run's `run_id` is a step the run computed (or failed,
  or skipped): it takes precedence over the two rules above.
- A result a refresh set aside (`refresh_invalidated_by`) counts as readable by a run when the
  run named there started after it (`runs.id`), and as not readable when the run named there
  started before it and had ended (`finished_at`, to the second) before it started. When the
  run named there started before it and had not ended by then, or is not on record, the rows
  do not say whether the result was set aside before the run read it: a step whose newest
  result at or below `resolved_from` is such a row is not known.
- `trimmed_results(node_id TEXT PRIMARY KEY, through INTEGER NOT NULL)`: before the metadata
  trim deletes successful results ("Bounded size", step 3), it writes, per step id, the
  highest id it deletes that is at or below the newest `resolved_from` on record. A reader
  that would answer "the newest result at `resolved_from`" with a row older than `through`
  answers that the result is not known instead; that covers a result the run computed itself
  and the trim deleted. A result named in `selected` is read without the note: results of one
  step at one run hash are one file, and the trim deletes a result only once its file is
  gone. At most one row per step id. A row is deleted when no run has a `resolution_set`,
  and once every such run's `resolved_from` is at or above a newer successful result of the
  step that no refresh set aside: each of those runs then reads that result or a newer one.
- The trim clears both columns with `outcome_json` (step 2: every run but the last 100), and
  there and after it deletes runs (step 4) deletes the `resolution_sets` rows no run names,
  the `key_sets` rows no remaining body names, and the `trimmed_results` rows as above.

Not covered: a trim by a binary older than 0.64.0 writes no `trimmed_results` row, so a reader
of a newer run on a database such a binary trimmed afterwards can answer with an older result
of a step. A result another run wrote while a run ran, and that the run took from the cache,
is recorded as the newest result at its run hash when the run ended: if a third run computed
that run hash again in between, the later row is the one named.
