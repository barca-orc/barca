//! Database operations on `.barca/metadata.db`. This file holds what every family shares:
//! the process-wide guard and the cross-process lock ([`db_guard`], [`lock_db`]), opening a
//! connection ([`open_conn`]) and waiting on SQLite's own locks, the database files this
//! process keeps open ([`held_file`]), checkpoints, prepared statements and transactions. Each
//! table family is a submodule ([`schema`] opens and migrates; [`runs`], [`run_steps`],
//! [`run_liveness`], [`logs`], [`materializations`], [`cache_reader`], [`history`], [`stats`],
//! [`partition_keys`], [`schedule`], [`cost_estimates`], [`snapshots`], ...) whose public items
//! are re-exported here, so callers name them `db::X`.
//!
//! All functions are `async` and run on whatever runtime the caller provides —
//! this crate never constructs a runtime of its own.

use barca_model::BarcaError;
use libsql::Builder;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{Mutex, MutexGuard};

/// The index hint every lookup of a node's materializations by run hash carries: Turso
/// otherwise intersects the node and run indexes, scanning the run for each partition. A macro
/// so it concatenates into SQL literals (`concat!`); [`BY_NODE_RUN`] is the same text for
/// `format!`.
macro_rules! by_node_run {
    () => {
        "INDEXED BY idx_mat_node_run"
    };
}
pub const BY_NODE_RUN: &str = by_node_run!();

// The metadata write boundary: every INSERT, UPDATE, DELETE or REPLACE of the database is in
// this directory (one file per table family); `recording.rs` drives the recording ones. The
// boundary test is barca-service's `write_boundary_tests.rs` (it scans every crate).
mod asset_pauses;
mod cache_reader;
pub mod cost_estimates;
mod failure;
pub mod freshness_proofs;
mod history;
pub(crate) mod ledger_parts;
pub mod ledger_posts;
pub(crate) mod ledger_refreshes;
mod logs;
pub mod materializations;
pub mod mirror_packs;
pub mod notifications;
mod online_backup;
pub mod packs;
mod page_copy;
mod partition_keys;
pub(crate) mod pins;
mod read_activity;
pub mod resolutions;
mod run_filter;
mod run_liveness;
pub mod run_queue;
mod run_steps;
pub mod runs;
mod schedule;
pub mod schema;
pub(crate) mod sink_publications;
mod snapshots;
mod wal;
mod wal_pages;
pub use page_copy::{
    BackupSource, ChangedBackup, PageCopyBase, copy_changed_backup, release_backup_leases,
    rollover_backup,
};
pub use wal::{WAL_THRESHOLD_BYTES, WalCheckpoint, maintain_wal};
mod stats;
mod ticks;
pub(crate) mod uploads;

// Every family's items keep their `db::X` path. The private `use`s are `pub(super)` helpers one
// family calls in another; each family file starts with `use super::*`.
pub(crate) use asset_pauses::CREATE as CREATE_ASSET_PAUSES;
pub use asset_pauses::{AssetPause, get_asset_pauses, pause_assets, resume_assets};
pub use cache_reader::{CacheReader, READ_STAMP_REFRESH};
pub use cost_estimates::cost_estimates_for;
use cost_estimates::cost_estimates_on;
pub use failure::{FailureFacts, LastSuccess, SourceLine, failure_facts, raised_at};
#[doc(hidden)]
pub use history::MaterializationRecord;
pub use history::changed_bytes_in_run;
use history::query_i64;
pub use history::{
    BytesChange, NodeAge, NodeAgesIndex, RowChange, RowFacts, RunTotals, node_ages, rows_changed,
};
pub use history::{NodeHistory, node_histories};
pub use logs::{LogEntry, get_logs};
pub use logs::{append_logs, insert_logs};
pub use materializations::persist_outputs;
use materializations::record_definitions;
pub use materializations::{
    DEFINITION_KEY, StepHistory, SuccessRow, adopt_store_digests, any_key_succeeded,
    components_of_rows, confirmed_object, definition_components, evicted_among, evicted_among_on,
    key_range, last_success_components, latest_success, latest_success_id,
    partition_artifacts_for_config, step_histories, touch_read, touch_read_in, touch_read_on,
};
pub use materializations::{last_output_hashes, output_hash_bases, output_hashes_for};
pub use materializations::{max_materialization_id, succeeded_since};
pub use partition_keys::FailedKeys;
pub use partition_keys::{
    KeyAttempt, LatestAttempt, PartitionErrorGroup, PartitionKeyRow, PartitionKeys,
    PartitionKeysFilter, error_shape, key_attempts, latest_attempts, partition_keys,
};
pub use partition_keys::{empty_partition_keys, failed_partition_keys};
pub use pins::{
    AssetPin, Upload, UploadedArtifact, Version, clear_pin, get_pins, get_versions, record_upload,
    set_pin,
};
pub use pins::{pins_on, success_at, success_row_at, visit_pins};
pub use run_liveness::{AliveRun, alive_running_runs, alive_running_runs_in};
use run_liveness::{interrupted_runs, mark_interrupted_runs};
pub use run_liveness::{live_runs, running_run_ids, runs_alive_here};
#[doc(hidden)]
pub use run_steps::worker_exit;
pub use run_steps::{
    RUN_STEPS_LIMIT, RunNodeSummary, RunStep, StepRow, StepsPage, attach_trace_ids,
    get_run_steps_page, get_run_steps_window, get_run_traced, read_step_rows, run_node_summaries,
    task_skip_reason,
};
pub use run_steps::{get_run_steps, run_has_step};
#[cfg(test)]
pub(crate) use runs::create_run_with;
pub use runs::{
    ActivityDuration, ActivityFailure, ActivityRow, NewRun, RunActivityFacts, RunFilter, RunRecord,
    count_runs, count_runs_filtered, create_run, encode_files, finish_evaluation_run, finish_run,
    generate_run_id, get_recent_runs, get_run, get_run_outcome, get_run_scope, get_runs_filtered,
    reconcile_run, record_cached_run, record_unstarted_run, replace_run_outcome, run_activity,
    run_artifact, set_cancellation, set_plan_reasons, set_run_outcome,
};
pub use runs::{RunFailure, StartedRun, split_exception, start_run};
pub use schedule::{
    SCHEDULED_RUNS_WINDOW, ScheduleFailures, SchedulePause, ScheduledRun, advance_schedule_cursor,
    clamp_schedule_cursors, get_schedule_failures, get_schedule_pauses, get_schedule_state,
    scheduled_runs, set_schedule_failures, set_schedule_pause, upsert_schedule_state,
};
use schema::{has_column, has_index, initialized};
pub use schema::{init_db, init_db_as, probe_metadata};
pub use schema::{init_locked, init_schema};
pub use snapshots::{BackupCopy, clear_backup_staging, copy_for_backup, copy_for_backup_tracked};
pub use snapshots::{DbSnapshot, ReadView};
pub use stats::{AssetRunEntry, AssetStats, get_asset_stats, recent_durations};
use stats::{IN_LIST_CHUNK, KEY_ROWS, avg_elapsed_on, partitioned_avg_elapsed_on};
pub(crate) use ticks::CREATE as CREATE_SCHEDULE_TICKS;
pub use ticks::{
    LatestTicks, NewTick, NodeTickOutcome, TICK_MAX_AGE_SECONDS, TICKS_PER_SCHEDULE,
    TICKS_WITH_TARGETS, TickCounts, TickDecision, TickRecord, TickTargetOutcome, TickTimings,
    latest_ticks, newest_decided, recent_ticks, record_tick, record_tick_finished, record_tick_on,
    record_tick_started, tick_outcomes_for_node, tick_timings, ticks_for_schedule, trim_ticks,
};

/// Process-wide serialization of `metadata.db` operations. The server can run
/// multiple pipelines in parallel (they execute Python concurrently), but their
/// brief reads/writes to the shared SQLite file must not overlap. Every DB
/// helper — and the inline cache-check/persist ops in `execution::execute` — holds
/// this guard for the duration of its (short) database work, so runs never race
/// on the file without depending on WAL support. A one-shot CLI run leaves it
/// uncontended.
///
/// Each open also holds a short cross-process lock ([`acquire_file_lock`]). It
/// serializes the read/write operation with snapshots, restores and other Barca processes.
/// libSQL uses SQLite WAL; no database lock is held across Python execution.
///
/// Known limit: this serializes every DB op and each helper opens a fresh
/// connection, which becomes the contention point under many concurrent daemon
/// runs. The Engine extraction (#80) replaces this with a single owner holding
/// a persistent connection.
static DB_LOCK: Mutex<()> = Mutex::const_new(());

/// Prepare `sql` once for a loop that runs it per row. The driver parses and plans the SQL of every
/// `Connection::execute` again, which dominated recording thousands of rows (#460); a prepared
/// statement is parsed once and rebound for each row. Every per-row write statement goes
/// through here, so tests can count preparations ([`prepares`]).
pub async fn prepare(conn: &libsql::Connection, sql: &str) -> Result<Prepared, libsql::Error> {
    PREPARES.with(|n| n.set(n.get() + 1));
    conn.prepare(sql).await.map(Prepared)
}

/// A reusable statement always starts from its initial state. Keep this driver detail
/// here: libSQL leaves a completed statement at SQLITE_DONE until it is reset.
pub struct Prepared(libsql::Statement);
impl Prepared {
    pub(crate) async fn execute(
        &mut self,
        params: impl libsql::params::IntoParams,
    ) -> Result<u64, libsql::Error> {
        self.0.reset();
        self.0.execute(params).await.map(|n| n as u64)
    }
    pub async fn query(
        &mut self,
        params: impl libsql::params::IntoParams,
    ) -> Result<libsql::Rows, libsql::Error> {
        self.0.reset();
        self.0.query(params).await
    }
}

/// Run `body` in a transaction on `conn`: `begin` (`BEGIN` or `BEGIN IMMEDIATE`), then `COMMIT`
/// when `body` succeeds, `ROLLBACK` when it or the commit fails. `body` is not polled before the
/// transaction has begun. Errors name `what`: `failed to begin {what}`, `failed to commit {what}`,
/// and a failed rollback is added to the error that caused it (`{error}; {what} rollback
/// failed`). A best-effort caller ignores the result.
pub async fn with_tx<T>(
    conn: &libsql::Connection,
    begin: &str,
    what: &str,
    body: impl std::future::Future<Output = Result<T, BarcaError>>,
) -> Result<T, BarcaError> {
    conn.execute(begin, ())
        .await
        .map_err(|e| BarcaError::Db(format!("failed to begin {what}: {e}")))?;
    let result = match body.await {
        Ok(value) => conn
            .execute("COMMIT", ())
            .await
            .map(|_| value)
            .map_err(|e| BarcaError::Db(format!("failed to commit {what}: {e}"))),
        Err(error) => Err(error),
    };
    if let Err(error) = result {
        conn.execute("ROLLBACK", ())
            .await
            .map_err(|e| BarcaError::Db(format!("{error}; {what} rollback failed: {e}")))?;
        return Err(error);
    }
    result
}

thread_local! {
    static PREPARES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many statements [`prepare`] has prepared on this thread. Tests run on a current-thread
/// runtime, so this counts only their own writes. Always compiled (one thread-local add per
/// prepared statement): barca-service's tests count too, and a dependency's `cfg(test)` does not
/// reach them.
#[doc(hidden)]
pub fn prepares() -> u64 {
    PREPARES.with(std::cell::Cell::get)
}

/// Acquire the process-wide DB lock. Hold the returned guard only across a
/// single database operation; never across Python execution.
pub async fn db_guard() -> MutexGuard<'static, ()> {
    process_lock().lock().await
}

thread_local! {
    static OWN_LOCK: std::cell::Cell<Option<&'static Mutex<()>>> =
        const { std::cell::Cell::new(None) };
}

/// For tests: give the calling thread what a process has one of, so the test on it is alone as
/// it is in a process of its own. `cargo test` runs a crate's tests as the threads of one
/// process, each on its own database, and without this they share two things a real process
/// keeps for its one database:
///
/// - [`db_guard`]. A step that gives up when the lock is not free within a fraction of a
///   second (a server's trim pass, a live scheduler step) gave up because another test's
///   operation held it.
/// - the kept connections. [`close_connections`], which every `gc` walk calls, closed the
///   connections of every other test too, folding their logs into their main files while they
///   measured or compared them.
///
/// From here on the thread's [`db_guard`] is a lock of its own, the connections it opens are
/// its own, and its [`close_connections`] closes those and no others. A test on a
/// current-thread runtime runs its tasks on its own thread, so they share the lock as a
/// process's tasks do. Under a multi-threaded runtime this does nothing: the test's tasks run
/// on worker threads, which would not share the thread's lock with it. A thread the test starts
/// is not covered either, and the cross-process lock still takes turns between it and the test.
/// Always compiled (one thread-local read per operation), like [`prepares`]: the tests of the
/// crates above need it, and a dependency's `cfg(test)` does not reach them.
#[doc(hidden)]
pub fn isolate_thread() {
    use tokio::runtime::{Handle, RuntimeFlavor};
    if Handle::try_current().is_ok_and(|rt| rt.runtime_flavor() != RuntimeFlavor::CurrentThread) {
        return;
    }
    OWN_LOCK.with(|own| {
        if own.get().is_none() {
            own.set(Some(Box::leak(Box::new(Mutex::new(())))));
        }
    });
}

/// The lock [`db_guard`] takes on this thread: the process's, or the thread's own
/// ([`isolate_thread`]).
fn process_lock() -> &'static Mutex<()> {
    OWN_LOCK.with(std::cell::Cell::get).unwrap_or(&DB_LOCK)
}

/// Whose kept connections this thread's are: 0 for the process, else its own
/// ([`isolate_thread`]).
fn connection_scope() -> usize {
    OWN_LOCK
        .with(std::cell::Cell::get)
        .map_or(0, |lock| std::ptr::from_ref(lock) as usize)
}

/// [`db_guard`] for an operation on `db_path`; none for a [`ReadView`], which reads beside
/// the writers instead of taking turns with them.
pub async fn db_guard_for(db_path: &str) -> Option<MutexGuard<'static, ()>> {
    if is_read_view(db_path) {
        return None;
    }
    Some(process_lock().lock().await)
}

/// The [`ReadView`]s open in this process: each one's path, and the database it reads.
static READ_VIEWS: std::sync::LazyLock<std::sync::Mutex<HashMap<String, String>>> =
    std::sync::LazyLock::new(Default::default);

/// True when `db_path` names a [`ReadView`].
pub fn is_read_view(db_path: &str) -> bool {
    READ_VIEWS.lock().unwrap().contains_key(db_path)
}

/// The database `db_path` is: itself, or for a [`ReadView`] the database the view reads. What
/// lives beside a database (`live-logs/`, `run-owners/`) is beside this path, not beside a
/// view's link in a temp dir.
pub fn database_of(db_path: &str) -> std::borrow::Cow<'_, str> {
    match READ_VIEWS.lock().unwrap().get(db_path) {
        Some(database) => std::borrow::Cow::Owned(database.clone()),
        None => std::borrow::Cow::Borrowed(db_path),
    }
}

/// How long a connection waits on SQLite's own locks before `database is locked`
/// ([`wait_when_busy`]): in WAL mode only while the log's index is rebuilt or a checkpoint
/// truncates the log, which takes milliseconds. A write refused for longer than this is not
/// a busy database: the run's recorder stops holding shared steps for it then
/// (`barca_run::persist`, #654).
pub const BUSY_WAIT: Duration = Duration::from_secs(5);

/// How long [`fold_log`] tries again a checkpoint that a [`ReadView`]'s query kept from
/// finishing: one query of a read route lasts milliseconds. As long as a connection waits on
/// SQLite's own locks ([`BUSY_WAIT`]), which is how long one try used to block.
const CHECKPOINT_BUSY_WAIT: Duration = BUSY_WAIT;

/// Let libsql configure serialized threading before any direct SQLite C API
/// call can initialize SQLite implicitly. A file-backed Builder defers this
/// configuration until connect; the memory Builder performs it during build,
/// without opening a connection or touching the filesystem.
async fn initialize_libsql() -> Result<(), BarcaError> {
    static READY: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    READY
        .get_or_try_init(|| async {
            Builder::new_local(":memory:")
                .build()
                .await
                .map(drop)
                .map_err(db_open_error)
        })
        .await
        .copied()
}

/// The page cache of a [`ReadView`]'s connection, in KiB. A read route opens a connection per
/// read and several run at once, and glibc keeps what each frees in the arena of the thread
/// that read: with the writer's 32 MiB each, the first `GET /state` over 200,000 partition
/// keys peaked at 100 to 145 MiB of page cache alone, whatever the answer held (#656). A view's
/// pages come from the operating system's cache, so a small one costs the reads nothing:
/// every read route and both status paths took the same time with 2 MiB as with 32
/// (`benchmarks/RESULTS.md`). The writer keeps 32 MiB ([`WRITER_CACHE_KIB`]).
pub(crate) const VIEW_CACHE_KIB: u32 = 2048;

/// The page cache of the connection a process writes through, in KiB (allocated as pages
/// are read). SQLite's default is small enough that one pass over the results of a node with
/// 200k partition keys reads its pages from disk several times over: 2.8 s against 0.25 s
/// (benchmarks/keyed_partitions). A prediction that decides its keys a window at a time
/// reads each page once and lowers this for as long as it reads
/// ([`CacheReader::bound_page_cache`]); the next operation on the connection puts it back
/// ([`connection_for`]).
pub(crate) const WRITER_CACHE_KIB: u32 = 32768;

/// A read-only connection to a [`ReadView`]'s database.
async fn connect_view(path: &str) -> Result<(libsql::Database, libsql::Connection), BarcaError> {
    OPENS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let db = Builder::new_local(path)
        .flags(libsql::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .build()
        .await
        .map_err(db_open_error)?;
    let conn = read_activity::connect(&db, path).await?;
    // Before the first query: the first reader after the last writer closed rebuilds the log's
    // index, and a reader that comes then waits for it instead of failing.
    wait_when_busy(&conn)?;
    let _ = conn
        .execute(&format!("PRAGMA cache_size = -{VIEW_CACHE_KIB}"), ())
        .await;
    crate::db::schema::ddl::check(&conn)
        .await
        .map_err(|e| unusable_at(e, path))?;
    Ok((db, conn))
}

// barca-server names these as `db::` paths; the `.barca/` layout is `barca_model::layout`'s.
pub use barca_model::layout::{ensure_env_dirs, env_local_paths, serve_socket_path};

/// How long one barca process waits for another's DB operation before giving up.
/// Operations are brief (a few queries), so hitting this means a stuck process.
const DB_FILE_LOCK_WAIT: Duration = Duration::from_secs(60);

/// A database open for one operation, plus the cross-process lock that makes it safe to use.
/// Field order matters: a database opened for this operation alone is closed before the lock
/// is released.
pub struct DbHandle {
    /// The owner's connection this operation was handed ([`OWNED`]): looked at once more when
    /// the handle is dropped, with the lock still held.
    owned: Option<OwnedUse>,
    /// The database of a connection opened for this operation alone: a [`ReadView`]'s, or one
    /// of a file the owner does not keep a connection to ([`owns`]).
    _db: Option<libsql::Database>,
    /// None for a [`ReadView`], which reads without the lock.
    _lock: Option<FileLock>,
}

impl DbHandle {
    /// The handle of a connection opened for one operation.
    fn of_one_operation(db: libsql::Database, lock: Option<FileLock>) -> Self {
        Self {
            owned: None,
            _db: Some(db),
            _lock: lock,
        }
    }
}

impl Drop for DbHandle {
    fn drop(&mut self) {
        // Before the fields drop, so before the lock is released.
        if let Some(used) = self.owned.take() {
            release_owned(used);
        }
    }
}

// ─── The owner: one write connection per metadata database, per process ──────────────────────

/// The write connections this process keeps open, by database path: one per metadata
/// database, handed to each operation in turn by [`open_conn`] in place of a connection opened
/// and closed for it (#1056, A8; `docs/engineering/metadata-owner.md`).
///
/// Opening a connection for every operation cost two opens (a read-only format check, then the
/// writer) and, in a process with no other connection, a checkpoint and the deletion of the
/// log at every close, with the log and its index created again by the next operation.
///
/// Nothing about the locks changes: an operation still takes the cross-process lock for itself
/// and holds it until its [`DbHandle`] is dropped, so two operations never use the connection
/// at once (the lock is a `flock` on a descriptor of each operation's own, which excludes a
/// second holder in this process as it does one in another), other processes get their turns
/// between operations, and a backup, a restore or a trim that holds the lock keeps every
/// writer out.
///
/// What a kept connection adds is the question whether it is still a connection to the
/// database at that path. Every handout answers it under the lock ([`reusable`]): the file at
/// the path and its `-wal` must be the files the connection has open (device and inode), and
/// no transaction may be open on it. A database a restore or a reset replaced, or one whose
/// log was deleted under this process, gets a new connection, opened as every connection used
/// to be.
static OWNED: std::sync::LazyLock<std::sync::Mutex<HashMap<String, Owned>>> =
    std::sync::LazyLock::new(Default::default);

/// One kept connection. Field order: the connection closes before its database.
struct Owned {
    conn: libsql::Connection,
    _db: libsql::Database,
    /// The database file the connection was opened on.
    main: FileId,
    /// Its `-wal` when the connection was last released (or opened): the log the connection
    /// has open. `None` while the database has none.
    wal: Option<FileId>,
    /// Whose it is ([`connection_scope`]): [`close_connections`] closes its caller's.
    scope: usize,
    /// Which connection this is, of all this process kept: tests tell a kept one from a new.
    #[cfg(test)]
    serial: u64,
}

/// The serial of the connection kept for the database at `path`.
#[cfg(test)]
pub(crate) fn kept_serial(path: &str) -> Option<u64> {
    OWNED.lock().unwrap().get(path).map(|entry| entry.serial)
}

#[cfg(test)]
static KEPT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The owner's connection in the hands of one operation.
struct OwnedUse {
    path: String,
    conn: libsql::Connection,
}

/// The copies [`DbSnapshot`]s made that still exist, by path: files named `metadata.db` in a
/// temp dir, which the owner must not keep open past their snapshot.
static SNAPSHOT_COPIES: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

/// Whether the owner keeps a connection to the file at `path`: an environment's metadata
/// database (`metadata.db`, `specs/interfaces/dot-barca-layout.md`). A backup copy, a staged
/// restore and a snapshot's copy are temporary files read once: a kept connection would hold
/// their disk space after they are deleted.
fn owns(path: &str) -> bool {
    Path::new(path)
        .file_name()
        .is_some_and(|name| name == "metadata.db")
        && !SNAPSHOT_COPIES.lock().unwrap().contains(path)
}

/// The device and inode of the file at `path`, if there is one.
fn file_id(path: &str) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

fn wal_id(path: &str) -> Option<FileId> {
    file_id(&format!("{path}-wal"))
}

/// The owner's connection to the database at `path`, if it has one that is still a connection
/// to the files at that path with no transaction open. The caller holds the database's lock,
/// so the files cannot be replaced by a barca process until it lets go. A connection that
/// fails the check is dropped here: it closes, and SQLite neither checkpoints nor deletes the
/// log of a database that is no longer at the path it was opened on.
fn reusable(path: &str) -> Option<libsql::Connection> {
    let mut stale = None;
    let conn = {
        let mut owned = OWNED.lock().unwrap();
        let entry = owned.get_mut(path)?;
        if Some(entry.main) == file_id(path)
            && entry.wal == wal_id(path)
            && entry.conn.is_autocommit()
        {
            // A test's database stays the test's when a thread it started opened it first.
            match connection_scope() {
                0 => {}
                own => entry.scope = own,
            }
            Some(entry.conn.clone())
        } else {
            stale = owned.remove(path);
            None
        }
    };
    // Closed outside the table's lock.
    drop(stale);
    conn
}

/// Keep `conn`, just opened on the database at `path` under its lock, for the operations to
/// come. Connections to databases that are no longer at their paths (a test's temp dir, a
/// database moved aside) are dropped first.
fn keep(path: &str, main: FileId, db: libsql::Database, conn: libsql::Connection) -> OwnedUse {
    let entry = Owned {
        conn: conn.clone(),
        _db: db,
        main,
        wal: wal_id(path),
        scope: connection_scope(),
        #[cfg(test)]
        serial: KEPT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    };
    let stale: Vec<Owned> = {
        let mut owned = OWNED.lock().unwrap();
        let gone: Vec<String> = owned
            .iter()
            .filter(|(at, entry)| file_id(at) != Some(entry.main))
            .map(|(at, _)| at.clone())
            .collect();
        let mut stale: Vec<Owned> = gone.iter().filter_map(|at| owned.remove(at)).collect();
        stale.extend(owned.insert(path.to_string(), entry));
        stale
    };
    drop(stale);
    OwnedUse {
        path: path.to_string(),
        conn,
    }
}

/// The handle of an operation on a connection just opened on the database at `path` under
/// `lock`: kept by the owner for the operations to come when the file is one it keeps a
/// connection to ([`owns`]), else the operation's own.
fn handle_of_new(
    path: &str,
    db: libsql::Database,
    conn: &libsql::Connection,
    lock: FileLock,
) -> DbHandle {
    match file_id(path).filter(|_| owns(path)) {
        Some(main) => DbHandle {
            owned: Some(keep(path, main, db, conn.clone())),
            _db: None,
            _lock: Some(lock),
        },
        None => DbHandle::of_one_operation(db, Some(lock)),
    }
}

/// An operation is done with the owner's connection; its lock is still held. A connection left
/// in a transaction (the operation's future was dropped between `BEGIN` and `COMMIT`) is not
/// kept: it closes when the operation's own clone drops, and SQLite rolls the transaction
/// back, as it did when every operation had a connection of its own.
fn release_owned(used: OwnedUse) {
    let mut dropped = None;
    {
        let mut owned = OWNED.lock().unwrap();
        if !used.conn.is_autocommit() {
            dropped = owned.remove(&used.path);
        } else if let Some(entry) = owned.get_mut(&used.path) {
            // The log the connection has open now: created by its first write in WAL mode,
            // and never replaced while this process holds the lock.
            entry.wal = wal_id(&used.path);
        }
    }
    drop(dropped);
    drop(used);
}

/// The connection for one operation on the database at `path`, whose lock the caller holds
/// (`lock`): the owner's, kept or opened now, or for a file the owner does not keep one to
/// ([`owns`]) a connection of the operation's own.
async fn connection_for(
    path: &str,
    lock: FileLock,
) -> Result<(DbHandle, libsql::Connection), BarcaError> {
    if !owns(path) {
        let (db, conn) = connect(path).await?;
        return Ok((DbHandle::of_one_operation(db, Some(lock)), conn));
    }
    // As every open checked: a file that is not a database is not handed to SQLite.
    if let Some(why) = unusable_file(path) {
        return Err(unusable_at(unusable(why), path));
    }
    if let Some(conn) = reusable(path) {
        // The pages the last operation read are let go, as they were when its connection
        // closed: a process's memory is what its largest operation needs, not their sum.
        let _ = conn.execute("PRAGMA shrink_memory", ()).await;
        // And the cache is a writer's again, whatever the last operation left it at
        // ([`CacheReader::bound_page_cache`]).
        let _ = conn
            .execute(&format!("PRAGMA cache_size = -{WRITER_CACHE_KIB}"), ())
            .await;
        // What every open read: a database a newer barca rewrote meanwhile is refused now.
        if let Err(e) = crate::db::schema::ddl::check(&conn).await {
            let dropped = OWNED.lock().unwrap().remove(path);
            drop(dropped);
            return Err(unusable_at(e, path));
        }
        return Ok((handle_of_kept(path, &conn, lock), conn));
    }
    let (db, conn) = connect(path).await?;
    Ok((handle_of_new(path, db, &conn, lock), conn))
}

/// The handle of an operation on the owner's connection `conn` to the database at `path`.
fn handle_of_kept(path: &str, conn: &libsql::Connection, lock: FileLock) -> DbHandle {
    DbHandle {
        owned: Some(OwnedUse {
            path: path.to_string(),
            conn: conn.clone(),
        }),
        _db: None,
        _lock: Some(lock),
    }
}

/// Close the connections this process keeps ([`OWNED`]), each under its database's lock when
/// that is free right now: the last connection to close folds the log into the main file and
/// deletes it, which is what every operation's close did. The CLI calls this as a command
/// ends, and `gc` before it measures `.barca/` (a log that comes and goes is not disk use to
/// evict for). A connection whose lock is held (an operation of this process is using it, or
/// another process is at work on the database) stays as it is: at exit that leaves the log
/// to the next process to open the database, as after a crash.
///
/// Nothing here waits: the lock is tried once. An operation of this process that has ended
/// has released it ([`FileLock`]), whatever copies of its descriptor a starting child holds.
pub fn close_connections() {
    close_kept(|_| true);
}

/// [`close_connections`] for the database at `path` alone: before its file is deleted by this
/// process (an evaluation's scratch database). No other database's connection is touched.
pub fn close_connection(path: &str) {
    close_kept(|kept| kept == path);
}

/// [`close_connections`] for the databases `which` picks. Only the caller's own: every one
/// in a process, a test's own on its thread ([`isolate_thread`]).
fn close_kept(which: impl Fn(&str) -> bool) {
    let scope = connection_scope();
    let paths: Vec<String> = {
        let owned = OWNED.lock().unwrap();
        owned
            .iter()
            .filter(|(path, entry)| entry.scope == scope && which(path))
            .map(|(path, _)| path.clone())
            .collect()
    };
    for path in paths {
        // The lock first: while it is held no operation has the connection, and none can
        // open another before this one has closed.
        let Some(lock) = fs::OpenOptions::new()
            .write(true)
            .open(format!("{path}.lock"))
            .ok()
            .filter(|file| file.try_lock().is_ok())
        else {
            continue;
        };
        // A retained backup reader otherwise becomes the last open SQLite connection,
        // so closing OWNED cannot fold the log at command exit or before GC measures it.
        page_copy::release_backup_leases(&path);
        let entry = OWNED.lock().unwrap().remove(&path);
        drop(entry);
        release(&lock);
    }
}

/// The cross-process lock of one database, held: released when dropped (or when the process
/// exits or crashes). How long it was held is counted ([`lock_holds`]).
///
/// Released, not only closed ([`release`]): a `flock` belongs to the open file, which every
/// copy of the descriptor shares, and a child process another thread is starting has a copy
/// of each from `fork` until `exec` closes it. A hold ended by closing alone lasted until
/// then, so the lock of an operation that was over still looked held: [`close_connections`]
/// skipped the database and `gc` measured `.barca/` with the log it meant to fold in (#1249).
#[derive(Debug)]
pub(crate) struct FileLock {
    file: fs::File,
    lock_path: String,
    /// The lock file's stamp when this hold began ([`Turn`]).
    stamp: Option<SystemTime>,
    since: Instant,
}

impl FileLock {
    fn held(file: fs::File, lock_path: String) -> Self {
        Self {
            stamp: stamp_of(&file),
            file,
            lock_path,
            since: Instant::now(),
        }
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        release(&self.file);
        note_lock_hold(self.since.elapsed());
        let mut turns = TURNS.lock().unwrap();
        // One entry per database this process used; a test process uses thousands.
        if turns.len() >= 64 {
            turns.retain(|_, turn| turn.released.elapsed() < TURN_RECENT);
        }
        turns.insert(
            std::mem::take(&mut self.lock_path),
            Turn {
                released: Instant::now(),
                stamp: self.stamp,
            },
        );
    }
}

/// End a hold of the lock `file` has, for every copy of its descriptor ([`FileLock`]). Best
/// effort: closing the file, which follows, releases it too once no copy is left.
fn release(file: &fs::File) {
    let _ = file.unlock();
}

/// Taking turns. The lock is a `flock` that waiters poll, so a process that takes it again
/// right after releasing it (a run recording step after step, a trim working through its
/// batches) leaves a gap of microseconds that a waiter almost never finds: a `barca gc` beside
/// a server's two recording runs timed out after 60 s without one turn (#1054), though no
/// single hold was long.
///
/// So a waiter says it is waiting, in the one place every process already looks: it sets the
/// lock file's modification time each time it finds the lock held ([`stamp`]). A process
/// about to take the lock again within [`TURN_RECENT`] of releasing it compares the file's
/// time with the one it saw when its last hold began; a different one means somebody waited
/// during that hold or since, and it leaves the lock free for [`TURN`] first, which is longer
/// than a waiter's longest pause between tries ([`WAIT_POLL_MAX`]). The file stays empty and
/// nothing else is written. A process of an earlier release neither stamps nor gives way: it
/// gets and gives the turns it always did.
#[derive(Clone, Copy)]
struct Turn {
    released: Instant,
    stamp: Option<SystemTime>,
}

/// This process's last hold of each lock file, by path.
static TURNS: std::sync::LazyLock<std::sync::Mutex<HashMap<String, Turn>>> =
    std::sync::LazyLock::new(Default::default);

/// How long a process that sees a waiter leaves the lock free before taking it again.
const TURN: Duration = Duration::from_millis(8);
/// A release longer ago than this already left the lock free for any waiter.
const TURN_RECENT: Duration = Duration::from_millis(100);
/// The longest pause of a waiter between two tries: shorter than [`TURN`].
const WAIT_POLL_MAX: Duration = Duration::from_millis(5);

fn stamp_of(file: &fs::File) -> Option<SystemTime> {
    file.metadata().and_then(|m| m.modified()).ok()
}

/// Say that this process is waiting for the lock `file` is ([`Turn`]). Best effort.
fn stamp(file: &fs::File) {
    let _ = file.set_modified(SystemTime::now());
}

/// Whether another process waited for `lock_path` during this process's last hold of it or
/// since, when that hold ended a moment ago.
fn waiter_seen(lock_path: &str, file: &fs::File) -> bool {
    let Some(last) = TURNS.lock().unwrap().get(lock_path).copied() else {
        return false;
    };
    last.released.elapsed() < TURN_RECENT && stamp_of(file) != last.stamp
}

/// Take the cross-process lock for `db_path` (a `<db>.lock` file next to it), waiting
/// up to `wait` for another barca process to finish its operation. The lock is
/// released when the returned file is dropped (or the process exits or crashes).
async fn acquire_file_lock(db_path: &str, wait: Duration) -> Result<FileLock, BarcaError> {
    let lock_path = format!("{db_path}.lock");
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .map_err(|e| BarcaError::Db(format!("failed to open lock file {lock_path}: {e}")))?;
    // Somebody waited while this process had the lock: their turn first.
    if waiter_seen(&lock_path, &file) {
        note_turn_given();
        tokio::time::sleep(TURN).await;
    }
    // Uncontended (every operation of a one-shot command): one `flock`, no clock read.
    match file.try_lock() {
        Ok(()) => return Ok(FileLock::held(file, lock_path)),
        Err(fs::TryLockError::WouldBlock) => {}
        Err(fs::TryLockError::Error(e)) => {
            return Err(BarcaError::Db(format!("failed to lock {lock_path}: {e}")));
        }
    }
    let started = Instant::now();
    let deadline = started + wait;
    let mut delay = Duration::from_millis(1);
    loop {
        if Instant::now() >= deadline {
            let holder = match lock_holder(&file).await {
                // Released while its holder was looked up: this is the turn waited for.
                Holder::Gone => {
                    note_lock_wait(started.elapsed());
                    return Ok(FileLock::held(file, lock_path));
                }
                Holder::Named(holder) => format!("held now by {holder}"),
                Holder::NotListed => "the kernel's lock table does not name its holder: a \
                                      process outside this container, or on another machine \
                                      that shares the directory"
                    .to_string(),
                Holder::NoTable => "its holder could not be named on this system".to_string(),
            };
            return Err(BarcaError::Db(format!(
                "timed out after {:.1}s waiting for {lock_path}: another barca process is \
                 holding the metadata DB ({holder}): a very long operation, a stuck process, or \
                 many short operations of a busy `barca serve` in this project\n\
                 With a server running here, leave out --local so the command goes to it \
                 (barca docs server-mode); otherwise wait for that process or stop it, then run \
                 the command again.",
                wait.as_secs_f32()
            )));
        }
        // Tell the holder somebody is waiting, then back off with a little jitter so waiters
        // don't wake in lockstep.
        stamp(&file);
        let jitter =
            Duration::from_micros((barca_model::time::unix_nanos(SystemTime::now()) % 1000) as u64);
        tokio::time::sleep(delay + jitter).await;
        delay = (delay * 2).min(WAIT_POLL_MAX - Duration::from_millis(1));
        match file.try_lock() {
            Ok(()) => {
                note_lock_wait(started.elapsed());
                return Ok(FileLock::held(file, lock_path));
            }
            Err(fs::TryLockError::WouldBlock) => {}
            Err(fs::TryLockError::Error(e)) => {
                return Err(BarcaError::Db(format!("failed to lock {lock_path}: {e}")));
            }
        }
    }
}

/// Times this process left the lock free for a waiter ([`Turn`]).
static TURNS_GIVEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn note_turn_given() {
    TURNS_GIVEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// How often this process gave way to a waiter before taking the lock again.
pub fn turns_given() -> u64 {
    TURNS_GIVEN.load(std::sync::atomic::Ordering::Relaxed)
}

/// Contended acquisitions of the cross-process lock in this process: how many, their total
/// wait and the longest, in microseconds. An uncontended acquisition is not counted.
static LOCK_WAITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static LOCK_WAIT_MICROS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static LOCK_WAIT_LONGEST_MICROS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn note_lock_wait(waited: Duration) {
    use std::sync::atomic::Ordering::Relaxed;
    let micros = u64::try_from(waited.as_micros()).unwrap_or(u64::MAX);
    LOCK_WAITS.fetch_add(1, Relaxed);
    LOCK_WAIT_MICROS.fetch_add(micros, Relaxed);
    LOCK_WAIT_LONGEST_MICROS.fetch_max(micros, Relaxed);
}

/// Holds of the cross-process lock by this process: how many, their total and the longest, in
/// microseconds. The longest is how long another barca process can have waited for this one.
static LOCK_HOLDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static LOCK_HOLD_MICROS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static LOCK_HOLD_LONGEST_MICROS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn note_lock_hold(held: Duration) {
    use std::sync::atomic::Ordering::Relaxed;
    let micros = u64::try_from(held.as_micros()).unwrap_or(u64::MAX);
    LOCK_HOLDS.fetch_add(1, Relaxed);
    LOCK_HOLD_MICROS.fetch_add(micros, Relaxed);
    LOCK_HOLD_LONGEST_MICROS.fetch_max(micros, Relaxed);
}

/// How long this process held a metadata database's lock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LockHolds {
    /// Times the lock was taken.
    pub holds: u64,
    /// Their total.
    pub total: Duration,
    /// The longest one.
    pub longest: Duration,
}

/// [`LockHolds`] so far (`BARCA_TRACE_TIMING` prints it at the end of a command).
pub fn lock_holds() -> LockHolds {
    use std::sync::atomic::Ordering::Relaxed;
    LockHolds {
        holds: LOCK_HOLDS.load(Relaxed),
        total: Duration::from_micros(LOCK_HOLD_MICROS.load(Relaxed)),
        longest: Duration::from_micros(LOCK_HOLD_LONGEST_MICROS.load(Relaxed)),
    }
}

/// What this process waited for another process's hold on a metadata database's lock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LockWaits {
    /// Acquisitions that found the lock held and waited.
    pub waits: u64,
    /// Their total wait.
    pub total: Duration,
    /// The longest one.
    pub longest: Duration,
}

/// [`LockWaits`] so far (`BARCA_TRACE_TIMING` prints it at the end of a run).
pub fn lock_waits() -> LockWaits {
    use std::sync::atomic::Ordering::Relaxed;
    LockWaits {
        waits: LOCK_WAITS.load(Relaxed),
        total: Duration::from_micros(LOCK_WAIT_MICROS.load(Relaxed)),
        longest: Duration::from_micros(LOCK_WAIT_LONGEST_MICROS.load(Relaxed)),
    }
}

/// What a look for the holder of a lock found ([`lock_holder`]).
enum Holder {
    /// `pid N (command line)`.
    Named(String),
    /// Nobody holds it any more: the lock was free, and the caller now has it.
    Gone,
    /// The kernel's table was read and names no holder that has the file open.
    NotListed,
    /// There is no table to read (not Linux, or no `/proc`).
    NoTable,
}

/// How often the lock table is read before its silence is believed ([`lock_holder`]).
const HOLDER_LOOKS: usize = 5;

/// The process holding the lock on `file` right now, read from the kernel's lock table
/// (`/proc/locks`, Linux only). Nothing is written to disk to make this possible: the holder
/// is looked up only when a wait has timed out.
///
/// One read of the table is not an answer. The kernel hands it out a page at a time and finds
/// its place again by counting entries, so a lock taken or released elsewhere on the machine
/// between two pages makes it skip a line: with other processes locking and unlocking, about
/// one read in a hundred did not list a lock held throughout. And the holder may simply have
/// let go. So the table is read up to [`HOLDER_LOOKS`] times, and after each read that does
/// not name a holder the lock is tried: free means the caller holds it now ([`Holder::Gone`]).
async fn lock_holder(file: &fs::File) -> Holder {
    let Some(id) = file_id_of(file) else {
        return Holder::NoTable;
    };
    for look in 0..HOLDER_LOOKS {
        let Some(table) = lock_table() else {
            return Holder::NoTable;
        };
        if let Some(pid) = holder_pid(&table, id.1, std::process::id(), |pid| has_open(pid, id)) {
            return Holder::Named(described(pid));
        }
        if file.try_lock().is_ok() {
            return Holder::Gone;
        }
        if look + 1 < HOLDER_LOOKS {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    Holder::NotListed
}

/// The device and inode of an open file, as `stat` reports them.
fn file_id_of(file: &fs::File) -> Option<FileId> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        file.metadata().ok().map(|m| (m.dev(), m.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        None
    }
}

/// The kernel's lock table, read with a buffer larger than the table usually is: every extra
/// `read` is one more place where the kernel can lose its position ([`lock_holder`]).
fn lock_table() -> Option<String> {
    use std::io::Read;
    let mut file = fs::File::open("/proc/locks").ok()?;
    let mut table = Vec::new();
    let mut chunk = vec![0u8; 1 << 16];
    loop {
        match file.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => table.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return None,
        }
    }
    Some(String::from_utf8_lossy(&table).into_owned())
}

/// Whether process `pid` has the file `id` open, from `/proc/<pid>/fd`: `None` when that
/// cannot be read (another user's process, or one that has exited).
fn has_open(pid: u32, id: FileId) -> Option<bool> {
    let fds = fs::read_dir(format!("/proc/{pid}/fd")).ok()?;
    Some(
        fds.filter_map(|fd| fd.ok())
            .any(|fd| file_id(&fd.path().to_string_lossy()) == Some(id)),
    )
}

/// `pid N (command line)`, or `pid N` for a process whose command line cannot be read.
fn described(pid: u32) -> String {
    let command = fs::read(format!("/proc/{pid}/cmdline"))
        .ok()
        .map(|raw| {
            raw.split(|b| *b == 0)
                .filter(|part| !part.is_empty())
                .map(|part| String::from_utf8_lossy(part).into_owned())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|command| !command.is_empty());
    match command {
        Some(command) => {
            let short: String = command.chars().take(200).collect();
            format!("pid {pid} ({short})")
        }
        None => format!("pid {pid}"),
    }
}

/// The pid holding a `flock` on the file with `inode` in a `/proc/locks` table: a line reads
/// `<n>: FLOCK ADVISORY WRITE <pid> <major>:<minor>:<inode> <start> <end>` (a waiter's has
/// `->` after the ordinal; a holder in a pid namespace this process cannot see has pid 0).
///
/// The inode alone does not say which file: every filesystem numbers its own, and a busy
/// machine holds locks on the same number elsewhere. The table's device cannot settle it
/// either, because it is the filesystem's own number while `stat` gives a btrfs subvolume's.
/// So `has_open` is asked of each process a matching line names: one that has the file open
/// is the holder, one that does not is holding another filesystem's file, and one that cannot
/// be asked (`None`) is named only if no other line is in doubt. Another process is preferred
/// to this one (`me`), which may hold the same lock on another descriptor.
fn holder_pid(
    table: &str,
    inode: u64,
    me: u32,
    has_open: impl Fn(u32) -> Option<bool>,
) -> Option<u32> {
    let mut pids: Vec<u32> = Vec::new();
    for line in table.lines() {
        let mut fields = line.split_whitespace().skip(1);
        if fields.next() != Some("FLOCK") {
            continue;
        }
        let (Some(_), Some(_), Some(pid), Some(file)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if file.rsplit(':').next().and_then(|i| i.parse::<u64>().ok()) != Some(inode) {
            continue;
        }
        match pid.parse::<u32>() {
            Ok(pid) if pid != 0 && !pids.contains(&pid) => pids.push(pid),
            _ => {}
        }
    }
    // Another process first.
    pids.sort_by_key(|pid| *pid == me);
    let mut unasked = Vec::new();
    for pid in pids {
        match has_open(pid) {
            Some(true) => return Some(pid),
            Some(false) => {}
            None => unasked.push(pid),
        }
    }
    match unasked[..] {
        [only] => Some(only),
        _ => None,
    }
}

/// The in-process guard and the cross-process lock of the database at `db_path`, for an
/// operation that must see no other barca process touch the file. Held until dropped.
pub struct DbLock {
    _lock: FileLock,
    _guard: MutexGuard<'static, ()>,
}

pub async fn lock_db(db_path: &str) -> Result<DbLock, BarcaError> {
    lock_db_with_until(db_path, barca_model::process::Until::done()).await
}

/// Cancellation applies only to lock admission. The caller must finish any admitted
/// atomic database mutation before releasing this lock.
pub(crate) async fn lock_db_with_until(
    db_path: &str,
    until: barca_model::process::Until<'_>,
) -> Result<DbLock, BarcaError> {
    let guard = until.admit(db_guard()).await?;
    let lock = until
        .admit(acquire_file_lock(db_path, DB_FILE_LOCK_WAIT))
        .await??;
    until.check()?;
    Ok(DbLock {
        _lock: lock,
        _guard: guard,
    })
}

/// Database files this process opened itself, outside SQLite, by device and inode. None is
/// ever closed while a path still names it.
///
/// SQLite's locks on a database are POSIX record locks, and a process loses every lock it
/// holds on a file, from every connection, as soon as it closes any descriptor of that file.
/// In WAL mode each connection keeps a shared lock on the database file for as long as it is
/// open, and a connection that closes and finds no other lock takes the database for its own:
/// it checkpoints without asking the readers, then deletes the log and its index under them.
/// So a header check that opened and closed the file let a writer in another process do that
/// under a `--read-only` server's queries, which then read `database disk image is malformed`.
/// SQLite keeps its own descriptors open for the same reason; barca reads a database file only
/// through these.
static HELD_FILES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<FileId, std::sync::Arc<fs::File>>>,
> = std::sync::LazyLock::new(Default::default);

/// A file's device and inode.
type FileId = (u64, u64);

/// The database file at `path`, opened once and kept open ([`HELD_FILES`]). Read it with
/// positional reads (`FileExt::read_at`): the descriptor is shared.
pub(crate) fn held_file(path: &Path) -> std::io::Result<std::sync::Arc<fs::File>> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::metadata(path)?;
    let mut held = HELD_FILES.lock().unwrap();
    if let Some(file) = held.get(&(meta.dev(), meta.ino())) {
        return Ok(file.clone());
    }
    // A file no path names any more (a snapshot's copy, a database replaced by a restore)
    // can be let go: no connection opened from now on can reach it.
    held.retain(|_, file| file.metadata().is_ok_and(|m| m.nlink() > 0));
    let file = fs::File::open(path)?;
    let opened = file.metadata()?;
    let key = (opened.dev(), opened.ino());
    if let Some(existing) = held.get(&key) {
        // Replaced and put back between the two looks: keep the first, and never close this.
        std::mem::forget(file);
        return Ok(existing.clone());
    }
    let file = std::sync::Arc::new(file);
    held.insert(key, file.clone());
    Ok(file)
}

/// Checkpoint the database at `db_path` and verify that its main file is now the whole
/// database. The caller holds the database's lock.
pub async fn fold_log(db_path: &str) -> Result<(), BarcaError> {
    {
        let (_db, conn) = connect(db_path).await?;
        page_copy::release_backup_leases(db_path);
        // The lock keeps every writer out, not a [`ReadView`]: a reader in the middle of a
        // query holds the log until the query ends, so a busy checkpoint (and only that) is
        // tried again for a moment. Each try answers at once: SQLite's own wait sleeps on
        // this thread, and a reader on the same thread (a current-thread runtime) could then
        // never finish. The log is rarely empty now that a process keeps its connection
        // ([`OWNED`]), so a checkpoint really does wait for the readers of what is in it.
        conn.busy_timeout(Duration::ZERO)
            .map_err(|e| BarcaError::Db(format!("failed to set busy timeout: {e}")))?;
        let deadline = Instant::now() + CHECKPOINT_BUSY_WAIT;
        while checkpoint_once(&conn).await? {
            if Instant::now() >= deadline {
                return Err(checkpoint_busy());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    if !wal_is_clean(db_path) {
        let wal = format!("{db_path}-wal");
        return Err(BarcaError::Db(format!(
            "WAL not empty after checkpoint ({} bytes remain in {wal}) — \
             refusing to copy a torn database",
            fs::metadata(&wal).map(|m| m.len()).unwrap_or(0)
        )));
    }
    Ok(())
}

/// Why the file at `path` is certainly not a usable SQLite database: it does not start with
/// the SQLite header, or its length is not a whole number of pages (it was cut short). None
/// for a file that looks like a database, and for an empty one (a database not yet
/// checkpointed has an empty main file). A file that cannot be read is not judged here.
pub(crate) fn not_a_database(path: &str) -> Option<String> {
    use std::os::unix::fs::FileExt;
    let len = fs::metadata(path).ok()?.len();
    if len == 0 {
        return None;
    }
    let mut header = [0u8; 100];
    // Through the held file: opening and closing the database here would drop every lock this
    // process's connections hold on it ([`HELD_FILES`]).
    let file = held_file(Path::new(path)).ok()?;
    if len < header.len() as u64 {
        return Some(format!("{len} bytes: too short to be a database"));
    }
    file.read_exact_at(&mut header, 0).ok()?;
    if &header[..16] != b"SQLite format 3\0" {
        return Some("it does not start with a SQLite header".to_string());
    }
    let page_size = match u16::from_be_bytes([header[16], header[17]]) {
        1 => 65536u64,
        n => u64::from(n),
    };
    if !page_size.is_power_of_two() || page_size < 512 {
        return Some(format!(
            "its header gives an impossible page size ({page_size})"
        ));
    }
    if len % page_size != 0 {
        return Some(format!(
            "{len} bytes is not a whole number of {page_size}-byte pages: the file was cut short"
        ));
    }
    None
}

/// Remove the `-wal` and `-shm` files of the database at `path`, if they are there.
pub fn remove_sidecars(path: &str) -> Result<(), BarcaError> {
    for suffix in ["-wal", "-shm"] {
        let sidecar = format!("{path}{suffix}");
        match fs::remove_file(&sidecar) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(BarcaError::Db(format!("failed to remove {sidecar}: {e}")));
            }
        }
    }
    Ok(())
}

/// Wrap a database open failure, adding a hint when the DB is locked by something that
/// does not follow barca's own locking.
fn db_open_error(detail: impl std::fmt::Display) -> BarcaError {
    let detail = detail.to_string();
    let mut msg = format!("failed to open DB: {detail}");
    if detail.contains("locked by another process") || detail.contains("database is locked") {
        msg.push_str(
            "\n\nSomething outside barca's own locking has the metadata DB open (a DB \
             browser, a backup tool, or a barca process from an older version). Close it \
             and retry.",
        );
    }
    BarcaError::Db(msg)
}

/// Lock-coordinated metadata connections, including read-only compatibility preflights. Each open costs a
/// fraction of a millisecond plus the lock; `BARCA_TRACE_TIMING` prints the count at the end
/// of a run, and a test holds a warm run's count down (#560).
static OPENS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// [`OPENS`] so far.
pub fn opens() -> usize {
    OPENS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Open the database file at `path` and connect, taking no lock. For callers that already
/// hold the cross-process lock for the database this file is (or is about to become).
async fn connect(path: &str) -> Result<(libsql::Database, libsql::Connection), BarcaError> {
    // Do not let SQLite recover or discard sidecars of a file that is not a database.
    if let Some(why) = unusable_file(path) {
        return Err(unusable_at(unusable(why), path));
    }
    if Path::new(path).exists() {
        let (db, read) = connect_read_only(path).await?;
        drop(read);
        drop(db);
    }
    connect_write(path).await
}

/// Format checks happen read-only: opening an unsupported database must not checkpoint it.
async fn connect_read_only(
    path: &str,
) -> Result<(libsql::Database, libsql::Connection), BarcaError> {
    OPENS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let db = Builder::new_local(path)
        .flags(libsql::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .build()
        .await
        .map_err(db_open_error)?;
    let conn = db.connect().map_err(db_open_error)?;
    wait_when_busy(&conn)?;
    crate::db::schema::ddl::check(&conn)
        .await
        .map_err(|e| unusable_at(e, path))?;
    Ok((db, conn))
}

/// Before a connection's first query: wait for SQLite's own locks instead of failing with
/// `database is locked`. barca's lock keeps writers apart, but a [`ReadView`] reads beside
/// them, and the first connection after the last one closed rebuilds the log's index under a
/// lock for a moment, whichever connection it is.
fn wait_when_busy(conn: &libsql::Connection) -> Result<(), BarcaError> {
    conn.busy_timeout(BUSY_WAIT)
        .map_err(|e| BarcaError::Db(format!("failed to set busy timeout: {e}")))
}

/// The caller holds the file lock and has checked an existing database read-only.
async fn connect_write(path: &str) -> Result<(libsql::Database, libsql::Connection), BarcaError> {
    OPENS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let db = Builder::new_local(path)
        .build()
        .await
        .map_err(db_open_error)?;
    let conn = db
        .connect()
        .map_err(|e| BarcaError::Db(format!("failed to connect: {e}")))?;
    wait_when_busy(&conn)?;
    let _ = conn
        .execute(&format!("PRAGMA cache_size = -{WRITER_CACHE_KIB}"), ())
        .await;
    // A checkpoint hands back the log file past this size. It otherwise stays at the size the
    // largest transaction left it.
    let _ = conn.query("PRAGMA journal_size_limit = 67108864", ()).await;
    crate::db::schema::ddl::check(&conn)
        .await
        .map_err(|e| unusable_at(e, path))?;
    schema::writer::install(&conn).await?;
    Ok((db, conn))
}

/// A [`BarcaError::MetadataUnusable`] that does not name the database yet; [`unusable_at`]
/// names it.
pub(crate) fn unusable(why: String) -> BarcaError {
    BarcaError::MetadataUnusable {
        path: String::new(),
        why,
    }
}

/// `error`, naming `path` if it is a [`BarcaError::MetadataUnusable`] that names no database.
pub(crate) fn unusable_at(error: BarcaError, path: &str) -> BarcaError {
    match error {
        BarcaError::MetadataUnusable { path: p, why } if p.is_empty() => {
            BarcaError::MetadataUnusable {
                path: path.to_string(),
                why,
            }
        }
        e => e,
    }
}

/// Why the file at `path` cannot be a metadata DB before it is opened: it is empty with no
/// write-ahead log to hold its pages, or it is not a SQLite file. None for a missing file (a new
/// database is created there) and for one that looks like a database.
pub fn unusable_file(path: &str) -> Option<String> {
    let meta = fs::metadata(path).ok()?;
    if meta.is_dir() {
        return Some("it is a directory".to_string());
    }
    if empty_file(path) {
        return Some("it is empty (0 bytes)".to_string());
    }
    not_a_database(path)
}

/// [`BarcaError::MetadataUnusable`] when `path` is a directory, which no snapshot can copy. Other
/// checks of the file wait for its lock ([`init_db_as`]).
pub fn directory_check(path: &str) -> Result<(), BarcaError> {
    if Path::new(path).is_dir() {
        return Err(BarcaError::MetadataUnusable {
            path: path.to_string(),
            why: "it is a directory".to_string(),
        });
    }
    Ok(())
}

/// Whether `path` is a 0-byte file with no write-ahead log beside it: no database, though
/// SQLite would start one there. barca never leaves a database it creates empty.
pub fn empty_file(path: &str) -> bool {
    fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() == 0) && wal_is_clean(path)
}

/// The connection for one operation on the database at `db_path`. Callers must hold
/// [`db_guard`] for the duration of their work on the returned connection; the returned
/// handle holds the cross-process lock until it is dropped. For a metadata database the
/// connection is the one this process keeps ([`OWNED`]), not one opened for the operation:
/// use it only while the handle lives.
pub async fn open_conn(db_path: &str) -> Result<(DbHandle, libsql::Connection), BarcaError> {
    open_conn_with_until(db_path, barca_model::process::Until::done()).await
}

pub async fn open_conn_with_until(
    db_path: &str,
    until: barca_model::process::Until<'_>,
) -> Result<(DbHandle, libsql::Connection), BarcaError> {
    if is_read_view(db_path) {
        until.check()?;
        let (db, conn) = connect_view(db_path).await?;
        return Ok((DbHandle::of_one_operation(db, None), conn));
    }
    let lock = until
        .admit(acquire_file_lock(db_path, DB_FILE_LOCK_WAIT))
        .await??;
    until.check()?;
    connection_for(db_path, lock).await
}

/// [`open_conn`] for an operation that must not wait: the cross-process lock is tried for `wait`
/// at most, and `None` says it was not free. The caller holds [`db_guard`], so a wait here is a
/// wait of every other operation of this process too.
pub async fn open_conn_within(
    db_path: &str,
    wait: Duration,
) -> Result<Option<(DbHandle, libsql::Connection)>, BarcaError> {
    if is_read_view(db_path) {
        return open_conn(db_path).await.map(Some);
    }
    let lock_path = format!("{db_path}.lock");
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .map_err(|e| BarcaError::Db(format!("failed to open lock file {lock_path}: {e}")))?;
    let deadline = Instant::now() + wait;
    loop {
        match file.try_lock() {
            Ok(()) => break,
            Err(fs::TryLockError::WouldBlock) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(fs::TryLockError::WouldBlock) => return Ok(None),
            Err(fs::TryLockError::Error(e)) => {
                return Err(BarcaError::Db(format!("failed to lock {lock_path}: {e}")));
            }
        }
    }
    connection_for(db_path, FileLock::held(file, lock_path))
        .await
        .map(Some)
}

/// Fold the write-ahead log into the main database file (`PRAGMA wal_checkpoint(TRUNCATE)`).
/// No other connection may be open on the file.
pub async fn checkpoint(conn: &libsql::Connection) -> Result<(), BarcaError> {
    let mut databases = conn
        .query("PRAGMA database_list", ())
        .await
        .map_err(|e| BarcaError::Db(format!("failed to locate checkpoint database: {e}")))?;
    while let Some(row) = databases
        .next()
        .await
        .map_err(|e| BarcaError::Db(format!("failed to locate checkpoint database: {e}")))?
    {
        if row.get::<String>(1).ok().as_deref() == Some("main")
            && let Ok(path) = row.get::<String>(2)
        {
            page_copy::release_backup_leases(&path);
        }
    }
    drop(databases);
    if checkpoint_once(conn).await? {
        return Err(checkpoint_busy());
    }
    Ok(())
}

/// One `PRAGMA wal_checkpoint(TRUNCATE)`: true when another connection kept it from finishing.
pub(crate) async fn checkpoint_once(conn: &libsql::Connection) -> Result<bool, BarcaError> {
    let failed = |e| BarcaError::Db(format!("wal_checkpoint(TRUNCATE) failed: {e}"));
    let mut rows = conn
        .query("PRAGMA busy_timeout", ())
        .await
        .map_err(failed)?;
    let row = rows
        .next()
        .await
        .map_err(failed)?
        .ok_or_else(|| BarcaError::Db("missing SQLite busy timeout".into()))?;
    let previous = row.get::<i64>(0).map_err(failed)? as u64;
    drop(row);
    drop(rows);
    struct RestoreTimeout<'a>(&'a libsql::Connection, Duration);
    impl Drop for RestoreTimeout<'_> {
        fn drop(&mut self) {
            if let Err(e) = self.0.busy_timeout(self.1) {
                barca_model::errln!("[barca] could not restore SQLite busy timeout: {e}");
            }
        }
    }

    conn.busy_timeout(Duration::ZERO).map_err(failed)?;
    let _restore = RestoreTimeout(conn, Duration::from_millis(previous));
    read_activity::local_read(wal::checkpoint_row(
        conn,
        "PRAGMA main.wal_checkpoint(TRUNCATE)",
    ))
    .map(|(busy, _, _)| busy)
}

fn checkpoint_busy() -> BarcaError {
    BarcaError::Db(
        "wal_checkpoint(TRUNCATE) could not finish: the database is in use by another \
         connection"
            .to_string(),
    )
}

/// True when the write-ahead log beside `db_path` is absent or empty: the main file alone is
/// then the whole database.
pub fn wal_is_clean(db_path: &str) -> bool {
    match fs::metadata(format!("{db_path}-wal")) {
        Err(_) => true,
        Ok(m) => m.len() == 0,
    }
}

/// `error` naming `shown`, if it says the database cannot be used. The driver's own words for a file
/// it cannot read as a database count.
fn named(error: BarcaError, shown: &str) -> BarcaError {
    match error {
        BarcaError::MetadataUnusable { why, .. } => BarcaError::MetadataUnusable {
            path: shown.to_string(),
            why,
        },
        BarcaError::Db(msg) if msg.contains("not a database") || msg.contains("malformed") => {
            BarcaError::MetadataUnusable {
                path: shown.to_string(),
                why: msg,
            }
        }
        e => e,
    }
}

/// Open the database file at `db_path`, taking no lock, for a caller that holds it
/// ([`lock_db`]). `None` when it cannot be opened or is not one this version reads.
pub async fn connect_locked(db_path: &str) -> Option<(libsql::Database, libsql::Connection)> {
    connect(db_path).await.ok()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod owner_tests;

#[cfg(test)]
mod fold_log_tests;
