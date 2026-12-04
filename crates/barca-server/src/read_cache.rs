//! What the read routes share between requests, so a poll that finds nothing changed costs
//! a few `stat` calls instead of a parse, a copy of the metadata DB and a cache decision for
//! every node and key.
//!
//! Three things are kept, each with the evidence that it is still right:
//!
//! - **The inspected graph** ([`Reads::inspect_dag`]): the graph `GET /state`, `GET /nodes`
//!   and the schema route decide cache states with. It is loaded again when a pipeline file, a
//!   helper module its steps read, or a path an import was looked up at changes, when `--watch`
//!   sees an edit, and, for a graph with dynamic partition keys (`partitions(<expression>)`,
//!   which can read anything), at least every [`DYNAMIC_KEYS_MAX_AGE`].
//! - **The metadata DB to read** ([`Reads::read_snapshot`]): the database itself, read in
//!   place beside the runs writing it ([`barca_service::db::ReadView`]), or for a
//!   database this release would migrate first, one private copy shared by every
//!   request until the database or its WAL changes on disk.
//! - **Status results** ([`Reads::cached_status`]): what `barca status` computes, per graph,
//!   database state and request. One older than [`STATUS_MAX_AGE`] is computed again in the
//!   background, which bounds how long an artifact deleted by hand (outside barca) can still
//!   show as cached. After a change, a request waits up to [`STATUS_WAIT`] for the new result
//!   and is otherwise answered with the last one ([`Reads::cached_status`]).
//!
//! A state of files is only trusted once it has been still for a moment: a file can be written
//! twice within the resolution of its timestamps, with the same size, and the second write
//! would not show ([`Stamp::settled`]). Until then nothing is kept.

use crate::config::ServeConfig;
use crate::snapshot::SnapshotDb;
use crate::sources::{SOURCES_SETTLED, Sources};
use barca_service::BarcaError;
use barca_service::dag::Dag;
use barca_service::health::Durations;
use barca_service::status::StatusResult;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

/// At most 25 seconds here plus five seconds of compact local availability evidence:
/// an external deletion is still re-observed within the original 30-second budget.
pub(crate) const STATUS_MAX_AGE: Duration = Duration::from_secs(25);

/// How long a graph with dynamic partition keys is used at most before they are evaluated
/// again.
pub(crate) const DYNAMIC_KEYS_MAX_AGE: Duration = Duration::from_secs(30);

/// The same for the metadata DB, which barca writes many times a second during a run: longer
/// than the timestamp resolution of any filesystem barca runs on, short enough that the cache
/// works between runs.
const DB_SETTLED: Duration = Duration::from_millis(100);

/// One path's state: missing, or its identity, size and times.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FileState {
    dev: u64,
    ino: u64,
    len: u64,
    modified: SystemTime,
    /// The change time, which a program cannot set: an edit that puts the old modification
    /// time back still moves it.
    changed: SystemTime,
}

impl FileState {
    fn of(path: &Path) -> Option<Self> {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(path).ok()?;
        let changed = std::time::UNIX_EPOCH
            + Duration::new(
                u64::try_from(meta.ctime()).ok()?,
                u32::try_from(meta.ctime_nsec()).ok()?,
            );
        Some(Self {
            dev: meta.dev(),
            ino: meta.ino(),
            len: meta.len(),
            modified: meta.modified().ok()?,
            changed,
        })
    }
}

/// The state of a list of paths, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Stamp(Vec<(PathBuf, Option<FileState>)>);

impl Stamp {
    pub(crate) fn of(paths: impl IntoIterator<Item = PathBuf>) -> Self {
        Self(
            paths
                .into_iter()
                .map(|p| {
                    // An empty write-ahead log holds nothing: the same state as none. A reader
                    // of the live database ([`barca_service::db::ReadView`]) creates an empty one
                    // where the last writer removed it, and that is not a change.
                    let state = FileState::of(&p)
                        .filter(|s| !(s.len == 0 && p.to_string_lossy().ends_with("-wal")));
                    (p, state)
                })
                .collect(),
        )
    }

    /// The same paths, read again now.
    fn again(&self) -> Self {
        Self::of(self.0.iter().map(|(p, _)| p.clone()))
    }

    /// True when the metadata database these paths are has been still long enough for its
    /// state to be trusted: what was read from it may be kept until the stamp changes.
    pub(crate) fn db_settled(&self) -> bool {
        self.settled(SystemTime::now(), DB_SETTLED)
    }

    /// True when no path was modified or changed within the last `still`.
    pub(crate) fn still_for(&self, still: Duration) -> bool {
        self.settled(SystemTime::now(), still)
    }

    /// True when no path was modified or changed within `still` before `now`.
    fn settled(&self, now: SystemTime, still: Duration) -> bool {
        self.0.iter().filter_map(|(_, s)| s.as_ref()).all(|s| {
            [s.modified, s.changed]
                .iter()
                .all(|at| now.duration_since(*at).is_ok_and(|age| age > still))
        })
    }
}

/// The metadata database and its WAL.
fn db_stamp(db_path: &str) -> Stamp {
    Stamp::of([
        PathBuf::from(db_path),
        PathBuf::from(format!("{db_path}-wal")),
    ])
}

/// The paths whose change can change `dag`: the pipeline files, every project file loading
/// looked at, and the directories they are in (a file created in one changes what an import
/// resolves to).
fn source_paths(files: &[String], dag: &Dag) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = files
        .iter()
        .map(PathBuf::from)
        .chain(dag.files_read.iter().cloned())
        .collect();
    let dirs: Vec<PathBuf> = paths
        .iter()
        .map(|p| barca_service::load::source_dir(p))
        .collect();
    paths.extend(dirs);
    paths.sort();
    paths.dedup();
    paths
}

struct InspectedDag {
    dag: Arc<Dag>,
    sources: Stamp,
    /// [`Reads::dag_generation`] when it was loaded: `--watch` bumps it on every edit.
    generation: u64,
    loaded_at: Instant,
    dynamic_keys: bool,
}

struct SharedSnapshot {
    db: Stamp,
    snapshot: Arc<SnapshotDb>,
}

/// Every node's age, shared by the polls of one database state.
type NodeAges = Arc<HashMap<String, barca_service::db::NodeAge>>;
type Pinned = Arc<std::collections::HashSet<String>>;
/// When each source file of a graph was last modified, unix seconds, by the file part of a
/// node id (`barca_service::estimates::source_times_of`).
pub(crate) type SourceTimes = Arc<HashMap<String, i64>>;
/// What the newest ticks found about every node (`barca_service::health::checks`).
type Checks = Arc<barca_service::health::Checks>;

/// What the metadata database records of every schedule, shared by the polls of one database
/// state: its ticks and its failed ticks.
#[derive(Default)]
pub(crate) struct ScheduleFacts {
    pub(crate) ticks: HashMap<String, barca_service::schedule_standing::Ticks>,
    pub(crate) failures: HashMap<String, barca_service::db::ScheduleFailures>,
}

/// Schedule facts as kept: the database state they are of and the schedules they were read for.
type KeptScheduleFacts = (Stamp, Vec<String>, Arc<ScheduleFacts>);

/// What a status result was computed from.
#[derive(Clone)]
struct StatusKey {
    dag: Arc<Dag>,
    db: Stamp,
}

impl StatusKey {
    fn same(&self, other: &StatusKey) -> bool {
        Arc::ptr_eq(&self.dag, &other.dag) && self.db == other.db
    }
}

/// A status request: its targets, sample size and whether shapes are read.
pub(crate) type StatusQuery = (Vec<String>, usize, bool);

#[derive(Default)]
struct StatusResults {
    /// What every result here was computed from; a new key starts over.
    key: Option<StatusKey>,
    /// Each request's result, with when it was computed.
    results: HashMap<StatusQuery, (Instant, Arc<StatusResult>)>,
    /// Requests whose result is being computed again in the background.
    refreshing: std::collections::HashSet<StatusQuery>,
    /// Typical durations, `GET /state`'s other expensive part, with when they were read.
    durations: Option<(Instant, Arc<HashMap<String, Durations>>)>,
}

/// The last result computed for a request, whatever the graph and database were: what a poll
/// is answered with while the result for the current ones is computed ([`STATUS_WAIT`]).
struct Behind {
    key: StatusKey,
    result: Arc<StatusResult>,
}

/// The latest results and the recomputations under way ([`Reads::cached_status`]).
#[derive(Default)]
struct Latest {
    results: HashMap<StatusQuery, Behind>,
    /// Requests whose result for a newer graph or database is being computed.
    catching_up: std::collections::HashSet<StatusQuery>,
    /// Requests whose last recomputation failed: the next one is computed while it waits, so
    /// the failure is answered instead of an old result.
    failed: std::collections::HashSet<StatusQuery>,
}

/// How long a poll waits for the status of a database or graph that changed before it is
/// answered with the last result instead. Deciding the cache state of a million partition keys
/// takes seconds, and a run changes the database many times a second; most projects decide in
/// far less than this, and see every change at once.
pub(crate) const STATUS_WAIT: Duration = Duration::from_secs(1);

/// Typical durations and what they were read from.
type DurationsFor = (StatusKey, Arc<HashMap<String, Durations>>);

/// What [`Reads::cached_status`] finds kept for a request.
enum Kept {
    Fresh(Arc<StatusResult>),
    /// Older than [`STATUS_MAX_AGE`]: answered, and computed again in the background.
    Old(Arc<StatusResult>),
    Nothing,
}

/// The kept reads. One per server, shared by every handler ([`Reads::cache`]).
#[derive(Default)]
pub struct ReadCache {
    dag: Mutex<Option<InspectedDag>>,
    snapshot: tokio::sync::Mutex<Option<SharedSnapshot>>,
    status: Mutex<StatusResults>,
    latest: Mutex<Latest>,
    /// The last typical durations read, whatever the database was, and whether they are being
    /// read again for a newer one ([`Reads::cached_durations`]).
    latest_durations: Mutex<Option<DurationsFor>>,
    durations_catching_up: std::sync::atomic::AtomicBool,
    /// The last node ages read, and the database state they are of ([`Reads::cached_ages`]).
    /// An async lock, held while they are read, so that concurrent polls read them once.
    ages: tokio::sync::Mutex<Option<(Stamp, NodeAges)>>,
    /// The pinned assets last read, and the database state they are of
    /// ([`Reads::cached_pinned`]).
    pinned: tokio::sync::Mutex<Option<(Stamp, Pinned)>>,
    /// The paused nodes last read, and the database state they are of
    /// ([`Reads::cached_paused_nodes`]).
    paused_nodes: tokio::sync::Mutex<Option<(Stamp, Pinned)>>,
    /// Which schedules reach each node of the inspected graph as a target
    /// ([`Reads::cached_paths`]): the scheduler's walk, kept for as long as the graph is.
    paths: tokio::sync::Mutex<Option<(Arc<Dag>, Arc<barca_service::refresh_path::Paths>)>>,
    /// When each source file of the loaded graph was last modified
    /// ([`Reads::cached_source_times`]).
    source_times: Mutex<Option<(Arc<Dag>, SourceTimes)>>,
    /// How many times that walk ran (tests).
    pub(crate) paths_walks: std::sync::atomic::AtomicUsize,
    /// The last recorded ticks read, the database state they are of and the schedules they
    /// were read for ([`Reads::cached_ticks`]).
    ticks: tokio::sync::Mutex<Option<KeptScheduleFacts>>,
    /// What the newest ticks found, with the graph and the database state it is of
    /// ([`Reads::cached_checks`]).
    checks: tokio::sync::Mutex<Option<(StatusKey, Checks)>>,
    /// What node ages are folded from, kept so that a read after a run recorded a few rows
    /// reads those rows only ([`barca_service::db::NodeAgesIndex`]).
    ages_index: Arc<tokio::sync::Mutex<barca_service::db::NodeAgesIndex>>,
    /// Bumped each time a recomputation of the latest results ends.
    caught_up: tokio::sync::watch::Sender<u64>,
    /// Held while a status result is computed, so that concurrent polls compute it once.
    computing: tokio::sync::Mutex<()>,
    /// When `GET /state` was last asked (unix seconds): `health_view::keep_warm` works only while
    /// someone is looking.
    last_poll: std::sync::atomic::AtomicI64,
    /// The last key grids computed (`GET /assets/{name}/partitions/grid`), by node, with what
    /// they were computed from: kept until the graph or the database changes.
    grids: Mutex<HashMap<String, (StatusKey, Arc<barca_service::partition_grid::PartitionGrid>)>>,
    /// How many times a graph was loaded for inspection and a status was computed (tests).
    pub(crate) dag_loads: std::sync::atomic::AtomicUsize,
    pub(crate) status_computes: std::sync::atomic::AtomicUsize,
    /// How many times the tick record was read ([`Reads::cached_checks`]; tests).
    pub(crate) checks_reads: std::sync::atomic::AtomicUsize,
}

impl ReadCache {
    /// Note a `GET /state` from a client.
    pub(crate) fn polled(&self) {
        self.last_poll
            .store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
    }

    pub(crate) fn polled_within(&self, window: Duration) -> bool {
        let last = self.last_poll.load(Ordering::Relaxed);
        last > 0 && chrono::Utc::now().timestamp() - last <= window.as_secs() as i64
    }
}

/// The read side of the server's state: what it was started with, the graph it loaded, and
/// what the read routes keep between requests. A route that only reads takes this
/// (`State<Reads>`) and reaches nothing else.
#[derive(Clone)]
pub struct Reads {
    /// Artifact reads have capacity independent of pipeline execution.
    pub artifact_reads: Arc<tokio::sync::Semaphore>,
    pub config: Arc<ServeConfig>,
    /// The graph loaded from the configured files, shared with execution.
    pub sources: Sources,
    /// The kept reads.
    pub cache: Arc<ReadCache>,
    /// Why the metadata DB cannot be used, while it cannot: set when a read-only server finds
    /// it unusable (it keeps serving) or the scheduler stops on a metadata error, cleared when a
    /// read-only request reads it again. `GET /health` `metadata_error`.
    pub metadata_error: Arc<std::sync::RwLock<Option<String>>>,
    pub metadata_wal: Arc<std::sync::RwLock<Option<barca_service::db::WalCheckpoint>>>,
    /// Set when the scheduler stopped on a metadata error: the error then stays reported
    /// whatever a read finds.
    scheduler_stopped: Arc<std::sync::atomic::AtomicBool>,
}

impl Reads {
    pub fn new(
        config: Arc<ServeConfig>,
        scheduler_stopped: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            artifact_reads: Arc::new(tokio::sync::Semaphore::new(4)),
            sources: Sources::new(config.clone()),
            config,
            cache: Arc::default(),
            metadata_error: Arc::default(),
            metadata_wal: Arc::default(),
            scheduler_stopped,
        }
    }

    /// The graph as loaded, read again only when a configured file changed.
    pub async fn loaded_dag(&self) -> Result<Arc<Dag>, BarcaError> {
        self.sources.loaded_dag().await
    }

    /// Record what reading the metadata DB found: an unusable database is reported on
    /// `/health` until a read succeeds again. Other errors (a lock, I/O) leave it as it was.
    pub fn note_metadata<T>(&self, read: Result<T, BarcaError>) -> Result<T, BarcaError> {
        match &read {
            Ok(_) if !self.scheduler_stopped.load(Ordering::Relaxed) => {
                *self.metadata_error.write().unwrap() = None;
            }
            Err(e @ BarcaError::MetadataUnusable { .. }) => {
                *self.metadata_error.write().unwrap() = Some(e.to_string());
            }
            _ => {}
        }
        read
    }

    /// The shared snapshot of the metadata DB ([`Reads::read_snapshot`]): a copy taken when
    /// the database last changed, shared by every request until it changes again. What it
    /// finds is noted for `/health` ([`Reads::note_metadata`]).
    pub(crate) async fn snapshot_db(&self) -> Result<Arc<SnapshotDb>, BarcaError> {
        self.note_metadata(self.read_snapshot().await)
    }

    /// `barca status` of every node without artifact shapes, against `snapshot` of the database in
    /// state `db_state`: what `GET /state` and the `running` fields are built from, kept like every
    /// status result.
    pub(crate) async fn whole_status(
        &self,
        dag: &Arc<Dag>,
        db_state: &Stamp,
        snapshot: &Arc<SnapshotDb>,
    ) -> Result<Arc<StatusResult>, BarcaError> {
        self.status_for_targets(dag, db_state, snapshot, &[]).await
    }

    pub(crate) async fn status_for_targets(
        &self,
        dag: &Arc<Dag>,
        db_state: &Stamp,
        snapshot: &Arc<SnapshotDb>,
        targets: &[String],
    ) -> Result<Arc<StatusResult>, BarcaError> {
        let mut cfg = self.config.resolved.clone();
        cfg.db_path = snapshot.path.clone();
        let python = self.config.python.clone();
        let (graph, snapshot, names) = (dag.clone(), snapshot.clone(), targets.to_vec());
        self.cached_status(
            dag,
            db_state,
            (targets.to_vec(), 0, false),
            move || async move {
                let _snapshot = snapshot;
                barca_service::status::status_from_dag(&cfg, &names, &graph, &python, 0, false)
                    .await
            },
        )
        .await
    }

    /// The graph to decide cache states with: the sources as they are now, helper modules
    /// included. Loaded again only when something it was loaded from changed (see the module
    /// documentation); otherwise the kept one.
    pub async fn inspect_dag(&self) -> Result<Arc<Dag>, BarcaError> {
        let generation = self.sources.generation.load(Ordering::Relaxed);
        let kept = {
            let kept = self.cache.dag.lock().unwrap();
            kept.as_ref().and_then(|k| {
                let fresh = k.generation == generation
                    && !(k.dynamic_keys && k.loaded_at.elapsed() >= DYNAMIC_KEYS_MAX_AGE);
                fresh.then(|| (k.dag.clone(), k.sources.clone()))
            })
        };
        if let Some((dag, sources)) = kept
            && sources.again() == sources
        {
            return Ok(dag);
        }
        let dag = self.sources.current_dag().await?;
        self.cache.dag_loads.fetch_add(1, Ordering::Relaxed);
        let sources = Stamp::of(source_paths(&self.config.files, &dag));
        // An edit within the last moment may not show in the stamp yet: keep nothing.
        let keep = sources.settled(SystemTime::now(), SOURCES_SETTLED);
        let mut kept = self.cache.dag.lock().unwrap();
        *kept = keep.then(|| InspectedDag {
            dynamic_keys: has_dynamic_keys(&dag),
            dag: dag.clone(),
            sources,
            generation,
            loaded_at: Instant::now(),
        });
        Ok(dag)
    }

    /// The metadata DB to read ([`crate::snapshot::snapshot_of`]), shared with every other
    /// request until the database changes on disk.
    pub(crate) async fn read_snapshot(&self) -> Result<Arc<SnapshotDb>, BarcaError> {
        let db_path = &self.config.resolved.db_path;
        let mut shared = self.cache.snapshot.lock().await;
        let now = db_stamp(db_path);
        if let Some(s) = shared.as_ref()
            && s.db == now
        {
            return Ok(s.snapshot.clone());
        }
        let snapshot = Arc::new(crate::snapshot::snapshot_of(db_path).await?);
        // Taken after the stamp: a write in between makes the next request take another copy.
        *shared = now
            .settled(SystemTime::now(), DB_SETTLED)
            .then(|| SharedSnapshot {
                db: now,
                snapshot: snapshot.clone(),
            });
        Ok(snapshot)
    }

    /// The state of the metadata DB on disk now, for keying what is computed from it.
    pub(crate) fn db_state(&self) -> Stamp {
        db_stamp(&self.config.resolved.db_path)
    }

    /// The key grid of `id` computed over `dag` and the database in state `db`, if it is kept.
    pub(crate) fn kept_grid(
        &self,
        dag: &Arc<Dag>,
        db: &Stamp,
        id: &str,
    ) -> Option<Arc<barca_service::partition_grid::PartitionGrid>> {
        let key = StatusKey {
            dag: dag.clone(),
            db: db.clone(),
        };
        let grids = self.cache.grids.lock().unwrap();
        grids
            .get(id)
            .filter(|(k, _)| k.same(&key))
            .map(|(_, grid)| grid.clone())
    }

    /// Keep `grid`, computed over `dag` and the database in state `db`, if the database has
    /// settled: a grid read while a run writes is answered, not kept.
    pub(crate) fn keep_grid(
        &self,
        dag: &Arc<Dag>,
        db: &Stamp,
        grid: Arc<barca_service::partition_grid::PartitionGrid>,
    ) {
        if !db.settled(SystemTime::now(), DB_SETTLED) {
            return;
        }
        let key = StatusKey {
            dag: dag.clone(),
            db: db.clone(),
        };
        let mut grids = self.cache.grids.lock().unwrap();
        // A grid of an older graph or database is never answered again.
        grids.retain(|_, (k, _)| k.same(&key));
        grids.insert(grid.id.clone(), (key, grid));
    }

    /// `compute()`'s status result for `query` over `dag` and the database in state `db`,
    /// kept until either changes. Concurrent callers compute it once. A result older than
    /// [`STATUS_MAX_AGE`] is still answered, once, while it is computed again in the
    /// background, so a poll never waits for the recomputation that bounds its age.
    ///
    /// When the graph or the database changed since the last result, that is computed in the
    /// background and waited for up to [`STATUS_WAIT`]; a poll it does not land in time for is
    /// answered with the last result. During a run the database changes faster than the cache
    /// states of a big graph are decided, and without this every poll waited for a whole
    /// computation (seconds, at a million partition keys) only to find the database changed
    /// again. Only the first result is waited for whatever it takes.
    pub(crate) async fn cached_status<F, Fut>(
        &self,
        dag: &Arc<Dag>,
        db: &Stamp,
        query: StatusQuery,
        compute: F,
    ) -> Result<Arc<StatusResult>, BarcaError>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<StatusResult, BarcaError>> + Send + 'static,
    {
        let key = StatusKey {
            dag: dag.clone(),
            db: db.clone(),
        };
        match self.kept_status(&key, &query) {
            Kept::Fresh(result) => return Ok(result),
            Kept::Old(result) => {
                let state = self.clone();
                let db = db.clone();
                tokio::spawn(async move {
                    let _computing = state.cache.computing.lock().await;
                    let fresh = off_the_workers(compute).await;
                    let mut kept = state.cache.status.lock().unwrap();
                    kept.refreshing.remove(&query);
                    if let Ok(result) = fresh
                        && kept.key.as_ref().is_some_and(|k| k.same(&key))
                        && db.settled(SystemTime::now(), DB_SETTLED)
                    {
                        state.cache.status_computes.fetch_add(1, Ordering::Relaxed);
                        kept.results
                            .insert(query, (Instant::now(), Arc::new(result)));
                    }
                });
                return Ok(result);
            }
            Kept::Nothing => {}
        }
        let has_latest = {
            let latest = self.cache.latest.lock().unwrap();
            latest.results.get(&query).is_some_and(|previous| {
                !self.config.read_only || Arc::ptr_eq(&previous.key.dag, dag)
            }) && !latest.failed.contains(&query)
        };
        if has_latest {
            return Ok(self.catch_up(key, query, compute).await);
        }
        let _computing = self.cache.computing.lock().await;
        if let Kept::Fresh(result) | Kept::Old(result) = self.kept_status(&key, &query) {
            return Ok(result);
        }
        let result = Arc::new(off_the_workers(compute).await?);
        self.keep_status(&key, &query, &result);
        // Recomputed in the background again from now on.
        self.cache.latest.lock().unwrap().failed.remove(&query);
        Ok(result)
    }

    /// Keep `result`, computed for `key`: as the latest for `query`, and as its result for
    /// `key` when the database had settled.
    fn keep_status(&self, key: &StatusKey, query: &StatusQuery, result: &Arc<StatusResult>) {
        self.cache.status_computes.fetch_add(1, Ordering::Relaxed);
        if key.db.settled(SystemTime::now(), DB_SETTLED) {
            let mut kept = self.cache.status.lock().unwrap();
            renew(&mut kept, key);
            kept.results
                .insert(query.clone(), (Instant::now(), result.clone()));
        }
        self.cache.latest.lock().unwrap().results.insert(
            query.clone(),
            Behind {
                key: key.clone(),
                result: result.clone(),
            },
        );
    }

    /// Compute `query`'s result for `key` in the background (once at a time), and answer it if
    /// it lands within [`STATUS_WAIT`]; otherwise the latest result.
    async fn catch_up<F, Fut>(
        &self,
        key: StatusKey,
        query: StatusQuery,
        compute: F,
    ) -> Arc<StatusResult>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<StatusResult, BarcaError>> + Send + 'static,
    {
        let mut caught_up = self.cache.caught_up.subscribe();
        let start = {
            let mut latest = self.cache.latest.lock().unwrap();
            // Computed for these already (kept as the latest only: the database had not
            // settled).
            if let Some(behind) = latest.results.get(&query)
                && behind.key.same(&key)
            {
                return behind.result.clone();
            }
            latest.catching_up.insert(query.clone())
        };
        if start {
            let state = self.clone();
            let (key, query) = (key.clone(), query.clone());
            tokio::spawn(async move {
                let fresh = {
                    let _computing = state.cache.computing.lock().await;
                    off_the_workers(compute).await
                };
                match fresh {
                    Ok(result) => {
                        state.keep_status(&key, &query, &Arc::new(result));
                        state.cache.latest.lock().unwrap().failed.remove(&query);
                    }
                    Err(_) => {
                        state
                            .cache
                            .latest
                            .lock()
                            .unwrap()
                            .failed
                            .insert(query.clone());
                    }
                }
                state
                    .cache
                    .latest
                    .lock()
                    .unwrap()
                    .catching_up
                    .remove(&query);
                state.cache.caught_up.send_modify(|n| *n += 1);
            });
        }
        let deadline = tokio::time::Instant::now() + STATUS_WAIT;
        loop {
            {
                let latest = self.cache.latest.lock().unwrap();
                let behind = latest.results.get(&query).expect("a latest result is kept");
                if behind.key.same(&key) || !latest.catching_up.contains(&query) {
                    return behind.result.clone();
                }
            }
            if tokio::time::timeout_at(deadline, caught_up.changed())
                .await
                .is_err()
            {
                let latest = self.cache.latest.lock().unwrap();
                return latest.results[&query].result.clone();
            }
        }
    }

    /// Every node's age for the database in state `db`: one pass over its rows, kept until it
    /// changes, so that a view polling one group does not pay for it on every poll.
    pub(crate) async fn cached_ages(
        &self,
        db: &Stamp,
        db_path: &str,
    ) -> Result<NodeAges, BarcaError> {
        let mut kept = self.cache.ages.lock().await;
        if let Some((stamp, ages)) = kept.as_ref()
            && stamp == db
        {
            return Ok(ages.clone());
        }
        let (index, db_path) = (self.cache.ages_index.clone(), db_path.to_string());
        let ages = Arc::new(
            off_the_workers(move || async move { index.lock().await.read(&db_path).await }).await?,
        );
        *kept = Some((db.clone(), ages.clone()));
        Ok(ages)
    }

    /// The ids of the pinned assets for the database in state `db`, kept until it changes: what
    /// health reads to stop a failure at a pin (`barca_service::health`).
    pub(crate) async fn cached_pinned(
        &self,
        db: &Stamp,
        db_path: &str,
    ) -> Result<Pinned, BarcaError> {
        let mut kept = self.cache.pinned.lock().await;
        if let Some((stamp, pinned)) = kept.as_ref()
            && stamp == db
        {
            return Ok(pinned.clone());
        }
        let pinned: Pinned = Arc::new(
            barca_service::pins::list(db_path)
                .await?
                .into_iter()
                .map(|pin| pin.node_id)
                .collect(),
        );
        *kept = Some((db.clone(), pinned.clone()));
        Ok(pinned)
    }

    /// The ids of the paused nodes (`barca pause`) for the database in state `db`, kept until
    /// it changes: a tick skips a paused node, so it has no refresh path
    /// (`barca_service::refresh_path`).
    pub(crate) async fn cached_paused_nodes(
        &self,
        db: &Stamp,
        db_path: &str,
    ) -> Result<Pinned, BarcaError> {
        let mut kept = self.cache.paused_nodes.lock().await;
        if let Some((stamp, paused)) = kept.as_ref()
            && stamp == db
        {
            return Ok(paused.clone());
        }
        let paused: Pinned = Arc::new(
            barca_service::pauses::list(db_path)
                .await?
                .into_iter()
                .map(|pause| pause.id)
                .collect(),
        );
        *kept = Some((db.clone(), paused.clone()));
        Ok(paused)
    }

    /// Which schedules reach each node of `dag` as a target (`barca_service::refresh_path::Paths`,
    /// the scheduler's own walk). It depends on the graph alone and takes seconds on a graph
    /// of thousands of nodes and dozens of schedules, so it runs once per loaded graph, off
    /// the runtime's workers, and never per poll.
    pub(crate) async fn cached_paths(
        &self,
        dag: &Arc<Dag>,
    ) -> Result<Arc<barca_service::refresh_path::Paths>, BarcaError> {
        let mut kept = self.cache.paths.lock().await;
        if let Some((of, paths)) = kept.as_ref()
            && Arc::ptr_eq(of, dag)
        {
            return Ok(paths.clone());
        }
        self.cache
            .paths_walks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let graph = dag.clone();
        let paths = Arc::new(
            off_the_workers(
                move || async move { Ok(barca_service::refresh_path::Paths::of(&graph)) },
            )
            .await?,
        );
        *kept = Some((dag.clone(), paths.clone()));
        Ok(paths)
    }

    /// When each source file of `dag` was last modified (`barca_service::estimates`: what dates
    /// a code change), read once per loaded graph: an edit loads a new graph.
    pub(crate) fn cached_source_times(&self, dag: &Arc<Dag>) -> SourceTimes {
        let mut kept = self.cache.source_times.lock().unwrap();
        if let Some((of, times)) = kept.as_ref()
            && Arc::ptr_eq(of, dag)
        {
            return times.clone();
        }
        let times = Arc::new(barca_service::estimates::source_times_of(dag));
        *kept = Some((dag.clone(), times.clone()));
        times
    }

    /// What the database in state `db` records of `schedules` (scheduled node ids): their
    /// ticks ([`barca_service::schedule_standing::recorded`]) and failed ticks. `GET /schedule`,
    /// `GET /state` and `GET /nodes` all read where a schedule stands from it. Read once per
    /// database state.
    pub(crate) async fn cached_ticks(
        &self,
        db: &Stamp,
        db_path: &str,
        mut schedules: Vec<String>,
    ) -> Result<Arc<ScheduleFacts>, BarcaError> {
        if schedules.is_empty() {
            return Ok(Arc::default());
        }
        schedules.sort();
        schedules.dedup();
        let mut kept = self.cache.ticks.lock().await;
        if let Some((stamp, ids, ticks)) = kept.as_ref()
            && stamp == db
            && *ids == schedules
        {
            return Ok(ticks.clone());
        }
        let (ids, db_path) = (schedules.clone(), db_path.to_string());
        let ticks = Arc::new(
            off_the_workers(move || async move {
                Ok(ScheduleFacts {
                    ticks: barca_service::schedule_standing::recorded(&db_path, &ids).await?,
                    failures: barca_service::db::get_schedule_failures(&db_path).await?,
                })
            })
            .await?,
        );
        *kept = Some((db.clone(), schedules, ticks.clone()));
        Ok(ticks)
    }

    /// What the tick record says about the nodes of `dag` for the database in state `db`
    /// (`barca_service::health::checks`: two bounded reads for the whole graph), kept until
    /// either changes, so a poll that finds nothing changed reads nothing. A verdict's expiry
    /// is a time it carries, compared with the clock on each answer.
    pub(crate) async fn cached_checks(
        &self,
        dag: &Arc<Dag>,
        db: &Stamp,
        db_path: &str,
        ages: &NodeAges,
    ) -> Result<Checks, BarcaError> {
        let key = StatusKey {
            dag: dag.clone(),
            db: db.clone(),
        };
        let mut kept = self.cache.checks.lock().await;
        if let Some((of, checks)) = kept.as_ref()
            && of.same(&key)
        {
            return Ok(checks.clone());
        }
        self.cache
            .checks_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let zone = crate::config::zone_of(&self.config);
        let (graph, ages, db_path) = (dag.clone(), ages.clone(), db_path.to_string());
        let checks = Arc::new(
            off_the_workers(move || async move {
                barca_service::health::checks(&db_path, &graph, &ages, &zone).await
            })
            .await?,
        );
        *kept = Some((key, checks.clone()));
        Ok(checks)
    }

    /// Typical durations for the database in state `db`, kept like a status result (read
    /// again once older than [`STATUS_MAX_AGE`]). After a change they are read in the
    /// background and waited for up to [`STATUS_WAIT`], as a status result is: reading every
    /// node's recent runs takes seconds over millions of rows, and during a run the database
    /// changes on every poll.
    pub(crate) async fn cached_durations<F, Fut>(
        &self,
        dag: &Arc<Dag>,
        db: &Stamp,
        compute: F,
    ) -> Result<Arc<HashMap<String, Durations>>, BarcaError>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<HashMap<String, Durations>, BarcaError>>
            + Send
            + 'static,
    {
        let key = StatusKey {
            dag: dag.clone(),
            db: db.clone(),
        };
        {
            let kept = self.cache.status.lock().unwrap();
            if kept.key.as_ref().is_some_and(|k| k.same(&key))
                && let Some((born, d)) = &kept.durations
                && born.elapsed() < STATUS_MAX_AGE
            {
                return Ok(d.clone());
            }
        }
        let mut caught_up = self.cache.caught_up.subscribe();
        let latest = self.cache.latest_durations.lock().unwrap().clone();
        let Some(latest) = latest else {
            let durations = Arc::new(off_the_workers(compute).await?);
            self.keep_durations(&key, &durations);
            return Ok(durations);
        };
        if latest.0.same(&key) {
            return Ok(latest.1);
        }
        if !self
            .cache
            .durations_catching_up
            .swap(true, Ordering::AcqRel)
        {
            let state = self.clone();
            tokio::spawn(async move {
                if let Ok(durations) = off_the_workers(compute).await {
                    state.keep_durations(&key, &Arc::new(durations));
                }
                state
                    .cache
                    .durations_catching_up
                    .store(false, Ordering::Release);
                state.cache.caught_up.send_modify(|n| *n += 1);
            });
        }
        let deadline = tokio::time::Instant::now() + STATUS_WAIT;
        let _ = tokio::time::timeout_at(deadline, async {
            while self.cache.durations_catching_up.load(Ordering::Acquire) {
                if caught_up.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
        let now = self.cache.latest_durations.lock().unwrap().clone();
        Ok(now.map_or(latest.1, |(_, d)| d))
    }

    /// Keep `durations`, read for `key`: as the latest, and as the result for `key` when the
    /// database had settled.
    fn keep_durations(&self, key: &StatusKey, durations: &Arc<HashMap<String, Durations>>) {
        if key.db.settled(SystemTime::now(), DB_SETTLED) {
            let mut kept = self.cache.status.lock().unwrap();
            renew(&mut kept, key);
            kept.durations = Some((Instant::now(), durations.clone()));
        }
        *self.cache.latest_durations.lock().unwrap() = Some((key.clone(), durations.clone()));
    }

    /// What is kept for `query` under `key`; an old result is handed out for one background
    /// recomputation at a time, and fresh-looking until it lands.
    fn kept_status(&self, key: &StatusKey, query: &StatusQuery) -> Kept {
        let mut kept = self.cache.status.lock().unwrap();
        if !kept.key.as_ref().is_some_and(|k| k.same(key)) {
            return Kept::Nothing;
        }
        let Some((born, result)) = kept.results.get(query).cloned() else {
            return Kept::Nothing;
        };
        if born.elapsed() < STATUS_MAX_AGE || !kept.refreshing.insert(query.clone()) {
            return Kept::Fresh(result);
        }
        Kept::Old(result)
    }
}

/// Run `compute()` on a blocking-pool thread: deciding the cache state of 200k keys takes
/// seconds of CPU with few waits, and on a runtime worker it would hold up the requests queued
/// behind it there (a `/health` waited for a whole status computation).
pub(crate) async fn off_the_workers<F, Fut, T>(compute: F) -> Result<T, BarcaError>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, BarcaError>> + Send + 'static,
    T: Send + 'static,
{
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(compute()))
        .await
        .map_err(|e| BarcaError::Other(format!("status computation failed: {e}")))?
}

/// Start `kept` over when it holds results for another key than `key`.
fn renew(kept: &mut StatusResults, key: &StatusKey) {
    if !kept.key.as_ref().is_some_and(|k| k.same(key)) {
        *kept = StatusResults {
            key: Some(key.clone()),
            ..Default::default()
        };
    }
}

fn has_dynamic_keys(dag: &Dag) -> bool {
    dag.topo_order().into_iter().any(|id| {
        dag.get_node(id).is_some_and(|n| {
            n.decl
                .partitions
                .values()
                .any(|p| matches!(p, barca_service::model::PartitionSpec::Dynamic { .. }))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::AppState;

    const PIPELINE: &str = "from barca import asset\nfrom helpers import compute\n\n\
        @asset()\ndef first() -> dict:\n    return {\"n\": compute()}\n\n\
        @asset(inputs={\"first\": first})\ndef second(first: dict) -> dict:\n    return first\n";

    fn state_in(dir: &Path) -> AppState {
        state_with(dir, false)
    }

    fn state_with(dir: &Path, read_only: bool) -> AppState {
        let file = dir.join("pipeline.py");
        std::fs::write(&file, PIPELINE).unwrap();
        std::fs::write(dir.join("helpers.py"), "def compute():\n    return 1\n").unwrap();
        let mut resolved = barca_service::config::resolve_in(None, dir).unwrap();
        // Match the production layout: WAL sidecar churn belongs below .barca,
        // outside the import directory stamps whose changes invalidate the graph.
        std::fs::create_dir_all(dir.join(".barca")).unwrap();
        resolved.db_path = dir.join(".barca/metadata.db").display().to_string();
        // The graph's sources include the working directory (imports resolve from the project
        // root), which every test of this binary shares (`test_support::leave_source_tree`).
        // Tests that open the metadata create `.barca` in it, whatever `db_path` says, and a
        // build directory's first run has none yet: created while a test here polls, it is an
        // edit of a source directory, and the graph is rightly not kept. Create it before any
        // test here waits for its sources to be still.
        crate::test_support::leave_source_tree();
        barca_service::db::ensure_env_dirs(&resolved.env).unwrap();
        AppState::new(crate::ServeConfig {
            files: vec![file.display().to_string()],
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            watch: false,
            schedule: false,
            timezone: "utc".into(),
            python: "/nonexistent-barca-python".into(),
            resolved,
            read_only,
        })
    }

    async fn poll(state: &AppState) -> Vec<crate::views::NodeState> {
        crate::state_routes::state(
            axum::extract::State(state.clone()),
            axum::extract::Query(Default::default()),
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .unwrap()
        .0
    }

    fn loads(state: &AppState) -> (usize, usize) {
        (
            state.reads.cache.dag_loads.load(Ordering::Relaxed),
            state.reads.cache.status_computes.load(Ordering::Relaxed),
        )
    }

    /// The regression guard: a poll that finds nothing changed neither parses the sources nor
    /// decides a cache state again. An edit to a helper module the steps read, or a database
    /// write, is seen by the next poll.
    #[tokio::test]
    async fn an_unchanged_poll_reuses_the_graph_and_the_status() {
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path());
        barca_service::db::init_db(&state.config.resolved.db_path)
            .await
            .unwrap();
        std::thread::sleep(SOURCES_SETTLED + Duration::from_millis(100));

        let first = poll(&state).await;
        assert_eq!(loads(&state), (1, 1));
        for _ in 0..3 {
            poll(&state).await;
        }
        assert_eq!(
            loads(&state),
            (1, 1),
            "nothing changed: nothing is parsed or decided again"
        );
        let walks = |state: &AppState| state.reads.cache.paths_walks.load(Ordering::Relaxed);
        assert_eq!(walks(&state), 1, "the tick walk runs once per loaded graph");

        // The rollup sums the status result the poll computed: none is computed for it.
        let rollup = crate::state_routes::rollup(
            axum::extract::State(state.clone()),
            axum::extract::Query(Default::default()),
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .unwrap()
        .0;
        assert_eq!(rollup.root().nodes, first.len());
        assert_eq!(loads(&state), (1, 1), "the rollup reuses the kept status");

        // A helper module edit changes `first`'s run hash.
        std::fs::write(
            dir.path().join("helpers.py"),
            "def compute():\n    return 2\n",
        )
        .unwrap();
        poll(&state).await;
        assert_eq!(loads(&state), (2, 2), "the helper edit is seen at once");
        assert_eq!(walks(&state), 2, "a new graph is walked again");

        // A database write (another process's run) is seen at once.
        std::thread::sleep(SOURCES_SETTLED + Duration::from_millis(100));
        poll(&state).await;
        let before = loads(&state);
        barca_service::db::upsert_schedule_state(&state.config.resolved.db_path, "p.py:first", 1)
            .await
            .unwrap();
        poll(&state).await;
        assert_eq!(loads(&state), (before.0, before.1 + 1), "{first:?}");
    }

    /// The tick record is read once per state of the graph and the database, however many
    /// polls ask (#964): a poll that finds nothing changed reads nothing.
    #[tokio::test]
    async fn the_tick_record_is_read_once_until_something_changes() {
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path());
        let db = state.config.resolved.db_path.clone();
        barca_service::db::init_db(&db).await.unwrap();
        let dag = state.reads.inspect_dag().await.unwrap();
        let id = dag
            .topo_order()
            .into_iter()
            .find(|id| id.ends_with(":first"))
            .unwrap()
            .to_string();
        let tick = |slot: i64, run: &'static str| {
            let (db, id) = (db.clone(), id.clone());
            async move {
                use barca_service::db::{NewTick, TickDecision, TickTargetOutcome};
                let new = NewTick {
                    schedule_id: &id,
                    scheduled_at: slot,
                    action: TickDecision::Fired,
                    skipped_for: None,
                    run_id: Some(run),
                };
                barca_service::db::record_tick(&db, new).await.unwrap();
                let targets = [(id.clone(), TickTargetOutcome::UpToDate)];
                barca_service::db::record_tick_finished(
                    &db,
                    &id,
                    slot,
                    run,
                    slot as f64 + 2.0,
                    "success",
                    &targets,
                )
                .await
                .unwrap();
            }
        };
        let reads = |state: &AppState| state.reads.cache.checks_reads.load(Ordering::Relaxed);
        let now = chrono::Utc::now().timestamp();
        tick(now - 120, "run-1").await;
        std::thread::sleep(SOURCES_SETTLED + Duration::from_millis(100));

        let rows = poll(&state).await;
        let first = rows.iter().find(|n| n.status.id == id).unwrap();
        let check = first.status.last_check.as_ref().expect("its last check");
        assert_eq!(check.schedule, id);
        assert_eq!(
            check.outcome,
            barca_service::db::TickTargetOutcome::UpToDate,
            "{rows:?}"
        );
        let after_first = reads(&state);
        assert!(after_first >= 1);
        for _ in 0..3 {
            poll(&state).await;
        }
        assert_eq!(
            reads(&state),
            after_first,
            "nothing changed: nothing is read"
        );

        // A newer tick is a database write: the next poll reads the record again.
        tick(now - 60, "run-2").await;
        std::thread::sleep(SOURCES_SETTLED + Duration::from_millis(100));
        let rows = poll(&state).await;
        assert!(reads(&state) > after_first);
        let first = rows.iter().find(|n| n.status.id == id).unwrap();
        let at = chrono::DateTime::from_timestamp(now - 58, 0).unwrap();
        assert_eq!(
            first.status.last_check.as_ref().unwrap().at,
            at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        );
    }

    #[test]
    fn a_stamp_sees_an_edit_a_new_file_and_a_removed_one() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.py");
        let b = dir.path().join("b.py");
        std::fs::write(&a, "x = 1\n").unwrap();
        let stamp = Stamp::of([a.clone(), b.clone()]);
        assert_eq!(stamp.again(), stamp);
        std::fs::write(&a, "x = 22\n").unwrap();
        assert_ne!(stamp.again(), stamp, "an edit");
        let stamp = stamp.again();
        std::fs::write(&b, "").unwrap();
        assert_ne!(
            stamp.again(),
            stamp,
            "a file created where an import looked"
        );
        let stamp = stamp.again();
        std::fs::remove_file(&a).unwrap();
        assert_ne!(stamp.again(), stamp, "a removed file");
    }

    #[test]
    fn a_stamp_is_trusted_only_once_its_files_have_been_still() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.py");
        std::fs::write(&a, "x = 1\n").unwrap();
        let stamp = Stamp::of([a.clone()]);
        let now = SystemTime::now();
        assert!(!stamp.settled(now, Duration::from_secs(2)));
        assert!(stamp.settled(now + Duration::from_secs(3), Duration::from_secs(2)));
    }

    /// A database change (a run writing it) is answered at once with the last result while
    /// the new one is computed, when that takes longer than [`STATUS_WAIT`]; a quick one is
    /// waited for; a failed one is reported on the next request instead of hidden.
    #[tokio::test]
    async fn a_slow_status_after_a_change_is_answered_with_the_last_one_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path());
        let db_path = state.config.resolved.db_path.clone();
        barca_service::db::init_db(&db_path).await.unwrap();
        let dag = state.reads.inspect_dag().await.unwrap();
        let snapshot = state.reads.read_snapshot().await.unwrap();
        let base = (*state
            .reads
            .whole_status(&dag, &state.reads.db_state(), &snapshot)
            .await
            .unwrap())
        .clone();
        let tagged = |tag: &str| {
            let mut result = base.clone();
            result.target = Some(tag.to_string());
            result
        };
        let query: StatusQuery = (vec!["test".into()], 0, false);
        let ask = |compute: Box<dyn FnOnce() -> Result<StatusResult, BarcaError> + Send>,
                   delay: Duration| {
            let (state, dag, query) = (state.clone(), dag.clone(), query.clone());
            async move {
                let db = state.reads.db_state();
                state
                    .reads
                    .cached_status(&dag, &db, query, move || async move {
                        tokio::time::sleep(delay).await;
                        compute()
                    })
                    .await
                    .map(|r| r.target.clone().unwrap())
            }
        };
        let write = |run: &'static str| {
            let db_path = db_path.clone();
            async move {
                barca_service::db::create_run(&db_path, run, "get", "[]", None, Some(1))
                    .await
                    .unwrap();
            }
        };

        let one = tagged("one");
        assert_eq!(
            ask(Box::new(move || Ok(one)), Duration::ZERO)
                .await
                .unwrap(),
            "one"
        );

        // Slow: answered with the last result within the wait, then caught up.
        write("a").await;
        let two = tagged("two");
        let asked = Instant::now();
        let answer = ask(Box::new(move || Ok(two)), Duration::from_secs(3)).await;
        assert_eq!(answer.unwrap(), "one");
        assert!(asked.elapsed() < STATUS_WAIT + Duration::from_millis(500));
        tokio::time::sleep(Duration::from_secs(3)).await;
        let answer = ask(Box::new(|| panic!("computed already")), Duration::ZERO).await;
        assert_eq!(answer.unwrap(), "two");

        // Quick: waited for, so a small project sees every change at once.
        write("b").await;
        let three = tagged("three");
        let answer = ask(Box::new(move || Ok(three)), Duration::from_millis(50)).await;
        assert_eq!(answer.unwrap(), "three");

        // Failed: this request gets the last result; the next computes, and fails, itself.
        write("c").await;
        let failing = || Err(BarcaError::Db("database unusable".into()));
        let answer = ask(Box::new(failing), Duration::ZERO).await;
        assert_eq!(answer.unwrap(), "three");
        for _ in 0..2 {
            let answer = ask(Box::new(failing), Duration::ZERO).await;
            assert!(
                answer.is_err(),
                "a failure is not hidden behind an old result"
            );
        }
        let four = tagged("four");
        assert_eq!(
            ask(Box::new(move || Ok(four)), Duration::ZERO)
                .await
                .unwrap(),
            "four"
        );
    }

    /// Both server modes read a current WAL database in place without migrating it.
    #[tokio::test]
    async fn read_only_server_reads_current_schema_in_place() {
        for read_only in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let state = state_with(dir.path(), read_only);
            barca_service::db::init_db(&state.config.resolved.db_path)
                .await
                .unwrap();
            let snapshot = state.reads.read_snapshot().await.unwrap();
            assert!(
                barca_service::db::is_read_view(&snapshot.path),
                "read_only = {read_only}"
            );
        }
    }

    #[tokio::test]
    async fn read_only_warms_at_start_even_when_the_writer_never_settles() {
        let dir = tempfile::tempdir().unwrap();
        let state = state_with(dir.path(), true);
        barca_service::db::init_db(&state.config.resolved.db_path)
            .await
            .unwrap();
        // A future mtime makes the database persistently unsettled without a racing writer.
        std::fs::File::open(&state.config.resolved.db_path)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(SystemTime::now() + Duration::from_secs(3600)),
            )
            .unwrap();
        assert!(
            !state
                .reads
                .db_state()
                .still_for(crate::health_view::WARM_AFTER_STILL)
        );
        let warming = tokio::spawn(crate::health_view::keep_warm(state.clone()));
        let warmed = tokio::time::timeout(Duration::from_secs(5), async {
            while loads(&state).1 == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if warmed.is_err() {
            state.lifecycle.shutdown.cancel();
            warming.await.unwrap();
            panic!("the first status was not computed without a client or a settled DB");
        }
        // A client keeps warming active; the writer's next settled change is picked up.
        poll(&state).await;
        let before = loads(&state).1;
        std::fs::File::open(&state.config.resolved.db_path)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new().set_modified(SystemTime::now() - Duration::from_secs(5)),
            )
            .unwrap();
        let refreshed = tokio::time::timeout(Duration::from_secs(5), async {
            while loads(&state).1 <= before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        state.lifecycle.shutdown.cancel();
        warming.await.unwrap();
        refreshed.expect("a settled change is warmed again while a client polls");
    }

    #[tokio::test]
    async fn health_and_graph_routes_answer_while_large_status_computes() {
        use axum::extract::State;
        let dir = tempfile::tempdir().unwrap();
        let state = state_with(dir.path(), true);
        let mut source = String::from("from barca import asset\n");
        for i in 0..1000 {
            source.push_str(&format!("@asset()\ndef node_{i}():\n    return {i}\n"));
        }
        std::fs::write(&state.config.files[0], source).unwrap();
        barca_service::db::init_db(&state.config.resolved.db_path)
            .await
            .unwrap();
        let computing = tokio::spawn({
            let state = state.clone();
            async move { crate::health_view::state_rows(&state).await.unwrap() }
        });
        tokio::task::yield_now().await;
        // What is asserted is that both routes answer beside the computation, and it beside
        // them: a route stuck behind it fails the limit. The limit is not a measure of how
        // long a route may take. It was one second, which the two routes' own work (0.1 s
        // here on an idle machine, the status itself 0.2 s) passed on a busy one.
        for _ in 0..3 {
            let started = Instant::now();
            let _ = crate::state_routes::health(State(state.clone())).await;
            let _ = crate::assets::assets(State(state.reads.clone()))
                .await
                .unwrap();
            assert!(started.elapsed() < crate::test_support::LIMIT);
            tokio::task::yield_now().await;
        }
        assert_eq!(computing.await.unwrap().len(), 1000);
    }
}
