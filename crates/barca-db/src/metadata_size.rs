//! How much of the size limit the metadata database may use, and keeping it there.
//!
//! The database is counted in `[cache] max_size` and eviction cannot delete it, so a database
//! that outgrows the limit makes every check evict artifacts for nothing (41 GB against a
//! 13 GB limit whose artifacts took 7 GB). [`trim`] keeps it within [`allowance`]: past it, this
//! removes what explains or reports history and leaves what a cache decision reads, in this
//! order, down to [`LOW_WATERMARK_PERCENT`] of it:
//!
//! 1. `components` of superseded rows, and those written before they were split from
//!    `definition_components`. Only a node's latest success is ever read, and the digests never
//!    decide anything: a node without them says a plain `changed`.
//! 2. `runs.outcome_json`, except the last [`KEPT_OUTCOMES`] runs'. `GET /runs/{id}` then
//!    answers from the run's own row.
//! 3. Rows older than their node's latest success whose artifact file is gone. A return to that
//!    exact state computes again. A row whose file is on disk stays: it is what names the file.
//! 4. Runs and their logs, oldest first, except the last [`KEPT_RUNS`], a run still running and
//!    a run in the queue.
//!
//! Each batch takes the database lock for itself, so a run's writes go on between batches.
//! SQLite reuses freed pages but does not give them back, and a page a row left half empty still
//! counts as used, so only `VACUUM` says what the database really takes. Steps 3 and 4 delete
//! history, so under `barca gc` each waits for one and runs only if that was not enough: with a
//! run alive, they wait. A pass with a budget does not wait (below).
//!
//! **`VACUUM` is for `barca gc` only.** It rewrites the live data with the lock held and cannot
//! be cut short, so a pass with a time budget (the check after a command or a run, `serve`'s
//! minute checkpoint) never runs one, and with it no checkpoint under the lock. Such a pass
//! measures the database by its used size, the pages that hold data (`page_count` less
//! `freelist_count`, times `page_size`; the log is left out, only a checkpoint shrinks it), and
//! orders 3 and 4 run without waiting for a `VACUUM`: SQLite reuses the pages their deletes free,
//! so the used size comes under the share while the file keeps its length until `barca gc`
//! ([`Trimmed::vacuum_deferred`]). A pass reports the longest hold of the lock it took
//! ([`Trimmed::longest_hold_ms`]).

use crate::db;
use barca_model::BarcaError;
use barca_model::cache_size::human;
use libsql::Connection;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The largest share of the disk the database gets, however large the limit.
const LARGEST_ALLOWANCE: u64 = 1 << 30;
/// The database gets this share of the limit.
const ALLOWANCE_PERCENT: u64 = 10;
/// Trimming stops once the database holds at most this share of its allowance.
const LOW_WATERMARK_PERCENT: u64 = 80;
/// `components` larger than this were written before definitions were stored once. A row's own
/// part names its inputs, in a few hundred bytes.
const OVERSIZED_COMPONENTS: u64 = 16 * 1024;
const KEPT_OUTCOMES: i64 = 100;
const KEPT_RUNS: i64 = 1000;
/// Row ids one batch looks at, and runs one batch changes.
const ID_SPAN: i64 = 2000;
const RUN_BATCH: i64 = 200;
/// How long one batch of step 4 deletes for before it lets the lock go: a run's logs can be
/// thousands of lines, and 200 runs of 100 lines each held the lock for 0.4 to 1.1 s.
const RUN_BATCH_TIME: Duration = Duration::from_millis(100);

/// What the metadata database may use of `limit` (`None`: `[cache] max_size` is off).
pub fn allowance(limit: Option<u64>) -> u64 {
    limit.map_or(LARGEST_ALLOWANCE, |limit| {
        (limit / 100 * ALLOWANCE_PERCENT).min(LARGEST_ALLOWANCE)
    })
}

/// What one [`trim`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trimmed {
    pub components: u64,
    pub outcomes: u64,
    pub rows: u64,
    pub runs: u64,
    pub before_bytes: u64,
    pub after_bytes: u64,
    /// Every step was tried: what is left is not removable now.
    pub finished: bool,
    /// Stopped because time ran out, not to wait for a moment with no run alive.
    pub out_of_time: bool,
    /// The bytes the pages that hold data take (the file less its free pages), before and after
    /// the pass. A pass with a time budget works to this size, not the file's.
    #[serde(default)]
    pub used_before_bytes: u64,
    #[serde(default)]
    pub used_after_bytes: u64,
    /// A run was running or queued (this one, by id) so the tiers that delete history (old results,
    /// old runs and logs) did not run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_run: Option<String>,
    /// The pass could not get a lock within [`LOCK_WAIT`] and stopped.
    #[serde(default)]
    pub busy: bool,
    /// The database lacks an index an online pass needs (an older format, which `barca gc` or
    /// the next full open migrates), or the pass failed.
    #[serde(default)]
    pub needs_gc: bool,
    /// A full `VACUUM` was wanted and not run: the pass had a time budget (only `barca gc` runs
    /// one) or a run was alive. The file keeps its size until `barca gc`.
    #[serde(default)]
    pub vacuum_deferred: bool,
    /// A full `VACUUM` ran.
    #[serde(default)]
    pub vacuumed: bool,
    /// The longest time one hold of the database lock lasted in the pass, in milliseconds.
    #[serde(default)]
    pub longest_hold_ms: u64,
    /// The pass was told to stop ([`Watch::stop`]) and did, between two batches: what it
    /// cleared is kept and the next pass goes on from there.
    #[serde(default)]
    pub stopped: bool,
    /// A full `VACUUM` was wanted and not run because the filesystem has less free space than
    /// the rewrite needs: `(needed, available)` in bytes (#750).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vacuum_no_space: Option<(u64, u64)>,
}

/// What `barca gc` gives a pass that runs until it is done (#750, #754): whether to say how
/// far it is, and a flag that stops it at the next batch.
#[derive(Debug, Clone, Default)]
pub struct Watch {
    /// Print a line on stderr at each step, and every [`PROGRESS_EVERY`] within one.
    pub progress: bool,
    /// Set (by Ctrl-C) to stop the pass between two batches. A `VACUUM` that has started
    /// cannot be stopped; one that has not is not started.
    pub stop: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    /// What the runs in flight in this process hold, asked before each batch that deletes
    /// history (#1082). With it, a pass inside `barca serve` deletes old history beside its
    /// own live runs; without it, it waits for a moment with no run running or queued.
    pub held: Option<HeldBy>,
}

/// What the runs in flight in one process hold of a database's history.
#[derive(Debug, Clone, Default)]
pub struct Held {
    /// The ids of those runs.
    pub run_ids: HashSet<String>,
    /// The run hashes they decided on: a result with one of them is theirs to read.
    pub run_hashes: HashSet<String>,
    /// One of them has not planned yet: what it will read is not known.
    pub unresolved: bool,
}

/// The process's answer to "what do your runs hold now" ([`Watch::held`]).
#[derive(Clone)]
pub struct HeldBy(pub std::sync::Arc<dyn Fn() -> Held + Send + Sync>);

impl std::fmt::Debug for HeldBy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldBy")
    }
}

impl Watch {
    fn stopped(&self) -> bool {
        self.stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::Relaxed))
    }

    fn say(&self, line: impl FnOnce() -> String) {
        if self.progress {
            barca_model::errln!("[barca] gc: metadata: {}", line());
        }
    }
}

/// How often a pass that reports its progress says how far a step is.
const PROGRESS_EVERY: Duration = Duration::from_secs(5);

/// What each step of a pass does, as its progress lines name it.
const STEPS: [&str; 4] = [
    "clearing component records of superseded results",
    "clearing old run reports",
    "removing old results whose file is gone",
    "removing old runs and their logs",
];

impl Trimmed {
    pub fn removed(&self) -> bool {
        self.components + self.outcomes + self.rows + self.runs > 0
    }

    /// The pass freed something: it cleared records or the file shrank.
    pub fn progressed(&self) -> bool {
        self.removed() || self.after_bytes < self.before_bytes
    }
}

/// A hold of the database lock: the longest of a pass is what it reports.
struct Hold<'a> {
    longest: &'a AtomicU64,
    since: Instant,
}

impl<'a> Hold<'a> {
    fn start(longest: &'a AtomicU64) -> Self {
        Self {
            longest,
            since: Instant::now(),
        }
    }
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        let micros = self.since.elapsed().as_micros() as u64;
        self.longest.fetch_max(micros, Ordering::Relaxed);
    }
}

/// Where a pass that ran out of time stopped: (step, row id), by database. A later pass in this
/// process goes on from there instead of looking at the rows it kept again.
static RESUME: Mutex<Option<HashMap<String, (u8, i64)>>> = Mutex::new(None);

fn resume_at(db_path: &str) -> (u8, i64) {
    RESUME
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|at| at.get(db_path).copied())
        .unwrap_or((0, 0))
}

fn save_resume(db_path: &str, at: Option<(u8, i64)>) {
    let mut resume = RESUME.lock().unwrap();
    let map = resume.get_or_insert_with(HashMap::new);
    match at {
        Some(at) => map.insert(db_path.to_string(), at),
        None => map.remove(db_path),
    };
}

fn failed(what: &str) -> impl Fn(libsql::Error) -> BarcaError + '_ {
    move |e| BarcaError::Db(format!("failed to trim the metadata database: {what}: {e}"))
}

async fn scalar(conn: &Connection, sql: &str) -> Result<i64, BarcaError> {
    let mut rows = conn.query(sql, ()).await.map_err(failed(sql))?;
    match rows.next().await.map_err(failed(sql))? {
        Some(row) => Ok(row.get::<Option<i64>>(0).map_err(failed(sql))?.unwrap_or(0)),
        None => Ok(0),
    }
}

/// The bytes the database's pages hold, freed pages left out.
async fn used_bytes(conn: &Connection) -> Result<u64, BarcaError> {
    let page_size = scalar(conn, "PRAGMA page_size").await?;
    let pages = scalar(conn, "PRAGMA page_count").await?;
    let free = scalar(conn, "PRAGMA freelist_count").await?;
    Ok((pages.saturating_sub(free).saturating_mul(page_size)).max(0) as u64)
}

fn file_bytes(db_path: &str) -> u64 {
    std::fs::metadata(db_path).map_or(0, |m| m.len())
}

/// The id of a node's latest success with a result, for a row `m` of `materializations`.
const LATEST_SUCCESS: &str = "(SELECT s.id FROM materializations s INDEXED BY idx_mat_node_latest \
     WHERE s.node_id = m.node_id AND s.status = 'success' AND s.artifact_path IS NOT NULL \
     ORDER BY s.id DESC LIMIT 1)";

async fn ids_in(conn: &Connection, filter: &str, from: i64) -> Result<Vec<i64>, BarcaError> {
    Ok(rows_in(conn, filter, from)
        .await?
        .into_iter()
        .map(|(id, _)| id)
        .collect())
}

/// The rows after `from` that match `filter`: each one's id and run hash.
async fn rows_in(
    conn: &Connection,
    filter: &str,
    from: i64,
) -> Result<Vec<(i64, Option<String>)>, BarcaError> {
    let sql = format!(
        "SELECT m.id, m.run_hash FROM materializations m WHERE m.id > {from} AND m.id <= {} \
         AND {filter}",
        from.saturating_add(ID_SPAN)
    );
    let mut rows = conn.query(&sql, ()).await.map_err(failed("find rows"))?;
    let mut found = Vec::new();
    while let Some(row) = rows.next().await.map_err(failed("find rows"))? {
        found.push((
            row.get::<i64>(0).map_err(failed("find rows"))?,
            row.get::<Option<String>>(1).map_err(failed("find rows"))?,
        ));
    }
    Ok(found)
}

/// One batch of step 1 or 3, over the ids after `from`. The number of rows changed.
///
/// With `held` (a pass beside live runs, #1082), step 3 leaves the rows those runs wrote, the
/// rows of every run that is running or queued, and the results whose run hash one of them
/// decided on.
async fn row_batch(
    conn: &Connection,
    step: u8,
    from: i64,
    held: Option<&Held>,
) -> Result<u64, BarcaError> {
    if step == 0 {
        let filter = format!(
            "m.components IS NOT NULL AND (octet_length(m.components) > {OVERSIZED_COMPONENTS} \
             OR m.id < {LATEST_SUCCESS})"
        );
        let ids = ids_in(conn, &filter, from).await?;
        if ids.is_empty() {
            return Ok(0);
        }
        return db::materializations::clear_components(conn, &ids)
            .await
            .map_err(failed("clear components"));
    }
    // The newest byte change of a node stays: `barca status` shows it.
    let filter = format!(
        "m.id < {LATEST_SUCCESS} \
         AND NOT (m.status = 'success' AND m.artifact_path IS NOT NULL AND m.evicted_at IS NULL) \
         AND NOT (m.bytes_changed = 1 AND m.id = (SELECT max(c.id) FROM materializations c \
             INDEXED BY idx_mat_changed WHERE c.node_id = m.node_id AND c.bytes_changed = 1))"
    );
    let ids: Vec<i64> = match held {
        None => ids_in(conn, &filter, from).await?,
        Some(held) => {
            let filter = format!(
                "{filter} AND (m.run_id IS NULL OR (m.run_id NOT IN (SELECT run_id FROM runs \
                 WHERE status = 'running') AND m.run_id NOT IN (SELECT run_id FROM run_queue)))"
            );
            rows_in(conn, &filter, from)
                .await?
                .into_iter()
                .filter(|(_, hash)| {
                    hash.as_ref()
                        .is_none_or(|hash| !held.run_hashes.contains(hash))
                })
                .map(|(id, _)| id)
                .collect()
        }
    };
    if ids.is_empty() {
        return Ok(0);
    }
    db::materializations::delete_rows(conn, &ids)
        .await
        .map_err(failed("delete rows"))
}

/// One batch of step 4: the oldest runs that may go, logs first.
async fn run_batch(conn: &Connection) -> Result<u64, BarcaError> {
    let sql = format!(
        "SELECT run_id FROM runs WHERE parent_run_id IS NULL AND id < (SELECT id FROM runs WHERE parent_run_id IS NULL ORDER BY id DESC LIMIT 1 \
         OFFSET {}) AND status != 'running' AND run_id NOT IN (SELECT run_id FROM run_queue) \
         ORDER BY id LIMIT {RUN_BATCH}",
        KEPT_RUNS - 1
    );
    let mut rows = conn.query(&sql, ()).await.map_err(failed("find runs"))?;
    let mut runs = Vec::new();
    while let Some(row) = rows.next().await.map_err(failed("find runs"))? {
        runs.push(row.get::<String>(0).map_err(failed("find runs"))?);
    }
    drop(rows);
    let started = Instant::now();
    let mut deleted = 0;
    for run in &runs {
        db::with_tx(conn, "BEGIN IMMEDIATE", "prune run and attempts", async {
            db::runs::delete_logs(conn, run)
                .await
                .map_err(failed("delete logs"))?;
            db::runs::delete_run(conn, run)
                .await
                .map_err(failed("delete runs"))?;
            Ok(())
        })
        .await?;
        deleted += 1;
        // The rest are found again by the next batch, under its own hold of the lock.
        if started.elapsed() >= RUN_BATCH_TIME {
            break;
        }
    }
    Ok(deleted)
}

/// Definitions no remaining row names. Only with no run alive: a starting run writes its
/// definitions before its rows.
async fn drop_unnamed_definitions(conn: &Connection) -> Result<(), BarcaError> {
    db::materializations::delete_unnamed_definitions(conn)
        .await
        .map_err(failed("delete definitions"))?;
    Ok(())
}

/// Bring `db_path` within `allowance`, for at most `time` (`None`: until it is done, as `barca
/// gc` does, and the only case that runs `VACUUM`). `None` when its file is within the allowance
/// already.
pub async fn trim(
    db_path: &str,
    allowance: u64,
    time: Option<Duration>,
) -> Result<Option<Trimmed>, BarcaError> {
    trim_as(db_path, allowance, time, time.is_some(), &Watch::default()).await
}

/// [`trim`], with `online` saying whether it runs inside `barca serve`: then it never runs
/// `VACUUM`, deletes no history while a run is running or queued, and waits at most
/// [`LOCK_WAIT`] for a lock. Otherwise (`barca gc`, a CLI command) it is as it was: it waits for
/// the locks and runs a `VACUUM` when no run is alive, whatever its budget.
pub async fn trim_as(
    db_path: &str,
    allowance: u64,
    time: Option<Duration>,
    online: bool,
    watch: &Watch,
) -> Result<Option<Trimmed>, BarcaError> {
    // The budget starts here: before the schema check and every wait for a lock.
    let deadline = time.map(|time| Instant::now() + time);
    let before_bytes = file_bytes(db_path);
    if before_bytes <= allowance {
        return Ok(None);
    }
    let longest = AtomicU64::new(0);
    let vacuum_allowed = !online;
    let busy = |used: u64| Trimmed {
        before_bytes,
        after_bytes: before_bytes,
        used_before_bytes: used,
        used_after_bytes: used,
        finished: false,
        busy: true,
        longest_hold_ms: longest.load(Ordering::Relaxed).div_ceil(1000),
        ..Trimmed::default()
    };
    if vacuum_allowed {
        db::init_db(db_path).await?;
    }
    let Some((used_before, ready)) = used_now(db_path, vacuum_allowed, &longest).await? else {
        return Ok(Some(busy(0)));
    };
    if !ready {
        // Not an error of every command: the pass is skipped, remembered, and left to `barca gc`.
        return Ok(Some(Trimmed {
            needs_gc: true,
            busy: false,
            ..busy(used_before)
        }));
    }
    if !vacuum_allowed && used_before <= allowance {
        // The data fits its share; only the file is long, and only `barca gc` shortens it.
        return Ok(Some(Trimmed {
            before_bytes,
            after_bytes: before_bytes,
            used_before_bytes: used_before,
            used_after_bytes: used_before,
            finished: true,
            vacuum_deferred: true,
            longest_hold_ms: longest.load(Ordering::Relaxed).div_ceil(1000),
            ..Trimmed::default()
        }));
    }
    let target = allowance / 100 * LOW_WATERMARK_PERCENT;
    let out_of_time = || deadline.is_some_and(|deadline| Instant::now() >= deadline);
    let mut done = Trimmed {
        before_bytes,
        used_before_bytes: used_before,
        finished: true,
        ..Trimmed::default()
    };
    let (mut step, mut from) = resume_at(db_path);
    // Whether the file may hold space only `VACUUM` gives back, and the step that last asked.
    let (mut dirty, mut asked) = (true, None);
    watch.say(|| {
        format!(
            "{} of data in a {} file, over its {} share; trimming to {}",
            human(used_before),
            human(before_bytes),
            human(allowance),
            human(target)
        )
    });
    let (mut said_step, mut said_at) = (u8::MAX, Instant::now());
    'steps: while step < 4 {
        if watch.stopped() {
            done.finished = false;
            done.stopped = true;
            break;
        }
        if vacuum_allowed && step >= 2 && dirty && asked != Some(step) {
            asked = Some(step);
            match vacuum(db_path, vacuum_allowed, &longest, watch).await? {
                Vacuum::Ran => {}
                skipped => {
                    done.finished = false;
                    done.vacuum_deferred = true;
                    if let Vacuum::NoSpace { needed, available } = skipped {
                        done.vacuum_no_space = Some((needed, available));
                    }
                    break;
                }
            }
            done.vacuumed = true;
            dirty = false;
        }
        if watch.progress && (said_step != step || said_at.elapsed() >= PROGRESS_EVERY) {
            (said_step, said_at) = (step, Instant::now());
            watch.say(|| {
                format!(
                    "step {} of 4, {}: so far {} component records and {} run reports \
                     cleared, {} old results and {} old runs removed",
                    step + 1,
                    STEPS[step as usize],
                    done.components,
                    done.outcomes,
                    done.rows,
                    done.runs
                )
            });
        }
        let Some(_guard) = guard(db_path, vacuum_allowed).await else {
            done.busy = true;
            done.finished = false;
            break;
        };
        let _hold = Hold::start(&longest);
        let Some((_handle, conn)) = connect(db_path, vacuum_allowed).await? else {
            done.busy = true;
            done.finished = false;
            break;
        };
        if used_bytes(&conn).await? <= target {
            break;
        }
        // The tiers that delete history (old results, old runs and their logs) wait for a
        // moment with no run running or queued, of any owner: a pass with a budget cannot tell a
        // run that is gone from one that is only not ours, and a row a live run or a pin still
        // reads is not told from one nothing reads. `barca gc` makes its own check.
        //
        // With the process's own answer to what its runs hold ([`Watch::held`], #1082), the
        // pass goes on beside them: every run that is running is one of this process's, each
        // has planned, and their rows and the results they decided on are left.
        let mut held = None;
        if !vacuum_allowed && step >= 2 {
            let now = watch.held.as_ref().map(|by| (by.0)());
            match foreign_run(&conn, db_path, now.as_ref()).await {
                Some(run) => {
                    done.live_run = Some(run);
                    done.finished = false;
                    break;
                }
                None => held = now,
            }
        }
        match step {
            0 | 2 => {
                let last = scalar(&conn, "SELECT max(id) FROM materializations").await?;
                if from >= last {
                    (step, from) = (step + 1, 0);
                    continue 'steps;
                }
                let changed = row_batch(&conn, step, from, held.as_ref()).await?;
                dirty |= changed > 0;
                if step == 0 {
                    done.components += changed;
                } else {
                    done.rows += changed;
                }
                from = from.saturating_add(ID_SPAN);
            }
            1 => {
                let changed = db::runs::clear_old_outcomes(&conn, KEPT_OUTCOMES, RUN_BATCH)
                    .await
                    .map_err(failed("clear outcomes"))?;
                done.outcomes += changed;
                dirty |= changed > 0;
                if changed == 0 {
                    (step, from) = (step + 1, 0);
                    continue 'steps;
                }
            }
            _ => {
                let changed = run_batch(&conn).await?;
                done.runs += changed;
                dirty |= changed > 0;
                if changed == 0 {
                    step += 1;
                    continue 'steps;
                }
            }
        }
        if out_of_time() {
            done.finished = false;
            done.out_of_time = true;
            break;
        }
    }
    // A pass the live-run guard stopped starts over at step 0: a server that is never idle
    // would otherwise never clear component records or run reports again.
    save_resume(
        db_path,
        (!done.finished && done.live_run.is_none()).then_some((step, from)),
    );
    if dirty && done.finished {
        match vacuum(db_path, vacuum_allowed, &longest, watch).await? {
            Vacuum::Ran => done.vacuumed = true,
            skipped => {
                done.vacuum_deferred = true;
                if let Vacuum::NoSpace { needed, available } = skipped {
                    done.vacuum_no_space = Some((needed, available));
                }
            }
        }
    }
    done.after_bytes = file_bytes(db_path);
    done.used_after_bytes = used_now(db_path, vacuum_allowed, &longest)
        .await?
        .map_or_else(
            || {
                done.busy = true;
                used_before
            },
            |(used, _)| used,
        );
    done.longest_hold_ms = longest.load(Ordering::Relaxed).div_ceil(1000);
    Ok(Some(done))
}

/// How long a pass with a time budget waits for the lock of this process or of another one: a
/// wait that is longer is a pass skipped (`busy`), because the wait is spent with the others
/// waiting too.
const LOCK_WAIT: Duration = Duration::from_millis(250);

/// The lock of this process: waited for until it is free for `barca gc`, for [`LOCK_WAIT`] for a
/// pass with a budget (`None`: it was not).
async fn guard(
    db_path: &str,
    wait_for_ever: bool,
) -> Option<Option<tokio::sync::MutexGuard<'static, ()>>> {
    if wait_for_ever {
        return Some(db::db_guard_for(db_path).await);
    }
    tokio::time::timeout(LOCK_WAIT, db::db_guard_for(db_path))
        .await
        .ok()
}

/// A connection under the cross-process lock, waited for as [`guard`] says.
async fn connect(
    db_path: &str,
    wait_for_ever: bool,
) -> Result<Option<(db::DbHandle, Connection)>, BarcaError> {
    if wait_for_ever {
        return db::open_conn(db_path).await.map(Some);
    }
    db::open_conn_within(db_path, LOCK_WAIT).await
}

/// The used size of the database ([`used_bytes`]), and whether it has everything this release adds
/// (the indexes a pass reads through with `INDEXED BY` among them), in one hold of the lock; `None` when a pass with a budget could not
/// get the lock in time.
async fn used_now(
    db_path: &str,
    wait_for_ever: bool,
    longest: &AtomicU64,
) -> Result<Option<(u64, bool)>, BarcaError> {
    let Some(_guard) = guard(db_path, wait_for_ever).await else {
        return Ok(None);
    };
    let _hold = Hold::start(longest);
    let Some((_handle, conn)) = connect(db_path, wait_for_ever).await? else {
        return Ok(None);
    };
    // Every column, table and index this release adds to a version-1 database (which
    // `init_db`, left to `barca gc` here, would add).
    let ready = !crate::db::schema::ddl::additions_missing(&conn).await?;
    Ok(Some((used_bytes(&conn).await?, ready)))
}

/// The run that keeps a pass with a budget from deleting history. Without `held`, any run that
/// is running or queued ([`live_run`]). With it: a running run that is not one of the
/// process's own (its owner cannot be asked what it reads), or `unplanned` while one of its own
/// has not planned yet. A queued run reads nothing until it starts, and then it is one of them.
async fn foreign_run(conn: &Connection, db_path: &str, held: Option<&Held>) -> Option<String> {
    let Some(held) = held else {
        return live_run(conn, db_path).await;
    };
    if held.unresolved {
        return Some("unplanned".to_string());
    }
    let Ok(mut rows) = conn
        .query("SELECT run_id FROM runs WHERE status = 'running'", ())
        .await
    else {
        return Some("unknown".to_string());
    };
    loop {
        match rows.next().await {
            Ok(Some(row)) => match row.get::<String>(0) {
                Ok(run) if held.run_ids.contains(&run) => {}
                Ok(run) => return Some(run),
                Err(_) => return Some("unknown".to_string()),
            },
            Ok(None) => return None,
            Err(_) => return Some("unknown".to_string()),
        }
    }
}

/// Per database, SQL a test makes the check run in place of its own: to make it fail.
#[cfg(test)]
static LIVE_SQL: Mutex<Option<HashMap<String, &'static str>>> = Mutex::new(None);

/// A run that is running or in the queue, of any owner: the `running` rows are not judged by
/// whether their process exists. A query that fails, or a row that cannot be read, counts as a
/// run (`unknown`): history is deleted only when it is known that none is.
async fn live_run(conn: &Connection, db_path: &str) -> Option<String> {
    #[cfg_attr(not(test), allow(unused_mut))]
    let mut queries = vec![
        "SELECT run_id FROM runs WHERE status = 'running' LIMIT 1",
        "SELECT run_id FROM run_queue LIMIT 1",
    ];
    #[cfg(test)]
    if let Some(sql) = LIVE_SQL
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|m| m.get(db_path).copied())
    {
        queries = vec![sql];
    }
    let _ = db_path;
    for sql in queries {
        let Ok(mut rows) = conn.query(sql, ()).await else {
            return Some("unknown".to_string());
        };
        match rows.next().await {
            Ok(Some(row)) => {
                return Some(
                    row.get::<String>(0)
                        .unwrap_or_else(|_| "unknown".to_string()),
                );
            }
            Ok(None) => {}
            Err(_) => return Some("unknown".to_string()),
        }
    }
    None
}

/// What became of a `VACUUM` that was wanted.
enum Vacuum {
    Ran,
    /// Not allowed (a pass with a time budget), a run is alive, or the pass was told to stop.
    Skipped,
    /// The filesystem has less free space than the rewrite needs.
    NoSpace {
        needed: u64,
        available: u64,
    },
}

/// The free space a `VACUUM` of `used` bytes of live data needs: SQLite writes the live data
/// again beside the file (its temporary copy) and logs the pages it replaces, so the data's
/// size once more with a margin (#750).
fn vacuum_needs(used: u64) -> u64 {
    used + used / 10 + (64 << 20)
}

/// `VACUUM`, unless `allowed` is false (a pass with a time budget), a run is alive, the pass
/// was told to stop, or the filesystem lacks the space the rewrite needs: it writes the live
/// data again with the lock held, so a run would wait for it, and it cannot be interrupted.
async fn vacuum(
    db_path: &str,
    allowed: bool,
    longest: &AtomicU64,
    watch: &Watch,
) -> Result<Vacuum, BarcaError> {
    if !allowed || watch.stopped() {
        return Ok(Vacuum::Skipped);
    }
    let _guard = db::db_guard_for(db_path).await;
    let _hold = Hold::start(longest);
    let (_handle, conn) = db::open_conn(db_path).await?;
    if !db::runs_alive_here(&conn, db_path).await.is_empty() {
        watch.say(|| "the file is not rewritten while a run is alive".to_string());
        return Ok(Vacuum::Skipped);
    }
    drop_unnamed_definitions(&conn).await?;
    let used = used_bytes(&conn).await?;
    let needed = vacuum_needs(used);
    if let Some(fs) = barca_model::cache_size::filesystem(std::path::Path::new(db_path))
        && fs.available < needed
    {
        watch.say(|| {
            format!(
                "the file is not rewritten: that needs about {} of free space and the \
                 filesystem has {}",
                human(needed),
                human(fs.available)
            )
        });
        return Ok(Vacuum::NoSpace {
            needed,
            available: fs.available,
        });
    }
    watch.say(|| {
        format!(
            "rewriting the file ({} of data, about {} of free space while it runs); this \
             step holds the database and cannot be interrupted",
            human(used),
            human(needed)
        )
    });
    let started = Instant::now();
    conn.execute("VACUUM", ()).await.map_err(failed("VACUUM"))?;
    // The one piece of a trim that cannot be cut into shorter holds of the lock.
    if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
        barca_model::errln!(
            "[timing] metadata vacuum: {} bytes in {:.3} ms",
            file_bytes(db_path),
            started.elapsed().as_secs_f64() * 1000.0
        );
    }
    // A reader in the way leaves the log to the next checkpoint.
    let _ = db::checkpoint_once(&conn).await;
    watch.say(|| {
        format!(
            "rewrote the file in {:.1}s: now {}",
            started.elapsed().as_secs_f64(),
            human(file_bytes(db_path))
        )
    });
    Ok(Vacuum::Ran)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn exec(path: &str, sql: &str) {
        let (_handle, conn) = db::open_conn(path).await.unwrap();
        conn.execute(sql, ()).await.unwrap();
    }

    async fn count(path: &str, sql: &str) -> i64 {
        let (_handle, conn) = db::open_conn(path).await.unwrap();
        scalar(&conn, sql).await.unwrap()
    }

    fn rows_sql(from: u32, to: u32, node: &str, extra: &str) -> String {
        format!(
            "WITH RECURSIVE n(i) AS (SELECT {from} UNION ALL SELECT i + 1 FROM n WHERE i < {to}) \
             INSERT INTO materializations (node_id, run_hash, artifact_path, status, run_id, \
             components, evicted_at, bytes_changed) SELECT '{node}', 'h' || i, 'a/' || i, \
             'success', 'r', printf('%.*c', 30000, 'x'), {extra} FROM n"
        )
    }

    /// A database well over its allowance, with one run still `running` when `alive`. The test
    /// is alone with it ([`db::isolate_thread`]): a pass with a budget gives up when the
    /// process's lock is not free within [`LOCK_WAIT`], and in one test process the other
    /// tests' operations hold that lock.
    async fn bloated(path: &str, runs: u32) {
        db::isolate_thread();
        db::init_db(path).await.unwrap();
        exec(path, &rows_sql(1, 2000, "p.py:old", "datetime('now'), 0")).await;
        exec(path, &rows_sql(2001, 2100, "p.py:live", "NULL, 0")).await;
        exec(
            path,
            &rows_sql(2101, 2101, "p.py:old", "datetime('now'), 1"),
        )
        .await;
        exec(path, &rows_sql(2102, 2102, "p.py:old", "NULL, 0")).await;
        exec(
            path,
            &format!(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {runs}) \
                 INSERT INTO runs (run_id, command, files, status, outcome_json) SELECT 'r' || i, \
                 'get', 'p.py', 'success', printf('%.*c', 2000, 'y') FROM n"
            ),
        )
        .await;
        exec(
            path,
            "INSERT INTO logs (run_id, node_id, seq, line) VALUES ('r1','n',0,'old')",
        )
        .await;
    }

    #[tokio::test]
    async fn archived_executions_follow_their_parents_retention() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        db::init_db(&path).await.unwrap();
        exec(&path, "INSERT INTO runs (run_id, command, files, status, parent_run_id, run_attempt) VALUES ('attempt', 'get', '[]', 'interrupted', 'parent', 1)").await;
        exec(
            &path,
            "INSERT INTO logs (run_id, node_id, seq, line) VALUES ('attempt', 'n', 0, 'evidence')",
        )
        .await;
        exec(&path, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1001) INSERT INTO runs (run_id, command, files, status) SELECT 'r' || i, 'get', '[]', 'success' FROM n").await;
        exec(&path, "INSERT INTO runs (run_id, command, files, status) VALUES ('parent', 'get', '[]', 'success')").await;
        {
            let (_db, conn) = db::open_conn(&path).await.unwrap();
            run_batch(&conn).await.unwrap();
        }
        assert_eq!(
            count(&path, "SELECT COUNT(*) FROM logs WHERE run_id = 'attempt'").await,
            1
        );
        assert_eq!(
            count(
                &path,
                "SELECT COUNT(*) FROM runs WHERE parent_run_id = 'parent'"
            )
            .await,
            1
        );
        // The parent falls out of the logical run window; its attempt and logs go with it.
        exec(&path, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000) INSERT INTO runs (run_id, command, files, status) SELECT 'new' || i, 'get', '[]', 'success' FROM n").await;
        {
            let (_db, conn) = db::open_conn(&path).await.unwrap();
            while run_batch(&conn).await.unwrap() != 0 {}
        }
        assert_eq!(
            count(
                &path,
                "SELECT COUNT(*) FROM runs WHERE run_id IN ('parent', 'attempt')"
            )
            .await,
            0
        );
        assert_eq!(
            count(&path, "SELECT COUNT(*) FROM logs WHERE run_id = 'attempt'").await,
            0
        );
    }

    #[test]
    fn the_allowance_is_a_tenth_of_the_limit_up_to_a_gigabyte() {
        assert_eq!(allowance(Some(1_000_000_000)), 100_000_000);
        assert_eq!(allowance(Some(100_000_000_000)), LARGEST_ALLOWANCE);
        assert_eq!(allowance(None), LARGEST_ALLOWANCE);
    }

    #[tokio::test]
    async fn a_database_within_its_allowance_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        db::init_db(&path).await.unwrap();
        assert_eq!(trim(&path, u64::MAX, None).await.unwrap(), None);
    }

    /// Clearing what only explains history is enough here, so no history is deleted: page counts
    /// alone would have said otherwise, since a row that lost its text leaves its page half empty.
    #[tokio::test]
    async fn history_stays_when_clearing_components_is_enough() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 10).await;
        let before = file_bytes(&path);
        let done = trim(&path, 8_000_000, None).await.unwrap().unwrap();
        assert!(done.finished);
        assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
        assert!(done.components >= 2000, "{done:?}");
        assert!(file_bytes(&path) < before / 4, "{done:?}");
        assert_eq!(
            count(&path, "SELECT count(*) FROM materializations").await,
            2102
        );
    }

    #[tokio::test]
    async fn past_that_it_removes_what_no_decision_reads_and_keeps_what_one_does() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 1500).await;
        let done = trim(&path, 8192, None).await.unwrap().unwrap();
        assert!(done.finished, "{done:?}");
        assert!(done.after_bytes < done.before_bytes);
        // An evicted row older than its node's latest success goes; a file's row, the latest
        // success and the newest byte change stay.
        for (sql, want) in [
            (
                "SELECT count(*) FROM materializations WHERE node_id = 'p.py:old' AND id < 2101",
                0,
            ),
            (
                "SELECT count(*) FROM materializations WHERE node_id = 'p.py:live'",
                100,
            ),
            (
                "SELECT count(*) FROM materializations WHERE bytes_changed = 1",
                1,
            ),
            (
                "SELECT count(*) FROM materializations WHERE run_hash = 'h2102'",
                1,
            ),
            ("SELECT count(*) FROM runs", KEPT_RUNS),
            (
                "SELECT count(*) FROM runs WHERE outcome_json IS NOT NULL",
                KEPT_OUTCOMES,
            ),
            ("SELECT count(*) FROM runs WHERE run_id = 'r1500'", 1),
            ("SELECT count(*) FROM logs", 0),
        ] {
            assert_eq!(count(&path, sql).await, want, "{sql}");
        }
    }

    /// `VACUUM` cannot run beside a live run, and deleting history waits for it.
    #[tokio::test]
    async fn with_a_run_alive_no_history_is_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 1500).await;
        db::create_run(&path, "alive", "get", "p.py", None, Some(1))
            .await
            .unwrap();
        let done = trim(&path, 8192, None).await.unwrap().unwrap();
        assert!(!done.finished, "{done:?}");
        assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
        assert!(done.components > 0);
        exec(
            &path,
            "UPDATE runs SET status = 'success' WHERE run_id = 'alive'",
        )
        .await;
        let done = trim(&path, 8192, None).await.unwrap().unwrap();
        assert!(done.finished, "{done:?}");
        assert!(done.rows > 0, "{done:?}");
    }

    /// A pass with a time budget never runs `VACUUM`: it clears records and says it deferred
    /// one. `barca gc` (no budget) runs it, and the file shrinks.
    #[tokio::test]
    async fn a_budgeted_pass_never_runs_vacuum_and_gc_does() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 10).await;
        let done = trim(&path, 8_000_000, Some(Duration::from_secs(5)))
            .await
            .unwrap()
            .unwrap();
        assert!(done.vacuum_deferred && !done.vacuumed, "{done:?}");
        assert!(done.components >= 2000, "{done:?}");
        assert!(
            done.after_bytes >= done.before_bytes,
            "no VACUUM, no shrink: {done:?}"
        );
        assert!(done.progressed());
        let done = trim(&path, 8_000_000, None).await.unwrap().unwrap();
        assert!(done.vacuumed && !done.vacuum_deferred, "{done:?}");
        assert!(done.after_bytes <= 8_000_000, "{done:?}");
        eprintln!("gc pass: longest lock hold {} ms", done.longest_hold_ms);
        assert!(done.longest_hold_ms > 0);
    }

    /// #750: a pass told to stop does so between two batches, runs no `VACUUM`, and says it
    /// stopped; the next pass goes on and finishes.
    #[tokio::test]
    async fn a_pass_told_to_stop_stops_before_the_next_batch_and_the_next_pass_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 10).await;
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let watch = Watch {
            progress: false,
            stop: Some(stop.clone()),
            held: None,
        };
        let done = trim_as(&path, 8_000_000, None, false, &watch)
            .await
            .unwrap()
            .unwrap();
        assert!(done.stopped && !done.finished && !done.vacuumed, "{done:?}");
        assert!(!done.removed(), "{done:?}");
        stop.store(false, Ordering::Relaxed);
        let done = trim_as(&path, 8_000_000, None, false, &watch)
            .await
            .unwrap()
            .unwrap();
        assert!(done.finished && done.vacuumed && !done.stopped, "{done:?}");
        assert!(done.after_bytes <= 8_000_000, "{done:?}");
    }

    /// #750: a rewrite of the file needs the live data's size again in free space, with a
    /// margin; a pass that lacks it does not start one.
    #[test]
    fn a_vacuum_needs_the_live_data_again_with_a_margin() {
        assert_eq!(vacuum_needs(0), 64 << 20);
        assert_eq!(vacuum_needs(10 << 30), (11 << 30) + (64 << 20));
    }

    /// A pass with a time budget works to the used size and deletes eligible history without a
    /// `VACUUM`: the pages its deletes free are reused, and the file keeps its length.
    #[tokio::test]
    async fn a_budgeted_pass_deletes_eligible_history_without_vacuum() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 1500).await;
        let done = trim(&path, 8192, Some(Duration::from_secs(60)))
            .await
            .unwrap()
            .unwrap();
        assert!(
            done.finished && !done.vacuumed && done.vacuum_deferred,
            "{done:?}"
        );
        assert!(
            done.rows > 0 && done.runs > 0 && done.progressed(),
            "{done:?}"
        );
        assert!(done.used_after_bytes < done.used_before_bytes, "{done:?}");
        assert!(
            done.after_bytes >= done.before_bytes,
            "the file keeps its length: {done:?}"
        );
        assert_eq!(count(&path, "SELECT count(*) FROM runs").await, KEPT_RUNS);
        assert_eq!(
            count(
                &path,
                "SELECT count(*) FROM materializations WHERE node_id = 'p.py:live'"
            )
            .await,
            100
        );
    }

    /// Once the data fits, the file is long only until `barca gc`: the next budgeted pass changes
    /// nothing and says so.
    #[tokio::test]
    async fn a_file_longer_than_its_data_waits_for_gc() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 10).await;
        trim(&path, 8_000_000, Some(Duration::from_secs(60)))
            .await
            .unwrap();
        let again = trim(&path, 8_000_000, Some(Duration::from_secs(60)))
            .await
            .unwrap()
            .unwrap();
        assert!(
            again.used_after_bytes <= 8_000_000 && again.after_bytes > 8_000_000,
            "{again:?}"
        );
        assert!(
            again.vacuum_deferred && !again.vacuumed && !again.progressed(),
            "{again:?}"
        );
    }

    /// A `running` row of any owner (here one nothing can judge) keeps a pass with a budget from
    /// deleting history; the tiers that main ran beside a live run still run.
    #[tokio::test]
    async fn with_a_run_running_a_budgeted_pass_deletes_no_history_and_says_live_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 1500).await;
        exec(
            &path,
            "INSERT INTO runs (run_id, command, files, status) \
             VALUES ('foreign', 'get', 'p.py', 'running')",
        )
        .await;
        let done = trim(&path, 8192, Some(Duration::from_secs(60)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.live_run.as_deref(), Some("foreign"), "{done:?}");
        assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
        assert!(done.components > 0, "components are not history: {done:?}");
        assert!(!done.vacuumed && !done.finished, "{done:?}");
        // The guard did not leave step 2 as the resume point: the next pass starts over.
        assert_eq!(resume_at(&path), (0, 0));
        for (sql, want) in [
            ("SELECT count(*) FROM runs", 1501),
            (
                "SELECT count(*) FROM materializations WHERE node_id = 'p.py:old'",
                2002,
            ),
        ] {
            assert_eq!(count(&path, sql).await, want, "{sql}");
        }
        // The run ends: the next pass deletes the history.
        exec(
            &path,
            "UPDATE runs SET status = 'success' WHERE run_id = 'foreign'",
        )
        .await;
        let done = trim(&path, 8192, Some(Duration::from_secs(60)))
            .await
            .unwrap()
            .unwrap();
        assert!(
            done.live_run.is_none() && done.rows > 0 && done.runs > 0,
            "{done:?}"
        );
    }

    fn held(runs: &[&str], hashes: &[&str], unresolved: bool) -> Watch {
        let held = Held {
            run_ids: runs.iter().map(|r| r.to_string()).collect(),
            run_hashes: hashes.iter().map(|h| h.to_string()).collect(),
            unresolved,
        };
        Watch {
            held: Some(HeldBy(std::sync::Arc::new(move || held.clone()))),
            ..Watch::default()
        }
    }

    /// #1082: a server's pass knows what its own runs hold, so it deletes old history beside
    /// them and leaves their rows and the results they decided on.
    #[tokio::test]
    async fn beside_its_own_run_a_servers_pass_deletes_history_and_leaves_what_the_run_holds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 1500).await;
        exec(
            &path,
            "INSERT INTO runs (run_id, command, files, status) \
             VALUES ('mine', 'get', 'p.py', 'running')",
        )
        .await;
        // Ten old rows the live run wrote, and one old result it decided on (by its hash).
        exec(
            &path,
            "UPDATE materializations SET run_id = 'mine' WHERE id <= 10",
        )
        .await;
        let watch = held(&["mine"], &["h20"], false);
        let done = trim_as(&path, 8192, Some(Duration::from_secs(60)), true, &watch)
            .await
            .unwrap()
            .unwrap();
        assert!(done.live_run.is_none(), "{done:?}");
        assert!(done.rows > 1900 && done.runs > 0, "{done:?}");
        assert!(
            !done.vacuumed,
            "a pass with a budget never compacts: {done:?}"
        );
        for (sql, want) in [
            (
                "SELECT count(*) FROM materializations WHERE run_id = 'mine'",
                10,
            ),
            (
                "SELECT count(*) FROM materializations WHERE run_hash = 'h20'",
                1,
            ),
            (
                "SELECT count(*) FROM materializations WHERE run_hash = 'h21'",
                0,
            ),
            ("SELECT count(*) FROM runs WHERE run_id = 'mine'", 1),
            (
                "SELECT count(*) FROM materializations WHERE node_id = 'p.py:live'",
                100,
            ),
        ] {
            assert_eq!(count(&path, sql).await, want, "{sql}");
        }
    }

    /// A run of another process, or one of its own that has not planned, still stops it: what
    /// such a run reads cannot be asked.
    #[tokio::test]
    async fn a_servers_pass_still_waits_for_a_run_it_cannot_ask() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 1500).await;
        exec(
            &path,
            "INSERT INTO runs (run_id, command, files, status) VALUES \
             ('mine', 'get', 'p.py', 'running'), ('foreign', 'get', 'p.py', 'running')",
        )
        .await;
        for (watch, stopped_by) in [
            (held(&["mine"], &[], false), "foreign"),
            (held(&["mine", "foreign"], &[], true), "unplanned"),
        ] {
            let done = trim_as(&path, 8192, Some(Duration::from_secs(60)), true, &watch)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(done.live_run.as_deref(), Some(stopped_by), "{done:?}");
            assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
        }
    }

    /// The cross-process lock held by another connection: a pass with a budget gives up within
    /// a fraction of a second, with the process lock held no longer than that.
    #[tokio::test]
    async fn a_budgeted_pass_that_cannot_get_the_lock_is_busy_within_a_second() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 10).await;
        let other = std::fs::OpenOptions::new()
            .write(true)
            .open(format!("{path}.lock"))
            .unwrap();
        other.lock().unwrap();
        let started = Instant::now();
        let done = trim(&path, 8192, Some(Duration::from_secs(5)))
            .await
            .unwrap()
            .unwrap();
        let took = started.elapsed();
        eprintln!(
            "busy pass: {took:?}, longest hold {} ms",
            done.longest_hold_ms
        );
        assert!(done.busy && !done.progressed(), "{done:?}");
        assert!(took < Duration::from_secs(1), "{took:?}");
        // Another test may hold this process's lock for the whole wait (a hold of 0 here), so
        // only the bound is asserted.
        assert!(done.longest_hold_ms < 1000, "{done:?}");
        // Released: the same pass works.
        other.unlock().unwrap();
        let done = trim(&path, 8192, Some(Duration::from_secs(60)))
            .await
            .unwrap()
            .unwrap();
        assert!(!done.busy && done.components > 0, "{done:?}");
    }

    /// A query that fails is not "no run alive": history stays. The check is made to fail with
    /// a query on a table that does not exist, on a database that is otherwise complete.
    #[tokio::test]
    async fn a_failed_check_for_live_runs_counts_as_a_live_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 1500).await;
        LIVE_SQL
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(path.clone(), "SELECT run_id FROM no_such_table");
        let done = trim(&path, 8192, Some(Duration::from_secs(60)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.live_run.as_deref(), Some("unknown"), "{done:?}");
        assert!(!done.needs_gc, "{done:?}");
        assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
        assert_eq!(count(&path, "SELECT count(*) FROM runs").await, 1500);
    }

    /// A database without the indexes an online pass reads through is skipped and remembered, not
    /// an error of every command; `barca gc` (which opens it fully) migrates it.
    #[tokio::test]
    async fn an_older_database_without_its_indexes_needs_gc_instead_of_failing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 10).await;
        exec(&path, "DROP INDEX idx_mat_node_latest").await;
        let done = trim(&path, 8192, Some(Duration::from_secs(60)))
            .await
            .unwrap()
            .unwrap();
        assert!(
            done.needs_gc && !done.busy && !done.progressed(),
            "{done:?}"
        );
        let done = trim(&path, 8192, None).await.unwrap().unwrap();
        assert!(!done.needs_gc && done.vacuumed, "{done:?}");
    }

    /// Outside `barca serve` a pass with a budget is as it was on main: it compacts when no run
    /// is alive, and then history the compaction makes unnecessary to delete stays.
    #[tokio::test]
    async fn outside_a_server_a_budgeted_pass_may_vacuum() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        bloated(&path, 10).await;
        let done = trim_as(
            &path,
            8_000_000,
            Some(Duration::from_secs(60)),
            false,
            &Watch::default(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(done.vacuumed && !done.vacuum_deferred, "{done:?}");
        assert!(
            done.after_bytes <= 8_000_000 && (done.rows, done.runs) == (0, 0),
            "{done:?}"
        );
    }
}
