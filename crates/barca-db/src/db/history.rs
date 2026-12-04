//! Each node's history as `barca status` and `GET /state` summarize it: its age in runs
//! ([`node_ages`]), its last materialization and its run totals ([`node_histories`]), and the
//! nodes whose bytes changed in a run ([`changed_bytes_in_run`]).

use super::*;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// One row of `materializations`, as `barca status` reports it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaterializationRecord {
    pub content_hash: Option<String>,
    /// Exact node id, including the partition suffix for a partitioned step.
    pub node_id: String,
    pub run_hash: Option<String>,
    pub artifact_path: Option<String>,
    pub artifact_format: Option<String>,
    pub artifact_size_bytes: Option<i64>,
    pub elapsed_seconds: Option<f64>,
    /// `success` or `failed`.
    pub status: String,
    pub error_message: Option<String>,
    #[serde(default)]
    pub skip_reason: Option<String>,
    pub created_at: String,
    /// Rows of a successful tabular result, when its worker counted them (#925).
    #[serde(default)]
    pub rows: Option<i64>,
}

/// The last observed change in bytes for unchanged code and inputs.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct BytesChange {
    pub node_id: String,
    pub run_hash: String,
    pub content_hash: String,
    pub created_at: String,
}

/// Nodes whose materialization in this run differed from the preceding digest.
pub async fn changed_bytes_in_run(db_path: &str, run_id: &str) -> Result<Vec<String>, BarcaError> {
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    let mut rows = conn.query(
        "SELECT node_id FROM materializations INDEXED BY idx_mat_run WHERE run_id = ?1 AND bytes_changed = 1 ORDER BY node_id",
        [run_id],
    ).await.map_err(|e| BarcaError::Db(format!("failed to read byte changes: {e}")))?;
    let mut nodes = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|e| BarcaError::Db(format!("failed to read byte changes: {e}")))?
    {
        nodes.push(
            row.get::<String>(0)
                .map_err(|e| BarcaError::Db(format!("failed to read node id: {e}")))?,
        );
    }
    Ok(nodes)
}

/// How late a node is, from its materialization rows (keys of a partitioned node count toward
/// their base id). Timestamps are as recorded: UTC `YYYY-MM-DD HH:MM:SS`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct NodeAge {
    /// When its newest successful row was written.
    pub last_success_at: Option<String>,
    /// First clean result after the most recent failed attempt.
    pub recovered_at: Option<String>,
    /// The first failed attempt after its last clean run: `None` unless its latest attempts failed.
    pub failing_since: Option<String>,
    /// How many runs in a row failed it, up to now. A run counts once however many keys failed.
    pub consecutive_failures: u32,
    /// Its newest run as a whole; `None` until a run recorded a row for it.
    pub last_run: Option<RunTotals>,
    /// The row counts of its latest successful results (#925); `None` until one succeeded.
    pub rows: Option<RowFacts>,
    /// When its result last changed, oldest first, as recorded (`created_at`): the
    /// successful rows whose run hash or observation differs from the
    /// previous success of that step, or whose bytes changed (including the first result). A sensor
    /// polled with the same observation, or a rerun that wrote the same bytes, adds a row and
    /// no change: what reads the node is not out of date against it. One entry per second of
    /// recorded time, the earliest row of it (#656): the keys a run changed share a few seconds,
    /// so a partitioned node keeps a time per second it changed, not one per key.
    pub changed_at: std::sync::Arc<Vec<String>>,
}

/// What a node's latest successful results say about their rows: each key's (the node's own,
/// for a node without keys) latest success against the success before it (#925). Only row
/// counts a worker recorded are read; a key whose count is unknown is left out of every figure.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RowFacts {
    /// Whether the rows are of partition keys (`node[k=v]`).
    pub partitioned: bool,
    /// Keys whose latest success recorded a row count.
    pub counted: u32,
    /// Of them, those that wrote no rows.
    pub empty: u32,
    /// Keys that were empty as of before the node's newest run (each key's latest success
    /// older than that run, or the success before it for a key that run wrote); `None` when no
    /// key had a counted success before it.
    pub previous_empty: Option<u32>,
    /// Keys whose latest count differs from the one before it by more than half of it
    /// ([`rows_changed`]).
    pub changed: u32,
    /// The largest of those changes, relative to the count before it.
    pub largest_change: Option<RowChange>,
    /// The newest successful row of any key, and its run: what "the node's newest run" is.
    pub newest: (i64, Option<String>),
}

/// One key's row count against the one before it.
#[derive(Debug, Clone, PartialEq)]
pub struct RowChange {
    /// The key (`k=a`); `None` for a node without keys.
    pub key: Option<String>,
    pub rows: i64,
    pub previous_rows: i64,
}

/// Whether a count moved from `previous` to `rows` by more than half of `previous` (any rows
/// after an empty result count; empty after empty does not).
pub fn rows_changed(rows: i64, previous: i64) -> bool {
    (rows - previous).abs() * 2 > previous
}

/// A step's newest successful row, as [`NodeAgesIndex`] keeps it for its row counts.
#[derive(Debug, Clone, PartialEq)]
struct Success {
    id: i64,
    run: Option<String>,
    rows: Option<i64>,
}

/// A step's two newest successful rows.
#[derive(Debug, Clone, Default)]
struct KeySuccesses {
    latest: Option<Success>,
    previous: Option<Success>,
}

impl KeySuccesses {
    /// Fold in a row, in any order: the two with the highest ids are kept.
    fn add(&mut self, row: Success) {
        match &self.latest {
            Some(latest) if latest.id == row.id => {}
            Some(latest) if latest.id > row.id => {
                if self.previous.as_ref().is_none_or(|p| p.id < row.id) {
                    self.previous = Some(row);
                }
            }
            _ => self.previous = self.latest.replace(row),
        }
    }
}

impl RowFacts {
    /// From each step's two newest successes (`steps`: node id -> them).
    fn of<'a>(
        base: &str,
        steps: impl Iterator<Item = (&'a String, &'a KeySuccesses)>,
    ) -> Option<Self> {
        let steps: Vec<(&String, &KeySuccesses)> = steps.collect();
        let newest = steps
            .iter()
            .filter_map(|(_, s)| s.latest.as_ref())
            .max_by_key(|s| s.id)
            .map(|s| (s.id, s.run.clone()))?;
        let mut facts = RowFacts {
            partitioned: steps.iter().any(|(id, _)| id.len() > base.len()),
            newest: newest.clone(),
            ..Default::default()
        };
        let mut before_counted = 0u32;
        let mut before_empty = 0u32;
        let mut largest: Option<(f64, RowChange)> = None;
        for (id, s) in &steps {
            let Some(latest) = &s.latest else { continue };
            let key = (id.len() > base.len()).then(|| {
                id[base.len()..]
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .to_string()
            });
            if let Some(rows) = latest.rows {
                facts.counted += 1;
                if rows == 0 {
                    facts.empty += 1;
                }
            }
            // As of before the newest run: this key's latest, unless the newest run wrote it.
            let in_newest = latest.id == newest.0 || (newest.1.is_some() && latest.run == newest.1);
            let before = if in_newest {
                s.previous.as_ref()
            } else {
                Some(latest)
            };
            if let Some(rows) = before.and_then(|b| b.rows) {
                before_counted += 1;
                if rows == 0 {
                    before_empty += 1;
                }
            }
            if let (Some(rows), Some(previous)) =
                (latest.rows, s.previous.as_ref().and_then(|p| p.rows))
                && rows_changed(rows, previous)
            {
                facts.changed += 1;
                let relative = (rows - previous).abs() as f64 / previous.max(1) as f64;
                if largest
                    .as_ref()
                    .is_none_or(|(r, c)| relative > *r || (relative == *r && key < c.key))
                {
                    largest = Some((
                        relative,
                        RowChange {
                            key: key.clone(),
                            rows,
                            previous_rows: previous,
                        },
                    ));
                }
            }
        }
        facts.previous_empty = (before_counted > 0).then_some(before_empty);
        facts.largest_change = largest.map(|(_, c)| c);
        Some(facts)
    }
}

/// One run's rows for one node, keys folded into their base id: what the run cost on the node
/// as a whole, where `elapsed_seconds` of a key's row is that key's share alone. A node's
/// `last_run` in `GET /state` (`last_materialization.elapsed_seconds` is one key's share, this
/// is every key of the run added up, over the batched calls they ran in).
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct RunTotals {
    pub run_id: String,
    /// Wall time summed over the rows that recorded one; `null` when none did (every key
    /// failed before finishing).
    pub elapsed_seconds: Option<f64>,
    /// Rows the run recorded for the node: its keys, or 1.
    pub keys: u32,
    /// Batched calls (RFC-0013) those keys ran in; `0` when each ran on its own.
    pub calls: u32,
    /// Keys that failed.
    pub failed: u32,
}

/// Whether two recorded times (`YYYY-MM-DD HH:MM:SS[.fff]`) fall in the same whole second.
/// Anything else is the same only when it is the same text.
fn same_second(a: &str, b: &str) -> bool {
    fn second(at: &str) -> Option<&str> {
        let (whole, fraction) = at.split_at_checked(19)?;
        let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        let fraction_ok = fraction.is_empty()
            || fraction
                .strip_prefix('.')
                .is_some_and(|f| !f.is_empty() && digits(f));
        let b = whole.as_bytes();
        let shape = b.iter().enumerate().all(|(i, c)| match i {
            4 | 7 => *c == b'-',
            10 => *c == b' ',
            13 | 16 => *c == b':',
            _ => c.is_ascii_digit(),
        });
        (fraction_ok && shape).then_some(whole)
    }
    a == b || second(a).is_some_and(|s| second(b) == Some(s))
}

/// The base id of a materialization row's node id (`<base>[k=v]` for a key).
fn base_of(node_id: &str) -> &str {
    node_id.split_once('[').map_or(node_id, |(base, _)| base)
}

/// [`NodeAge`] of every node with history, read in full: [`NodeAgesIndex::read`] on a new index.
/// Read-only; the caller ensures the DB exists.
pub async fn node_ages(db_path: &str) -> Result<HashMap<String, NodeAge>, BarcaError> {
    NodeAgesIndex::default().read(db_path).await
}

/// The rows a [`NodeAgesIndex`] has folded in: those with an id up to `max_id`, `rows` of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Mark {
    max_id: i64,
    rows: i64,
}

/// [`NodeAge`] of every node, kept between reads of one database (one index per database) so that a read after a run
/// recorded a few rows costs those rows, not the table: a busy server records results several
/// times a second, and reading all of them again took 300 ms for 470k rows on every poll of
/// `GET /state`.
///
/// An attempt is a run, and a run with a failed key is a failed attempt even when other keys
/// succeeded. Rows without a run id (an older barca's) are each their own attempt. The columns
/// read here are never updated, so rows added since the last read are all that can have
/// changed, unless some were deleted (`barca gc`, a reset): then the row count does not add up
/// and every row is read again.
#[derive(Debug, Default)]
pub struct NodeAgesIndex {
    mark: Option<Mark>,
    /// base id -> run -> (its newest failed row, its earliest failure's time).
    failed: HashMap<String, HashMap<String, (i64, String)>>,
    /// base id -> (its newest row, that row's run).
    newest: HashMap<String, (i64, Option<String>)>,
    /// base id -> (newest successful row and its time, newest row of a run that did not fail it).
    success: HashMap<String, (i64, String, i64)>,
    /// base id -> its newest run's totals ([`RunTotals`]).
    last_run: HashMap<String, RunTotals>,
    /// base id -> each of its steps (the node itself, or its keys) -> its two newest successes.
    successes: HashMap<String, HashMap<String, KeySuccesses>>,
    /// One latest uncounted success per logical node; uncounted keys need no retained rows.
    uncounted: HashMap<String, (String, KeySuccesses)>,
    /// base id -> [`RowFacts`], computed again for the bases a read touched.
    rows: HashMap<String, RowFacts>,
    /// Latest failure row and the first clean success after it.
    recovery: HashMap<String, (i64, Option<String>)>,
    /// base id -> [`NodeAge::changed_at`].
    changes: HashMap<String, std::sync::Arc<Vec<String>>>,
}

/// One row as [`NodeAgesIndex`] folds it in.
struct AgeRow {
    id: i64,
    node: String,
    run: Option<String>,
    created_at: String,
    /// The `rows` column (#925); always `None` for a failed row.
    rows: Option<i64>,
    /// Compared to the preceding success of this exact key in SQL, not a retained key map.
    changed: bool,
}

impl AgeRow {
    fn of(row: &libsql::Row, content: bool) -> Self {
        Self {
            id: row.get::<i64>(0).unwrap_or_default(),
            node: row.get::<String>(1).unwrap_or_default(),
            run: row.get::<String>(2).ok().filter(|r| !r.is_empty()),
            created_at: row.get::<String>(3).unwrap_or_default(),
            rows: row.get::<i64>(4).ok(),
            changed: content && row.get::<i64>(8).unwrap_or(0) != 0,
        }
    }
}

// Indexed predecessor lookup preserves observation/byte-change semantics without retaining
// every key merely to compare its next success. Two seeks cover successes with and without
// artifact paths, so long per-key history is not sorted per row. Counted keys still retain rows.
const AGE_ROWS: &str = "SELECT m.id, m.node_id, m.run_id, m.created_at, m.rows,
    m.run_hash, m.observation_hash, m.bytes_changed,
    (p.id IS NULL OR m.bytes_changed = 1 OR m.run_hash IS NOT p.run_hash OR m.observation_hash IS NOT p.observation_hash), m.status = 'failed'
    FROM materializations m LEFT JOIN materializations p ON p.id =
    (SELECT MAX(id) FROM (
        SELECT MAX(id) AS id FROM materializations INDEXED BY idx_mat_node_latest
        WHERE node_id = m.node_id AND status = 'success' AND artifact_path IS NOT NULL AND id < m.id
        UNION ALL
        SELECT MAX(id) AS id FROM materializations INDEXED BY idx_mat_node_rest
        WHERE node_id = m.node_id AND status = 'success' AND artifact_path IS NULL AND id < m.id))";

impl NodeAgesIndex {
    /// Every node's age in the database at `db_path` now, folding in what was added since the
    /// last read.
    pub async fn read(&mut self, db_path: &str) -> Result<HashMap<String, NodeAge>, BarcaError> {
        let _g = db_guard_for(db_path).await;
        let (_h, conn) = open_conn(db_path).await?;
        let failure = |e| BarcaError::Db(format!("failed to read node ages: {e}"));
        // One snapshot for the mark and the rows, so a row written in between is either in both
        // or in neither.
        conn.execute("BEGIN", ()).await.map_err(failure)?;
        let result = super::read_activity::local_read(self.read_in(&conn, db_path));
        let _ = conn.execute("COMMIT", ()).await;
        if result.is_err() {
            // Partly folded in: the next read starts again from nothing.
            *self = Self::default();
        }
        if is_read_view(db_path)
            && matches!(&result, Err(BarcaError::Db(msg)) if msg.contains("interrupted"))
        {
            // A cold full-history scan can exceed the live ReadView budget on
            // every retry. Release its reader, then rebuild on a private image.
            drop(conn);
            drop(_h);
            let dir = tempfile::tempdir()?;
            let stage = tempfile::NamedTempFile::new_in(dir.path())?;
            {
                let mut copy =
                    super::online_backup::Backup::open(Path::new(db_path), stage.path()).await?;
                let first = copy.step()?;
                super::snapshots::finish_backup(
                    &mut copy,
                    first,
                    barca_model::process::Until::done(),
                )
                .await?;
            }
            let path = stage
                .path()
                .to_str()
                .ok_or_else(|| BarcaError::Db("invalid private snapshot path".into()))?;
            let (_db, private) = super::connect_read_only(path).await?;
            // Publish the rebuilt index only after the private scan succeeds.
            let mut rebuilt = Self::default();
            let ages = rebuilt.read_in(&private, path).await?;
            *self = rebuilt;
            return Ok(ages);
        }
        result
    }

    async fn read_in(
        &mut self,
        conn: &libsql::Connection,
        db_path: &str,
    ) -> Result<HashMap<String, NodeAge>, BarcaError> {
        let now = read_mark(conn, db_path).await?;
        let added = match self.mark {
            Some(mark) if mark == now => Some(Vec::new()),
            Some(mark) if mark.max_id <= now.max_id => {
                let added = rows_between(conn, mark.max_id, now.max_id).await?;
                (mark.rows + added.len() as i64 == now.rows).then_some(added)
            }
            _ => None,
        };
        let touched = match added {
            Some(added) => self.fold_added(conn, added).await?,
            None => {
                *self = Self::default();
                self.fold_all(conn, now.max_id).await?
            }
        };
        self.mark = Some(now);
        self.read_last_runs(conn, &touched).await?;
        for base in &touched {
            let counted = self
                .successes
                .get(base)
                .into_iter()
                .flat_map(|steps| steps.iter());
            let uncounted = self.uncounted.get(base).map(|(id, step)| (id, step));
            match RowFacts::of(base, counted.chain(uncounted)) {
                Some(facts) => self.rows.insert(base.clone(), facts),
                None => self.rows.remove(base),
            };
        }
        Ok(self.ages())
    }

    /// Fold in every row up to `max_id`: the failed ones (`idx_mat_failed`), then one pass over
    /// the successful ones.
    async fn fold_all(
        &mut self,
        conn: &libsql::Connection,
        max_id: i64,
    ) -> Result<HashSet<String>, BarcaError> {
        let failure = |e| BarcaError::Db(format!("failed to read node ages: {e}"));
        let mut touched = HashSet::new();
        let mut rows = conn
            .query(
                "SELECT id, node_id, run_id, created_at, NULL FROM materializations \
                 WHERE status = 'failed' ORDER BY run_id, id",
                (),
            )
            .await
            .map_err(failure)?;
        while let Some(row) = rows.next().await.map_err(failure)? {
            let row = AgeRow::of(&row, false);
            if row.id <= max_id {
                self.fold_failed(row, &mut touched);
            }
        }
        drop(rows);
        let mut rows = conn
            .query(
                &format!("{AGE_ROWS} WHERE m.status = 'success' AND m.id <= ?1 ORDER BY m.id"),
                [max_id],
            )
            .await
            .map_err(failure)?;
        while let Some(row) = rows.next().await.map_err(failure)? {
            self.fold_success(AgeRow::of(&row, true), &mut touched);
        }
        Ok(touched)
    }

    /// Fold in rows added since the last read: the failed ones first, as [`Self::fold_all`]
    /// does, so that a success is judged against every failure. A run that newly failed a node
    /// can make the node's newest clean success an older one: that node is read again.
    async fn fold_added(
        &mut self,
        conn: &libsql::Connection,
        added: Vec<(AgeRow, bool)>,
    ) -> Result<HashSet<String>, BarcaError> {
        let mut touched = HashSet::new();
        let mut reclean = HashSet::new();
        let (failed, succeeded): (Vec<_>, Vec<_>) = added.into_iter().partition(|(_, f)| *f);
        for (row, _) in failed {
            let base = base_of(&row.node).to_string();
            let run = attempt(row.run.clone(), row.id);
            let new_failure = self
                .failed
                .get(&base)
                .is_none_or(|runs| !runs.contains_key(&run));
            if new_failure && self.success.get(&base).is_some_and(|s| s.2 > 0) {
                reclean.insert(base);
            }
            self.fold_failed(row, &mut touched);
        }
        for (row, _) in succeeded {
            self.fold_success(row, &mut touched);
        }
        for base in reclean {
            let clean = self.newest_clean_success(conn, &base).await?;
            if let Some(entry) = self.success.get_mut(&base) {
                entry.2 = clean;
            }
        }
        Ok(touched)
    }

    fn fold_failed(&mut self, row: AgeRow, touched: &mut HashSet<String>) {
        let base = base_of(&row.node);
        note_newest(&mut self.newest, base, row.id, row.run.clone());
        let run = attempt(row.run, row.id);
        let id = row.id;
        let recovery = self.recovery.entry(base.to_string()).or_default();
        if id > recovery.0 {
            *recovery = (id, None);
        }
        self.failed
            .entry(base.to_string())
            .or_default()
            .entry(run)
            .and_modify(|seen| seen.0 = seen.0.max(id))
            .or_insert((id, row.created_at));
        if !touched.contains(base) {
            touched.insert(base.to_string());
        }
    }

    fn fold_success(&mut self, row: AgeRow, touched: &mut HashSet<String>) {
        let base = base_of(&row.node);
        note_newest(&mut self.newest, base, row.id, row.run.clone());
        let steps = match self.successes.get_mut(base) {
            Some(steps) => steps,
            None => self.successes.entry(base.to_string()).or_default(),
        };
        let success = Success {
            id: row.id,
            run: row.run.clone(),
            rows: row.rows,
        };
        let step = match steps.get_mut(&row.node) {
            Some(step) => step,
            None => steps.entry(row.node.clone()).or_default(),
        };
        step.add(success);
        if step.latest.as_ref().is_none_or(|s| s.rows.is_none())
            && step.previous.as_ref().is_none_or(|s| s.rows.is_none())
        {
            let step = steps.remove(&row.node).unwrap();
            if self
                .uncounted
                .get(base)
                .is_none_or(|(_, old)| old.latest.as_ref().map_or(0, |s| s.id) < row.id)
            {
                self.uncounted
                    .insert(base.to_owned(), (row.node.clone(), step));
            }
        } else if self
            .uncounted
            .get(base)
            .is_some_and(|(id, _)| id == &row.node)
        {
            self.uncounted.remove(base);
        }
        if row.changed {
            let changes = match self.changes.get_mut(base) {
                Some(changes) => changes,
                None => self.changes.entry(base.to_owned()).or_default(),
            };
            // One entry per second (#656): every key of a partitioned node changes in its
            // first run, and its readers compare whole seconds.
            if changes
                .last()
                .is_none_or(|last| !same_second(last, &row.created_at))
            {
                std::sync::Arc::make_mut(changes).push(row.created_at.clone());
            }
        }
        let clean = self
            .failed
            .get(base)
            .is_none_or(|runs| row.run.as_ref().is_none_or(|r| !runs.contains_key(r)));
        if clean
            && let Some((failure, recovered)) = self.recovery.get_mut(base)
            && row.id > *failure
            && recovered.is_none()
        {
            *recovered = Some(row.created_at.clone());
        }
        let entry = match self.success.get_mut(base) {
            Some(entry) => entry,
            None => self.success.entry(base.to_string()).or_default(),
        };
        if row.id > entry.0 {
            entry.0 = row.id;
            entry.1 = row.created_at;
        }
        if clean {
            entry.2 = entry.2.max(row.id);
        }
        if !touched.contains(base) {
            touched.insert(base.to_string());
        }
    }

    /// `base`'s newest successful row of a run that did not fail it (0 if none), read from its
    /// own rows and its keys' range.
    async fn newest_clean_success(
        &self,
        conn: &libsql::Connection,
        base: &str,
    ) -> Result<i64, BarcaError> {
        let failure = |e| BarcaError::Db(format!("failed to read node ages: {e}"));
        let (lo, hi) = key_range(base);
        let mut rows = conn
            .query(
                "SELECT id, run_id FROM ( \
                 SELECT id, run_id FROM materializations WHERE node_id = ?1 AND status = 'success' \
                 UNION ALL \
                 SELECT id, run_id FROM materializations \
                 WHERE node_id >= ?2 AND node_id < ?3 AND status = 'success') ORDER BY id DESC",
                libsql::params![base, lo, hi],
            )
            .await
            .map_err(failure)?;
        let failed = self.failed.get(base);
        while let Some(row) = rows.next().await.map_err(failure)? {
            let run = row.get::<String>(1).ok().filter(|r| !r.is_empty());
            if failed.is_none_or(|runs| run.is_none_or(|r| !runs.contains_key(&r))) {
                return Ok(row.get::<i64>(0).unwrap_or_default());
            }
        }
        Ok(0)
    }

    /// The newest run's rows of each of `bases`, two index seeks per node (`idx_mat_run_node`):
    /// the node's own row and its keys' range, apart, since SQLite seeks one range per index
    /// and an `OR` of the two reads every row of the run instead. A run requeued onto new code
    /// can hold two rows for a key, one per run hash (#794), so keys are counted distinct. Rows
    /// without a run id (an older barca's) leave it unknown.
    async fn read_last_runs(
        &mut self,
        conn: &libsql::Connection,
        bases: &HashSet<String>,
    ) -> Result<(), BarcaError> {
        let failure = |e| BarcaError::Db(format!("failed to read node ages: {e}"));
        for base in bases {
            self.last_run.remove(base);
            let Some((_, Some(run))) = self.newest.get(base) else {
                continue;
            };
            let (lo, hi) = key_range(base);
            let mut rows = conn
                .query(
                    LAST_RUN_TOTALS,
                    libsql::params![run.clone(), base.clone(), lo, hi],
                )
                .await
                .map_err(failure)?;
            if let Some(row) = rows.next().await.map_err(failure)? {
                self.last_run.insert(
                    base.clone(),
                    RunTotals {
                        run_id: run.clone(),
                        elapsed_seconds: row.get::<f64>(0).ok(),
                        keys: row.get::<i64>(1).unwrap_or_default() as u32,
                        calls: row.get::<i64>(2).unwrap_or_default() as u32,
                        failed: row.get::<i64>(3).unwrap_or_default() as u32,
                    },
                );
            }
        }
        Ok(())
    }

    fn ages(&self) -> HashMap<String, NodeAge> {
        let mut out: HashMap<String, NodeAge> = HashMap::with_capacity(self.success.len());
        for (base, runs) in &self.failed {
            let clean = self.success.get(base).map_or(0, |s| s.2);
            let trailing = runs.values().filter(|(newest, _)| *newest > clean);
            out.insert(
                base.clone(),
                NodeAge {
                    recovered_at: self.recovery.get(base).and_then(|(_, at)| at.clone()),
                    last_success_at: None,
                    failing_since: trailing.clone().map(|(_, at)| at.clone()).min(),
                    consecutive_failures: trailing.count() as u32,
                    ..NodeAge::default()
                },
            );
        }
        for (base, (_, at, _)) in &self.success {
            out.entry(base.clone()).or_default().last_success_at = Some(at.clone());
        }
        for (base, totals) in &self.last_run {
            out.entry(base.clone()).or_default().last_run = Some(totals.clone());
        }
        for (base, facts) in &self.rows {
            out.entry(base.clone()).or_default().rows = Some(facts.clone());
        }
        for (base, changes) in &self.changes {
            out.entry(base.clone()).or_default().changed_at = changes.clone();
        }
        out
    }
}

/// A node's rows in one run, totalled: `?1` the run, `?2` the node, `?3`..`?4` its keys' range.
const LAST_RUN_TOTALS: &str = "SELECT sum(elapsed_seconds), count(DISTINCT node_id), \
     count(DISTINCT batch_id), count(DISTINCT CASE WHEN status = 'failed' THEN node_id END) FROM ( \
     SELECT node_id, elapsed_seconds, batch_id, status FROM materializations \
     WHERE run_id = ?1 AND node_id = ?2 UNION ALL \
     SELECT node_id, elapsed_seconds, batch_id, status FROM materializations \
     WHERE run_id = ?1 AND node_id >= ?3 AND node_id < ?4)";

/// Rows with an id in `(after, upto]`, each with whether it failed: a range of the row id.
async fn rows_between(
    conn: &libsql::Connection,
    after: i64,
    upto: i64,
) -> Result<Vec<(AgeRow, bool)>, BarcaError> {
    let failure = |e| BarcaError::Db(format!("failed to read node ages: {e}"));
    let mut rows = conn
        .query(
            &format!("{AGE_ROWS} WHERE m.id > ?1 AND m.id <= ?2 AND m.status IN ('success', 'failed') ORDER BY m.id"),
            [after, upto],
        )
        .await
        .map_err(failure)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(failure)? {
        let failed = row.get::<i64>(9).unwrap_or(0) != 0;
        out.push((AgeRow::of(&row, !failed), failed));
    }
    Ok(out)
}

/// An attempt's identity: its run, or for a row without one (an older barca's) the row itself.
fn attempt(run: Option<String>, id: i64) -> String {
    run.unwrap_or_else(|| format!("#{id}"))
}

fn note_newest(
    newest: &mut HashMap<String, (i64, Option<String>)>,
    base: &str,
    id: i64,
    run: Option<String>,
) {
    match newest.get_mut(base) {
        Some(entry) if id >= entry.0 => *entry = (id, run),
        Some(_) => {}
        None => {
            newest.insert(base.to_string(), (id, run));
        }
    }
}

/// What the metadata DB knows about one node (all partition keys of a partitioned node).
#[derive(Debug, Clone, Default)]
pub struct NodeHistory {
    pub last_bytes_change: Option<BytesChange>,
    /// The most recent materialization attempt, successful or not.
    pub latest: Option<MaterializationRecord>,
    /// Whether any attempt ever succeeded.
    pub ever_succeeded: bool,
    /// The row ids of `latest` and `last_bytes_change`, which a kept history reads again
    /// ([`node_histories`]): a digest can be recorded after the row is written (an upload's,
    /// #576), and another writer can change any column.
    pub latest_id: Option<i64>,
    pub bytes_id: Option<i64>,
}

/// Latest materialization and success flag for each base node id. Rows of partitioned steps
/// (`<base>[k=v]`) count toward their base id. Read-only; the caller ensures the DB exists.
pub async fn node_histories(
    db_path: &str,
    base_ids: &[String],
) -> Result<HashMap<String, NodeHistory>, BarcaError> {
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    let failure = |e| BarcaError::Db(format!("failed to read node histories: {e}"));
    // A read view is a link to the database: one index per file it names.
    let file = fs::canonicalize(db_path)
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| db_path.to_string());
    let mut kept = HISTORIES.lock().await;
    make_room(&mut kept, &file);
    let index = kept.entry(file).or_default();
    // One snapshot for the mark and the rows, so a row written in between is either in both
    // or in neither.
    conn.execute("BEGIN", ()).await.map_err(failure)?;
    let result = super::read_activity::local_read(index.read(&conn, db_path, base_ids));
    let _ = conn.execute("COMMIT", ()).await;
    result
}

/// [`node_histories`] kept per database file in this process, so that a `barca serve` status
/// read after a run recorded a few rows reads the histories of the nodes those rows belong to,
/// not of all of them (six queries per node: 200 ms for 650 nodes, on every poll of a busy
/// server). Rows deleted since (`barca gc`, a reset) make the row count not add up, and every
/// history is read again.
static HISTORIES: std::sync::LazyLock<tokio::sync::Mutex<HashMap<String, HistoriesIndex>>> =
    std::sync::LazyLock::new(Default::default);

#[derive(Default)]
struct HistoriesIndex {
    mark: Option<Mark>,
    nodes: HashMap<String, NodeHistory>,
}

impl HistoriesIndex {
    async fn read(
        &mut self,
        conn: &libsql::Connection,
        db_path: &str,
        base_ids: &[String],
    ) -> Result<HashMap<String, NodeHistory>, BarcaError> {
        match changed_since(conn, db_path, &mut self.mark).await? {
            Some(touched) => {
                for base in touched {
                    self.nodes.remove(&base);
                }
            }
            None => self.nodes.clear(),
        }
        self.answer(conn, base_ids).await
    }

    /// The histories of `base_ids`: kept ones with the rows they report read again (a digest is
    /// recorded on a row after it is written, #576, and another writer may change any column),
    /// the others read in full.
    async fn answer(
        &mut self,
        conn: &libsql::Connection,
        base_ids: &[String],
    ) -> Result<HashMap<String, NodeHistory>, BarcaError> {
        let mut out = HashMap::with_capacity(base_ids.len());
        let mut kept_ids = Vec::new();
        let mut was_kept = HashSet::new();
        for base in base_ids {
            match self.nodes.get(base) {
                Some(h) => {
                    was_kept.insert(base.as_str());
                    kept_ids.extend(h.latest_id);
                    kept_ids.extend(h.bytes_id);
                }
                None => {
                    let h = node_history(conn, base).await?;
                    self.nodes.insert(base.clone(), h);
                }
            }
        }
        let rows = reported_rows(conn, kept_ids).await?;
        for base in base_ids {
            let Some(h) = self.nodes.get_mut(base) else {
                continue;
            };
            if was_kept.contains(base.as_str()) {
                h.report(&rows);
            }
            out.insert(base.clone(), h.clone());
        }
        Ok(out)
    }
}

/// The base ids with rows added to `materializations` since `mark`, which is moved to now; `None`
/// when rows were deleted or `mark` is unset, and whatever was kept must be read again. Call it
/// inside a transaction, so that the rows read after it are those it counted.
pub(crate) async fn changed_since(
    conn: &libsql::Connection,
    db_path: &str,
    mark: &mut Option<Mark>,
) -> Result<Option<HashSet<String>>, BarcaError> {
    let now = read_mark(conn, db_path).await?;
    let touched = match *mark {
        Some(old) if old == now => Some(HashSet::new()),
        Some(old) if old.max_id <= now.max_id => {
            let (added, bases) = bases_between(conn, old.max_id, now.max_id).await?;
            (old.rows + added == now.rows).then_some(bases)
        }
        _ => None,
    };
    *mark = Some(now);
    Ok(touched)
}

/// The rows of `materializations` now: its highest row id and how many there are. Call it
/// first in a transaction, so the transaction reads what it counted.
///
/// Counting reads every row (20-35 ms for 470k), and one `GET /state` reads three indexes
/// that each need the count: a count is reused when the database files did not change while it
/// was taken nor since ([`FileStamp`]), and the highest id agrees.
async fn read_mark(conn: &libsql::Connection, db_path: &str) -> Result<Mark, BarcaError> {
    let failure = |e| BarcaError::Db(format!("failed to count materializations: {e}"));
    let file = std::fs::canonicalize(db_path).ok();
    let stamp = || file.as_deref().map(FileStamp::of);
    let before = stamp();
    // The transaction's first read: its view of the database is the files' state from here.
    let mut rows = conn
        .query("SELECT COALESCE(max(id), 0) FROM materializations", ())
        .await
        .map_err(failure)?;
    let row = rows.next().await.map_err(failure)?;
    let max_id = row.and_then(|r| r.get::<i64>(0).ok()).unwrap_or(0);
    drop(rows);
    let unchanged = before.is_some() && stamp() == before;
    if unchanged
        && let Some(file) = &file
        && let Some((at, mark)) = COUNTED.lock().unwrap().get(file)
        && Some(at) == before.as_ref()
        && mark.max_id == max_id
    {
        return Ok(*mark);
    }
    let mut rows = conn
        .query("SELECT count(*) FROM materializations", ())
        .await
        .map_err(failure)?;
    let row = rows.next().await.map_err(failure)?;
    let mark = Mark {
        max_id,
        rows: row.and_then(|r| r.get::<i64>(0).ok()).unwrap_or(0),
    };
    if unchanged
        && stamp() == before
        && let (Some(file), Some(at)) = (file, before)
    {
        let mut counted = COUNTED.lock().unwrap();
        make_room(&mut counted, &file);
        counted.insert(file, (at, mark));
    }
    Ok(mark)
}

/// How many database files a process keeps an index of. A server reads one (two with a view
/// and its file); a server that reads copies of its database names a new file with each copy,
/// and one whose indexes were all kept would grow without end.
const KEPT_FILES: usize = 4;

/// Make room for `key` in a map of per-file indexes: empty it when it holds [`KEPT_FILES`]
/// others.
pub(crate) fn make_room<K: Eq + std::hash::Hash, V>(map: &mut HashMap<K, V>, key: &K) {
    if !map.contains_key(key) && map.len() >= KEPT_FILES {
        map.clear();
    }
}

/// The last [`Mark`] counted in each database file, and the files' state it was counted in.
static COUNTED: std::sync::LazyLock<
    std::sync::Mutex<HashMap<std::path::PathBuf, (FileStamp, Mark)>>,
> = std::sync::LazyLock::new(Default::default);

/// A database file and its write-ahead log: identity, size, and modification and change
/// times, and the log's header. A commit appends to the log, which grows it, or (after a
/// checkpoint) writes it again from the start under a new salt in its header; times alone can
/// be too coarse to tell two commits apart.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    files: [Option<FileState>; 2],
    log_header: Option<[u8; 32]>,
    /// The first copy of the log index's header in `-shm`: its frame count moves on every
    /// commit, also one that rewrites the log in place after a checkpoint.
    index_header: Option<[u8; 48]>,
}

/// The first `N` bytes of the file at `path`, read through its held descriptor.
fn header<const N: usize>(path: &std::path::Path) -> Option<[u8; N]> {
    use std::os::unix::fs::FileExt;
    let file = super::held_file(path).ok()?;
    let mut header = [0u8; N];
    file.read_exact_at(&mut header, 0).ok().map(|()| header)
}

/// One file's identity, size, and modification and change times (seconds, nanoseconds).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileState {
    dev: u64,
    ino: u64,
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl FileStamp {
    fn of(file: &std::path::Path) -> Self {
        use std::os::unix::fs::MetadataExt;
        let state = |path: &std::path::Path| {
            std::fs::metadata(path).ok().map(|m| FileState {
                dev: m.dev(),
                ino: m.ino(),
                len: m.len(),
                modified: (m.mtime(), m.mtime_nsec()),
                changed: (m.ctime(), m.ctime_nsec()),
            })
        };
        let mut wal = file.as_os_str().to_owned();
        wal.push("-wal");
        let wal = std::path::PathBuf::from(wal);
        // Through held descriptors: closing one of a file drops this process's SQLite locks on
        // it ([`held_file`]), which let another process's writer reset the log index under
        // this one's connections.
        let log_header = header::<32>(&wal);
        // An empty log holds nothing, the same as none: a reader recreates one where the last
        // connection to close removed it (as `barca serve`'s read cache counts it).
        let log = state(&wal).filter(|s| s.len > 0);
        let mut shm = file.as_os_str().to_owned();
        shm.push("-shm");
        let index_header = header::<48>(std::path::Path::new(&shm));
        Self {
            files: [state(file), log],
            log_header: log.and(log_header),
            index_header: log.and(index_header),
        }
    }
}

/// How many rows have an id in `(after, upto]`, and the base ids they belong to.
async fn bases_between(
    conn: &libsql::Connection,
    after: i64,
    upto: i64,
) -> Result<(i64, HashSet<String>), BarcaError> {
    let failure = |e| BarcaError::Db(format!("failed to read new rows: {e}"));
    let mut rows = conn
        .query(
            "SELECT node_id FROM materializations WHERE id > ?1 AND id <= ?2",
            [after, upto],
        )
        .await
        .map_err(failure)?;
    let (mut n, mut bases) = (0, HashSet::new());
    while let Some(row) = rows.next().await.map_err(failure)? {
        n += 1;
        let node = row.get::<String>(0).unwrap_or_default();
        bases.insert(base_of(&node).to_string());
    }
    Ok((n, bases))
}

/// [`node_histories`] of one node. Each question is asked of the node's own rows and of its keys'
/// rows (`base[...]`, a range of `idx_mat_node_run`), so every query is an index seek or an
/// index-only scan. A `substr(node_id, ...)` filter cannot use the index: it scanned the whole
/// table four times per node, minutes for a project with a 200k-key node.
async fn node_history(conn: &libsql::Connection, base: &str) -> Result<NodeHistory, BarcaError> {
    let (lo, hi) = key_range(base);
    let exact = ("node_id = ?1", vec![libsql::Value::Text(base.to_string())]);
    let keys = (
        "node_id >= ?1 AND node_id < ?2",
        vec![libsql::Value::Text(lo), libsql::Value::Text(hi)],
    );
    let mut h = NodeHistory::default();
    let mut latest: Option<i64> = None;
    let mut bytes: Option<i64> = None;
    for (filter, params) in [&exact, &keys] {
        let id = query_i64(
            conn,
            &format!("SELECT max(id) FROM materializations {BY_NODE_RUN} WHERE {filter}"),
            params.clone(),
        )
        .await?;
        latest = latest.max(id);
        if !h.ever_succeeded {
            h.ever_succeeded = query_i64(
                conn,
                &format!(
                    "SELECT 1 FROM materializations {BY_NODE_RUN} \
                     WHERE {filter} AND status = 'success' LIMIT 1"
                ),
                params.clone(),
            )
            .await?
            .is_some();
        }
        // `idx_mat_changed` holds only the rows whose bytes changed.
        let changed = query_i64(
            conn,
            &format!("SELECT max(id) FROM materializations WHERE bytes_changed = 1 AND {filter}"),
            params.clone(),
        )
        .await?;
        bytes = bytes.max(changed);
    }
    // The last materialization is the latest run's (by row id). A partitioned node writes one
    // row per key in completion order, so within that run the first key in sort order is
    // reported, not whichever finished last (#475). Rows without a run id (an older barca's)
    // keep the latest row.
    let latest = match latest {
        Some(id) => Some(first_key_of_latest_run(conn, id, &exact, &keys).await?),
        None => None,
    };
    h.latest_id = latest;
    h.bytes_id = bytes;
    let rows = reported_rows(conn, h.latest_id.iter().chain(&h.bytes_id).copied()).await?;
    h.report(&rows);
    Ok(h)
}

/// One row as [`node_histories`] reports it: the columns of its [`MaterializationRecord`], and
/// of its [`BytesChange`] when it is a node's last change.
struct ReportedRow {
    record: MaterializationRecord,
    run_hash: String,
}

impl NodeHistory {
    /// `latest` and `last_bytes_change` as the rows `latest_id` and `bytes_id` read now.
    fn report(&mut self, rows: &HashMap<i64, ReportedRow>) {
        self.latest = self
            .latest_id
            .and_then(|id| rows.get(&id))
            .map(|r| r.record.clone());
        self.last_bytes_change = self
            .bytes_id
            .and_then(|id| rows.get(&id))
            .map(|r| BytesChange {
                node_id: r.record.node_id.clone(),
                run_hash: r.run_hash.clone(),
                content_hash: r.record.content_hash.clone().unwrap_or_default(),
                created_at: r.record.created_at.clone(),
            });
    }
}

/// The rows `ids` as [`node_histories`] reports them, by id; one query per thousand ids.
async fn reported_rows(
    conn: &libsql::Connection,
    ids: impl IntoIterator<Item = i64>,
) -> Result<HashMap<i64, ReportedRow>, BarcaError> {
    let failure = |e| BarcaError::Db(format!("failed to query materializations: {e}"));
    let skip_reason = if schema::has_column(conn, "materializations", "skip_reason").await? {
        "m.skip_reason"
    } else {
        "NULL"
    };
    let ids: Vec<i64> = ids.into_iter().collect();
    let mut out = HashMap::with_capacity(ids.len());
    for chunk in ids.chunks(1000) {
        let list = serde_json::to_string(chunk).unwrap_or_else(|_| "[]".to_string());
        let mut rows = conn
            .query(
                &format!(
                    "SELECT m.id, m.node_id, m.run_hash, m.artifact_path, m.artifact_format, \
                 m.artifact_size_bytes, m.elapsed_seconds, m.status, m.error_message, \
                 m.created_at, m.output_hash, m.rows, {skip_reason} \
                 FROM json_each(?1) j JOIN materializations m ON m.id = j.value"
                ),
                [list],
            )
            .await
            .map_err(failure)?;
        while let Some(row) = rows.next().await.map_err(failure)? {
            let opt = |i: i32| row.get::<String>(i).ok().filter(|s| !s.is_empty());
            out.insert(
                row.get::<i64>(0).unwrap_or_default(),
                ReportedRow {
                    run_hash: row.get::<String>(2).unwrap_or_default(),
                    record: MaterializationRecord {
                        content_hash: opt(10),
                        node_id: row.get::<String>(1).unwrap_or_default(),
                        run_hash: opt(2),
                        artifact_path: opt(3),
                        artifact_format: opt(4),
                        artifact_size_bytes: row.get::<i64>(5).ok(),
                        elapsed_seconds: row.get::<f64>(6).ok(),
                        status: opt(7).unwrap_or_else(|| "success".to_string()),
                        error_message: opt(8),
                        skip_reason: opt(12),
                        created_at: row.get::<String>(9).unwrap_or_default(),
                        rows: row.get::<i64>(11).ok(),
                    },
                },
            );
        }
    }
    Ok(out)
}

/// The row [`node_history`] reports for a node whose latest row is `latest`: the row of the
/// first node id in sort order (the base id, then its keys) in that row's run, that node's
/// latest in the run. `latest` itself when it has no run id.
async fn first_key_of_latest_run(
    conn: &libsql::Connection,
    latest: i64,
    exact: &(&str, Vec<libsql::Value>),
    keys: &(&str, Vec<libsql::Value>),
) -> Result<i64, BarcaError> {
    let mut rows = conn
        .query(
            "SELECT run_id FROM materializations WHERE id = ?1",
            [latest],
        )
        .await
        .map_err(|e| BarcaError::Db(format!("failed to query materializations: {e}")))?;
    let run = match rows
        .next()
        .await
        .map_err(|e| BarcaError::Db(format!("failed to read row: {e}")))?
    {
        Some(row) => row.get::<String>(0).ok().filter(|s| !s.is_empty()),
        None => None,
    };
    drop(rows);
    let Some(run) = run else {
        return Ok(latest);
    };
    let with_run = |(filter, params): &(&str, Vec<libsql::Value>)| {
        let mut params = params.clone();
        params.push(libsql::Value::Text(run.clone()));
        let n = params.len();
        (format!("{filter} AND run_id = ?{n}"), params)
    };
    // The base id sorts before every key of it.
    let (filter, params) = with_run(exact);
    if let Some(id) = query_i64(
        conn,
        &format!("SELECT max(id) FROM materializations {BY_NODE_RUN} WHERE {filter}"),
        params,
    )
    .await?
    {
        return Ok(id);
    }
    // The first key in the run, walking the index in key order.
    let (filter, params) = with_run(keys);
    let mut rows = conn
        .query(
            &format!(
                "SELECT node_id FROM materializations {BY_NODE_RUN} WHERE {filter} \
                 ORDER BY node_id LIMIT 1"
            ),
            params,
        )
        .await
        .map_err(|e| BarcaError::Db(format!("failed to query materializations: {e}")))?;
    let first = match rows
        .next()
        .await
        .map_err(|e| BarcaError::Db(format!("failed to read row: {e}")))?
    {
        Some(row) => row.get::<String>(0).ok(),
        None => None,
    };
    drop(rows);
    let Some(first) = first else {
        return Ok(latest);
    };
    Ok(query_i64(
        conn,
        concat!(
            "SELECT max(id) FROM materializations ",
            by_node_run!(),
            " WHERE node_id = ?1 AND run_id = ?2"
        ),
        vec![libsql::Value::Text(first), libsql::Value::Text(run)],
    )
    .await?
    .unwrap_or(latest))
}

/// The first column of the first row as an integer; `None` for no row or a NULL.
pub(super) async fn query_i64(
    conn: &libsql::Connection,
    sql: &str,
    params: Vec<libsql::Value>,
) -> Result<Option<i64>, BarcaError> {
    let mut rows = conn
        .query(sql, params)
        .await
        .map_err(|e| BarcaError::Db(format!("failed to query materializations: {e}")))?;
    Ok(rows
        .next()
        .await
        .map_err(|e| BarcaError::Db(format!("failed to read row: {e}")))?
        .and_then(|row| row.get::<i64>(0).ok()))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod failure_index_tests;
