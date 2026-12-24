//! A post too large for one request, kept as where its step rows are (#1357).
//!
//! A run that fits one request is kept in `ledger_posts.body` with its step rows, as before.
//! A larger one is kept as the run, the base ids of the nodes whose steps are posted and how
//! far the server acknowledged it ([`Rows`]); its step rows are read from this machine's
//! `materializations`, one request's worth at a time ([`next_part`]), when it is sent. What
//! the posting process holds of the run is then one request, whatever the run's size.

use super::LedgerStep;
use barca_db::db;
use barca_model::BarcaError;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Where the step rows of a large post are, and how much of it the server acknowledged.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Rows {
    /// The base ids of the nodes whose steps are posted (the run's assets), taken from the
    /// graph when the post is built: a post sent later has no graph at hand (#570).
    pub bases: Vec<String>,
    /// Step ids left out of the post: a result computed again since with other bytes, or
    /// whose pending upload was dropped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_out: Vec<String>,
    /// How many requests of the run the server answered `201`.
    #[serde(default)]
    pub parts: u32,
    /// The `materializations.id` of the last step row those requests carried: the next
    /// request starts after it.
    #[serde(default)]
    pub through: i64,
    /// What those requests answered in `bytes_changed`: the warnings of the whole post are
    /// decided when its last request is answered, which may be another command's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bytes_changed: Vec<String>,
}

/// The step rows of one request, and the row id the next one starts after.
pub(crate) struct Part {
    pub(crate) steps: Vec<LedgerStep>,
    pub(crate) through: i64,
}

fn failed(what: &'static str) -> impl Fn(libsql::Error) -> BarcaError {
    move |e| BarcaError::Db(format!("ledger posts: {what}: {e}"))
}

/// The newest row of each step of a run, in row order: a step is recorded as it finishes and
/// again at the end of the run, and the last row of a node is its outcome.
const STEP_ROWS: &str = "SELECT m.id, m.node_id, m.run_hash, m.status, m.artifact_path, \
     m.artifact_format, m.artifact_size_bytes, m.output_hash, m.elapsed_seconds, m.attempts, \
     m.error_message, m.observation_hash \
     FROM materializations m WHERE m.run_id = ?1 AND m.id > ?2 \
     AND NOT EXISTS (SELECT 1 FROM materializations n WHERE n.run_id = m.run_id \
     AND n.node_id = m.node_id AND n.id > m.id) ORDER BY m.id";

fn step_of(row: &libsql::Row) -> LedgerStep {
    let text = |i| row.get::<String>(i).ok().filter(|s| !s.is_empty());
    LedgerStep {
        node_id: text(1).unwrap_or_default(),
        run_hash: text(2).unwrap_or_default(),
        status: text(3).unwrap_or_else(|| "success".to_string()),
        path: text(4),
        format: text(5),
        size_bytes: row.get::<i64>(6).ok().map(|n| n.max(0) as u64),
        digest: text(7),
        elapsed_seconds: row.get::<f64>(8).ok(),
        attempts: row.get::<i64>(9).ok(),
        error: text(10),
        observation_hash: text(11),
    }
}

/// Which step rows of a run are posted.
struct Posted<'a> {
    bases: HashSet<&'a str>,
    left_out: HashSet<&'a str>,
}

impl<'a> Posted<'a> {
    fn of(rows: &'a Rows) -> Self {
        Self {
            bases: rows.bases.iter().map(String::as_str).collect(),
            left_out: rows.left_out.iter().map(String::as_str).collect(),
        }
    }

    fn has(&self, node_id: &str) -> bool {
        let id = barca_model::StepId::parse(node_id);
        // A `parallel()` branch stays on this machine (it is never uploaded).
        !id.partition.contains_key("_branch")
            && self.bases.contains(id.base_id())
            && !self.left_out.contains(node_id)
    }
}

/// The base ids of the nodes `run_id` recorded a step row for.
pub(crate) async fn run_bases(db_path: &str, run_id: &str) -> Result<Vec<String>, BarcaError> {
    let failed = failed("reading the run's steps");
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    let mut rows = conn
        .query(
            "SELECT DISTINCT node_id FROM materializations WHERE run_id = ?1",
            [run_id],
        )
        .await
        .map_err(&failed)?;
    let mut bases: HashSet<String> = HashSet::new();
    while let Some(row) = rows.next().await.map_err(&failed)? {
        let node_id = row.get::<String>(0).unwrap_or_default();
        let base = barca_model::StepId::parse(&node_id).base_id().to_string();
        bases.insert(base);
    }
    let mut bases: Vec<String> = bases.into_iter().collect();
    bases.sort();
    Ok(bases)
}

/// The next request's worth of the step rows of `run_id` after row `after`: at most
/// `max_steps` rows and `max_bytes` of JSON (a row larger than that is alone). `None` when no
/// posted step is left.
pub(crate) async fn next_part(
    db_path: &str,
    run_id: &str,
    rows: &Rows,
    after: i64,
    max_bytes: usize,
    max_steps: usize,
) -> Result<Option<Part>, BarcaError> {
    let failed = failed("reading the run's steps");
    let posted = Posted::of(rows);
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    let mut found = conn
        .query(STEP_ROWS, libsql::params![run_id, after])
        .await
        .map_err(&failed)?;
    let mut steps = Vec::new();
    let (mut through, mut bytes) = (after, 0);
    while let Some(row) = found.next().await.map_err(&failed)? {
        let id = row.get::<i64>(0).map_err(&failed)?;
        let step = step_of(&row);
        if posted.has(&step.node_id) {
            // One more byte a row for the comma between two of them.
            let size = super::json_len(&step) + 1;
            if !steps.is_empty() && (bytes + size > max_bytes || steps.len() >= max_steps) {
                break;
            }
            bytes += size;
            steps.push(step);
        }
        through = id;
    }
    Ok((!steps.is_empty()).then_some(Part { steps, through }))
}

/// Every posted step row of `run_id`, for a reader that needs them all at once (`barca
/// status`, the uploads a run takes first).
pub(crate) async fn all_steps(
    db_path: &str,
    run_id: &str,
    rows: &Rows,
) -> Result<Vec<LedgerStep>, BarcaError> {
    Ok(next_part(db_path, run_id, rows, 0, usize::MAX, usize::MAX)
        .await?
        .map(|part| part.steps)
        .unwrap_or_default())
}

/// Whether a posted step of `run_id` has its result at one of `paths`.
pub(crate) async fn any_at(
    db_path: &str,
    run_id: &str,
    rows: &Rows,
    paths: &HashSet<String>,
) -> Result<bool, BarcaError> {
    Ok(!steps_at(db_path, run_id, rows, paths).await?.is_empty())
}

/// The posted steps of `run_id` whose row names one of `paths` (`idx_mat_path`).
pub(crate) async fn steps_at(
    db_path: &str,
    run_id: &str,
    rows: &Rows,
    paths: &HashSet<String>,
) -> Result<Vec<String>, BarcaError> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let failed = failed("reading the run's results");
    let posted = Posted::of(rows);
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    let mut at = Vec::new();
    for path in paths {
        let mut found = conn
            .query(
                "SELECT DISTINCT node_id FROM materializations \
                 WHERE artifact_path = ?1 AND run_id = ?2",
                [path.as_str(), run_id],
            )
            .await
            .map_err(&failed)?;
        while let Some(row) = found.next().await.map_err(&failed)? {
            let node_id = row.get::<String>(0).unwrap_or_default();
            if posted.has(&node_id) {
                at.push(node_id);
            }
        }
    }
    Ok(at)
}

/// The posted steps of `run_id` whose result a later run of this machine computed again with
/// other bytes: the last successful row at the step's store location is another run's, with
/// another digest (`posts::drop_superseded`).
pub(crate) async fn superseded(
    db_path: &str,
    run_id: &str,
    rows: &Rows,
) -> Result<Vec<String>, BarcaError> {
    let failed = failed("reading the latest result");
    let posted = Posted::of(rows);
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    let mut found = conn
        .query(
            "SELECT m.node_id FROM materializations m JOIN materializations l ON l.id = \
             (SELECT x.id FROM materializations x WHERE x.artifact_path = m.artifact_path \
             AND x.status = 'success' ORDER BY x.id DESC LIMIT 1) \
             WHERE m.run_id = ?1 AND m.status = 'success' AND m.artifact_path IS NOT NULL \
             AND COALESCE(m.output_hash, '') != '' AND COALESCE(l.run_id, '') != '' \
             AND l.run_id != m.run_id AND COALESCE(l.output_hash, '') != '' \
             AND l.output_hash != m.output_hash \
             AND NOT EXISTS (SELECT 1 FROM materializations n WHERE n.run_id = m.run_id \
             AND n.node_id = m.node_id AND n.id > m.id) ORDER BY m.id",
            [run_id],
        )
        .await
        .map_err(&failed)?;
    let mut dropped = Vec::new();
    while let Some(row) = found.next().await.map_err(&failed)? {
        let node_id = row.get::<String>(0).unwrap_or_default();
        if posted.has(&node_id) {
            dropped.push(node_id);
        }
    }
    Ok(dropped)
}
