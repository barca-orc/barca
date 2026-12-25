//! Reads of `materializations` outside a cache lookup (latest successes, output hashes, a
//! partitioned node's latest artifacts, evictions), the read times of the cache size limit, and
//! the writes that change or remove rows (and the `definition_components` they name) after they
//! were recorded: trimming, eviction marks and upload digests; and the statements that record
//! rows, which `barca_service::persist` drives (its transactions, its eligibility rules). One-key
//! cache lookups are [`super::CacheReader`]'s.

use super::*;
use barca_model::step_result::OutputRef;
use libsql::Connection;
use std::collections::HashSet;

fn id_list(ids: &[i64]) -> String {
    ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",")
}

/// Clear `components` of the rows `ids`. The number of rows changed.
pub(crate) async fn clear_components(conn: &Connection, ids: &[i64]) -> Result<u64, libsql::Error> {
    conn.execute(
        &format!(
            "UPDATE materializations SET components = NULL WHERE id IN ({})",
            id_list(ids)
        ),
        (),
    )
    .await
}

/// Delete the rows `ids`. The number of rows deleted.
pub(crate) async fn delete_rows(conn: &Connection, ids: &[i64]) -> Result<u64, libsql::Error> {
    conn.execute(
        &format!(
            "DELETE FROM materializations WHERE id IN ({})",
            id_list(ids)
        ),
        (),
    )
    .await
}

/// Delete the definitions no row's `components` names.
pub(crate) async fn delete_unnamed_definitions(conn: &Connection) -> Result<u64, libsql::Error> {
    conn.execute(
        "DELETE FROM definition_components WHERE definition_hash NOT IN (SELECT \
         json_extract(components, '$.\"@definition\"') FROM materializations \
         WHERE components IS NOT NULL AND json_valid(components) \
         AND json_extract(components, '$.\"@definition\"') IS NOT NULL)",
        (),
    )
    .await
}

/// Fills the output hash of the successful rows at an artifact path that have none, with the
/// digest of the bytes the store received. Prepared once and rebound for each receipt.
pub(crate) struct UploadDigest(crate::db::Prepared);

impl UploadDigest {
    pub(crate) async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        crate::db::prepare(
            conn,
            "UPDATE materializations SET output_hash = ?2 \
             WHERE artifact_path = ?1 AND status = 'success' AND output_hash IS NULL",
        )
        .await
        .map(Self)
    }

    pub(crate) async fn run(
        &mut self,
        artifact_path: &str,
        sha256: &str,
    ) -> Result<u64, libsql::Error> {
        self.0
            .execute([
                libsql::Value::Text(artifact_path.to_string()),
                libsql::Value::Text(sha256.to_string()),
            ])
            .await
    }
}

/// Mark the successful rows at `artifact_path` evicted, now.
pub async fn mark_evicted(conn: &Connection, artifact_path: &str) -> Result<u64, libsql::Error> {
    conn.execute(
        "UPDATE materializations SET evicted_at = datetime('now') \
         WHERE artifact_path = ?1 AND status = 'success'",
        [artifact_path],
    )
    .await
}

/// The highest materialization id recorded so far (0 when there is none).
pub async fn max_materialization_id(db_path: &str) -> Result<i64, BarcaError> {
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    let mut rows = conn
        .query(
            "SELECT COALESCE((SELECT id FROM materializations ORDER BY id DESC LIMIT 1),0)",
            (),
        )
        .await
        .map_err(|e| BarcaError::Db(format!("failed to query materializations: {e}")))?;
    Ok(match rows.next().await {
        Ok(Some(row)) => row.get::<i64>(0).unwrap_or(0),
        _ => 0,
    })
}

/// Whether a successful materialization of one of `nodes` (or of one of their partitions) was
/// recorded after materialization id `mark`.
pub async fn succeeded_since(
    db_path: &str,
    mark: i64,
    nodes: &[String],
) -> Result<bool, BarcaError> {
    if nodes.is_empty() {
        return Ok(false);
    }
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    let mut rows = conn
        .query(
            "SELECT DISTINCT node_id FROM materializations WHERE id > ?1 AND status = 'success'",
            [mark.to_string()],
        )
        .await
        .map_err(|e| BarcaError::Db(format!("failed to query materializations: {e}")))?;
    while let Ok(Some(row)) = rows.next().await {
        let id = row.get::<String>(0).unwrap_or_default();
        let base = id.split('[').next().unwrap_or(&id);
        if nodes.iter().any(|n| n == base) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The latest successful materialization of one step (a display id) that has an artifact.
#[derive(Debug, Clone)]
pub struct LatestSuccess {
    /// Its row id: a later success of another step has a higher one.
    pub id: i64,
    pub run_hash: String,
    pub output: OutputRef,
}

/// Read the last completed artifact of each step of a node, preserving errors instead of
/// treating a failed metadata read as absence. This is local metadata only, never a ledger.
pub async fn cached_successes(
    cache: &CacheReader,
    base: &str,
) -> Result<std::collections::BTreeMap<String, LatestSuccess>, BarcaError> {
    let fail = |e| BarcaError::Db(format!("reading cached results: {e}"));
    let mut rows = cache.conn().query(
        "SELECT node_id, id, run_hash, artifact_path, artifact_format, artifact_size_bytes, output_hash \
         FROM materializations WHERE status = 'success' AND artifact_path IS NOT NULL \
         AND (node_id = ?1 OR substr(node_id, 1, length(?1) + 1) = ?1 || '[') ORDER BY id DESC",
        [base],
    ).await.map_err(fail)?;
    let mut out = std::collections::BTreeMap::new();
    while let Some(row) = rows.next().await.map_err(fail)? {
        let node: String = row.get(0).map_err(fail)?;
        if out.contains_key(&node) {
            continue;
        }
        out.insert(
            node,
            LatestSuccess {
                id: row.get(1).map_err(fail)?,
                run_hash: row.get(2).map_err(fail)?,
                output: OutputRef {
                    path: row.get(3).map_err(fail)?,
                    format: row.get(4).map_err(fail)?,
                    size_bytes: row.get::<i64>(5).map_err(fail)? as u64,
                    content_hash: row.get::<String>(6).ok().filter(|s| !s.is_empty()),
                    elapsed_seconds: None,
                },
            },
        );
    }
    Ok(out)
}

/// The latest successful materialization of `node_id` (a display id) whose artifact this run may
/// read; `None` when it never succeeded.
pub async fn latest_success(cache: &CacheReader, node_id: &str) -> Option<LatestSuccess> {
    let mut rows = cache
        .conn()
        .query(
            "SELECT id, run_hash, artifact_path, artifact_format, artifact_size_bytes, \
             output_hash FROM materializations WHERE node_id = ?1 AND status = 'success' \
             AND artifact_path IS NOT NULL ORDER BY id DESC",
            [node_id.to_string()],
        )
        .await
        .ok()?;
    while let Ok(Some(row)) = rows.next().await {
        let Ok(path) = row.get::<String>(2) else {
            continue;
        };
        if !cache.allows_artifact(&path) {
            continue;
        }
        return Some(LatestSuccess {
            id: row.get::<i64>(0).ok()?,
            run_hash: row.get::<String>(1).ok().unwrap_or_default(),
            output: OutputRef {
                path,
                format: row.get::<String>(3).ok()?,
                size_bytes: row.get::<i64>(4).ok()? as u64,
                elapsed_seconds: None,
                content_hash: row.get::<String>(5).ok().filter(|h| !h.is_empty()),
            },
        });
    }
    None
}

/// The key of a recorded row's components that names its definition's
/// (`definition_components`, `barca_service::changes`).
pub const DEFINITION_KEY: &str = "@definition";

/// The run-hash components the latest successful materialization of `node_id` (a display id)
/// recorded (`barca_service::changes`); `None` when it recorded none (before 0.29) or never succeeded.
pub async fn last_success_components(cache: &CacheReader, node_id: &str) -> Option<String> {
    let mut rows = cache
        .conn()
        .query(
            "SELECT components FROM materializations WHERE node_id = ?1 AND status = 'success' \
             ORDER BY id DESC LIMIT 1",
            [node_id.to_string()],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let recorded = row.get::<String>(0).ok().filter(|c| !c.is_empty())?;
    drop(rows);
    let mut own: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&recorded).ok()?;
    let Some(definition) = own.remove(DEFINITION_KEY) else {
        return Some(recorded);
    };
    let mut rows = cache
        .conn()
        .query(
            "SELECT components FROM definition_components WHERE definition_hash = ?1",
            [definition.as_str()?.to_string()],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let mut all: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&row.get::<String>(0).ok()?).ok()?;
    all.append(&mut own);
    serde_json::to_string(&all).ok()
}

/// The run-hash components each of the materializations `ids` (row ids) recorded, as written:
/// since 0.37.1 the row's own digests and the [`DEFINITION_KEY`] naming its definition's. A row
/// that recorded none, or no longer exists, is absent. One query, by primary key.
pub async fn components_of_rows(
    db_path: &str,
    ids: &[i64],
) -> Result<HashMap<i64, String>, BarcaError> {
    if ids.is_empty() || fs::metadata(db_path).map_or(true, |m| m.len() == 0) {
        return Ok(HashMap::new());
    }
    let failure = |e| BarcaError::Db(format!("failed to read recorded components: {e}"));
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    let list = serde_json::to_string(ids).unwrap_or_else(|_| "[]".to_string());
    let mut rows = conn
        .query(
            "SELECT id, components FROM materializations
             WHERE id IN (SELECT value FROM json_each(?1)) AND components IS NOT NULL",
            [list],
        )
        .await
        .map_err(failure)?;
    let mut out = HashMap::with_capacity(ids.len());
    while let Some(row) = rows.next().await.map_err(failure)? {
        if let (Ok(id), Ok(components)) = (row.get::<i64>(0), row.get::<String>(1))
            && !components.is_empty()
        {
            out.insert(id, components);
        }
    }
    Ok(out)
}

/// What a step's history says about why it was not a cache hit (#925): its latest row, and
/// its latest success.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StepHistory {
    /// The latest row's status (`success`, `failed`) and run hash.
    pub latest_status: String,
    pub latest_run_hash: String,
    /// Its latest success, `None` when it never succeeded.
    pub last_success: Option<SuccessRow>,
}

/// The latest success of a [`StepHistory`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SuccessRow {
    pub run_hash: String,
    /// The components JSON as recorded: since 0.37.1 the row's own digests and the
    /// [`DEFINITION_KEY`] naming its definition's ([`definition_components`]). `None` when the
    /// row recorded none.
    pub components: Option<String>,
}

/// The rows of a node that `idx_mat_node_latest` leaves out (failures, and successes without an
/// artifact path, such as a ledger post's), in the form [`NEWEST_ROWS`] states so SQLite reads
/// it through `idx_mat_node_rest`, whose `WHERE` it repeats.
macro_rules! rest_rows {
    () => {
        "(status != 'success' OR artifact_path IS NULL)"
    };
}

/// For each id of the JSON array `?1` that has a row: its newest row (status, run hash) and its
/// newest success (id, run hash, components), by at most three seeks (#1009). A node's newest
/// row is the newer of its newest success with an artifact (`idx_mat_node_latest`) and its
/// newest other row (`idx_mat_node_rest`); its newest success is the newer of the first and
/// the newest success without an artifact after it, which walks only the rows written since
/// that success with an artifact. None of it reads a node's older history.
const NEWEST_ROWS: &str = concat!(
    "WITH seeds AS MATERIALIZED (SELECT k.value AS node, \
       COALESCE((SELECT id FROM materializations INDEXED BY idx_mat_node_latest \
         WHERE node_id = k.value AND status = 'success' AND artifact_path IS NOT NULL \
         ORDER BY id DESC LIMIT 1), 0) AS kept \
     FROM json_each(?1) AS k), \
     newest AS MATERIALIZED (SELECT seeds.node AS node, \
       max(seeds.kept, COALESCE((SELECT id FROM materializations INDEXED BY idx_mat_node_rest \
         WHERE node_id = seeds.node AND ",
    rest_rows!(),
    " ORDER BY id DESC LIMIT 1), 0)) AS latest, \
       max(seeds.kept, COALESCE((SELECT id FROM materializations INDEXED BY idx_mat_node_rest \
         WHERE node_id = seeds.node AND ",
    rest_rows!(),
    " AND id > seeds.kept AND status = 'success' ORDER BY id DESC LIMIT 1), 0)) AS success \
     FROM seeds) \
     SELECT n.node, l.status, COALESCE(l.run_hash, ''), s.id, COALESCE(s.run_hash, ''), \
       s.components \
     FROM newest n JOIN materializations l ON l.id = n.latest \
     LEFT JOIN materializations s ON s.id = n.success"
);

/// [`StepHistory`] of each of `ids` (display ids) that has a row, a few thousand ids a query
/// (the ids as one JSON array). Each id costs a few index seeks ([`NEWEST_ROWS`]), however long
/// its history (#1009). Best effort: a query that fails leaves its ids out, and they read as
/// never run.
pub async fn step_histories(cache: &CacheReader, ids: &[&str]) -> HashMap<String, StepHistory> {
    const CHUNK: usize = 2048;
    let mut out: HashMap<String, StepHistory> = HashMap::with_capacity(ids.len());
    for chunk in ids.chunks(CHUNK) {
        let Ok(list) = serde_json::to_string(chunk) else {
            continue;
        };
        let Ok(mut rows) = cache.conn().query(NEWEST_ROWS, [list]).await else {
            continue;
        };
        while let Ok(Some(row)) = rows.next().await {
            #[cfg(test)]
            HISTORY_ROWS.with(|n| n.set(n.get() + 1));
            let Ok(id) = row.get::<String>(0) else {
                continue;
            };
            let last_success = row.get::<i64>(3).is_ok().then(|| SuccessRow {
                run_hash: row.get::<String>(4).unwrap_or_default(),
                components: row.get::<String>(5).ok().filter(|c| !c.is_empty()),
            });
            out.insert(
                id,
                StepHistory {
                    latest_status: row.get::<String>(1).unwrap_or_default(),
                    latest_run_hash: row.get::<String>(2).unwrap_or_default(),
                    last_success,
                },
            );
        }
        drop(rows);
        tokio::task::yield_now().await;
    }
    out
}

#[cfg(test)]
thread_local! {
    /// Rows [`step_histories`] read on this thread, for the tests that bound it.
    static HISTORY_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Whether some key of the partitioned node `base` has a successful row (#925): a key without
/// one is then new, not never run.
pub async fn any_key_succeeded(cache: &CacheReader, base: &str) -> bool {
    let (lo, hi) = key_range(base);
    let Ok(mut rows) = cache
        .conn()
        .query(
            concat!(
                "SELECT 1 FROM materializations ",
                by_node_run!(),
                " WHERE node_id >= ?1 AND node_id < ?2 AND status = 'success' LIMIT 1"
            ),
            [lo, hi],
        )
        .await
    else {
        return false;
    };
    matches!(rows.next().await, Ok(Some(_)))
}

/// The components of the definition `definition_hash` (`definition_components`), as JSON.
pub async fn definition_components(cache: &CacheReader, definition_hash: &str) -> Option<String> {
    let mut rows = cache
        .conn()
        .query(
            "SELECT components FROM definition_components WHERE definition_hash = ?1",
            [definition_hash.to_string()],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    row.get::<String>(0).ok()
}

/// Record the definitions a starting run may name (`barca_service::changes::definition_rows`). Most runs
/// find them all there and write nothing. Without its row a step says a plain `changed`, so a
/// failure here is no reason to fail the run.
pub(super) async fn record_definitions(
    conn: &libsql::Connection,
    definitions: &[(String, String)],
) {
    let Ok(mut rows) = conn
        .query("SELECT definition_hash FROM definition_components", ())
        .await
    else {
        return;
    };
    let mut known = std::collections::HashSet::new();
    while let Ok(Some(row)) = rows.next().await {
        if let Ok(hash) = row.get::<String>(0) {
            known.insert(hash);
        }
    }
    drop(rows);
    for (hash, components) in definitions.iter().filter(|(h, _)| !known.contains(h)) {
        let _ = conn
            .execute(
                "INSERT OR IGNORE INTO definition_components (definition_hash, components) \
                 VALUES (?1, ?2)",
                [hash.as_str(), components.as_str()],
            )
            .await;
    }
}

/// The object this machine knows to be in the artifact store for `node_id` (a display id) at
/// `run_hash`: the store location and digest of its latest successful row, unless an upload to
/// that location is pending (#390) or the row has no digest. A row with a store location is
/// recorded only once its upload was confirmed (`specs/interfaces/artifact-upload-receipts.md`), so a
/// step that produces the same digest again need not upload it again (#554).
pub async fn confirmed_object(
    cache: &CacheReader,
    node_id: &str,
    run_hash: &str,
) -> Option<(String, String)> {
    let mut rows = cache
        .conn()
        .query(
            concat!(
                "SELECT artifact_path, output_hash FROM materializations ",
                by_node_run!(),
                " WHERE node_id = ?1 AND run_hash = ?2 AND status = 'success' \
                 AND artifact_path IS NOT NULL ORDER BY id DESC LIMIT 1"
            ),
            [node_id.to_string(), run_hash.to_string()],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let path = row.get::<String>(0).ok()?;
    let digest = row.get::<String>(1).ok().filter(|d| !d.is_empty())?;
    drop(rows);
    // Any pending upload to that location (this host's or another's), or a database that
    // cannot say: the object is not known to be there.
    let mut pending = cache
        .conn()
        .query(
            "SELECT 1 FROM pending_uploads WHERE store_path = ?1",
            [path.clone()],
        )
        .await
        .ok()?;
    match pending.next().await {
        Ok(None) => Some((path, digest)),
        _ => None,
    }
}

/// The id of the latest successful materialization of `node_id` (a display id), artifact or
/// not; `None` when it never succeeded.
pub async fn latest_success_id(cache: &CacheReader, node_id: &str) -> Option<i64> {
    let mut rows = cache
        .conn()
        .query(
            "SELECT MAX(id) FROM materializations WHERE node_id = ?1 AND status = 'success'",
            [node_id.to_string()],
        )
        .await
        .ok()?;
    rows.next().await.ok()??.get::<i64>(0).ok()
}

// These queries select opaque text as BLOBs because local-driver TEXT reads stop at NUL.
fn output_text(row: &libsql::Row, index: i32) -> Result<String, BarcaError> {
    let bytes = row
        .get::<Vec<u8>>(index)
        .map_err(|error| BarcaError::Db(format!("failed to read output evidence: {error}")))?;
    String::from_utf8(bytes)
        .map_err(|error| BarcaError::Db(format!("invalid output evidence text: {error}")))
}

/// The output hash of the latest successful materialization of each step of `base_ids` (the
/// base id itself, or any of its partitions), keyed by display id. Steps never recorded with an
/// output hash (never ran, or ran before barca recorded sensor outputs) are absent; so is
/// everything when the database predates the `output_hash` column.
pub async fn last_output_hashes(
    cache: &CacheReader,
    base_ids: &[&str],
) -> Result<HashMap<String, String>, BarcaError> {
    let mut out = HashMap::new();
    for base in base_ids {
        // One seek for the base and two per recorded partition: skip directly to the next
        // node id instead of scanning every observation in each key's history.
        let (lo, hi) = key_range(base);
        for (sql, params) in [
            (
                "SELECT CAST(node_id AS BLOB), CAST(COALESCE(observation_hash, output_hash) AS BLOB) FROM materializations \
                 INDEXED BY idx_mat_output_latest WHERE node_id = ?1 AND status = 'success' \
                 AND output_hash IS NOT NULL ORDER BY id DESC LIMIT 1",
                vec![base.to_string()],
            ),
            (
                "WITH RECURSIVE nodes(node_id) AS ( \
                 SELECT (SELECT node_id FROM materializations INDEXED BY idx_mat_output_latest \
                 WHERE node_id >= ?1 AND node_id < ?2 AND status = 'success' \
                 AND output_hash IS NOT NULL ORDER BY node_id LIMIT 1) UNION ALL \
                 SELECT (SELECT node_id FROM materializations INDEXED BY idx_mat_output_latest \
                 WHERE node_id > nodes.node_id AND node_id < ?2 AND status = 'success' \
                 AND output_hash IS NOT NULL ORDER BY node_id LIMIT 1) \
                 FROM nodes WHERE node_id IS NOT NULL) \
                 SELECT CAST(node_id AS BLOB), CAST((SELECT COALESCE(observation_hash, output_hash) \
                 FROM materializations INDEXED BY idx_mat_output_latest \
                 WHERE node_id = nodes.node_id AND status = 'success' \
                 AND output_hash IS NOT NULL ORDER BY id DESC LIMIT 1) AS BLOB) \
                 FROM nodes WHERE node_id IS NOT NULL",
                vec![lo, hi],
            ),
        ] {
            let Ok(mut rows) = cache.conn().query(sql, params).await else {
                return Ok(HashMap::new());
            };
            while let Ok(Some(row)) = rows.next().await {
                if let (Ok(node), Ok(hash)) = (output_text(&row, 0), output_text(&row, 1)) {
                    out.insert(node, hash);
                }
            }
        }
    }
    Ok(out)
}

/// Bases with any recorded successful output, including a partition outside the current
/// selection or a domain whose source is now unavailable. One indexed existence probe per
/// base preserves prediction's presence rule without loading its prior output hashes.
pub async fn output_hash_bases(
    cache: &CacheReader,
    bases: &[&str],
) -> Result<HashSet<String>, BarcaError> {
    let failure = |error| BarcaError::Db(format!("failed to read output presence: {error}"));
    let mut out = HashSet::new();
    if bases.is_empty() {
        return Ok(out);
    }
    let statement = cache
        .conn()
        .prepare(
            "SELECT EXISTS(SELECT 1 FROM materializations INDEXED BY idx_mat_output_latest \
         WHERE node_id = ?1 AND status = 'success' AND output_hash IS NOT NULL) \
         OR EXISTS(SELECT 1 FROM materializations INDEXED BY idx_mat_output_latest \
         WHERE node_id >= ?2 AND node_id < ?3 AND status = 'success' AND output_hash IS NOT NULL)",
        )
        .await
        .map_err(failure)?;
    for base in bases {
        let (lo, hi) = key_range(base);
        statement.reset();
        let mut rows = statement
            .query(libsql::params![*base, lo, hi])
            .await
            .map_err(failure)?;
        if let Some(row) = rows.next().await.map_err(failure)?
            && row.get::<i64>(0).map_err(failure)? != 0
        {
            out.insert((*base).to_owned());
        }
    }
    Ok(out)
}

/// Latest successful output evidence for exactly the supplied window of display ids.
/// Uses the caller's cache read view; no partition-prefix scan or whole-domain map.
pub async fn output_hashes_for(
    cache: &CacheReader,
    ids: &[String],
) -> Result<HashMap<String, String>, BarcaError> {
    let failure = |error| BarcaError::Db(format!("failed to read output evidence: {error}"));
    let mut out = HashMap::new();
    if ids.is_empty() {
        return Ok(out);
    }
    let statement = cache
        .conn()
        .prepare(
            "SELECT CAST(COALESCE(observation_hash, output_hash) AS BLOB) FROM materializations \
         INDEXED BY idx_mat_output_latest WHERE node_id = ?1 AND status = 'success' \
         AND output_hash IS NOT NULL ORDER BY id DESC LIMIT 1",
        )
        .await
        .map_err(failure)?;
    for id in ids {
        statement.reset();
        let mut rows = statement.query([id.as_str()]).await.map_err(failure)?;
        if let Some(row) = rows.next().await.map_err(failure)? {
            out.insert(id.clone(), output_text(&row, 0)?);
        }
    }
    Ok(out)
}

/// Record `outputs` as materializations with no run (the legacy, run-less row), one connection
/// for all of them; a row that cannot be written is skipped.
pub async fn persist_outputs(
    db_path: &str,
    outputs: &HashMap<String, OutputRef>,
    run_hashes: &HashMap<String, String>,
) -> Result<(), BarcaError> {
    if outputs.is_empty() {
        return Ok(());
    }
    let _g = db_guard().await;
    let (_db, conn) = open_conn(db_path).await?;
    for (node_id, oref) in outputs {
        let run_hash = run_hashes.get(node_id).cloned().unwrap_or_default();
        let elapsed_str = oref
            .elapsed_seconds
            .map(|e| e.to_string())
            .unwrap_or_default();
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, artifact_size_bytes, elapsed_seconds) VALUES (?1, ?2, ?3, ?4, ?5, NULLIF(?6, ''))",
            [
                node_id.clone(),
                run_hash,
                oref.path.clone(),
                oref.format.clone(),
                oref.size_bytes.to_string(),
                elapsed_str,
            ],
        )
        .await
        .ok();
    }
    Ok(())
}

// ─── Recording (driven by `barca_service::persist`) ──────────────────────────────────

/// One successful step as a `materializations` row. Built when the step finishes (for the
/// [`StepRecorder`]) and again from the ledger at the end of the run.
#[derive(Debug, Clone)]
pub struct NewMaterialization {
    pub node_id: String,
    pub(crate) run_hash: String,
    pub path: String,
    pub(crate) format: String,
    pub(crate) size_bytes: u64,
    pub(crate) elapsed_seconds: Option<f64>,
    pub(crate) attempts: u32,
    pub(crate) sinks_json: Option<String>,
    pub(crate) cpu_seconds: Option<f64>,
    pub(crate) max_rss_bytes: Option<u64>,
    /// Rows of a tabular result, when its worker counted them.
    pub(crate) rows: Option<u64>,
    /// Seconds spent writing the step's sinks, outside `elapsed_seconds` (#1004).
    pub(crate) sink_seconds: Option<f64>,
    /// Digest of the producer-owned serialized bytes.
    pub output_hash: Option<String>,
    pub(crate) observation_hash: Option<String>,
    /// The run hash's components (`barca_service::changes::step_components_json`).
    pub(crate) components: Option<String>,
    /// The batched call that computed it (RFC-0013).
    pub(crate) batch: Option<String>,
    /// The declared sinks the step's run did not write (sinks off or redirected, #1389):
    /// each is recorded as owed in the transaction that writes this row ([`StepInsert`]), so
    /// a run killed after the row is written still leaves the destination owed. Empty in a
    /// run that writes its sinks as declared.
    pub(crate) owed_sinks: Box<[String]>,
}

impl NewMaterialization {
    /// The run hash the row is recorded under.
    pub fn run_hash(&self) -> &str {
        &self.run_hash
    }

    /// From the artifact a worker reported for a finished step. Reads the same fields the
    /// end-of-run ledger is built from, so both writers produce the same row.
    pub fn from_artifact(
        node_id: &str,
        run_hash: &str,
        artifact: &serde_json::Value,
        attempts: u32,
    ) -> Self {
        let str_of = |key: &str| artifact.get(key).and_then(|v| v.as_str());
        Self {
            node_id: node_id.to_string(),
            run_hash: run_hash.to_string(),
            path: str_of("path").unwrap_or("").to_string(),
            format: str_of("format").unwrap_or("json").to_string(),
            size_bytes: artifact
                .get("size_bytes")
                .and_then(|v| v.as_u64())
                .unwrap_or(0),
            elapsed_seconds: artifact.get("elapsed_seconds").and_then(|v| v.as_f64()),
            attempts,
            sinks_json: artifact
                .get("sinks")
                .and_then(|v| v.as_array())
                .filter(|sinks| !sinks.is_empty())
                .map(|sinks| serde_json::Value::from(sinks.clone()).to_string()),
            cpu_seconds: artifact.get("cpu_seconds").and_then(|v| v.as_f64()),
            max_rss_bytes: artifact.get("max_rss_bytes").and_then(|v| v.as_u64()),
            rows: artifact.get("rows").and_then(|v| v.as_u64()),
            sink_seconds: artifact.get("sink_seconds").and_then(|v| v.as_f64()),
            output_hash: str_of("content_hash").map(str::to_string),
            observation_hash: None,
            components: None,
            batch: str_of("batch").map(str::to_string),
            owed_sinks: Box::default(),
        }
    }

    /// With the declared sinks the step's run does not write ([`Self::owed_sinks`]).
    pub fn with_owed_sinks(mut self, declared: Vec<String>) -> Self {
        self.owed_sinks = declared.into_boxed_slice();
        self
    }

    pub fn with_observation(mut self, revision: Option<String>) -> Self {
        self.observation_hash = revision;
        self
    }

    /// With the run hash's components recorded (`barca_service::changes`).
    pub fn with_components(mut self, components: Option<String>) -> Self {
        self.components = components;
        self
    }
}

/// Appends successful steps' rows, unless the run already has a successful row for the node under the same
/// run hash. A run requeued and resumed on new code keeps its run id, so a step it re-executes
/// under a new run hash gets a new row rather than leaving the earlier attempt's (#794).
/// Prepared once per transaction and rebound for each row (#460).
///
/// A row that names sinks its run did not write ([`NewMaterialization::owed_sinks`]) marks
/// them owed here, in the caller's transaction, so the result and the mark are recorded
/// together or not at all (#1389): a later run that writes sinks as declared publishes them
/// from the cached result whether or not this run reached its end.
pub struct StepInsert {
    insert: Prepared,
    conn: Connection,
    /// Prepared on the first row that owes a sink, with this host's name.
    owed: Option<(super::sink_publications::UpsertPublication, String)>,
}

impl StepInsert {
    // Turso otherwise intersects the node and run indexes, scanning this run
    // for each partition. Bound deduplication to the node's own history.
    const SQL: &'static str = concat!(
        "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, artifact_size_bytes, elapsed_seconds, status, attempts, sinks_json, cpu_seconds, max_rss_bytes, output_hash, bytes_changed, run_id, components, batch_id, observation_hash, rows, sink_seconds, created_at) SELECT ?1, ?2, ?3, ?4, ?5, NULLIF(?6, ''), 'success', ?7, NULLIF(?8, ''), NULLIF(?9, ''), NULLIF(?10, ''), NULLIF(?11, ''), COALESCE((SELECT output_hash FROM materializations ",
        by_node_run!(),
        " WHERE node_id = ?1 AND run_hash = ?2 AND status = 'success' AND output_hash IS NOT NULL ORDER BY id DESC LIMIT 1) != NULLIF(?11, ''), 0), ?12, NULLIF(?13, ''), NULLIF(?14, ''), NULLIF(?15, ''), NULLIF(?16, ''), NULLIF(?17, ''), ?18 WHERE NOT EXISTS (SELECT 1 FROM materializations ",
        by_node_run!(),
        " WHERE node_id = ?1 AND run_hash = ?2 AND run_id = ?12 AND status = 'success')"
    );

    pub async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        Ok(Self {
            insert: prepare(conn, Self::SQL).await?,
            conn: conn.clone(),
            owed: None,
        })
    }

    /// Rows written: 1, or 0 when the run already recorded the node under this run hash.
    pub async fn run(
        &mut self,
        row: &NewMaterialization,
        run_id: &str,
    ) -> Result<u64, libsql::Error> {
        let written = self.insert_row(row, run_id).await?;
        if written > 0 && !row.owed_sinks.is_empty() {
            let (upsert, host) = match &mut self.owed {
                Some(owed) => owed,
                None => {
                    self.conn
                        .execute(crate::sink_publications::CREATE, ())
                        .await?;
                    self.owed.insert((
                        super::sink_publications::UpsertPublication::prepare(&self.conn).await?,
                        barca_model::process::local_host(),
                    ))
                }
            };
            for sink in &row.owed_sinks {
                upsert
                    .run(
                        &row.node_id,
                        sink,
                        crate::sink_publications::OWED,
                        host,
                        run_id,
                    )
                    .await?;
            }
        }
        Ok(written)
    }

    async fn insert_row(
        &mut self,
        row: &NewMaterialization,
        run_id: &str,
    ) -> Result<u64, libsql::Error> {
        let opt = |v: Option<String>| v.unwrap_or_default();
        self.insert
            .execute([
                row.node_id.clone(),
                row.run_hash.clone(),
                row.path.clone(),
                row.format.clone(),
                row.size_bytes.to_string(),
                opt(row.elapsed_seconds.map(|e| e.to_string())),
                row.attempts.to_string(),
                opt(row.sinks_json.clone()),
                opt(row.cpu_seconds.map(|c| c.to_string())),
                opt(row.max_rss_bytes.map(|r| r.to_string())),
                opt(row.output_hash.clone()),
                run_id.to_string(),
                opt(row.components.clone()),
                opt(row.batch.clone()),
                opt(row.observation_hash.clone()),
                opt(row.rows.map(|r| r.to_string())),
                opt(row.sink_seconds.map(|s| s.to_string())),
                barca_model::time::db_timestamp(barca_model::time::now_secs_f64()),
            ])
            .await
    }
}

/// What became of the sinks of a step of `run_id` whose row was written when the step finished,
/// with its sinks prepared and not yet published (#1006): their final outcomes, and the time
/// they took with their publication.
pub(crate) async fn set_published_sinks(
    conn: &Connection,
    run_id: &str,
    node_id: &str,
    run_hash: &str,
    sinks_json: &str,
    sink_seconds: Option<f64>,
) -> Result<(), libsql::Error> {
    conn.execute(
        "UPDATE materializations SET sinks_json = ?1, sink_seconds = ?2 \
         WHERE run_id = ?3 AND node_id = ?4 AND run_hash = ?5 AND status = 'success'",
        libsql::params![sinks_json, sink_seconds, run_id, node_id, run_hash],
    )
    .await?;
    Ok(())
}

/// Record the attempt, with no cache identity, artifact, observation or successful result.
pub(crate) async fn insert_task_skip(
    conn: &Connection,
    run_id: &str,
    skip: &barca_model::step_result::TaskSkip,
) -> Result<u64, libsql::Error> {
    conn.execute("INSERT INTO materializations (run_id, node_id, status, skip_reason, elapsed_seconds, attempts) SELECT ?1, ?2, 'skipped', ?3, ?4, ?5 WHERE NOT EXISTS (SELECT 1 FROM materializations WHERE run_id = ?1 AND node_id = ?2 AND status = 'skipped')",
        libsql::params![run_id, skip.node_id.clone(), skip.reason.clone(), skip.elapsed_seconds, skip.attempts]).await
}

/// Appends a permanently failed step as a `status = 'failed'` row (artifact columns NULL);
/// failed rows are never served as cache hits. Prepared once per transaction.
pub(crate) struct FailedStepInsert(Prepared);

impl FailedStepInsert {
    const SQL: &'static str = "INSERT INTO materializations (node_id, run_hash, status, error_type, error_message, error_traceback, attempts, run_id, batch_id, error_phase) VALUES (?1, ?2, 'failed', ?3, ?4, ?5, ?6, ?7, NULLIF(?8, ''), NULLIF(?9, ''))";

    pub(crate) async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        prepare(conn, Self::SQL).await.map(Self)
    }

    /// `batch`: the batched call that computed the key, if any. The failure's own attempt
    /// count is recorded: dispatches for a worker failure, transfer attempts for an upload.
    pub(crate) async fn run(
        &mut self,
        failure: &barca_model::step_result::StepFailure,
        run_hash: String,
        run_id: &str,
        batch: String,
    ) -> Result<u64, libsql::Error> {
        self.0
            .execute([
                failure.node_id.clone(),
                run_hash,
                failure.error.error_type.clone(),
                failure.error.message.clone(),
                failure.error.traceback.clone(),
                failure.error.attempts.to_string(),
                run_id.to_string(),
                batch,
                failure.error.phase.map_or("", |p| p.as_str()).to_string(),
            ])
            .await
    }
}

/// The digests the latest successful row of `node_id` under `run_hash` holds.
pub(crate) struct HeldHashes {
    /// Its output hash, when it recorded one (rows before digests were recorded have none).
    pub(crate) output: Option<String>,
    pub(crate) observation: Option<String>,
    pub(crate) invalidated: bool,
}

/// Invalidate every success the ledger holds for the step ids of `nodes_json` (a JSON array),
/// whenever it was recorded, except the rows of `own` (the run id the refreshing run is
/// recorded under): a remote refresh is about to compute them again
/// and overwrite their objects in the store. How many rows changed.
pub(crate) async fn invalidate_held(
    conn: &Connection,
    by: &str,
    nodes_json: &str,
    own: &str,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "UPDATE materializations SET refresh_invalidated_by = ?1 \
         WHERE node_id IN (SELECT value FROM json_each(?2)) AND status = 'success' \
         AND refresh_invalidated_by IS NULL AND COALESCE(run_id, '') != ?3",
        [by, nodes_json, own],
    )
    .await
}

/// A step row of a posted run, as far as a second row for the same step is compared with it.
pub(crate) struct PostedStep {
    pub(crate) run_hash: String,
    pub(crate) status: String,
    pub(crate) digest: Option<String>,
}

/// The statements `recording::record_post` runs for each step of a ledger post, prepared once
/// for the request: a post of 20,000 steps ran each of them 20,000 times, and the driver
/// parses and plans an unprepared statement every time (#460, #1381).
pub(crate) struct PostedSteps {
    posted: Prepared,
    held: Prepared,
    insert: Prepared,
    supersede: Prepared,
    refreshed: Prepared,
}

impl PostedSteps {
    pub(crate) async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        Ok(Self {
            posted: prepare(
                conn,
                "SELECT run_hash, status, output_hash FROM materializations \
                 WHERE run_id = ?1 AND node_id = ?2 ORDER BY id DESC LIMIT 1",
            )
            .await?,
            held: prepare(
                conn,
                "SELECT output_hash, observation_hash, refresh_invalidated_by IS NOT NULL \
                 FROM materializations WHERE node_id = ?1 AND run_hash = ?2 \
                 AND status = 'success' ORDER BY id DESC LIMIT 1",
            )
            .await?,
            insert: prepare(
                conn,
                "INSERT INTO materializations (node_id, run_hash, artifact_path, \
                 artifact_format, artifact_size_bytes, elapsed_seconds, status, error_message, \
                 attempts, output_hash, run_id, observation_hash) \
                 VALUES (?1, ?2, NULLIF(?3, ''), NULLIF(?4, ''), NULLIF(?5, ''), NULLIF(?6, ''), \
                 ?7, NULLIF(?8, ''), ?9, NULLIF(?10, ''), ?11, NULLIF(?12, ''))",
            )
            .await?,
            supersede: prepare(
                conn,
                "UPDATE materializations SET refresh_invalidated_by = ?1 WHERE node_id = ?2 \
                 AND run_hash = ?3 AND status = 'success' AND refresh_invalidated_by IS NULL",
            )
            .await?,
            refreshed: prepare(
                conn,
                "SELECT 1 FROM ledger_refreshes WHERE run_id = ?1 AND node_id = ?2",
            )
            .await?,
        })
    }

    /// What the posted run `run_id` recorded for `node_id`: the run hash, status and digest
    /// of its newest row for the step, `None` when it has none (`idx_mat_run_node`).
    pub(crate) async fn posted_step(
        &mut self,
        run_id: &str,
        node_id: &str,
    ) -> Result<Option<PostedStep>, libsql::Error> {
        let mut rows = self.posted.query([run_id, node_id]).await?;
        Ok(rows.next().await?.map(|row| PostedStep {
            run_hash: row.get::<String>(0).unwrap_or_default(),
            status: row.get::<String>(1).unwrap_or_default(),
            digest: row.get::<String>(2).ok().filter(|d| !d.is_empty()),
        }))
    }

    /// The latest successful row of `node_id` under `run_hash`, if any.
    pub(crate) async fn held_hashes(
        &mut self,
        node_id: &str,
        run_hash: &str,
    ) -> Result<Option<HeldHashes>, libsql::Error> {
        let mut rows = self.held.query([node_id, run_hash]).await?;
        Ok(rows.next().await?.map(|row| HeldHashes {
            output: row.get::<String>(0).ok().filter(|h| !h.is_empty()),
            observation: row.get::<String>(1).ok(),
            invalidated: row.get::<i64>(2).is_ok_and(|v| v != 0),
        }))
    }

    /// Record one step of a verified ledger post under `run_id`.
    pub(crate) async fn insert(
        &mut self,
        run_id: &str,
        step: &barca_model::ledger_post::LedgerStep,
    ) -> Result<u64, libsql::Error> {
        self.insert
            .execute([
                step.node_id.clone(),
                step.run_hash.clone(),
                step.path.clone().unwrap_or_default(),
                step.format.clone().unwrap_or_default(),
                step.size_bytes.map(|n| n.to_string()).unwrap_or_default(),
                step.elapsed_seconds
                    .map(|n| n.to_string())
                    .unwrap_or_default(),
                step.status.clone(),
                step.error.clone().unwrap_or_default(),
                step.attempts.unwrap_or(1).to_string(),
                step.digest.clone().unwrap_or_default(),
                run_id.to_string(),
                step.observation_hash.clone().unwrap_or_default(),
            ])
            .await
    }

    /// Invalidate the successes held for `node_id` under `run_hash` (the refresh `by` marks
    /// them): its post records, or could not prove, the copy that is in the store now. How
    /// many rows changed.
    pub(crate) async fn supersede_held(
        &mut self,
        by: &str,
        node_id: &str,
        run_hash: &str,
    ) -> Result<u64, libsql::Error> {
        self.supersede.execute([by, node_id, run_hash]).await
    }

    /// Whether the refresh of client run `run_id` named `node_id` and its run is not
    /// recorded yet (`ledger_refreshes`, its primary key).
    pub(crate) async fn refresh_names(
        &mut self,
        run_id: &str,
        node_id: &str,
    ) -> Result<bool, libsql::Error> {
        let mut rows = self.refreshed.query([run_id, node_id]).await?;
        Ok(rows.next().await?.is_some())
    }
}

// ─── Cache size limit (RFC-0012) ─────────────────────────────────────────────

/// Record that the results at `paths` (recorded artifact paths) were read now: by a step that
/// took them as inputs, by `barca get` returning them, or by `barca sql`. A result that is read
/// is on disk again, so an eviction recorded for it no longer holds. Best effort: a database
/// that cannot be written is left as it is.
pub async fn touch_read(db_path: &str, paths: &[String]) {
    if paths.is_empty() || !Path::new(db_path).exists() {
        return;
    }
    let _g = db_guard_for(db_path).await;
    let Ok((_db, conn)) = open_conn(db_path).await else {
        return;
    };
    touch_read_on(&conn, paths).await;
}

/// Record the digest of the store's copy as the digest of the result stored at each location
/// (store location, SHA-256), on its latest successful row. A fetch found that copy without the
/// recorded digest and the run used it (`barca docs remote`, "Checking a local copy against the
/// store"): an artifact's path names the computation, so the store's copy is the result, and
/// the recorded digest names bytes that may exist nowhere (a `--refresh` killed between its
/// upload and its row, #576). Once recorded, this machine's copy, the store's and the row agree
/// and the next `get` or `status` finds nothing to report. Best effort.
pub async fn adopt_store_digests(db_path: &str, adopted: &[(String, String)]) {
    if adopted.is_empty() || !Path::new(db_path).exists() {
        return;
    }
    let _g = db_guard_for(db_path).await;
    let Ok((_db, conn)) = open_conn(db_path).await else {
        return;
    };
    let mut changed = 0;
    for (store, sha256) in adopted {
        changed += conn
            .execute(
                "UPDATE materializations SET output_hash = ?2 WHERE id = (SELECT id FROM \
                 materializations WHERE artifact_path = ?1 AND status = 'success' \
                 ORDER BY id DESC LIMIT 1) AND output_hash IS NOT ?2",
                [store.clone(), sha256.clone()],
            )
            .await
            .unwrap_or(0);
    }
    // A recorded digest changed without a new row. A `cutoff=True` consumer folds that digest
    // into its run hash, and a freshness proof is dropped only by a row written after it
    // (#951), so the proofs go: the next run decides every step again.
    if changed > 0 {
        let _ = super::freshness_proofs::invalidate(&conn).await;
    }
}

/// [`touch_read`] on an open connection, in a transaction of its own. Best effort.
pub async fn touch_read_on<S: AsRef<str>>(conn: &libsql::Connection, paths: &[S]) {
    if paths.is_empty() {
        return;
    }
    let _ = with_tx(conn, "BEGIN IMMEDIATE", "read times", async {
        if touch_read_in(conn, paths).await {
            Ok(())
        } else {
            Err(BarcaError::Db("a read time was not recorded".into()))
        }
    })
    .await;
}

/// Set `last_read_at` of `paths` inside the caller's transaction. Returns whether every update
/// went through; it stops at the first that does not (the earlier ones stay in the transaction).
pub async fn touch_read_in<S: AsRef<str>>(conn: &libsql::Connection, paths: &[S]) -> bool {
    if paths.is_empty() {
        return true;
    }
    let mut ok = true;
    match prepare(
        conn,
        "UPDATE materializations SET last_read_at = datetime('now'), evicted_at = NULL \
         WHERE artifact_path = ?1 AND status = 'success'",
    )
    .await
    {
        Ok(mut touch) => {
            for path in paths {
                ok &= touch.execute([path.as_ref()]).await.is_ok();
                if !ok {
                    break;
                }
            }
        }
        Err(_) => ok = false,
    }
    ok
}

/// Of `paths` (recorded artifact paths), those whose latest successful row was evicted to stay
/// under the cache limit: their missing file is an eviction, not a deletion behind barca's back.
pub async fn evicted_among(db_path: &str, paths: &[&str]) -> std::collections::HashSet<String> {
    if paths.is_empty() || !Path::new(db_path).exists() {
        return Default::default();
    }
    let _g = db_guard_for(db_path).await;
    let Ok((_db, conn)) = open_conn(db_path).await else {
        return Default::default();
    };
    evicted_among_on(&conn, paths).await
}

/// [`evicted_among`] on an open connection: of `paths`, those whose newest successful result
/// the cache size limit deleted. One query per thousand paths, each a seek of `idx_mat_path`.
pub async fn evicted_among_on(
    conn: &libsql::Connection,
    paths: &[&str],
) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    for chunk in paths.chunks(1000) {
        let Ok(list) = serde_json::to_string(chunk) else {
            return out;
        };
        let Ok(mut rows) = conn
            .query(
                "SELECT p.value FROM json_each(?1) p WHERE (SELECT evicted_at IS NOT NULL \
                 FROM materializations WHERE artifact_path = p.value AND status = 'success' \
                 ORDER BY id DESC LIMIT 1)",
                [list],
            )
            .await
        else {
            return out;
        };
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(path) = row.get::<String>(0) {
                out.insert(path);
            }
        }
    }
    out
}

/// The node ids of `base`'s partition keys, `base[...]`, as a half-open range of the
/// `node_id` index: from `base[` up to `base\` (the character after `[`).
pub fn key_range(base: &str) -> (String, String) {
    (format!("{base}["), format!("{base}\\"))
}

/// The result one key of a partitioned node is read at.
#[derive(Debug, Clone)]
pub struct PartitionArtifact {
    /// `<base>[key]`.
    pub node_id: String,
    pub path: String,
    pub format: String,
    pub content_hash: Option<String>,
    /// The result has the run hash expected of the key. Otherwise it is the key's latest
    /// successful one.
    pub matched: bool,
}

/// One result of each key of `base_id` that has a successful one: the cache hit for the run
/// hash `expected` gives the key (by `<base>[key]`; as a run finds it, the newest successful
/// result at that hash that no refresh invalidated), else its latest successful result (#1388).
/// `expected` has no hash for a key a run would compute. Without an artifact store a result
/// `barca gc` evicted is not one of them: its file is gone and nothing can bring it back, so a
/// key whose results were all evicted has none. With a store an evicted result is fetched.
pub async fn partition_artifacts_for_config(
    cfg: &barca_model::config::ResolvedConfig,
    base_id: &str,
    expected: &std::collections::HashMap<String, String>,
) -> Result<Vec<PartitionArtifact>, BarcaError> {
    partition_artifacts_scoped(
        &cfg.db_path,
        base_id,
        cfg.remote_off.then_some(cfg.local_artifact_dir.as_str()),
        expected,
        cfg.remote_artifacts() && !cfg.remote_off,
    )
    .await
}

async fn partition_artifacts_scoped(
    db_path: &str,
    base_id: &str,
    local_dir: Option<&str>,
    expected: &std::collections::HashMap<String, String>,
    evicted: bool,
) -> Result<Vec<PartitionArtifact>, BarcaError> {
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    let (lo, hi) = key_range(base_id);
    let mut rows = conn
        .query(
            concat!(
                "SELECT node_id, artifact_path, artifact_format, output_hash, run_hash, \
                 refresh_invalidated_by IS NULL FROM materializations ",
                by_node_run!(),
                " WHERE node_id >= ?1 AND node_id < ?2 \
                 AND status = 'success' AND artifact_path IS NOT NULL AND artifact_path != '' \
                 AND (?3 OR evicted_at IS NULL) ORDER BY id DESC"
            ),
            libsql::params![lo, hi, evicted],
        )
        .await
        .map_err(|e| BarcaError::Db(format!("failed to query materializations: {e}")))?;
    let mut seen: std::collections::BTreeMap<String, PartitionArtifact> = Default::default();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|e| BarcaError::Db(format!("failed to read row: {e}")))?
    {
        if local_dir.is_some_and(|root| {
            !barca_model::config::local_artifact(&row.get::<String>(1).unwrap_or_default(), root)
        }) {
            continue;
        }
        let node_id = row.get::<String>(0).unwrap_or_default();
        // Newest first: a key's first row is its latest success, and the first one at the
        // expected hash replaces it.
        let matched = row.get::<i64>(5).is_ok_and(|valid| valid == 1)
            && expected
                .get(&node_id)
                .is_some_and(|hash| row.get::<String>(4).is_ok_and(|h| h == *hash));
        if seen.get(&node_id).is_some_and(|a| a.matched || !matched) {
            continue;
        }
        let artifact = PartitionArtifact {
            node_id: String::new(),
            path: row.get::<String>(1).unwrap_or_default(),
            format: row.get::<String>(2).unwrap_or_default(),
            content_hash: row.get::<String>(3).ok().filter(|h| !h.is_empty()),
            matched,
        };
        seen.insert(node_id, artifact);
    }
    Ok(seen
        .into_iter()
        .map(|(node_id, a)| PartitionArtifact { node_id, ..a })
        .collect())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod step_history_tests;

/// Invalidate only pre-acceptance successes of the selected refresh scope. Retaining the
/// rows preserves explicit pins/history; future ordinary lookups must not resurrect them.
pub async fn invalidate_refresh_scope(
    db_path: &str,
    run_id: &str,
    before: f64,
    nodes: &[String],
) -> Result<(), BarcaError> {
    if nodes.is_empty() {
        return Ok(());
    }
    let _g = db_guard_for(db_path).await;
    let (_db, conn) = open_conn(db_path).await?;
    let tx = conn
        .transaction()
        .await
        .map_err(|e| BarcaError::Db(e.to_string()))?;
    let before = barca_model::time::db_timestamp(before);
    let mut changed = 0;
    for chunk in nodes.chunks(4096) {
        let ids = serde_json::to_string(chunk).expect("step identities are JSON");
        changed += tx.execute(
            "UPDATE materializations SET refresh_invalidated_by = ?1 WHERE node_id IN (SELECT value FROM json_each(?2)) AND status = 'success' AND refresh_invalidated_by IS NULL AND (CASE WHEN length(created_at) = 19 THEN created_at || '.000000000' ELSE created_at END) < ?3",
            [run_id, ids.as_str(), before.as_str()],
        ).await.map_err(|e| BarcaError::Db(format!("failed to invalidate refresh scope: {e}")))?;
    }
    if changed > 0 {
        super::freshness_proofs::invalidate(&tx)
            .await
            .map_err(|e| BarcaError::Db(e.to_string()))?;
    }
    tx.commit()
        .await
        .map_err(|e| BarcaError::Db(e.to_string()))?;
    Ok(())
}
