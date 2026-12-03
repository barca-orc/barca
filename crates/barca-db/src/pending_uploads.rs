//! Results computed here whose upload to the artifact store has not succeeded yet (#390).
//!
//! When every step of a run succeeded and only an upload failed, the run is a success: its
//! rows are recorded with their store locations as usual, and each upload that did not reach
//! the store is kept here. `barca status` shows those nodes `unsynced` (`local_only`), and the
//! next command that opens the artifact store uploads them before its own work.
//!
//! It is an additive table of metadata format 1 (`specs/interfaces/metadata-schema.md`): `init_db` creates
//! it, a format-1 database from an earlier release gains it in the additive migration, and a
//! database without it (opened read-only, or a copy being validated) reads as having none. Rows carry the host
//! that wrote them; only this host's rows are read, retried or shown, because the local file
//! they upload from exists only on that machine.

use crate::db;
use barca_model::BarcaError;
use libsql::{Connection, Value};

pub(crate) const CREATE: &str = "CREATE TABLE IF NOT EXISTS pending_uploads (
    store_path TEXT PRIMARY KEY,
    node_id TEXT NOT NULL,
    run_hash TEXT,
    run_id TEXT,
    local_path TEXT NOT NULL,
    host TEXT NOT NULL DEFAULT '',
    error TEXT,
    attempts INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now')),
    updated_at TEXT DEFAULT (datetime('now'))
)";

/// One result whose upload has not succeeded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingUpload {
    /// Where the object belongs in the store: the location its `materializations` row records.
    pub store_path: String,
    pub node_id: String,
    pub run_hash: Option<String>,
    pub run_id: Option<String>,
    /// The file the upload is made from, in this machine's artifact directory.
    pub local_path: String,
    /// The last upload error.
    pub error: Option<String>,
}

fn failed(what: &'static str) -> impl Fn(libsql::Error) -> BarcaError {
    move |e| BarcaError::Db(format!("pending uploads: {what}: {e}"))
}

async fn has_table(conn: &Connection) -> Result<bool, BarcaError> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'pending_uploads'",
            (),
        )
        .await
        .map_err(failed("reading the schema"))?;
    let found = rows
        .next()
        .await
        .map_err(failed("reading the schema"))?
        .is_some();
    while rows
        .next()
        .await
        .map_err(failed("reading the schema"))?
        .is_some()
    {}
    Ok(found)
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::Text(s) => Some(s.clone()),
        _ => None,
    }
}

async fn read(conn: &Connection, host: &str) -> Result<Vec<PendingUpload>, BarcaError> {
    if !has_table(conn).await? {
        return Ok(Vec::new());
    }
    let mut rows = conn
        .query(
            "SELECT store_path, node_id, run_hash, run_id, local_path, error \
             FROM pending_uploads WHERE host = ?1 ORDER BY created_at, node_id",
            [host.to_string()],
        )
        .await
        .map_err(failed("reading"))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(failed("reading"))? {
        let value = |i| row.get_value(i).unwrap_or(Value::Null);
        out.push(PendingUpload {
            store_path: text(&value(0)).unwrap_or_default(),
            node_id: text(&value(1)).unwrap_or_default(),
            run_hash: text(&value(2)),
            run_id: text(&value(3)),
            local_path: text(&value(4)).unwrap_or_default(),
            error: text(&value(5)),
        });
    }
    Ok(out)
}

/// This host's pending uploads, oldest first. Empty when there is no database or no table;
/// nothing is created.
pub async fn list(db_path: &str) -> Result<Vec<PendingUpload>, BarcaError> {
    if !std::path::Path::new(db_path).exists() {
        return Ok(Vec::new());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    read(&conn, &barca_model::process::local_host()).await
}

/// The `error` of a result recorded when its step was computed, while its upload is still
/// being made by the run that computed it (#1006). The run clears the row when the store
/// confirms the object, or replaces the error when the upload fails or is abandoned.
pub const IN_FLIGHT: &str = "the upload has not been confirmed yet";

/// [`list`], without the uploads a run alive on this machine is still making: what a command
/// may upload itself, and report as left pending. `this_run`'s own are kept (a requeued run
/// finds the uploads its first attempt left). A run that was killed is not alive, so the next
/// command uploads what it had computed.
pub async fn retryable(
    db_path: &str,
    this_run: Option<&str>,
) -> Result<Vec<PendingUpload>, BarcaError> {
    if !std::path::Path::new(db_path).exists() {
        return Ok(Vec::new());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    let mut uploads = read(&conn, &barca_model::process::local_host()).await?;
    if uploads
        .iter()
        .any(|u| u.error.as_deref() == Some(IN_FLIGHT))
    {
        let alive = db::runs_alive_here(&conn, db_path).await;
        uploads.retain(|u| {
            u.error.as_deref() != Some(IN_FLIGHT)
                || u.run_id.as_deref() == this_run
                || !u.run_id.as_ref().is_some_and(|run| alive.contains(run))
        });
    }
    Ok(uploads)
}

/// Keep `uploads` as pending (replacing an earlier row for the same object).
pub async fn record(db_path: &str, uploads: &[PendingUpload]) -> Result<(), BarcaError> {
    if uploads.is_empty() {
        return Ok(());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    conn.execute(CREATE, ())
        .await
        .map_err(failed("creating the table"))?;
    let host = barca_model::process::local_host();
    // One commit for all of them: a commit each took most of the time of a run of many small
    // artifacts (#1192).
    db::with_tx(&conn, "BEGIN IMMEDIATE", "pending uploads", async {
        let mut insert = db::uploads::RecordPending::prepare(&conn)
            .await
            .map_err(failed("recording"))?;
        for u in uploads {
            insert.run(u, &host).await.map_err(failed("recording"))?;
        }
        Ok(())
    })
    .await
}

/// Whether an upload to `store_path` is pending, from any host: the object is not known to be
/// in the store. True when the database cannot say.
pub async fn is_pending(conn: &Connection, store_path: &str) -> bool {
    match has_table(conn).await {
        Ok(false) => return false,
        Ok(true) => {}
        Err(_) => return true,
    }
    let Ok(mut rows) = conn
        .query(
            "SELECT 1 FROM pending_uploads WHERE store_path = ?1",
            [store_path.to_string()],
        )
        .await
    else {
        return true;
    };
    !matches!(rows.next().await, Ok(None))
}

/// What a retry found for one pending upload.
pub enum Settled {
    /// Uploaded; the SHA-256 of the bytes the store received, when the helper reported it.
    Uploaded(Option<String>),
    /// Failed again, with this error.
    Failed(String),
    /// Nothing left to upload (the local file is gone): forgotten. The row stays recorded;
    /// a run that needs the result finds no object and computes it again.
    Dropped,
}

/// Apply the outcome of a retry, by store location.
pub async fn settle(db_path: &str, outcomes: &[(String, Settled)]) -> Result<(), BarcaError> {
    if outcomes.is_empty() {
        return Ok(());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    if !has_table(&conn).await? {
        return Ok(());
    }
    // One commit, and each statement prepared once: a run settles one receipt per artifact,
    // and a commit for each of the two statements of a receipt was 21 s of the end of a run of
    // 40,000 small artifacts (#1192).
    db::with_tx(&conn, "BEGIN IMMEDIATE", "upload receipts", async {
        let mut delete = db::uploads::Forget::prepare(&conn)
            .await
            .map_err(failed("clearing an upload"))?;
        let mut digest = db::materializations::UploadDigest::prepare(&conn)
            .await
            .map_err(failed("recording an upload's digest"))?;
        for (store_path, outcome) in outcomes {
            match outcome {
                Settled::Uploaded(sha256) => {
                    delete
                        .run(store_path)
                        .await
                        .map_err(failed("clearing an upload"))?;
                    if let Some(sha256) = sha256 {
                        digest
                            .run(store_path, sha256)
                            .await
                            .map_err(failed("recording an upload's digest"))?;
                    }
                }
                Settled::Failed(error) => {
                    db::uploads::record_failed_retry(&conn, store_path, error)
                        .await
                        .map_err(failed("recording a failed retry"))?;
                }
                Settled::Dropped => {
                    delete
                        .run(store_path)
                        .await
                        .map_err(failed("dropping an upload"))?;
                }
            }
        }
        Ok(())
    })
    .await
}

/// The run JSON's `uploads` object (and the dry run's): this host's pending uploads after the
/// run, the error that left them pending, and the nodes they belong to. `None` when nothing is
/// pending and nothing failed.
pub fn report(
    pending: &[PendingUpload],
    error: Option<String>,
) -> Option<barca_model::reports::UploadsReport> {
    if pending.is_empty() && error.is_none() {
        return None;
    }
    let mut nodes: Vec<String> = pending.iter().map(|u| u.node_id.clone()).collect();
    nodes.sort();
    nodes.dedup();
    Some(barca_model::reports::UploadsReport {
        pending: pending.len(),
        error: error.or_else(|| pending.iter().rev().find_map(|u| u.error.clone())),
        nodes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn upload(store: &str, node: &str) -> PendingUpload {
        PendingUpload {
            store_path: store.to_string(),
            node_id: node.to_string(),
            run_hash: Some("h".to_string()),
            run_id: Some("r".to_string()),
            local_path: format!("/local/{node}.json"),
            error: Some("denied".to_string()),
        }
    }

    async fn fresh(dir: &tempfile::TempDir, name: &str) -> String {
        let path = dir.path().join(name).display().to_string();
        db::init_db(&path).await.unwrap();
        path
    }

    #[tokio::test]
    async fn a_database_without_the_table_reads_empty_and_is_not_changed() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            list(&dir.path().join("none.db").display().to_string())
                .await
                .unwrap()
                .is_empty()
        );
        let path = fresh(&dir, "m.db").await;
        {
            let (_db, conn) = db::open_conn(&path).await.unwrap();
            conn.execute("DROP TABLE pending_uploads", ())
                .await
                .unwrap();
        }
        assert!(list(&path).await.unwrap().is_empty());
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        assert!(!has_table(&conn).await.unwrap());
    }

    #[tokio::test]
    async fn recorded_uploads_are_listed_retried_and_cleared() {
        let dir = tempfile::tempdir().unwrap();
        let path = fresh(&dir, "m.db").await;
        record(
            &path,
            &[
                upload("s/a/h.json", "p.py:a"),
                upload("s/b/h.json", "p.py:b"),
            ],
        )
        .await
        .unwrap();
        // Recording the same object again replaces it.
        record(&path, &[upload("s/a/h.json", "p.py:a")])
            .await
            .unwrap();
        assert_eq!(list(&path).await.unwrap().len(), 2);
        settle(
            &path,
            &[
                ("s/a/h.json".to_string(), Settled::Uploaded(None)),
                (
                    "s/b/h.json".to_string(),
                    Settled::Failed("still denied".into()),
                ),
            ],
        )
        .await
        .unwrap();
        let left = list(&path).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].node_id, "p.py:b");
        assert_eq!(left[0].error.as_deref(), Some("still denied"));
        let report = report(&left, None).unwrap();
        assert_eq!(report.pending, 1);
        assert_eq!(report.error.as_deref(), Some("still denied"));
        assert_eq!(report.nodes, ["p.py:b"]);
        settle(&path, &[("s/b/h.json".to_string(), Settled::Dropped)])
            .await
            .unwrap();
        assert!(list(&path).await.unwrap().is_empty());
    }
}
