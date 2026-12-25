//! Results computed here whose upload to the artifact store has not succeeded yet (#390).
//!
//! When every step of a run succeeded and only an upload failed, the run is a success: its
//! rows are recorded with their store locations as usual, and each upload that did not reach
//! the store is kept here. `barca status` shows those nodes `unsynced` (`local_only`), and the
//! next command that opens the artifact store takes them ([`claim`]) and uploads them beside its
//! own work (#1323).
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
    updated_at TEXT DEFAULT (datetime('now')),
    awaited_at TEXT
)";

/// `awaited_at` (#1364): when a command began to wait for the upload, which a run alive on
/// this machine holds ([`ask_first`]); NULL when none has. The holding run uploads those next
/// ([`asked_first`]). Added within format 1: a database from an earlier release gains it in
/// the additive migration, and an earlier release ignores it.
pub(crate) const COLUMNS: &[&str] = &["awaited_at TEXT"];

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

/// The `error` of a result whose earlier copy a run uploaded after another run had computed
/// the result again (#1323): the two uploads went to one store location from two runs, and
/// the store may hold the earlier bytes. The row is the next command's to upload, from the
/// file this machine has now.
pub const REPLACED: &str = "another run computed this result again while its earlier copy was being uploaded; the store may hold the earlier copy";

/// This host's pending uploads that a run alive on this machine holds ([`claim`], or a step
/// it computed and is still uploading), with that run: what [`retryable`] leaves out.
pub async fn held(db_path: &str) -> Result<Vec<(PendingUpload, String)>, BarcaError> {
    if !std::path::Path::new(db_path).exists() {
        return Ok(Vec::new());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    let uploads = read(&conn, &barca_model::process::local_host()).await?;
    if !uploads
        .iter()
        .any(|u| u.error.as_deref() == Some(IN_FLIGHT))
    {
        return Ok(Vec::new());
    }
    let alive = db::runs_alive_here(&conn, db_path).await;
    Ok(uploads
        .into_iter()
        .filter(|u| u.error.as_deref() == Some(IN_FLIGHT))
        .filter_map(|u| {
            let run = u.run_id.clone().filter(|run| alive.contains(run))?;
            Some((u, run))
        })
        .collect())
}

/// What one [`claim_or_held`] found, read and written in one transaction: at that moment
/// every pending upload of this host is in `taken`, in `held`, or was refused by `take`.
#[derive(Debug, Default)]
pub struct Claimed {
    /// The uploads that are `run`'s now: the ones it took, and the ones it already had.
    pub taken: Vec<PendingUpload>,
    /// The uploads a run alive on this machine other than `run` holds ([`held`]), with that
    /// run, whether `take` accepts them or not: they could not be taken.
    pub held: Vec<(PendingUpload, String)>,
}

/// The ones of [`retryable`] that `take` accepts, each made `run`'s to upload, in one
/// transaction (#1323): the row says the upload is in flight ([`IN_FLIGHT`]) by `run`, so
/// while `run` is alive no other run on this machine uploads the same pending result, and
/// when it is killed the next command takes them. The ones `take` refuses are left as they
/// are, for the next command. What `run` already owns is returned unchanged. The run settles
/// each with what the store answered, or with why it stopped ([`settle`]).
pub async fn claim(
    db_path: &str,
    run: &str,
    take: impl Fn(&PendingUpload) -> bool,
) -> Result<Vec<PendingUpload>, BarcaError> {
    Ok(claim_or_held(db_path, run, take).await?.taken)
}

/// [`claim`], and in the same transaction the uploads `run` could not take because another
/// run alive on this machine holds them. A run that must have a pending result in the store
/// before it goes on decides from this one answer: the result is its own to upload, or it is
/// another live run's and is waited for. Looking for held uploads first and claiming
/// afterwards left a moment in which another run took them unseen.
pub async fn claim_or_held(
    db_path: &str,
    run: &str,
    take: impl Fn(&PendingUpload) -> bool,
) -> Result<Claimed, BarcaError> {
    if !std::path::Path::new(db_path).exists() {
        return Ok(Claimed::default());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    if !has_table(&conn).await? {
        return Ok(Claimed::default());
    }
    db::with_tx(&conn, "BEGIN IMMEDIATE", "pending uploads", async {
        let claimed = sorted(&conn, db_path, run, take).await?;
        for u in &claimed.taken {
            db::uploads::claim(&conn, &u.store_path, run, IN_FLIGHT)
                .await
                .map_err(failed("claiming"))?;
        }
        Ok(claimed)
    })
    .await
}

/// The `error` of a result a run gave back ([`give_back`]) that was already that run's
/// before the claim it undoes (a requeued run's first attempt left it in flight): the row
/// must not stay in flight by a run that is not uploading it.
pub const GIVEN_BACK: &str =
    "the run that had this upload gave it back while it waited for another run's uploads";

/// Undo a [`claim`] of `uploads` by `run` that it has not started to upload: each row that
/// is still that run's claim says again what it said before (`uploads` as the claim returned
/// them), so no run holds it and the next claim, by any command, takes it. No attempt is
/// counted. A run that must wait for another run's uploads gives back what it took to upload
/// beside its steps: holding them idle, it would be waited for in turn (#1364).
pub async fn give_back(
    db_path: &str,
    run: &str,
    uploads: &[PendingUpload],
) -> Result<(), BarcaError> {
    if uploads.is_empty() {
        return Ok(());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    if !has_table(&conn).await? {
        return Ok(());
    }
    db::with_tx(&conn, "BEGIN IMMEDIATE", "pending uploads", async {
        for u in uploads {
            // Its own before the claim too: back in flight by this run it would still be held.
            let own = u.run_id.as_deref() == Some(run) && u.error.as_deref() == Some(IN_FLIGHT);
            let was_error = if own {
                Some(GIVEN_BACK)
            } else {
                u.error.as_deref()
            };
            db::uploads::give_back(
                &conn,
                &u.store_path,
                run,
                IN_FLIGHT,
                u.run_id.as_deref(),
                was_error,
            )
            .await
            .map_err(failed("giving an upload back"))?;
        }
        Ok(())
    })
    .await
}

/// Say that a command waits for the uploads at `store_paths`, which runs alive on this
/// machine hold: each holding run reads it ([`asked_first`]) and uploads those next, ahead
/// of the rest of what it holds (#1364). Without it a command waited for the holder's whole
/// queue when the results it needed were at the end of it. A row no run holds is not marked:
/// the next claim takes it. The mark stays when another run takes the row over, and goes
/// with the row, or when a run records the location again.
pub async fn ask_first(db_path: &str, store_paths: &[&str]) -> Result<(), BarcaError> {
    if store_paths.is_empty() || !std::path::Path::new(db_path).exists() {
        return Ok(());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    if !has_table(&conn).await? {
        return Ok(());
    }
    db::with_tx(&conn, "BEGIN IMMEDIATE", "pending uploads", async {
        for at in store_paths {
            db::uploads::ask_first(&conn, at, IN_FLIGHT)
                .await
                .map_err(failed("marking an awaited upload"))?;
        }
        Ok(())
    })
    .await
}

/// The store locations of the uploads `run` holds on this machine that a command waits for
/// ([`ask_first`]), the longest awaited first: the ones it took from earlier runs and the
/// steps it computed and is still uploading. Read-only.
pub async fn asked_first(db_path: &str, run: &str) -> Result<Vec<String>, BarcaError> {
    if !std::path::Path::new(db_path).exists() {
        return Ok(Vec::new());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    if !has_table(&conn).await? {
        return Ok(Vec::new());
    }
    db::uploads::asked_first(&conn, run, IN_FLIGHT, &barca_model::process::local_host())
        .await
        .map_err(failed("reading the awaited uploads"))
}

/// What [`claim_or_held`] would answer for `run` now, with nothing taken: one read, so a
/// pending upload is in `taken` (the run could take it), in `held`, or refused by `take`.
pub async fn takeable_or_held(
    db_path: &str,
    run: &str,
    take: impl Fn(&PendingUpload) -> bool,
) -> Result<Claimed, BarcaError> {
    if !std::path::Path::new(db_path).exists() {
        return Ok(Claimed::default());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    sorted(&conn, db_path, run, take).await
}

/// This host's pending uploads from one read, each in the set `run` finds it in.
async fn sorted(
    conn: &Connection,
    db_path: &str,
    run: &str,
    take: impl Fn(&PendingUpload) -> bool,
) -> Result<Claimed, BarcaError> {
    let uploads = read(conn, &barca_model::process::local_host()).await?;
    let alive = if uploads
        .iter()
        .any(|u| u.error.as_deref() == Some(IN_FLIGHT))
    {
        db::runs_alive_here(conn, db_path).await
    } else {
        Vec::new()
    };
    let mut claimed = Claimed::default();
    for u in uploads {
        let holder = u
            .run_id
            .as_ref()
            .filter(|_| u.error.as_deref() == Some(IN_FLIGHT))
            .filter(|holder| holder.as_str() != run && alive.contains(holder))
            .cloned();
        match holder {
            Some(holder) => claimed.held.push((u, holder)),
            None if take(&u) => claimed.taken.push(u),
            None => {}
        }
    }
    Ok(claimed)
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
            insert
                .run(u, &host, IN_FLIGHT)
                .await
                .map_err(failed("recording"))?;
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

/// What became of one pending upload.
#[derive(Debug, Clone)]
pub enum Settled {
    /// The store confirmed a step the run computed; the SHA-256 of the bytes the store
    /// received, when the helper reported it. A row marked [`REPLACED`] meanwhile is kept:
    /// another run's earlier copy went to the same location beside this one.
    Uploaded(Option<String>),
    /// The store confirmed the upload `run` took from an earlier run ([`claim`]), as it was
    /// when taken. It is cleared, and its digest recorded, only if the row is still that
    /// run's claim. Otherwise another run computed the result again since: what was uploaded
    /// is the earlier copy, so nothing is recorded as uploaded and the row is kept, or put
    /// back, as [`REPLACED`] for the next command.
    Retried {
        run: String,
        upload: Box<PendingUpload>,
        sha256: Option<String>,
    },
    /// `run` stops answering for an upload it took without an answer from the store (it was
    /// cancelled, or it failed and does not wait): the row, if still that run's claim, says
    /// why.
    Released { run: String, error: String },
    /// Failed again, with this error.
    Failed(String),
    /// Nothing left to upload (the local file is gone): forgotten. The row stays recorded;
    /// a run that needs the result finds no object and computes it again.
    Dropped,
}

/// Apply what became of pending uploads, by store location. Returns the locations of the
/// [`Settled::Retried`] ones that were not recorded as uploaded, because another run had
/// computed the result again ([`REPLACED`]).
pub async fn settle(
    db_path: &str,
    outcomes: &[(String, Settled)],
) -> Result<Vec<String>, BarcaError> {
    if outcomes.is_empty() {
        return Ok(Vec::new());
    }
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    if !has_table(&conn).await? {
        return Ok(Vec::new());
    }
    let host = barca_model::process::local_host();
    // One commit, and each statement prepared once: a run settles one receipt per artifact,
    // and a commit for each of the two statements of a receipt was 21 s of the end of a run of
    // 40,000 small artifacts (#1192).
    db::with_tx(&conn, "BEGIN IMMEDIATE", "upload receipts", async {
        let mut delete = db::uploads::Forget::prepare(&conn)
            .await
            .map_err(failed("clearing an upload"))?;
        let mut confirm = db::uploads::ForgetUnless::prepare(&conn)
            .await
            .map_err(failed("clearing an upload"))?;
        let mut replaced = Vec::new();
        let mut digest = db::materializations::UploadDigest::prepare(&conn)
            .await
            .map_err(failed("recording an upload's digest"))?;
        for (store_path, outcome) in outcomes {
            match outcome {
                Settled::Uploaded(sha256) => {
                    confirm
                        .run(store_path, REPLACED)
                        .await
                        .map_err(failed("clearing an upload"))?;
                    if let Some(sha256) = sha256 {
                        digest
                            .run(store_path, sha256)
                            .await
                            .map_err(failed("recording an upload's digest"))?;
                    }
                }
                Settled::Retried {
                    run,
                    upload,
                    sha256,
                } => {
                    let mine = db::uploads::forget_claimed(&conn, store_path, run, IN_FLIGHT)
                        .await
                        .map_err(failed("clearing an upload"))?;
                    if mine > 0 {
                        if let Some(sha256) = sha256 {
                            digest
                                .run(store_path, sha256)
                                .await
                                .map_err(failed("recording an upload's digest"))?;
                        }
                    } else {
                        let kept = PendingUpload {
                            error: Some(REPLACED.to_string()),
                            ..(**upload).clone()
                        };
                        db::uploads::RecordPending::prepare(&conn)
                            .await
                            .map_err(failed("keeping a replaced upload"))?
                            .run(&kept, &host, IN_FLIGHT)
                            .await
                            .map_err(failed("keeping a replaced upload"))?;
                        replaced.push(store_path.clone());
                    }
                }
                Settled::Released { run, error } => {
                    db::uploads::release_claimed(&conn, store_path, run, IN_FLIGHT, error)
                        .await
                        .map_err(failed("releasing an upload"))?;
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
        Ok(replaced)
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

    /// #1364: a command that waits for uploads a run holds marks them, and the holding run
    /// reads which of its uploads are awaited. The mark is on held rows only, stays when
    /// another run takes the row over, and goes when the location is recorded again.
    #[tokio::test]
    async fn a_holding_run_reads_which_of_its_uploads_a_command_waits_for() {
        let dir = tempfile::tempdir().unwrap();
        let path = fresh(&dir, "m.db").await;
        assert_eq!(
            asked_first(&path, "r2").await.unwrap(),
            Vec::<String>::new()
        );
        let rows = [
            upload("s/a/h.json", "p.py:a"),
            upload("s/b/h.json", "p.py:b"),
            upload("s/c/h.json", "p.py:c"),
        ];
        record(&path, &rows).await.unwrap();
        // No run holds it: the next claim takes it, and nothing is marked.
        ask_first(&path, &["s/a/h.json"]).await.unwrap();
        assert_eq!(claim(&path, "r2", |_| true).await.unwrap().len(), 3);
        assert_eq!(
            asked_first(&path, "r2").await.unwrap(),
            Vec::<String>::new()
        );
        ask_first(&path, &["s/c/h.json", "s/none/h.json"])
            .await
            .unwrap();
        ask_first(&path, &["s/b/h.json", "s/c/h.json"])
            .await
            .unwrap();
        let awaited = asked_first(&path, "r2").await.unwrap();
        assert_eq!(
            awaited.iter().collect::<std::collections::BTreeSet<_>>(),
            ["s/b/h.json".to_string(), "s/c/h.json".to_string()]
                .iter()
                .collect()
        );
        assert_eq!(
            asked_first(&path, "r3").await.unwrap(),
            Vec::<String>::new()
        );
        // `r2` is not alive: `r3` takes its uploads, and finds the awaited ones.
        assert_eq!(claim(&path, "r3", |_| true).await.unwrap().len(), 3);
        assert_eq!(asked_first(&path, "r3").await.unwrap().len(), 2);
        assert_eq!(
            asked_first(&path, "r2").await.unwrap(),
            Vec::<String>::new()
        );
        // Computed again: another result at that location, which nobody has asked for.
        let again = PendingUpload {
            run_id: Some("r3".to_string()),
            error: Some(IN_FLIGHT.to_string()),
            ..rows[2].clone()
        };
        record(&path, &[again]).await.unwrap();
        assert_eq!(
            asked_first(&path, "r3").await.unwrap(),
            vec!["s/b/h.json".to_string()]
        );
        // Uploaded: the mark goes with the row.
        let done = Settled::Retried {
            run: "r3".to_string(),
            upload: Box::new(rows[1].clone()),
            sha256: None,
        };
        settle(&path, &[("s/b/h.json".to_string(), done)])
            .await
            .unwrap();
        assert_eq!(
            asked_first(&path, "r3").await.unwrap(),
            Vec::<String>::new()
        );
    }

    /// A database of an earlier release has no `awaited_at`: it gains the column when a
    /// command of this release opens it, and its rows are kept.
    #[tokio::test]
    async fn a_database_of_an_earlier_release_gains_the_awaited_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = fresh(&dir, "m.db").await;
        record(&path, &[upload("s/a/h.json", "p.py:a")])
            .await
            .unwrap();
        {
            let (_db, conn) = db::open_conn(&path).await.unwrap();
            conn.execute("ALTER TABLE pending_uploads DROP COLUMN awaited_at", ())
                .await
                .unwrap();
        }
        db::init_db(&path).await.unwrap();
        assert_eq!(claim(&path, "r2", |_| true).await.unwrap().len(), 1);
        ask_first(&path, &["s/a/h.json"]).await.unwrap();
        assert_eq!(
            asked_first(&path, "r2").await.unwrap(),
            vec!["s/a/h.json".to_string()]
        );
    }

    /// #1323: a run takes the uploads earlier runs left, and until it settles them no other
    /// run is given them. A run that is not alive (no `running` row here) holds nothing.
    #[tokio::test]
    async fn a_claim_marks_the_uploads_in_flight_by_the_run_and_keeps_what_was_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let path = fresh(&dir, "m.db").await;
        assert!(claim(&path, "r2", |_| true).await.unwrap().is_empty());
        record(
            &path,
            &[
                upload("s/a/h.json", "p.py:a"),
                upload("s/b/h.json", "p.py:b"),
            ],
        )
        .await
        .unwrap();
        let taken = claim(&path, "r2", |_| true).await.unwrap();
        // Returned as they were recorded: the error that left them pending is the caller's.
        assert_eq!(
            taken
                .iter()
                .map(|u| (u.node_id.as_str(), u.error.as_deref(), u.run_id.as_deref()))
                .collect::<Vec<_>>(),
            [
                ("p.py:a", Some("denied"), Some("r")),
                ("p.py:b", Some("denied"), Some("r"))
            ]
        );
        let rows = list(&path).await.unwrap();
        assert!(
            rows.iter().all(|u| u.error.as_deref() == Some(IN_FLIGHT)
                && u.run_id.as_deref() == Some("r2")
                && u.run_hash.as_deref() == Some("h")
                && u.local_path.starts_with("/local/")),
            "{rows:?}"
        );
        // The same run again (a requeue) gets its own back.
        assert_eq!(claim(&path, "r2", |_| true).await.unwrap().len(), 2);
        // `r2` has no `running` row, so it is not alive: another run takes them over.
        assert_eq!(claim(&path, "r3", |_| true).await.unwrap().len(), 2);
        // A run that is alive keeps them from every other.
        {
            let (_db, conn) = db::open_conn(&path).await.unwrap();
            conn.execute(
                "INSERT INTO runs (run_id, command, files, status, pid, host) \
                 VALUES ('r3', 'get', '[]', 'running', ?1, ?2)",
                libsql::params![
                    std::process::id() as i64,
                    barca_model::process::local_host()
                ],
            )
            .await
            .unwrap();
        }
        assert!(claim(&path, "r4", |_| true).await.unwrap().is_empty());
        assert!(retryable(&path, None).await.unwrap().is_empty());
        assert_eq!(claim(&path, "r3", |_| true).await.unwrap().len(), 2);
    }

    async fn alive(path: &str, run: &str) {
        let (_db, conn) = db::open_conn(path).await.unwrap();
        conn.execute(
            "INSERT INTO runs (run_id, command, files, status, pid, host) \
             VALUES (?1, 'get', '[]', 'running', ?2, ?3)",
            libsql::params![
                run,
                std::process::id() as i64,
                barca_model::process::local_host()
            ],
        )
        .await
        .unwrap();
    }

    async fn attempts(path: &str, store: &str) -> i64 {
        let (_db, conn) = db::open_conn(path).await.unwrap();
        let mut rows = conn
            .query(
                "SELECT attempts FROM pending_uploads WHERE store_path = ?1",
                [store],
            )
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    }

    /// #1364: a run gives back what it claimed and has not tried. The rows say what they
    /// said before the claim, no attempt is counted, no run holds them, and a row another
    /// run has recorded since is left alone.
    #[tokio::test]
    async fn a_claim_given_back_is_as_it_was_and_is_held_by_no_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = fresh(&dir, "m.db").await;
        let own = PendingUpload {
            run_id: Some("r2".to_string()),
            error: Some(IN_FLIGHT.to_string()),
            ..upload("s/own/h.json", "p.py:own")
        };
        record(
            &path,
            &[
                upload("s/a/h.json", "p.py:a"),
                upload("s/b/h.json", "p.py:b"),
                own.clone(),
            ],
        )
        .await
        .unwrap();
        alive(&path, "r2").await;
        alive(&path, "r3").await;
        let before = list(&path).await.unwrap();
        let taken = claim(&path, "r2", |_| true).await.unwrap();
        assert_eq!(taken.len(), 3);
        assert_eq!(held(&path).await.unwrap().len(), 3);
        // Another run computes `b` again meanwhile: the row is that run's now.
        let again = PendingUpload {
            run_id: Some("r3".to_string()),
            error: Some(IN_FLIGHT.to_string()),
            ..upload("s/b/h.json", "p.py:b")
        };
        record(&path, std::slice::from_ref(&again)).await.unwrap();
        give_back(&path, "r2", &taken).await.unwrap();
        let after = list(&path).await.unwrap();
        let of = |rows: &[PendingUpload], node: &str| {
            rows.iter().find(|u| u.node_id == node).cloned().unwrap()
        };
        assert_eq!(of(&after, "p.py:a"), of(&before, "p.py:a"));
        assert_eq!(attempts(&path, "s/a/h.json").await, 1);
        assert_eq!(of(&after, "p.py:b"), again);
        // What was the run's own before the claim is not left in flight by it.
        assert_eq!(
            of(&after, "p.py:own"),
            PendingUpload {
                error: Some(GIVEN_BACK.to_string()),
                ..own
            }
        );
        let held_now: Vec<(String, String)> = held(&path)
            .await
            .unwrap()
            .into_iter()
            .map(|(u, run)| (u.node_id, run))
            .collect();
        assert_eq!(held_now, vec![("p.py:b".to_string(), "r3".to_string())]);
        // The next claim, by any run, takes them.
        let next = claim(&path, "r3", |_| true).await.unwrap();
        assert_eq!(next.len(), 3);
    }

    /// #1323: a command that needs some objects takes those and leaves the rest retryable,
    /// and the ones a run alive here holds are listed with that run.
    #[tokio::test]
    async fn a_claim_takes_only_what_it_is_asked_for_and_held_names_the_run() {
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
        alive(&path, "r2").await;
        let taken = claim(&path, "r2", |u| u.node_id == "p.py:a").await.unwrap();
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].node_id, "p.py:a");
        let left = retryable(&path, None).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(
            (left[0].node_id.as_str(), left[0].error.as_deref()),
            ("p.py:b", Some("denied"))
        );
        let held = held(&path).await.unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(
            (held[0].0.node_id.as_str(), held[0].1.as_str()),
            ("p.py:a", "r2")
        );
    }

    /// #1323: the store's confirmation of an upload a run took clears the pending upload only
    /// if it is still that run's. When another run computed the result again meanwhile, what
    /// was confirmed is the earlier copy: nothing is recorded as uploaded, and the upload is
    /// kept, or put back, for the next command. That run's own confirmation does not clear it.
    /// #1323: one answer says which pending uploads are the run's and which another live
    /// run holds, so a run that needs one either uploads it or waits for it. A failed upload
    /// given back while the holding run is alive is no longer held.
    #[tokio::test]
    async fn a_claim_names_what_another_live_run_holds_and_a_released_upload_is_not_held() {
        let dir = tempfile::tempdir().unwrap();
        let path = fresh(&dir, "m.db").await;
        record(
            &path,
            &[
                upload("s/a/h.json", "p.py:a"),
                upload("s/b/h.json", "p.py:b"),
                upload("s/c/h.json", "p.py:c"),
            ],
        )
        .await
        .unwrap();
        alive(&path, "r2").await;
        alive(&path, "r3").await;
        let nodes = |claimed: &Claimed| {
            let taken: Vec<String> = claimed.taken.iter().map(|u| u.node_id.clone()).collect();
            let held: Vec<(String, String)> = claimed
                .held
                .iter()
                .map(|(u, run)| (u.node_id.clone(), run.clone()))
                .collect();
            (taken, held)
        };
        let first = claim_or_held(&path, "r2", |u| u.node_id != "p.py:c")
            .await
            .unwrap();
        assert_eq!(
            nodes(&first),
            (vec!["p.py:a".to_string(), "p.py:b".to_string()], vec![])
        );
        // The other run takes what is left, and is told of the two it could not take,
        // whether it asked for them or not.
        let second = claim_or_held(&path, "r3", |u| u.node_id != "p.py:b")
            .await
            .unwrap();
        assert_eq!(
            nodes(&second),
            (
                vec!["p.py:c".to_string()],
                vec![
                    ("p.py:a".to_string(), "r2".to_string()),
                    ("p.py:b".to_string(), "r2".to_string())
                ]
            )
        );
        // Looking takes nothing.
        let looked = takeable_or_held(&path, "r4", |_| true).await.unwrap();
        assert_eq!(nodes(&looked).0, Vec::<String>::new());
        assert_eq!(looked.held.len(), 3);
        // `r2`'s upload of `a` fails: given back while `r2` is alive, `r3` takes it.
        settle(
            &path,
            &[(
                "s/a/h.json".to_string(),
                Settled::Released {
                    run: "r2".to_string(),
                    error: "upload failed".to_string(),
                },
            )],
        )
        .await
        .unwrap();
        let third = claim_or_held(&path, "r3", |u| u.node_id == "p.py:a")
            .await
            .unwrap();
        assert_eq!(
            nodes(&third),
            (
                vec!["p.py:a".to_string()],
                vec![("p.py:b".to_string(), "r2".to_string())]
            )
        );
        // `r2` settling the same failure again when it ends changes nothing of `r3`'s.
        settle(
            &path,
            &[(
                "s/a/h.json".to_string(),
                Settled::Released {
                    run: "r2".to_string(),
                    error: "upload failed".to_string(),
                },
            )],
        )
        .await
        .unwrap();
        let rows = list(&path).await.unwrap();
        let a = rows.iter().find(|u| u.node_id == "p.py:a").unwrap();
        assert_eq!(
            (a.run_id.as_deref(), a.error.as_deref()),
            (Some("r3"), Some(IN_FLIGHT))
        );
    }

    #[tokio::test]
    async fn a_retried_upload_another_run_replaced_is_not_recorded_as_uploaded() {
        let dir = tempfile::tempdir().unwrap();
        let path = fresh(&dir, "m.db").await;
        let at = "s/a/h.json".to_string();
        record(&path, &[upload(&at, "p.py:a")]).await.unwrap();
        alive(&path, "x").await;
        let taken = claim(&path, "x", |_| true).await.unwrap();
        let retried = |sha: &str| Settled::Retried {
            run: "x".to_string(),
            upload: Box::new(taken[0].clone()),
            sha256: Some(sha.to_string()),
        };
        // Run `y` computes the same location and its upload is confirmed first: no row.
        let computed = PendingUpload {
            run_id: Some("y".to_string()),
            error: Some(IN_FLIGHT.to_string()),
            ..upload(&at, "p.py:a")
        };
        record(&path, std::slice::from_ref(&computed))
            .await
            .unwrap();
        settle(&path, &[(at.clone(), Settled::Uploaded(None))])
            .await
            .unwrap();
        assert!(list(&path).await.unwrap().is_empty());
        let replaced = settle(&path, &[(at.clone(), retried("old"))])
            .await
            .unwrap();
        assert_eq!(replaced, std::slice::from_ref(&at));
        let rows = list(&path).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].error.as_deref(), Some(REPLACED));
        assert_eq!(rows[0].local_path, "/local/p.py:a.json");
        // The next command may take it.
        assert_eq!(retryable(&path, None).await.unwrap().len(), 1);

        // The other order: `y` is still uploading when `x`'s earlier copy is confirmed. The
        // row is kept as replaced, and `y`'s own confirmation does not clear it.
        record(&path, std::slice::from_ref(&computed))
            .await
            .unwrap();
        let replaced = settle(&path, &[(at.clone(), retried("old"))])
            .await
            .unwrap();
        assert_eq!(replaced, std::slice::from_ref(&at));
        settle(&path, &[(at.clone(), Settled::Uploaded(None))])
            .await
            .unwrap();
        let rows = list(&path).await.unwrap();
        assert_eq!(rows[0].error.as_deref(), Some(REPLACED));

        // Taken again and confirmed with nothing in between: cleared.
        let again = claim(&path, "z", |_| true).await.unwrap();
        let replaced = settle(
            &path,
            &[(
                at.clone(),
                Settled::Retried {
                    run: "z".to_string(),
                    upload: Box::new(again[0].clone()),
                    sha256: None,
                },
            )],
        )
        .await
        .unwrap();
        assert!(replaced.is_empty());
        assert!(list(&path).await.unwrap().is_empty());
    }

    /// One attempt per upload that was answered or abandoned: queueing an upload (a row
    /// recorded as in flight) and taking one over count nothing.
    #[tokio::test]
    async fn an_upload_queued_or_taken_is_not_an_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let path = fresh(&dir, "m.db").await;
        let at = "s/a/h.json";
        let in_flight = PendingUpload {
            error: Some(IN_FLIGHT.to_string()),
            ..upload(at, "p.py:a")
        };
        record(&path, std::slice::from_ref(&in_flight))
            .await
            .unwrap();
        assert_eq!(attempts(&path, at).await, 0);
        record(&path, &[upload(at, "p.py:a")]).await.unwrap();
        assert_eq!(attempts(&path, at).await, 1);
        // A run takes it, computes it again and is cancelled: the row is recorded as queued
        // (twice: by the recorder and by the end of the run), then with why it stopped.
        alive(&path, "r").await;
        claim(&path, "r", |_| true).await.unwrap();
        record(&path, std::slice::from_ref(&in_flight))
            .await
            .unwrap();
        record(&path, std::slice::from_ref(&in_flight))
            .await
            .unwrap();
        record(&path, &[upload(at, "p.py:a")]).await.unwrap();
        assert_eq!(attempts(&path, at).await, 2);
        // A run takes it and is cancelled before the store answers.
        claim(&path, "r", |_| true).await.unwrap();
        settle(
            &path,
            &[(
                at.to_string(),
                Settled::Released {
                    run: "r".to_string(),
                    error: "cancelled".to_string(),
                },
            )],
        )
        .await
        .unwrap();
        assert_eq!(attempts(&path, at).await, 3);
        assert_eq!(
            list(&path).await.unwrap()[0].error.as_deref(),
            Some("cancelled")
        );
        // Not a row another run holds.
        settle(
            &path,
            &[(
                at.to_string(),
                Settled::Released {
                    run: "other".to_string(),
                    error: "not mine".to_string(),
                },
            )],
        )
        .await
        .unwrap();
        assert_eq!(
            list(&path).await.unwrap()[0].error.as_deref(),
            Some("cancelled")
        );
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
