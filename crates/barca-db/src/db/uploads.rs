//! Writes of `pending_uploads` ([`crate::pending_uploads`] owns when each happens).

use crate::db;
use crate::pending_uploads::PendingUpload;
use libsql::{Connection, Value};

/// Keeps an upload pending, replacing an earlier row for the same object. A row recorded with
/// the error `?8` (the in-flight marker) is an upload that was queued, not one that was
/// tried: the attempt is counted when the row is recorded with what became of it, so a result
/// uploaded once and failed once has `attempts` 1. Prepared once and rebound for each upload.
pub(crate) struct RecordPending(db::Prepared);

impl RecordPending {
    pub(crate) async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        db::prepare(
            conn,
            "INSERT INTO pending_uploads (store_path, node_id, run_hash, run_id, local_path, host, error, attempts) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7 IS NOT ?8) \
                 ON CONFLICT(store_path) DO UPDATE SET node_id = ?2, run_hash = ?3, run_id = ?4, \
                 local_path = ?5, host = ?6, error = ?7, attempts = attempts + (?7 IS NOT ?8), \
                 updated_at = datetime('now'), awaited_at = NULL",
        )
        .await
        .map(Self)
    }

    pub(crate) async fn run(
        &mut self,
        u: &PendingUpload,
        host: &str,
        in_flight: &str,
    ) -> Result<u64, libsql::Error> {
        self.0
            .execute([
                Value::Text(u.store_path.clone()),
                Value::Text(u.node_id.clone()),
                u.run_hash.clone().map_or(Value::Null, Value::Text),
                u.run_id.clone().map_or(Value::Null, Value::Text),
                Value::Text(u.local_path.clone()),
                Value::Text(host.to_string()),
                u.error.clone().map_or(Value::Null, Value::Text),
                Value::Text(in_flight.to_string()),
            ])
            .await
    }
}

/// Forgets the pending upload of a store location. Prepared once and rebound for each.
pub(crate) struct Forget(db::Prepared);

impl Forget {
    pub(crate) async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        db::prepare(conn, "DELETE FROM pending_uploads WHERE store_path = ?1")
            .await
            .map(Self)
    }

    pub(crate) async fn run(&mut self, store_path: &str) -> Result<u64, libsql::Error> {
        self.0.execute([Value::Text(store_path.to_string())]).await
    }
}

/// Forgets the pending upload of a store location unless its error is `keep`: what a run
/// does when the store confirms a step it computed. Prepared once and rebound for each.
pub(crate) struct ForgetUnless(db::Prepared);

impl ForgetUnless {
    pub(crate) async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        db::prepare(
            conn,
            "DELETE FROM pending_uploads WHERE store_path = ?1 AND error IS NOT ?2",
        )
        .await
        .map(Self)
    }

    pub(crate) async fn run(&mut self, store_path: &str, keep: &str) -> Result<u64, libsql::Error> {
        self.0
            .execute([
                Value::Text(store_path.to_string()),
                Value::Text(keep.to_string()),
            ])
            .await
    }
}

/// Forgets the pending upload of a store location if it is still the one `run` took
/// ([`claim`]): in flight (`in_flight`) by that run. Returns 0 when another run has recorded
/// the location since, or cleared it.
pub(crate) async fn forget_claimed(
    conn: &Connection,
    store_path: &str,
    run: &str,
    in_flight: &str,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "DELETE FROM pending_uploads WHERE store_path = ?1 AND run_id = ?2 AND error = ?3",
        [
            Value::Text(store_path.to_string()),
            Value::Text(run.to_string()),
            Value::Text(in_flight.to_string()),
        ],
    )
    .await
}

/// A retry of `store_path` failed with `error`.
pub(crate) async fn record_failed_retry(
    conn: &Connection,
    store_path: &str,
    error: &str,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "UPDATE pending_uploads SET error = ?2, attempts = attempts + 1, \
         updated_at = datetime('now') WHERE store_path = ?1",
        [
            Value::Text(store_path.to_string()),
            Value::Text(error.to_string()),
        ],
    )
    .await
}

/// `run` stops answering for the upload of `store_path` it took ([`claim`]) without an
/// answer from the store: the row, if it is still that run's (`in_flight`), says `error` and
/// is the next command's to take, with the attempt counted.
pub(crate) async fn release_claimed(
    conn: &Connection,
    store_path: &str,
    run: &str,
    in_flight: &str,
    error: &str,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "UPDATE pending_uploads SET error = ?4, attempts = attempts + 1, \
         updated_at = datetime('now') WHERE store_path = ?1 AND run_id = ?2 AND error = ?3",
        [
            Value::Text(store_path.to_string()),
            Value::Text(run.to_string()),
            Value::Text(in_flight.to_string()),
            Value::Text(error.to_string()),
        ],
    )
    .await
}

/// `run` takes over the upload of `store_path`: the row says it is in flight (`in_flight`) by
/// that run. The attempt is counted when it is settled.
pub(crate) async fn claim(
    conn: &Connection,
    store_path: &str,
    run: &str,
    in_flight: &str,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "UPDATE pending_uploads SET error = ?3, run_id = ?2, updated_at = datetime('now') \
         WHERE store_path = ?1",
        [
            Value::Text(store_path.to_string()),
            Value::Text(run.to_string()),
            Value::Text(in_flight.to_string()),
        ],
    )
    .await
}

/// `run` gives back the upload of `store_path` it took ([`claim`]) and has not tried: the
/// row, if it is still that run's (`in_flight`), says again what it said before the claim
/// (`was_run`, `was_error`) and is the next command's to take. No attempt is counted.
pub(crate) async fn give_back(
    conn: &Connection,
    store_path: &str,
    run: &str,
    in_flight: &str,
    was_run: Option<&str>,
    was_error: Option<&str>,
) -> Result<u64, libsql::Error> {
    let text = |v: Option<&str>| v.map_or(Value::Null, |v| Value::Text(v.to_string()));
    conn.execute(
        "UPDATE pending_uploads SET run_id = ?4, error = ?5, updated_at = datetime('now') \
         WHERE store_path = ?1 AND run_id = ?2 AND error = ?3",
        [
            Value::Text(store_path.to_string()),
            Value::Text(run.to_string()),
            Value::Text(in_flight.to_string()),
            text(was_run),
            text(was_error),
        ],
    )
    .await
}

/// A command waits for the upload of `store_path`, which a run holds (`in_flight`): the row
/// says since when, unless it already does. A row no run holds is left as it is.
pub(crate) async fn ask_first(
    conn: &Connection,
    store_path: &str,
    in_flight: &str,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "UPDATE pending_uploads SET awaited_at = datetime('now') \
         WHERE store_path = ?1 AND error = ?2 AND awaited_at IS NULL",
        [
            Value::Text(store_path.to_string()),
            Value::Text(in_flight.to_string()),
        ],
    )
    .await
}

/// The uploads `run` holds (`in_flight`) on `host`: how many, and the store locations of
/// the ones a command waits for ([`ask_first`]).
pub(crate) async fn asked_first(
    conn: &Connection,
    run: &str,
    in_flight: &str,
    host: &str,
) -> Result<(u64, Vec<String>), libsql::Error> {
    let held = [
        Value::Text(run.to_string()),
        Value::Text(in_flight.to_string()),
        Value::Text(host.to_string()),
    ];
    let mut rows = conn
        .query(
            "SELECT count(*) FROM pending_uploads WHERE run_id = ?1 AND error = ?2 AND host = ?3",
            held.clone(),
        )
        .await?;
    let count = match rows.next().await? {
        Some(row) => row.get::<u64>(0)?,
        None => 0,
    };
    while rows.next().await?.is_some() {}
    let mut rows = conn
        .query(
            "SELECT store_path FROM pending_uploads \
             WHERE run_id = ?1 AND error = ?2 AND host = ?3 AND awaited_at IS NOT NULL \
             ORDER BY awaited_at, created_at, node_id",
            held,
        )
        .await?;
    let mut awaited = Vec::new();
    while let Some(row) = rows.next().await? {
        awaited.push(row.get::<String>(0)?);
    }
    Ok((count, awaited))
}
