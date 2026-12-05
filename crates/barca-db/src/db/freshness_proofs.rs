//! Reads and writes of `freshness_proofs`. `barca_run::incremental`'s proof publication owns the guarded
//! transaction (the generation and foreign-work checks) these run in.

use crate::db;
use libsql::Connection;

/// Delete the proofs of other keys (another revision or artifact layout) published before
/// `generation`. `prefix` is this key followed by `:`.
pub async fn delete_other_keys(
    conn: &Connection,
    prefix: &str,
    generation: i64,
) -> Result<u64, libsql::Error> {
    conn.execute(
        "DELETE FROM freshness_proofs WHERE generation < ?2 AND substr(id, 1, length(?1)) != ?1",
        (prefix.to_owned(), generation),
    )
    .await
}

/// Deletes one proof by id when it was published before a given generation: a row written
/// since then has made it unusable. Prepared once and rebound for each.
pub struct DeleteOlderProof(db::Prepared);

impl DeleteOlderProof {
    pub async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        db::prepare(
            conn,
            "DELETE FROM freshness_proofs WHERE id = ?1 AND generation < ?2",
        )
        .await
        .map(Self)
    }

    pub async fn run(&mut self, id: String, before: i64) -> Result<u64, libsql::Error> {
        self.0.execute((id, before)).await
    }
}

/// Deletes one proof by id. Prepared once and rebound for each.
pub struct DeleteProof(db::Prepared);

impl DeleteProof {
    pub async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        db::prepare(conn, "DELETE FROM freshness_proofs WHERE id = ?1")
            .await
            .map(Self)
    }

    pub async fn run(&mut self, id: String) -> Result<u64, libsql::Error> {
        self.0.execute([id]).await
    }
}

/// Writes one proof, replacing any under its id. Prepared once and rebound for each.
pub struct ReplaceProof(db::Prepared);

impl ReplaceProof {
    pub async fn prepare(conn: &Connection) -> Result<Self, libsql::Error> {
        db::prepare(
            conn,
            "INSERT OR REPLACE INTO freshness_proofs (id, generation, snapshot) VALUES (?1, ?2, ?3)",
        )
        .await
        .map(Self)
    }

    pub async fn run(
        &mut self,
        id: String,
        generation: i64,
        snapshot: String,
    ) -> Result<u64, libsql::Error> {
        self.0.execute((id, generation, snapshot)).await
    }
}

/// Current generation and one bounded proof. Invalid or oversized evidence is a cache miss.
pub async fn read(conn: &Connection, id: &str) -> Result<Option<(i64, String)>, libsql::Error> {
    let mut rows = conn.query(
        "SELECT generation, snapshot FROM freshness_proofs WHERE id = ?1 AND generation = COALESCE((SELECT id FROM materializations ORDER BY id DESC LIMIT 1), 0) AND length(snapshot) <= 524288",
        [id],
    ).await?;
    match rows.next().await? {
        Some(row) => Ok(Some((row.get(0)?, row.get(1)?))),
        None => Ok(None),
    }
}

/// Visit the selected successful paths with constant-size pages. Historical membership
/// beyond `expected` is deliberately rejected: only the full predictor can resolve it.
/// `visit` is handed one page at a time (at most [`PATH_PAGE`]) of `(step id, artifact path)`
/// in step order, so the caller can check a page's files concurrently; a page is all the
/// memory this holds. It returns false to stop, and the answer is then false.
pub async fn inspect_paths(
    conn: &Connection,
    base: &str,
    generation: i64,
    expected: usize,
    selected: &std::collections::HashMap<String, String>,
    mut visit: impl FnMut(&[(String, String)]) -> bool,
) -> Result<bool, libsql::Error> {
    let mut after = format!("{base}[");
    let upper = format!("{base}\\");
    let mut count = 0;
    let page = conn.prepare(&format!(
        "SELECT w.node_id, (SELECT artifact_path FROM materializations m WHERE m.node_id = w.node_id AND m.id <= ?3 AND m.status = 'success' AND m.artifact_path IS NOT NULL ORDER BY m.id DESC LIMIT 1) FROM (SELECT DISTINCT node_id FROM materializations WHERE node_id > ?1 AND node_id < ?2 AND id <= ?3 ORDER BY node_id LIMIT {PATH_PAGE}) w"
    )).await?;
    let exception = conn.prepare(SELECTED_PATH).await?;
    let mut paths = Vec::with_capacity(PATH_PAGE);
    loop {
        page.reset();
        let mut rows = page
            .query((after.clone(), upper.clone(), generation))
            .await?;
        paths.clear();
        while let Some(row) = rows.next().await? {
            let id = row.get::<String>(0)?;
            count += 1;
            if count > expected {
                return Ok(false);
            }
            let path = if let Some(hash) = selected.get(&id) {
                exception.reset();
                let mut found = exception
                    .query((id.clone(), generation, hash.clone()))
                    .await?;
                found
                    .next()
                    .await?
                    .map(|row| row.get::<String>(0))
                    .transpose()?
            } else {
                row.get::<Option<String>>(1)?
            };
            let Some(path) = path else {
                return Ok(false);
            };
            paths.push((id, path));
        }
        let Some((last, _)) = paths.last() else {
            break;
        };
        after.clone_from(last);
        if !visit(&paths) {
            return Ok(false);
        }
    }
    Ok(count == expected)
}

/// The successful row of one step at a selected run hash, as [`inspect_paths`] reads it.
const SELECTED_PATH: &str = "SELECT artifact_path FROM materializations WHERE node_id = ?1 AND id <= ?2 AND status = 'success' AND artifact_path IS NOT NULL AND run_hash = ?3 ORDER BY id DESC LIMIT 1";

/// The artifact path [`inspect_paths`] visits for one step (`node[key]`): its newest successful
/// result up to `generation`, or the one at the run hash `selected` names for it. `None` when
/// the step has none.
pub async fn inspect_path(
    conn: &Connection,
    id: &str,
    generation: i64,
    selected: &std::collections::HashMap<String, String>,
) -> Result<Option<String>, libsql::Error> {
    let mut rows = match selected.get(id) {
        Some(hash) => {
            conn.query(SELECTED_PATH, (id.to_owned(), generation, hash.clone()))
                .await?
        }
        None => {
            conn.query(
                "SELECT artifact_path FROM materializations WHERE node_id = ?1 AND id <= ?2 AND status = 'success' AND artifact_path IS NOT NULL ORDER BY id DESC LIMIT 1",
                (id.to_owned(), generation),
            )
            .await?
        }
    };
    rows.next()
        .await?
        .map(|row| row.get::<String>(0))
        .transpose()
}

/// Rows per page of [`inspect_paths`].
pub const PATH_PAGE: usize = 1024;

/// Refresh changes cache eligibility without inserting a materialization. Advance a separate
/// revision in the caller's transaction so old in-flight proof publishers cannot make their
/// evidence current again. Drop obsolete proofs to keep retained evidence bounded.
pub async fn invalidate(conn: &Connection) -> Result<(), libsql::Error> {
    conn.execute("INSERT INTO metadata_info (key, value) VALUES ('freshness_revision', '1') ON CONFLICT(key) DO UPDATE SET value = CAST(value AS INTEGER) + 1", ()).await?;
    conn.execute("DELETE FROM freshness_proofs", ()).await?;
    Ok(())
}

/// The revision of eligibility changes that do not append materializations.
pub async fn revision(conn: &Connection) -> Result<i64, libsql::Error> {
    let mut rows = conn
        .query(
            "SELECT CAST(value AS INTEGER) FROM metadata_info WHERE key = 'freshness_revision'",
            (),
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.get(0)?,
        None => 0,
    })
}
