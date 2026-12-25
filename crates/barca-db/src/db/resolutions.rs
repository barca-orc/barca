//! What each step and partition key of a run resolved to (#1387), without a row per cache hit.
//!
//! A cache hit is not a result: the run that takes a key from the cache writes no row for it,
//! and a warm run over 100,000 keys writes none at all. What a successful run records instead
//! is two columns of its `runs` row:
//!
//! - `resolved_from`: the highest `materializations.id` when the run opened. A key the run did
//!   not compute resolved to the newest successful result of its step at or before that id,
//!   unless the set below names another one;
//! - `resolution_set`: the digest of a row of `resolution_sets`, whose body
//!   ([`barca_model::resolutions::Set`]) lists the run's nodes, how many keys each had, and
//!   the keys that resolved to something other than that newest result, with the run hash they
//!   resolved to (a return to earlier code hits an older result). The body is stored once for
//!   every run that has the same one, so a run that changes nothing adds no row.
//!
//! A key the run computed has a row of `materializations` with the run's `run_id`, as before.
//!
//! The reader ([`Pages`]) joins the three at read time, a page of step ids at a time. Its
//! answer is exact while the rows it reads are the ones the run saw. The metadata trim
//! (`crate::metadata_size`) deletes superseded results whose file is gone: it notes the newest
//! one it deleted of each step in `trimmed_results` first ([`note_trimmed`]), and a key whose
//! answer would be an older row than that is reported as not known ([`How::Removed`]) instead
//! of as that row.

use super::*;
use libsql::Connection;

pub(crate) const CREATE_SETS: &str = "CREATE TABLE IF NOT EXISTS resolution_sets (
    digest TEXT PRIMARY KEY,
    body TEXT NOT NULL
)";

pub(crate) const CREATE_TRIMMED: &str = "CREATE TABLE IF NOT EXISTS trimmed_results (
    node_id TEXT PRIMARY KEY,
    through INTEGER NOT NULL
) WITHOUT ROWID";

/// Step ids one page of [`Pages`] holds.
pub const PAGE: usize = 500;

/// What a run records of its resolutions: see the module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolution {
    pub from: i64,
    pub digest: String,
    pub body: String,
}

/// Record `resolution` on the row of `run_id`, inside the caller's transaction. The body is
/// written only when no run recorded the same one.
pub(crate) async fn record_in(
    conn: &Connection,
    run_id: &str,
    resolution: &Resolution,
) -> Result<(), libsql::Error> {
    let mut held = conn
        .query(
            "SELECT 1 FROM resolution_sets WHERE digest = ?1",
            [resolution.digest.as_str()],
        )
        .await?;
    let known = held.next().await?.is_some();
    drop(held);
    if !known {
        conn.execute(
            "INSERT OR IGNORE INTO resolution_sets (digest, body) VALUES (?1, ?2)",
            [resolution.digest.as_str(), resolution.body.as_str()],
        )
        .await?;
    }
    conn.execute(
        "UPDATE runs SET resolved_from = ?2, resolution_set = ?3 WHERE run_id = ?1",
        (
            run_id.to_owned(),
            resolution.from,
            resolution.digest.clone(),
        ),
    )
    .await?;
    Ok(())
}

/// Before the trim deletes the rows `ids`: note, for each step that loses a successful
/// result a recorded run may have resolved to, the newest one it loses.
pub(crate) async fn note_trimmed(conn: &Connection, ids: &[i64]) -> Result<(), libsql::Error> {
    // No run records a resolution at or after the row: nothing reads it through one.
    let mut newest = conn
        .query(
            "SELECT MAX(resolved_from) FROM runs WHERE resolution_set IS NOT NULL",
            (),
        )
        .await?;
    let Some(newest) = newest
        .next()
        .await?
        .and_then(|row| row.get::<Option<i64>>(0).ok().flatten())
    else {
        return Ok(());
    };
    conn.execute(CREATE_TRIMMED, ()).await?;
    let ids = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
    conn.execute(
        &format!(
            "INSERT INTO trimmed_results (node_id, through) \
             SELECT node_id, MAX(id) FROM materializations WHERE id IN ({ids}) AND id <= ?1 \
             AND status = 'success' AND artifact_path IS NOT NULL GROUP BY node_id \
             ON CONFLICT(node_id) DO UPDATE SET through = MAX(through, excluded.through)"
        ),
        [newest],
    )
    .await?;
    Ok(())
}

/// Clear the resolutions of up to `batch` of the oldest runs that have one, except the last
/// `kept` runs', and delete the sets no run names any more. The number of runs changed.
pub(crate) async fn clear_old(
    conn: &Connection,
    kept: i64,
    batch: i64,
) -> Result<u64, libsql::Error> {
    let changed = conn
        .execute(
            &format!(
                "UPDATE runs SET resolved_from = NULL, resolution_set = NULL WHERE id IN \
                 (SELECT id FROM runs WHERE resolution_set IS NOT NULL AND id < (SELECT id FROM \
                 runs WHERE parent_run_id IS NULL ORDER BY id DESC LIMIT 1 OFFSET {}) \
                 ORDER BY id LIMIT {batch})",
                kept - 1
            ),
            (),
        )
        .await?;
    if changed > 0 {
        delete_unnamed(conn).await?;
    }
    Ok(changed)
}

/// Delete the sets no run names, and the trim's notes once no run records a resolution.
pub(crate) async fn delete_unnamed(conn: &Connection) -> Result<(), libsql::Error> {
    conn.execute(
        "DELETE FROM resolution_sets WHERE digest NOT IN \
         (SELECT resolution_set FROM runs WHERE resolution_set IS NOT NULL)",
        (),
    )
    .await?;
    conn.execute(
        "DELETE FROM trimmed_results WHERE NOT EXISTS \
         (SELECT 1 FROM runs WHERE resolution_set IS NOT NULL)",
        (),
    )
    .await?;
    Ok(())
}

/// A run as [`Pages`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedRun {
    pub run_id: String,
    pub status: String,
    /// `runs.id`: the order runs started in.
    row: i64,
    /// `None`: the run recorded no resolution.
    pub resolved_from: Option<i64>,
    /// The body of its set ([`barca_model::resolutions::Set`] as JSON).
    pub set: Option<String>,
}

/// How a step's row was found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum How {
    /// The run wrote it.
    Own,
    /// The newest successful result when the run opened, or the one its set names.
    Cached,
    /// The run took it from the cache, and the row it took is not known any more: the trim
    /// deleted a result of the step that was newer than the one left, or the one named.
    Removed,
}

/// One step of a page: its row of `materializations`, when there is one.
#[derive(Debug, Clone, PartialEq)]
pub struct Resolved {
    /// The step id (`p.py:daily[d1]`).
    pub id: String,
    pub how: How,
    /// `materializations.status` of the row.
    pub status: Option<String>,
    pub run_hash: Option<String>,
    pub artifact: Option<String>,
    pub format: Option<String>,
    pub size_bytes: Option<i64>,
    pub content_hash: Option<String>,
    /// The run that wrote the row.
    pub run_id: Option<String>,
    /// When it was written (UTC, `YYYY-MM-DD HH:MM:SS`).
    pub created_at: Option<String>,
}

fn failed(e: libsql::Error) -> BarcaError {
    BarcaError::Db(format!("failed to read a run's resolutions: {e}"))
}

/// The pages of one run's resolutions, read on one connection.
pub struct Pages {
    _guard: Option<MutexGuard<'static, ()>>,
    _db: DbHandle,
    conn: Connection,
    pub run: RecordedRun,
    trims: bool,
}

impl Pages {
    /// `None`: no run `run_id` is recorded.
    pub async fn open(db_path: &str, run_id: &str) -> Result<Option<Self>, BarcaError> {
        let guard = db_guard_for(db_path).await;
        let (db, conn) = open_conn(db_path).await?;
        // A read-only snapshot of an older database has neither the columns nor the tables.
        let recorded = schema::has_column(&conn, "runs", "resolution_set").await?;
        let sql = if recorded {
            "SELECT r.id, r.status, r.resolved_from, (SELECT body FROM resolution_sets s \
             WHERE s.digest = r.resolution_set) FROM runs r WHERE r.run_id = ?1"
        } else {
            "SELECT r.id, r.status, NULL, NULL FROM runs r WHERE r.run_id = ?1"
        };
        let mut rows = conn.query(sql, [run_id]).await.map_err(failed)?;
        let Some(row) = rows.next().await.map_err(failed)? else {
            return Ok(None);
        };
        let set = row.get::<Option<String>>(3).map_err(failed)?;
        let run = RecordedRun {
            run_id: run_id.to_owned(),
            row: row.get(0).map_err(failed)?,
            status: row.get(1).map_err(failed)?,
            // A set the trim deleted under a run that still names it reads as not recorded.
            resolved_from: row
                .get::<Option<i64>>(2)
                .map_err(failed)?
                .filter(|_| set.is_some()),
            set,
        };
        drop(rows);
        let trims = if recorded {
            let mut any = conn
                .query("SELECT 1 FROM trimmed_results LIMIT 1", ())
                .await
                .map_err(failed)?;
            any.next().await.map_err(failed)?.is_some()
        } else {
            false
        };
        Ok(Some(Self {
            _guard: guard,
            _db: db,
            conn,
            run,
            trims,
        }))
    }

    /// The next step ids (at most [`PAGE`]) of the partitioned node `base` after `after`
    /// (`None`: from its first), in id order: every key of it that has a row, whichever run
    /// wrote it. [`Self::resolve`] says which of them the run had.
    pub async fn keys_of(
        &self,
        base: &str,
        after: Option<&str>,
    ) -> Result<Vec<String>, BarcaError> {
        // A step id is `base[key]`, and `\` is the character after `[`.
        let after = after.map_or_else(|| format!("{base}["), str::to_owned);
        let mut rows = self
            .conn
            .query(
                &format!(
                    "SELECT DISTINCT node_id FROM materializations WHERE node_id > ?1 \
                     AND node_id < ?2 ORDER BY node_id LIMIT {PAGE}"
                ),
                [after, format!("{base}\\")],
            )
            .await
            .map_err(failed)?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await.map_err(failed)? {
            ids.push(row.get::<String>(0).map_err(failed)?);
        }
        Ok(ids)
    }

    /// The next step ids (at most [`PAGE`]) the run itself wrote a row for, after `after`.
    pub async fn written(&self, after: Option<&str>) -> Result<Vec<String>, BarcaError> {
        let mut rows = self
            .conn
            .query(
                &format!(
                    "SELECT DISTINCT node_id FROM materializations WHERE run_id = ?1 \
                     AND node_id > ?2 ORDER BY node_id LIMIT {PAGE}"
                ),
                [self.run.run_id.as_str(), after.unwrap_or("")],
            )
            .await
            .map_err(failed)?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await.map_err(failed)? {
            ids.push(row.get::<String>(0).map_err(failed)?);
        }
        Ok(ids)
    }

    /// What the run resolved each of `ids` to (at most [`PAGE`] of them), in their order.
    /// `selected` gives the run hash the run's set names for a step, if it names one. A step
    /// the run neither wrote nor could have read (it has no result from before the run) is
    /// left out.
    pub async fn resolve(
        &self,
        ids: &[String],
        selected: impl Fn(&str) -> Option<String>,
    ) -> Result<Vec<Resolved>, BarcaError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let wanted = (0..ids.len())
            .map(|i| format!("(?{})", i + 4))
            .collect::<Vec<_>>()
            .join(",");
        // A result a refresh set aside before this run was not a cache hit for it; one set
        // aside by a later run was.
        let sql = format!(
            "WITH wanted(node_id) AS (VALUES {wanted}) SELECT w.node_id, \
             (SELECT MAX(m.id) FROM materializations m WHERE m.run_id = ?1 \
              AND m.node_id = w.node_id), \
             (SELECT m.id FROM materializations m WHERE m.node_id = w.node_id AND m.id <= ?2 \
              AND m.status = 'success' AND m.artifact_path IS NOT NULL \
              AND (m.refresh_invalidated_by IS NULL OR EXISTS (SELECT 1 FROM runs x \
                   WHERE x.run_id = m.refresh_invalidated_by AND x.id > ?3)) \
              ORDER BY m.id DESC LIMIT 1){} FROM wanted w",
            if self.trims {
                ", (SELECT t.through FROM trimmed_results t WHERE t.node_id = w.node_id)"
            } else {
                ", NULL"
            }
        );
        let from = self.run.resolved_from;
        let params = [
            libsql::Value::Text(self.run.run_id.clone()),
            // Without a record only the run's own rows are read.
            libsql::Value::Integer(from.unwrap_or(-1)),
            libsql::Value::Integer(self.run.row),
        ]
        .into_iter()
        .chain(ids.iter().map(|id| libsql::Value::Text(id.clone())))
        .collect::<Vec<_>>();
        let mut rows = self.conn.query(&sql, params).await.map_err(failed)?;
        let mut found: HashMap<String, (How, Option<i64>)> = HashMap::new();
        let mut named = Vec::new();
        while let Some(row) = rows.next().await.map_err(failed)? {
            let id = row.get::<String>(0).map_err(failed)?;
            let own = row.get::<Option<i64>>(1).map_err(failed)?;
            let newest = row.get::<Option<i64>>(2).map_err(failed)?;
            let trimmed = row.get::<Option<i64>>(3).map_err(failed)?;
            if let Some(own) = own {
                found.insert(id, (How::Own, Some(own)));
                continue;
            }
            if from.is_none() {
                continue;
            }
            if let Some(hash) = selected(&id) {
                named.push((id, hash));
                continue;
            }
            match (newest, trimmed) {
                // A result newer than the one left was deleted: the one left is not known
                // to be the one the run read.
                (newest, Some(trimmed)) if newest.is_none_or(|newest| trimmed > newest) => {
                    found.insert(id, (How::Removed, None));
                }
                (Some(newest), _) => {
                    found.insert(id, (How::Cached, Some(newest)));
                }
                // No result from before the run, and none of the run's: not one of its keys.
                (None, _) => {}
            }
        }
        drop(rows);
        if !named.is_empty() {
            let mut at = prepare(
                &self.conn,
                "SELECT id FROM materializations WHERE node_id = ?1 AND run_hash = ?2 \
                 AND status = 'success' AND artifact_path IS NOT NULL ORDER BY id DESC LIMIT 1",
            )
            .await
            .map_err(failed)?;
            for (id, hash) in named {
                let mut rows = at
                    .query([id.as_str(), hash.as_str()])
                    .await
                    .map_err(failed)?;
                let row = rows
                    .next()
                    .await
                    .map_err(failed)?
                    .map(|row| row.get::<i64>(0))
                    .transpose()
                    .map_err(failed)?;
                found.insert(
                    id,
                    match row {
                        Some(row) => (How::Cached, Some(row)),
                        None => (How::Removed, None),
                    },
                );
            }
        }
        let rows: Vec<String> = found
            .values()
            .filter_map(|(_, row)| row.map(|row| row.to_string()))
            .collect();
        let mut details: HashMap<i64, Resolved> = HashMap::new();
        if !rows.is_empty() {
            let mut read = self
                .conn
                .query(
                    &format!(
                        "SELECT id, node_id, status, run_hash, artifact_path, artifact_format, \
                         artifact_size_bytes, output_hash, run_id, created_at \
                         FROM materializations WHERE id IN ({})",
                        rows.join(",")
                    ),
                    (),
                )
                .await
                .map_err(failed)?;
            while let Some(row) = read.next().await.map_err(failed)? {
                details.insert(
                    row.get::<i64>(0).map_err(failed)?,
                    Resolved {
                        id: row.get(1).map_err(failed)?,
                        how: How::Cached,
                        status: row.get(2).map_err(failed)?,
                        run_hash: row.get(3).map_err(failed)?,
                        artifact: row.get(4).map_err(failed)?,
                        format: row.get(5).map_err(failed)?,
                        size_bytes: row.get(6).map_err(failed)?,
                        content_hash: row.get(7).map_err(failed)?,
                        run_id: row.get(8).map_err(failed)?,
                        created_at: row.get(9).map_err(failed)?,
                    },
                );
            }
        }
        Ok(ids
            .iter()
            .filter_map(|id| {
                let (how, row) = found.remove(id)?;
                Some(match row.and_then(|row| details.remove(&row)) {
                    Some(resolved) => Resolved { how, ..resolved },
                    None => Resolved {
                        id: id.clone(),
                        how: How::Removed,
                        status: None,
                        run_hash: None,
                        artifact: None,
                        format: None,
                        size_bytes: None,
                        content_hash: None,
                        run_id: None,
                        created_at: None,
                    },
                })
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A new database. A reader opens its own connection, so a test writes through
    /// [`write`] and holds none of its own.
    async fn database() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").to_str().unwrap().to_owned();
        init_db(&path).await.unwrap();
        (dir, path)
    }

    async fn write(path: &str, statements: &[&str]) {
        let (_db, conn) = open_conn(path).await.unwrap();
        for sql in statements {
            conn.execute(sql, ()).await.unwrap();
        }
    }

    async fn count(path: &str, table: &str) -> i64 {
        let (_db, conn) = open_conn(path).await.unwrap();
        let mut rows = conn
            .query(&format!("SELECT count(*) FROM {table}"), ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    }

    fn result(node: &str, hash: &str) -> String {
        format!(
            "INSERT INTO materializations (node_id, run_hash, run_id, status, artifact_path) \
             VALUES ('{node}', '{hash}', 'r-{hash}', 'success', '{hash}.json')"
        )
    }

    fn started(run_id: &str) -> String {
        format!(
            "INSERT INTO runs (run_id, command, files, status) \
             VALUES ('{run_id}', 'get', '[]', 'success')"
        )
    }

    /// A finished run that resolved `p.py:a` at generation `from`: to its newest result
    /// then, or to the one at run hash `selected`.
    async fn run(path: &str, run_id: &str, from: i64, selected: Option<&str>) {
        let mut set = barca_model::resolutions::Set::new();
        let node = set.nodes.entry("p.py:a".to_owned()).or_default();
        if let Some(hash) = selected {
            node.selected.insert(String::new(), hash.to_owned());
        }
        let (digest, body) = set.encode();
        let (_db, conn) = open_conn(path).await.unwrap();
        conn.execute(&started(run_id), ()).await.unwrap();
        record_in(&conn, run_id, &Resolution { from, digest, body })
            .await
            .unwrap();
    }

    /// The trim deletes row `id`.
    async fn trim(path: &str, id: i64) {
        let (_db, conn) = open_conn(path).await.unwrap();
        note_trimmed(&conn, &[id]).await.unwrap();
        conn.execute(&format!("DELETE FROM materializations WHERE id = {id}"), ())
            .await
            .unwrap();
    }

    async fn resolved(path: &str, run_id: &str, selected: Option<&str>) -> (How, Option<String>) {
        let pages = Pages::open(path, run_id).await.unwrap().unwrap();
        let mut read = pages
            .resolve(&["p.py:a".to_owned()], |_| selected.map(str::to_owned))
            .await
            .unwrap();
        let read = read.remove(0);
        (read.how, read.run_hash)
    }

    /// A run that read the newest result is not read as having read the one before it once
    /// the trim has deleted the newest: it says it does not know. A run that read the older
    /// one by its run hash still names it.
    #[tokio::test]
    async fn a_result_the_trim_deleted_is_unknown_and_never_an_older_row() {
        let (_dir, path) = database().await;
        write(&path, &[&result("p.py:a", "one"), &result("p.py:a", "two")]).await;
        run(&path, "newest", 2, None).await;
        run(&path, "older", 2, Some("one")).await;
        write(&path, &[&result("p.py:a", "three")]).await;
        assert_eq!(
            resolved(&path, "newest", None).await,
            (How::Cached, Some("two".to_owned()))
        );
        // The trim deletes the superseded result `two`.
        trim(&path, 2).await;
        assert_eq!(resolved(&path, "newest", None).await, (How::Removed, None));
        assert_eq!(
            resolved(&path, "older", Some("one")).await,
            (How::Cached, Some("one".to_owned()))
        );
        // And a result named by its run hash that is gone is unknown too.
        trim(&path, 1).await;
        assert_eq!(
            resolved(&path, "older", Some("one")).await,
            (How::Removed, None)
        );
    }

    /// A result a refresh set aside before the run was not a cache hit for it; one a later
    /// run set aside was.
    #[tokio::test]
    async fn a_refresh_counts_only_when_it_came_before_the_run() {
        let (_dir, path) = database().await;
        write(
            &path,
            &[
                &result("p.py:a", "one"),
                &result("p.py:a", "two"),
                &started("before"),
            ],
        )
        .await;
        run(&path, "mine", 2, None).await;
        write(
            &path,
            &[
                &started("after"),
                "UPDATE materializations SET refresh_invalidated_by = 'after' WHERE id = 2",
            ],
        )
        .await;
        assert_eq!(
            resolved(&path, "mine", None).await.1.as_deref(),
            Some("two")
        );
        write(
            &path,
            &["UPDATE materializations SET refresh_invalidated_by = 'before' WHERE id = 2"],
        )
        .await;
        assert_eq!(
            resolved(&path, "mine", None).await.1.as_deref(),
            Some("one")
        );
    }

    /// Runs that resolved alike share one set; it goes with the last run that names it, and
    /// the trim's notes with the last recorded run.
    #[tokio::test]
    async fn a_set_is_stored_once_and_deleted_with_its_last_run() {
        let (_dir, path) = database().await;
        write(&path, &[&result("p.py:a", "one"), &result("p.py:a", "two")]).await;
        for run_id in ["a", "b", "c"] {
            run(&path, run_id, 2, None).await;
        }
        assert_eq!(count(&path, "resolution_sets").await, 1);
        trim(&path, 1).await;
        assert_eq!(count(&path, "trimmed_results").await, 1);
        // The trim keeps the last two runs' records.
        {
            let (_db, conn) = open_conn(&path).await.unwrap();
            assert_eq!(clear_old(&conn, 2, 100).await.unwrap(), 1);
        }
        assert_eq!(count(&path, "resolution_sets").await, 1);
        let pages = Pages::open(&path, "a").await.unwrap().unwrap();
        assert_eq!(
            (pages.run.resolved_from, pages.run.set.is_some()),
            (None, false)
        );
        drop(pages);
        {
            let (_db, conn) = open_conn(&path).await.unwrap();
            conn.execute("DELETE FROM runs WHERE run_id IN ('b', 'c')", ())
                .await
                .unwrap();
            delete_unnamed(&conn).await.unwrap();
        }
        assert_eq!(count(&path, "resolution_sets").await, 0);
        assert_eq!(count(&path, "trimmed_results").await, 0);
        // With no recorded run left, a deleted result is not noted.
        trim(&path, 2).await;
        assert_eq!(count(&path, "trimmed_results").await, 0);
    }
}
