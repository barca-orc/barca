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
//!   ([`barca_model::resolutions::Set`]) lists the run's nodes, how many keys each had and
//!   which (the name of a row of `key_sets`), and the keys that resolved to something other
//!   than that newest result, with the result they resolved to (a return to earlier code hits
//!   an older result). A body is stored once for every run that has the same one, and a key
//!   set once for every node and run that had the same keys, so a run that changes nothing
//!   adds no row.
//!
//! A key the run computed has a row of `materializations` with the run's `run_id`, as before.
//!
//! The reader ([`Pages`]) joins them at read time, a page of step ids at a time. It answers
//! with a row only when that row is the one the run used, and says it does not know
//! ([`How::Removed`]) otherwise:
//!
//! - a result named by its run hash is the newest one at that run hash at or below
//!   `resolved_from`, never a later one: a refresh after the run computes the same run hash
//!   again, with other bytes when the step is not deterministic. A result another run wrote
//!   while this one ran is named by its row;
//! - the metadata trim (`crate::metadata_size`) deletes superseded results whose file is
//!   gone: it notes the newest one it deleted of each step in `trimmed_results` first
//!   ([`note_trimmed`]), and a key whose answer would be an older row than that is not known;
//! - a result a refresh set aside counts as readable by the runs that started before the
//!   refreshing run and not by those that started after it ended. For a run that started
//!   while the refreshing run was running the row does not say which came first, the run's
//!   read or the refresh's write: a key whose newest result is such a row is not known.

use super::*;
use barca_model::model::PartitionValue;
use barca_model::resolutions::{Keys, Selected};
use barca_model::source_observation::Source;
use libsql::Connection;
use std::sync::Arc;

pub(crate) const CREATE_SETS: &str = "CREATE TABLE IF NOT EXISTS resolution_sets (
    digest TEXT PRIMARY KEY,
    body TEXT NOT NULL
)";

pub(crate) const CREATE_KEY_SETS: &str = "CREATE TABLE IF NOT EXISTS key_sets (
    name TEXT PRIMARY KEY,
    body TEXT NOT NULL
)";

pub(crate) const CREATE_TRIMMED: &str = "CREATE TABLE IF NOT EXISTS trimmed_results (
    node_id TEXT PRIMARY KEY,
    through INTEGER NOT NULL
) WITHOUT ROWID";

/// Step ids one page of [`Pages`] holds.
pub const PAGE: usize = 500;

/// Where the keys of a key set are, for the one run that has to write it: nothing is read or
/// copied for a set that is already stored.
pub enum KeysFrom<'a> {
    /// The keys the run decided.
    Listed(Vec<String>),
    /// The values of the node's `partitions([...])` in this dimension.
    Declared(String, &'a [PartitionValue]),
    /// The keys of the output of the node's partition source, in this dimension.
    Source(String, Arc<Source>),
}

impl KeysFrom<'_> {
    /// The keys as step ids have them (`dim=value`).
    pub fn keys(&self) -> Result<Vec<String>, String> {
        match self {
            Self::Listed(keys) => Ok(keys.clone()),
            Self::Declared(dim, values) => Ok(values
                .iter()
                .map(|value| format!("{dim}={}", value.text()))
                .collect()),
            Self::Source(dim, source) => Ok(source
                .keys()?
                .into_iter()
                .map(|value| format!("{dim}={value}"))
                .collect()),
        }
    }
}

/// What a run records of its resolutions: see the module.
pub struct Resolution<'a> {
    pub from: i64,
    pub digest: String,
    pub body: String,
    /// The key sets `body` names, each once.
    pub key_sets: Vec<(String, KeysFrom<'a>)>,
}

/// Record `resolution` on the row of `run_id`, inside the caller's transaction. The body is
/// written only when no run recorded the same one, and so is each key set it names: a run
/// that resolved as an earlier one did makes one lookup here and writes two values.
pub(crate) async fn record_in(
    conn: &Connection,
    run_id: &str,
    resolution: &Resolution<'_>,
) -> Result<(), libsql::Error> {
    let mut held = conn
        .query(
            "SELECT 1 FROM resolution_sets WHERE digest = ?1",
            [resolution.digest.as_str()],
        )
        .await?;
    let known = held.next().await?.is_some();
    drop(held);
    // A stored body's key sets are stored: they are deleted only after the last body that
    // names them ([`delete_unnamed`]).
    if !known {
        for (name, from) in &resolution.key_sets {
            let mut held = conn
                .query("SELECT 1 FROM key_sets WHERE name = ?1", [name.as_str()])
                .await?;
            let known = held.next().await?.is_some();
            drop(held);
            // Keys that cannot be read now (the source's output is gone) are left out: the
            // reader then takes the node's keys from its results and says so.
            if !known && let Ok(keys) = from.keys() {
                conn.execute(
                    "INSERT OR IGNORE INTO key_sets (name, body) VALUES (?1, ?2)",
                    [name.as_str(), Keys::new(keys).encode().as_str()],
                )
                .await?;
            }
        }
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
/// `kept` runs', and delete what no run names any more. The number of runs changed.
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

/// After runs lost their record or were deleted: delete the sets no run names, the key sets
/// no set names, and the trim's notes no recorded run can need.
pub(crate) async fn delete_unnamed(conn: &Connection) -> Result<(), libsql::Error> {
    let sets = conn
        .execute(
            "DELETE FROM resolution_sets WHERE digest NOT IN \
             (SELECT resolution_set FROM runs WHERE resolution_set IS NOT NULL)",
            (),
        )
        .await?;
    // The bodies left are parsed for the names they hold only when one was deleted.
    if sets > 0 {
        conn.execute(
            "DELETE FROM key_sets WHERE name NOT IN (SELECT json_extract(n.value, '$.members') \
             FROM resolution_sets s, json_each(s.body, '$.nodes') n \
             WHERE json_extract(n.value, '$.members') IS NOT NULL)",
            (),
        )
        .await?;
    }
    // A note says "a result of this step up to `through` was deleted": a reader needs it for
    // a run whose newest result of the step, at the generation it opened at, may have been at
    // or below `through`. Once every recorded run opened at or after a newer result of the
    // step that no refresh set aside, each of them reads that result or a newer one, and the
    // note is of no use: runs recorded later open later still. A result named by its run hash
    // is read without the note.
    conn.execute(
        "DELETE FROM trimmed_results WHERE NOT EXISTS \
         (SELECT 1 FROM runs WHERE resolution_set IS NOT NULL) \
         OR EXISTS (SELECT 1 FROM materializations m WHERE m.node_id = trimmed_results.node_id \
            AND m.id > trimmed_results.through AND m.status = 'success' \
            AND m.artifact_path IS NOT NULL AND m.refresh_invalidated_by IS NULL \
            AND m.id <= (SELECT MIN(resolved_from) FROM runs WHERE resolution_set IS NOT NULL))",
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
    /// `runs.started_at`, to the second.
    started: String,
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
    /// The run had the step, and the row it resolved to is not known: the trim deleted a
    /// result of the step that was newer than the one left (one the run read, or the run's
    /// own), the result its set names is gone, or a refresh that ran beside the run set the
    /// step's newest result aside.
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

impl Resolved {
    /// A step the run had whose row is not known.
    pub fn unknown(id: String) -> Self {
        Self {
            id,
            how: How::Removed,
            status: None,
            run_hash: None,
            artifact: None,
            format: None,
            size_bytes: None,
            content_hash: None,
            run_id: None,
            created_at: None,
        }
    }
}

fn failed(e: libsql::Error) -> BarcaError {
    BarcaError::Db(format!("failed to read a run's resolutions: {e}"))
}

/// A time of `runs` to the second, whichever of its two forms it was written in.
const SECOND: &str = "replace(substr({}, 1, 19), 'T', ' ')";

/// The rows of `materializations` a run could have read as `w` (a step id and, when its set
/// names one, a run hash): successes with a result at or below `?2`, the generation it
/// opened at.
const READABLE: &str = "FROM materializations m WHERE m.node_id = w.node_id AND m.id <= ?2 \
     AND m.status = 'success' AND m.artifact_path IS NOT NULL \
     AND (w.run_hash IS NULL OR m.run_hash = w.run_hash)";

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
        let started = SECOND.replace("{}", "r.started_at");
        let sql = if recorded {
            format!(
                "SELECT r.id, r.status, {started}, r.resolved_from, (SELECT body FROM \
                 resolution_sets s WHERE s.digest = r.resolution_set) FROM runs r \
                 WHERE r.run_id = ?1"
            )
        } else {
            format!("SELECT r.id, r.status, {started}, NULL, NULL FROM runs r WHERE r.run_id = ?1")
        };
        let mut rows = conn.query(&sql, [run_id]).await.map_err(failed)?;
        let Some(row) = rows.next().await.map_err(failed)? else {
            return Ok(None);
        };
        let set = row.get::<Option<String>>(4).map_err(failed)?;
        let run = RecordedRun {
            run_id: run_id.to_owned(),
            row: row.get(0).map_err(failed)?,
            status: row.get(1).map_err(failed)?,
            started: row
                .get::<Option<String>>(2)
                .map_err(failed)?
                .unwrap_or_default(),
            // A set the trim deleted under a run that still names it reads as not recorded.
            resolved_from: row
                .get::<Option<i64>>(3)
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

    /// The keys of the key set `name`, sorted. `None`: it is not stored (its keys could not
    /// be read when the run recorded it).
    pub async fn key_set(&self, name: &str) -> Result<Option<Vec<String>>, BarcaError> {
        let mut rows = self
            .conn
            .query("SELECT body FROM key_sets WHERE name = ?1", [name])
            .await
            .map_err(failed)?;
        let Some(row) = rows.next().await.map_err(failed)? else {
            return Ok(None);
        };
        let body = row.get::<String>(0).map_err(failed)?;
        Keys::decode(&body)
            .map(|keys| Some(keys.keys))
            .map_err(|e| BarcaError::Db(format!("the key set {name}: {e}")))
    }

    /// The next step ids (at most [`PAGE`]) of the partitioned node `base` after `after`
    /// (`None`: from its first), in id order: every key of it that has a row, whichever run
    /// wrote it. [`Self::resolve`] says which of them the run could have had.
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
    /// `selected` gives what the run's set names for a step
    /// ([`barca_model::resolutions::Selected`]), if it names something. A step the run neither
    /// wrote nor could have read (it has no result from before the run) is left out: the
    /// caller knows whether the run had it.
    pub async fn resolve(
        &self,
        ids: &[String],
        selected: impl Fn(&str) -> Option<String>,
    ) -> Result<Vec<Resolved>, BarcaError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let wanted = (0..ids.len())
            .map(|i| format!("(?{}, ?{})", 2 * i + 5, 2 * i + 6))
            .collect::<Vec<_>>()
            .join(",");
        // Three rows of each step: the run's own; the newest it could have read, which leaves
        // out what a refresh set aside before the run started (the refreshing run's
        // `runs.id` is lower) unless it is the next one; and the newest set aside by a
        // refreshing run that started before this run and is not known to have ended before
        // it started. That one was readable or not depending on which came first, and the
        // rows do not say.
        let finished = SECOND.replace("{}", "x.finished_at");
        let sql = format!(
            "WITH wanted(node_id, run_hash) AS (VALUES {wanted}) SELECT w.node_id, \
             (SELECT MAX(m.id) FROM materializations m WHERE m.run_id = ?1 \
              AND m.node_id = w.node_id), \
             (SELECT m.id {READABLE} \
              AND (m.refresh_invalidated_by IS NULL OR EXISTS (SELECT 1 FROM runs x \
                   WHERE x.run_id = m.refresh_invalidated_by AND x.id > ?3)) \
              ORDER BY m.id DESC LIMIT 1), \
             (SELECT m.id {READABLE} \
              AND m.refresh_invalidated_by IS NOT NULL AND NOT EXISTS (SELECT 1 FROM runs x \
                   WHERE x.run_id = m.refresh_invalidated_by AND (x.id >= ?3 \
                   OR (x.finished_at IS NOT NULL AND {finished} < ?4))) \
              ORDER BY m.id DESC LIMIT 1){} FROM wanted w",
            if self.trims {
                ", (SELECT t.through FROM trimmed_results t WHERE t.node_id = w.node_id)"
            } else {
                ", NULL"
            }
        );
        let from = self.run.resolved_from;
        let named: HashMap<&str, String> = if from.is_some() {
            ids.iter()
                .filter_map(|id| Some((id.as_str(), selected(id)?)))
                .collect()
        } else {
            HashMap::new()
        };
        let params = [
            libsql::Value::Text(self.run.run_id.clone()),
            // Without a record only the run's own rows are read.
            libsql::Value::Integer(from.unwrap_or(-1)),
            libsql::Value::Integer(self.run.row),
            libsql::Value::Text(self.run.started.clone()),
        ]
        .into_iter()
        .chain(ids.iter().flat_map(|id| {
            [
                libsql::Value::Text(id.clone()),
                named
                    .get(id.as_str())
                    .map(|text| Selected::parse(text))
                    .filter(|selected| selected.row.is_none())
                    .map_or(libsql::Value::Null, |selected| {
                        libsql::Value::Text(selected.run_hash.to_owned())
                    }),
            ]
        }))
        .collect::<Vec<_>>();
        let mut rows = self.conn.query(&sql, params).await.map_err(failed)?;
        let mut found: HashMap<String, (How, Option<i64>)> = HashMap::new();
        // The steps whose result another run wrote while this one ran: named by their row.
        let mut exact = Vec::new();
        while let Some(row) = rows.next().await.map_err(failed)? {
            let id = row.get::<String>(0).map_err(failed)?;
            let own = row.get::<Option<i64>>(1).map_err(failed)?;
            let read = row.get::<Option<i64>>(2).map_err(failed)?;
            let unsure = row.get::<Option<i64>>(3).map_err(failed)?;
            let trimmed = row.get::<Option<i64>>(4).map_err(failed)?;
            if let Some(own) = own {
                found.insert(id, (How::Own, Some(own)));
                continue;
            }
            if from.is_none() {
                continue;
            }
            let selected = named.get(id.as_str()).map(|text| Selected::parse(text));
            if let Some(Selected {
                run_hash,
                row: Some(row),
            }) = selected
            {
                exact.push((id, run_hash.to_owned(), row));
                continue;
            }
            let newer = |than: Option<i64>| than.is_some_and(|than| read.is_none_or(|r| than > r));
            let how = if newer(unsure) {
                Some((How::Removed, None))
            } else if selected.is_some() {
                // The newest result at that run hash when the run opened. The trim's note
                // does not apply: results of one step at one run hash are one file, so the
                // trim, which deletes a result once its file is gone, does not delete a
                // newer one of them and leave this.
                Some(read.map_or((How::Removed, None), |r| (How::Cached, Some(r))))
            } else if newer(trimmed) {
                // A result newer than the one left was deleted: the one left is not known
                // to be the one the run read.
                Some((How::Removed, None))
            } else {
                // No result from before the run, and none of the run's: not known here to
                // be one of its keys.
                read.map(|r| (How::Cached, Some(r)))
            };
            if let Some(how) = how {
                found.insert(id, how);
            }
        }
        drop(rows);
        if !exact.is_empty() {
            let mut at = prepare(
                &self.conn,
                "SELECT 1 FROM materializations WHERE id = ?1 AND node_id = ?2 \
                 AND run_hash = ?3 AND status = 'success' AND artifact_path IS NOT NULL",
            )
            .await
            .map_err(failed)?;
            for (id, hash, row) in exact {
                let mut rows = at.query((row, id.clone(), hash)).await.map_err(failed)?;
                let held = rows.next().await.map_err(failed)?.is_some();
                found.insert(
                    id,
                    if held {
                        (How::Cached, Some(row))
                    } else {
                        (How::Removed, None)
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
                    None => Resolved::unknown(id.clone()),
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

    /// A result of `node` at run hash `hash`, written by run `by`, with `bytes` as its
    /// content hash.
    fn result_of(node: &str, hash: &str, by: &str, bytes: &str) -> String {
        format!(
            "INSERT INTO materializations (node_id, run_hash, run_id, status, artifact_path, \
             output_hash) VALUES ('{node}', '{hash}', '{by}', 'success', '{hash}.json', '{bytes}')"
        )
    }

    fn result(node: &str, hash: &str) -> String {
        result_of(node, hash, &format!("r-{hash}"), hash)
    }

    /// A run that started at `started` and, with `finished`, ended then.
    fn started_at(run_id: &str, started: &str, finished: Option<&str>) -> String {
        format!(
            "INSERT INTO runs (run_id, command, files, status, started_at, finished_at) \
             VALUES ('{run_id}', 'get', '[]', 'success', '{started}', {})",
            finished.map_or("NULL".to_owned(), |at| format!("'{at}'"))
        )
    }

    fn started(run_id: &str) -> String {
        started_at(run_id, "2026-01-01 00:00:10", Some("2026-01-01 00:00:11"))
    }

    fn set_of(selected: Option<&str>, members: Option<&str>) -> Resolution<'static> {
        let mut set = barca_model::resolutions::Set::new();
        let node = set.nodes.entry("p.py:a".to_owned()).or_default();
        if let Some(selected) = selected {
            node.selected.insert(String::new(), selected.to_owned());
        }
        let mut key_sets = Vec::new();
        if let Some(name) = members {
            node.keys = Some(2);
            node.members = Some(name.to_owned());
            key_sets.push((
                name.to_owned(),
                KeysFrom::Listed(vec!["k=b".to_owned(), "k=a".to_owned()]),
            ));
        }
        let (digest, body) = set.encode();
        Resolution {
            from: 0,
            digest,
            body,
            key_sets,
        }
    }

    /// A finished run that resolved `p.py:a` at generation `from`: to its newest result
    /// then, or to what `selected` names.
    async fn run(path: &str, run_id: &str, from: i64, selected: Option<&str>) {
        let (_db, conn) = open_conn(path).await.unwrap();
        conn.execute(&started(run_id), ()).await.unwrap();
        let resolution = Resolution {
            from,
            ..set_of(selected, None)
        };
        record_in(&conn, run_id, &resolution).await.unwrap();
    }

    /// The trim deletes row `id`.
    async fn trim(path: &str, id: i64) {
        let (_db, conn) = open_conn(path).await.unwrap();
        note_trimmed(&conn, &[id]).await.unwrap();
        conn.execute(&format!("DELETE FROM materializations WHERE id = {id}"), ())
            .await
            .unwrap();
    }

    /// How run `run_id` resolved `p.py:a`, with the content hash and the writer of the row.
    async fn read(path: &str, run_id: &str, selected: Option<&str>) -> Resolved {
        let pages = Pages::open(path, run_id).await.unwrap().unwrap();
        pages
            .resolve(&["p.py:a".to_owned()], |_| selected.map(str::to_owned))
            .await
            .unwrap()
            .remove(0)
    }

    async fn resolved(path: &str, run_id: &str, selected: Option<&str>) -> (How, Option<String>) {
        let read = read(path, run_id, selected).await;
        (read.how, read.run_hash)
    }

    /// The first review finding of #1402: a step whose output differs every time it runs.
    /// A run reads the result at run hash `one`; a later refresh computes `one` again, with
    /// other bytes. The earlier run still reports the row it read, not the refresh's.
    #[tokio::test]
    async fn a_later_result_at_the_same_run_hash_is_not_the_one_an_earlier_run_read() {
        let (_dir, path) = database().await;
        write(
            &path,
            &[
                &result_of("p.py:a", "one", "first", "bytes-1"),
                &result_of("p.py:a", "two", "second", "bytes-2"),
            ],
        )
        .await;
        run(&path, "back", 2, Some("one")).await;
        let before = read(&path, "back", Some("one")).await;
        assert_eq!(
            (before.run_id.as_deref(), before.content_hash.as_deref()),
            (Some("first"), Some("bytes-1"))
        );
        // The refresh: it sets the results aside and computes `one` again.
        write(
            &path,
            &[
                &started("refresh"),
                "UPDATE materializations SET refresh_invalidated_by = 'refresh'",
                &result_of("p.py:a", "one", "refresh", "bytes-3"),
            ],
        )
        .await;
        assert_eq!(read(&path, "back", Some("one")).await, before);
        // A run after the refresh reads the refresh's.
        run(&path, "after", 3, None).await;
        assert_eq!(
            read(&path, "after", None).await.content_hash.as_deref(),
            Some("bytes-3")
        );
        // With the row the earlier run read gone, it does not know, and never names the
        // refresh's row.
        write(&path, &["DELETE FROM materializations WHERE id = 1"]).await;
        assert_eq!(
            resolved(&path, "back", Some("one")).await,
            (How::Removed, None)
        );
    }

    /// A result another run wrote while this one ran is above the generation the run opened
    /// at: the set names its row, and that row or nothing is the answer.
    #[tokio::test]
    async fn a_result_written_beside_the_run_is_read_by_its_row() {
        let (_dir, path) = database().await;
        write(
            &path,
            &[
                &result_of("p.py:a", "one", "first", "bytes-1"),
                &result_of("p.py:a", "one", "beside", "bytes-2"),
                &result_of("p.py:a", "one", "later", "bytes-3"),
            ],
        )
        .await;
        run(&path, "mine", 1, Some("one@2")).await;
        assert_eq!(
            read(&path, "mine", Some("one@2")).await.run_id.as_deref(),
            Some("beside")
        );
        // Not that row's run hash: not known.
        assert_eq!(
            resolved(&path, "mine", Some("other@2")).await,
            (How::Removed, None)
        );
        write(&path, &["DELETE FROM materializations WHERE id = 2"]).await;
        assert_eq!(
            resolved(&path, "mine", Some("one@2")).await,
            (How::Removed, None)
        );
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

    /// The run's own row, deleted by the trim once a later run superseded it, is not read as
    /// the older result either.
    #[tokio::test]
    async fn a_result_the_run_computed_and_the_trim_deleted_is_unknown() {
        let (_dir, path) = database().await;
        write(
            &path,
            &[
                &result("p.py:a", "one"),
                &result_of("p.py:a", "two", "mine", "bytes"),
            ],
        )
        .await;
        run(&path, "mine", 1, None).await;
        assert_eq!(read(&path, "mine", None).await.how, How::Own);
        write(&path, &[&result("p.py:a", "three")]).await;
        // A later run opened after it, so the note covers the row.
        run(&path, "later", 3, None).await;
        trim(&path, 2).await;
        assert_eq!(resolved(&path, "mine", None).await, (How::Removed, None));
    }

    /// A result a refresh set aside before the run was not a cache hit for it; one a later
    /// run set aside was. When the refreshing run started first and was still running, the
    /// rows do not say whether it set the result aside before the run read it: not known.
    #[tokio::test]
    async fn a_refresh_counts_only_when_it_came_before_the_run() {
        let (_dir, path) = database().await;
        write(
            &path,
            &[
                &result("p.py:a", "one"),
                &result("p.py:a", "two"),
                &started_at("before", "2026-01-01 00:00:01", Some("2026-01-01 00:00:02")),
                &started_at("beside", "2026-01-01T00:00:03", Some("2026-01-01T00:00:20")),
                &started_at("running", "2026-01-01 00:00:04", None),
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
        let by = |run: &str| {
            format!("UPDATE materializations SET refresh_invalidated_by = '{run}' WHERE id = 2")
        };
        write(&path, &[&by("before")]).await;
        assert_eq!(
            resolved(&path, "mine", None).await.1.as_deref(),
            Some("one")
        );
        // Started before this run and ended after it started, or has not ended, or is not
        // on record any more.
        for run in ["beside", "running", "deleted"] {
            write(&path, &[&by(run)]).await;
            assert_eq!(
                resolved(&path, "mine", None).await,
                (How::Removed, None),
                "{run}"
            );
        }
        // A newer result the run could read settles it, whatever became of the older one.
        write(
            &path,
            &[
                "UPDATE materializations SET refresh_invalidated_by = NULL WHERE id = 2",
                "UPDATE materializations SET refresh_invalidated_by = 'beside' WHERE id = 1",
            ],
        )
        .await;
        assert_eq!(
            resolved(&path, "mine", None).await.1.as_deref(),
            Some("two")
        );
    }

    /// Runs that resolved alike share one set and one key set; each goes with the last run
    /// that names it.
    #[tokio::test]
    async fn a_set_and_its_keys_are_stored_once_and_deleted_with_their_last_run() {
        let (_dir, path) = database().await;
        write(&path, &[&result("p.py:a", "one"), &result("p.py:a", "two")]).await;
        for run_id in ["a", "b", "c"] {
            let (_db, conn) = open_conn(&path).await.unwrap();
            conn.execute(&started(run_id), ()).await.unwrap();
            let resolution = Resolution {
                from: 2,
                ..set_of(None, Some("keys:x"))
            };
            record_in(&conn, run_id, &resolution).await.unwrap();
        }
        // Another set that names the same keys.
        {
            let (_db, conn) = open_conn(&path).await.unwrap();
            conn.execute(&started("d"), ()).await.unwrap();
            let resolution = Resolution {
                from: 2,
                ..set_of(Some("one"), Some("keys:x"))
            };
            record_in(&conn, "d", &resolution).await.unwrap();
        }
        assert_eq!(count(&path, "resolution_sets").await, 2);
        assert_eq!(count(&path, "key_sets").await, 1);
        let pages = Pages::open(&path, "a").await.unwrap().unwrap();
        assert_eq!(
            pages.key_set("keys:x").await.unwrap().unwrap(),
            ["k=a", "k=b"]
        );
        assert_eq!(pages.key_set("keys:y").await.unwrap(), None);
        drop(pages);
        // The trim keeps the last two runs' records.
        {
            let (_db, conn) = open_conn(&path).await.unwrap();
            assert_eq!(clear_old(&conn, 2, 100).await.unwrap(), 2);
        }
        assert_eq!(count(&path, "resolution_sets").await, 2);
        let pages = Pages::open(&path, "a").await.unwrap().unwrap();
        assert_eq!(
            (pages.run.resolved_from, pages.run.set.is_some()),
            (None, false)
        );
        drop(pages);
        {
            let (_db, conn) = open_conn(&path).await.unwrap();
            conn.execute("DELETE FROM runs WHERE run_id = 'c'", ())
                .await
                .unwrap();
            delete_unnamed(&conn).await.unwrap();
        }
        // The set of `d` still names the keys.
        assert_eq!(count(&path, "resolution_sets").await, 1);
        assert_eq!(count(&path, "key_sets").await, 1);
        {
            let (_db, conn) = open_conn(&path).await.unwrap();
            conn.execute("DELETE FROM runs WHERE run_id = 'd'", ())
                .await
                .unwrap();
            delete_unnamed(&conn).await.unwrap();
        }
        assert_eq!(count(&path, "resolution_sets").await, 0);
        assert_eq!(count(&path, "key_sets").await, 0);
    }

    /// A note is kept while a recorded run may need it, and no longer: until every recorded
    /// run opened at or after a newer result of the step.
    #[tokio::test]
    async fn a_note_of_the_trim_goes_once_every_recorded_run_reads_a_newer_result() {
        let (_dir, path) = database().await;
        write(
            &path,
            &[
                &result("p.py:a", "one"),
                &result("p.py:b", "one"),
                &result("p.py:a", "two"),
                &result("p.py:b", "two"),
            ],
        )
        .await;
        run(&path, "early", 4, None).await;
        write(&path, &[&result("p.py:a", "three")]).await;
        run(&path, "late", 5, None).await;
        // The trim deletes a superseded result of each step.
        trim(&path, 2).await;
        trim(&path, 3).await;
        assert_eq!(count(&path, "trimmed_results").await, 2);
        {
            let (_db, conn) = open_conn(&path).await.unwrap();
            delete_unnamed(&conn).await.unwrap();
        }
        // Both runs opened at or after the result of `b` that is left (row 4). `early`
        // opened before the one of `a` that is (row 5): it read the deleted row 3.
        let notes = async || {
            let (_db, conn) = open_conn(&path).await.unwrap();
            let mut rows = conn
                .query("SELECT node_id FROM trimmed_results", ())
                .await
                .unwrap();
            let mut nodes = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                nodes.push(row.get::<String>(0).unwrap());
            }
            nodes
        };
        assert_eq!(notes().await, ["p.py:a"]);
        assert_eq!(resolved(&path, "early", None).await, (How::Removed, None));
        // The trim clears the record of `early`: nothing reads below row 5 any more.
        {
            let (_db, conn) = open_conn(&path).await.unwrap();
            assert_eq!(clear_old(&conn, 1, 100).await.unwrap(), 1);
        }
        assert!(notes().await.is_empty());
        assert_eq!(
            resolved(&path, "late", None).await,
            (How::Cached, Some("three".to_owned()))
        );
    }
}
