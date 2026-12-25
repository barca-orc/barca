//! [`CacheReader`], the short-lived handle of one phase's cache lookups, and [`KeyRows`], a
//! partitioned node's successful rows read in one pass.

use super::*;
use barca_model::step_result::OutputRef;

/// How old a result's `last_read_at` may be before a read of it is stamped again, for the
/// results of a node with many partition keys. The cache size limit evicts the least recently
/// read results; an hour does not change that order in any way that matters, and a tick that
/// reads 200k results does not write 200k rows.
pub const READ_STAMP_REFRESH: &str = "-1 hour";

/// A short-lived handle for one phase's cache lookups. It holds the in-process guard
/// *and* the cross-process lock for as long as it lives, so open it for the lookups
/// and drop it before any step runs: another barca process can then use the DB while
/// this run executes Python. (Fields drop in order: connection, database + file lock,
/// then the in-process guard.)
pub struct CacheReader {
    /// The statement of a one-key cache lookup, compiled on first use and kept for the
    /// reader's life (`barca_service::cache::lookup_cached`): compiling it cost more than the lookup.
    lookup: tokio::sync::Mutex<Option<libsql::Statement>>,
    /// The statement of [`CacheReader::lookup_many`], kept the same way.
    lookup_many: tokio::sync::Mutex<Option<libsql::Statement>>,
    local_artifact_dir: Option<String>,
    /// A server's ledger answers cache lookups in place of this database
    /// (`barca_service::cache::CacheReader` holds it).
    ledger_answers: bool,
    /// The successful rows of a partitioned node's keys, read in one pass the first time a
    /// node with many keys is looked up ([`CacheReader::key_rows`]); `None` for a node whose
    /// keys are looked up one by one.
    key_rows: std::sync::Mutex<HashMap<String, Option<std::sync::Arc<KeyRows>>>>,
    conn: libsql::Connection,
    _handle: DbHandle,
    /// None for a [`ReadView`] ([`db_guard_for`]).
    _guard: Option<MutexGuard<'static, ()>>,
}

/// An exclusive lookup on a reusable statement. A hit can return directly from
/// SQLITE_ROW: dropping Rows alone leaves the cached statement on that row.
struct LookupStatement<'a>(tokio::sync::MappedMutexGuard<'a, libsql::Statement>);

impl std::ops::Deref for LookupStatement<'_> {
    type Target = libsql::Statement;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for LookupStatement<'_> {
    fn drop(&mut self) {
        self.0.reset();
    }
}

impl CacheReader {
    pub async fn open(db_path: &str) -> Result<Self, BarcaError> {
        // Same order as every other helper: in-process guard first, then the file lock.
        let guard = db_guard_for(db_path).await;
        let (handle, conn) = open_conn(db_path).await?;
        Ok(Self {
            lookup: Default::default(),
            lookup_many: Default::default(),
            local_artifact_dir: None,
            ledger_answers: false,
            key_rows: Default::default(),
            conn,
            _handle: handle,
            _guard: guard,
        })
    }

    pub async fn for_config(cfg: &barca_model::config::ResolvedConfig) -> Result<Self, BarcaError> {
        let mut cache = Self::open(&cfg.db_path).await?;
        cache.local_artifact_dir = cfg.remote_off.then(|| cfg.local_artifact_dir.clone());
        cache.ledger_answers = cfg.ledger.is_some();
        Ok(cache)
    }

    /// Let this reader's connection keep no more pages than a [`ReadView`]'s does
    /// ([`VIEW_CACHE_KIB`]), and say how many KiB it may keep now. For a reader that goes
    /// through a large table once, in order, and comes back to no page: a prediction that
    /// decides a partitioned node's keys a window at a time (#656). On the connection a
    /// process writes through, the 32 MiB a writer keeps ([`WRITER_CACHE_KIB`]) otherwise
    /// fill with pages nothing reads again: 41 of the 46 MiB a dry run had allocated at
    /// 200,000 keys an asset, where the prediction's own state was 6. The pages already
    /// held beyond the bound are let go here, and the next operation on the connection has
    /// a writer's cache again ([`connection_for`]): this reader holds the database's lock
    /// and guard for as long as it lives, so no other operation reads through the
    /// connection meanwhile. A view's connection is at the bound already.
    pub async fn bound_page_cache(&self) -> Option<u32> {
        let _ = self
            .conn
            .execute(&format!("PRAGMA cache_size = -{VIEW_CACHE_KIB}"), ())
            .await;
        self.page_cache_kib().await
    }

    /// The page cache this reader's connection may keep, in KiB; `None` when SQLite does not
    /// say, or counts it in pages.
    pub async fn page_cache_kib(&self) -> Option<u32> {
        let mut rows = self.conn.query("PRAGMA cache_size", ()).await.ok()?;
        let size = rows.next().await.ok()??.get::<i64>(0).ok()?;
        u32::try_from(size.checked_neg()?).ok()
    }

    pub fn allows_artifact(&self, path: &str) -> bool {
        self.local_artifact_dir
            .as_deref()
            .is_none_or(|root| barca_model::config::local_artifact(path, root))
    }

    /// A successful materialization for this exact computation, recorded at/after acceptance.
    /// Legacy whole-second rows are compared without rounding the acceptance time down.
    pub async fn refreshed_since(
        &self,
        node: &str,
        hash: &str,
        artifact: &str,
        since: f64,
    ) -> bool {
        let Ok(mut rows) = self.conn.query(
            concat!("SELECT created_at FROM materializations ", by_node_run!(), " WHERE node_id = ?1 AND run_hash = ?2 AND artifact_path = ?3 AND status = 'success' ORDER BY id DESC LIMIT 1"),
            [node, hash, artifact],
        ).await else { return false; };
        let Ok(Some(row)) = rows.next().await else {
            return false;
        };
        row.get::<String>(0)
            .ok()
            .and_then(|at| barca_model::time::parse_db_timestamp(&at))
            .is_some_and(|at| at >= since)
    }

    pub fn conn(&self) -> &libsql::Connection {
        &self.conn
    }

    /// Historical identities of a dynamically expanded node. New identities have no old
    /// success to invalidate; these let a failed producer still invalidate its old consumers.
    pub async fn recorded_step_ids(&self, base: &str) -> Result<Vec<String>, BarcaError> {
        let (lo, hi) = key_range(base);
        let mut rows = self.conn.query("SELECT DISTINCT node_id FROM materializations WHERE node_id >= ?1 AND node_id < ?2 AND status = 'success'", [lo, hi])
            .await.map_err(|e| BarcaError::Db(e.to_string()))?;
        let mut ids = Vec::new();
        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| BarcaError::Db(e.to_string()))?
        {
            ids.push(
                row.get::<String>(0)
                    .map_err(|e| BarcaError::Db(e.to_string()))?,
            );
        }
        Ok(ids)
    }

    /// Ordinary cache eligibility. Old schemas have no refresh invalidations yet.
    pub async fn lookup_output(
        &self,
        node: &str,
        hash: &str,
    ) -> Result<Option<OutputRef>, libsql::Error> {
        const CURRENT: &str = "SELECT artifact_path, artifact_format, artifact_size_bytes, output_hash FROM materializations WHERE node_id = ?1 AND run_hash = ?2 AND status = 'success' AND refresh_invalidated_by IS NULL ORDER BY id DESC";
        const LEGACY: &str = "SELECT artifact_path, artifact_format, artifact_size_bytes, output_hash FROM materializations WHERE node_id = ?1 AND run_hash = ?2 AND status = 'success' ORDER BY id DESC";
        const OLDEST: &str = "SELECT artifact_path, artifact_format, artifact_size_bytes FROM materializations WHERE node_id = ?1 AND run_hash = ?2 AND status = 'success' ORDER BY id DESC";
        let statement = self.lookup_statement(&[CURRENT, LEGACY, OLDEST]).await;
        let mut rows = statement.query([node, hash]).await?;
        while let Some(row) = rows.next().await? {
            let Ok(path) = row.get::<String>(0) else {
                continue;
            };
            if !self.allows_artifact(&path) {
                continue;
            }
            let (Ok(format), Ok(size)) = (row.get::<String>(1), row.get::<i64>(2)) else {
                return Ok(None);
            };
            return Ok(Some(OutputRef {
                path,
                format,
                size_bytes: size as u64,
                elapsed_seconds: None,
                content_hash: row.get::<String>(3).ok().filter(|h| !h.is_empty()),
            }));
        }
        Ok(None)
    }

    /// The one-key lookup statement, compiled from the first of `sql` this database accepts
    /// on first use and reset for the next query.
    pub async fn lookup_statement(
        &self,
        sql: &[&str],
    ) -> impl std::ops::Deref<Target = libsql::Statement> + '_ {
        Self::kept_statement(&self.conn, &self.lookup, sql)
            .await
            .expect("the materializations table accepts a lookup")
    }

    /// The statement kept in `slot`, compiled from the first of `sql` that `conn` accepts on
    /// first use, and reset for the next query; `None` when it accepts none.
    async fn kept_statement<'a>(
        conn: &libsql::Connection,
        slot: &'a tokio::sync::Mutex<Option<libsql::Statement>>,
        sql: &[&str],
    ) -> Option<LookupStatement<'a>> {
        let mut slot = slot.lock().await;
        if slot.is_none() {
            for candidate in sql {
                PREPARES.with(|n| n.set(n.get() + 1));
                if let Ok(statement) = conn.prepare(candidate).await {
                    *slot = Some(statement);
                    break;
                }
            }
        }
        let statement = tokio::sync::MutexGuard::try_map(slot, Option::as_mut).ok()?;
        Some(LookupStatement(statement))
    }

    /// `barca_service::cache::lookup_cached` of each `(node id, run hash)`, in order, a few thousand
    /// at a time: one query (compiled once, the keys passed as one JSON array) instead of one
    /// query and one transaction per key. `None` when this database cannot answer them so (a
    /// server's ledger answers lookups, or the table predates output hashes); the caller then
    /// looks them up one by one.
    pub async fn lookup_many(&self, keys: &[(&str, &str)]) -> Option<Vec<Option<OutputRef>>> {
        self.lookup_many_with_read_stamps(keys, |_| {}).await
    }

    /// The same ordered lookups, also reporting paths whose selected row was recently read.
    pub async fn lookup_many_with_read_stamps(
        &self,
        keys: &[(&str, &str)],
        mut recently_read: impl FnMut(&str),
    ) -> Option<Vec<Option<OutputRef>>> {
        if self.ledger_answers {
            return None;
        }
        const CHUNK: usize = 4096;
        const SQL: &str = concat!(
            "SELECT k.key, m.artifact_path, m.artifact_format, \
             m.artifact_size_bytes, m.output_hash, {} FROM json_each(?1) AS k \
             JOIN materializations m ",
            by_node_run!(),
            " ON m.node_id = json_extract(k.value, '$[0]') \
             AND m.run_hash = json_extract(k.value, '$[1]') \
             WHERE m.status = 'success' AND m.refresh_invalidated_by IS NULL ORDER BY k.key, m.id DESC"
        );
        let recent = format!(
            "m.evicted_at IS NULL AND m.last_read_at >= datetime('now', '{READ_STAMP_REFRESH}')"
        );
        let sql = SQL.replace("{}", &recent);
        let legacy = SQL.replace("{}", "0");
        let mut out: Vec<Option<OutputRef>> = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(CHUNK) {
            let pairs = serde_json::to_string(chunk).ok()?;
            let statement =
                Self::kept_statement(&self.conn, &self.lookup_many, &[&sql, &legacy]).await?;
            let mut rows = statement.query([pairs]).await.ok()?;
            // Each key's rows newest first: its first row with an artifact this run may read
            // decides, as in a lookup.
            let mut found: Vec<Option<Option<OutputRef>>> = vec![None; chunk.len()];
            while let Some(row) = rows.next().await.ok()? {
                let Ok(i) = row.get::<i64>(0) else { continue };
                let Some(slot) = found.get_mut(i as usize) else {
                    continue;
                };
                if slot.is_some() {
                    continue;
                }
                let Ok(path) = row.get::<String>(1) else {
                    continue;
                };
                if !self.allows_artifact(&path) {
                    continue;
                }
                *slot = Some((|| {
                    let output = OutputRef {
                        path,
                        format: row.get::<String>(2).ok()?,
                        size_bytes: row.get::<i64>(3).ok()? as u64,
                        elapsed_seconds: None,
                        content_hash: row.get::<String>(4).ok().filter(|h| !h.is_empty()),
                    };
                    if row.get::<i64>(5).is_ok_and(|recent| recent == 1) {
                        recently_read(&output.path);
                    }
                    Some(output)
                })());
            }
            drop(rows);
            drop(statement);
            out.extend(found.into_iter().map(Option::flatten));
            tokio::task::yield_now().await;
        }
        Some(out)
    }

    /// Every successful row of `base`'s partition keys, by key id, when reading them in one
    /// pass is cheaper than looking each key up: a dry run of a 200k-key node asked 200k
    /// times, at about 5µs a lookup. The pass reads the whole table (an index-ordered read of
    /// the keys' rows costs a random page read per row), so it is taken only when the table has
    /// at most [`ROWS_PER_KEY`] rows for each of the node's `keys`, the keys the plan has;
    /// otherwise `None`, and the keys are looked up one by one. Asked once per node; the reader
    /// is short-lived, so the rows are as current as one lookup's.
    pub async fn key_rows(&self, base: &str, keys: usize) -> Option<std::sync::Arc<KeyRows>> {
        if self.ledger_answers {
            return None;
        }
        if let Some(known) = self.key_rows.lock().unwrap().get(base) {
            return known.clone();
        }
        let rows = self
            .read_key_rows(base, keys)
            .await
            .ok()
            .flatten()
            .map(std::sync::Arc::new);
        self.key_rows
            .lock()
            .unwrap()
            .insert(base.to_string(), rows.clone());
        rows
    }

    async fn read_key_rows(&self, base: &str, keys: usize) -> Result<Option<KeyRows>, BarcaError> {
        let (lo, hi) = key_range(base);
        let table = query_i64(
            &self.conn,
            "SELECT max(id) FROM materializations",
            Vec::new(),
        )
        .await?
        .unwrap_or(0);
        if table > (keys as i64).saturating_mul(ROWS_PER_KEY) {
            return Ok(None);
        }
        let mut rows = self
            .conn
            .query(
                &format!(
                    "SELECT id, node_id, run_hash, artifact_path, artifact_format, \
                     artifact_size_bytes, output_hash, evicted_at IS NULL AND \
                     last_read_at >= datetime('now', '{}') FROM materializations NOT INDEXED \
                     WHERE node_id >= ?1 AND node_id < ?2 AND status = 'success' AND refresh_invalidated_by IS NULL \
                     AND artifact_path IS NOT NULL",
                    READ_STAMP_REFRESH
                ),
                [lo, hi],
            )
            .await
            .map_err(|e| BarcaError::Db(format!("failed to query materializations: {e}")))?;
        let mut out = KeyRows::default();

        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| BarcaError::Db(format!("failed to read row: {e}")))?
        {
            let (Ok(id), Ok(node), Ok(run_hash), Ok(path)) = (
                row.get::<i64>(0),
                row.get::<String>(1),
                row.get::<String>(2),
                row.get::<String>(3),
            ) else {
                continue;
            };
            if !self.allows_artifact(&path) {
                continue;
            }
            let format = row.get::<String>(4).ok();
            let size = row.get::<i64>(5).ok();
            let content = row.get::<String>(6).ok().filter(|h| !h.is_empty());
            // Read within the hour (`cache::READ_STAMP_REFRESH`): a read now need not be stamped.
            let recent = row.get::<i64>(7).is_ok_and(|r| r == 1);
            out.add(
                id,
                &node,
                &run_hash,
                &path,
                format.as_deref(),
                size,
                content.as_deref(),
                recent,
            );
        }
        Ok(Some(out))
    }
}

/// How many rows of the table per key [`CacheReader::key_rows`] reads at most in its pass: a
/// lookup costs about as much as reading this many rows in order.
const ROWS_PER_KEY: i64 = 8;

/// A partitioned node's successful rows: for each key id and run hash, the latest row's id and
/// output. Every string is kept in one buffer, so that building and dropping the rows of 400k
/// keys costs a few allocations, not millions.
#[derive(Default)]
pub struct KeyRows {
    text: String,
    rows: Vec<KeyRow>,
    /// The first row of each (key id, run hash) digest; further rows chain through `next`.
    first: HashMap<u64, u32>,
}

/// A span of [`KeyRows::text`].
#[derive(Clone, Copy)]
struct Span(u32, u32);

struct KeyRow {
    id: i64,
    node: Span,
    run_hash: Span,
    path: Span,
    /// `None` when the latest row has no format or size: as for a lookup, no hit.
    format_size: Option<(Span, u64)>,
    content: Option<Span>,
    /// Its `last_read_at` is less than an hour old.
    recently_read: bool,
    next: Option<u32>,
}

impl KeyRows {
    fn key(node: &str, run_hash: &str) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (node, run_hash).hash(&mut h);
        h.finish()
    }

    fn span(&mut self, s: &str) -> Span {
        let start = self.text.len() as u32;
        self.text.push_str(s);
        Span(start, self.text.len() as u32)
    }

    fn text(&self, span: Span) -> &str {
        &self.text[span.0 as usize..span.1 as usize]
    }

    fn find(&self, node: &str, run_hash: &str) -> Option<usize> {
        let mut at = self.first.get(&Self::key(node, run_hash)).copied();
        while let Some(i) = at {
            let row = &self.rows[i as usize];
            if self.text(row.node) == node && self.text(row.run_hash) == run_hash {
                return Some(i as usize);
            }
            at = row.next;
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    fn add(
        &mut self,
        id: i64,
        node: &str,
        run_hash: &str,
        path: &str,
        format: Option<&str>,
        size: Option<i64>,
        content: Option<&str>,
        recently_read: bool,
    ) {
        if let Some(i) = self.find(node, run_hash)
            && self.rows[i].id > id
        {
            return;
        }
        let path_span = self.span(path);
        let format_size = match (format, size) {
            (Some(format), Some(size)) => Some((self.span(format), size as u64)),
            _ => None,
        };
        let content = content.map(|c| self.span(c));
        if let Some(i) = self.find(node, run_hash) {
            let row = &mut self.rows[i];
            row.id = id;
            row.path = path_span;
            row.format_size = format_size;
            row.content = content;
            row.recently_read = recently_read;
            return;
        }
        let node_span = self.span(node);
        let hash_span = self.span(run_hash);
        let key = Self::key(node, run_hash);
        let next = self.first.get(&key).copied();
        self.first.insert(key, self.rows.len() as u32);
        self.rows.push(KeyRow {
            id,
            node: node_span,
            run_hash: hash_span,
            path: path_span,
            format_size,
            content,
            recently_read,
            next,
        });
    }

    /// Whether the row a lookup of `node_id` at `run_hash` finds was read within the hour.
    pub fn recently_read(&self, node_id: &str, run_hash: &str) -> bool {
        self.find(node_id, run_hash)
            .is_some_and(|i| self.rows[i].recently_read)
    }

    /// What a lookup of `node_id` at `run_hash` finds.
    pub fn get(&self, node_id: &str, run_hash: &str) -> Option<OutputRef> {
        let row = &self.rows[self.find(node_id, run_hash)?];
        let (format, size_bytes) = row.format_size?;
        Some(OutputRef {
            path: self.text(row.path).to_string(),
            format: self.text(format).to_string(),
            size_bytes,
            elapsed_seconds: None,
            content_hash: row.content.map(|c| self.text(c).to_string()),
        })
    }
}

const PREVIOUS_OBSERVATION: &str = "SELECT COALESCE(observation_hash, output_hash), artifact_path, artifact_format, artifact_size_bytes, output_hash FROM materializations INDEXED BY idx_mat_node_latest WHERE node_id = ?1 AND status = 'success' AND artifact_path IS NOT NULL ORDER BY id DESC LIMIT 1";

impl CacheReader {
    /// A sensor's latest observation: its freshness revision and the output it last reported
    /// (`barca_service::observation` decides the next revision from it).
    pub async fn previous_observation(
        &self,
        node_id: &str,
    ) -> Result<Option<(String, OutputRef)>, BarcaError> {
        let fail = |e| BarcaError::Db(format!("failed to read sensor observation: {e}"));
        let mut rows = self
            .conn()
            .query(PREVIOUS_OBSERVATION, [node_id.to_owned()])
            .await
            .map_err(fail)?;
        let Some(row) = rows.next().await.map_err(fail)? else {
            return Ok(None);
        };
        let Ok(revision) = row.get::<String>(0) else {
            return Ok(None);
        };
        Ok(Some((
            revision,
            OutputRef {
                path: row.get::<String>(1).map_err(fail)?,
                format: row.get::<String>(2).map_err(fail)?,
                size_bytes: row.get::<i64>(3).unwrap_or(0).max(0) as u64,
                elapsed_seconds: None,
                content_hash: row.get::<String>(4).ok(),
            },
        )))
    }
}

impl CacheReader {
    /// When a sensor's latest observation was recorded (`YYYY-MM-DD HH:MM:SS`, UTC, with a
    /// fraction on newer rows), for a server that reads it instead of polling again (#1160). Only a step that ran is recorded, so a run
    /// that read the observation does not move it.
    pub async fn last_observed_at(&self, node_id: &str) -> Result<Option<String>, BarcaError> {
        let fail = |e| BarcaError::Db(format!("failed to read sensor observation: {e}"));
        let mut rows = self
            .conn()
            .query(
                "SELECT created_at FROM materializations INDEXED BY idx_mat_node_latest \
                 WHERE node_id = ?1 AND status = 'success' AND artifact_path IS NOT NULL \
                 ORDER BY id DESC LIMIT 1",
                [node_id.to_owned()],
            )
            .await
            .map_err(fail)?;
        let Some(row) = rows.next().await.map_err(fail)? else {
            return Ok(None);
        };
        Ok(row.get::<String>(0).ok())
    }
}

#[cfg(test)]
mod page_cache_tests {
    use crate::db::{CacheReader, ReadView, VIEW_CACHE_KIB, WRITER_CACHE_KIB};

    /// A reader that bounds its page cache has a view's for as long as it lives, on the
    /// connection the process keeps, and the next operation on that connection has a
    /// writer's again (#656). A view's reader is at the bound before and after.
    #[tokio::test]
    async fn a_bounded_page_cache_is_a_views_until_the_next_operation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").display().to_string();
        crate::db::init_db(&path).await.unwrap();
        let cache = CacheReader::open(&path).await.unwrap();
        assert_eq!(cache.page_cache_kib().await, Some(WRITER_CACHE_KIB));
        assert_eq!(cache.bound_page_cache().await, Some(VIEW_CACHE_KIB));
        assert_eq!(cache.page_cache_kib().await, Some(VIEW_CACHE_KIB));
        drop(cache);
        let cache = CacheReader::open(&path).await.unwrap();
        assert_eq!(
            cache.page_cache_kib().await,
            Some(WRITER_CACHE_KIB),
            "the kept connection is a writer's again"
        );
        drop(cache);
        let view = ReadView::open(&path).await.unwrap().unwrap();
        let cache = CacheReader::open(view.path()).await.unwrap();
        assert_eq!(cache.page_cache_kib().await, Some(VIEW_CACHE_KIB));
        assert_eq!(cache.bound_page_cache().await, Some(VIEW_CACHE_KIB));
    }
}

#[cfg(test)]
mod observation_tests {
    #[tokio::test]
    async fn refresh_invalidations_survive_reopen_and_agree_across_lookup_paths() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").display().to_string();
        crate::db::init_db(&path).await.unwrap();
        let accepted: f64 = 1_791_547_200.5;
        let cache = crate::db::CacheReader::open(&path).await.unwrap();
        for (key, at) in [
            ("old", accepted - 0.1),
            ("equal", accepted),
            ("new", accepted + 0.1),
            ("legacy", accepted.floor()),
            ("outside", accepted - 0.1),
        ] {
            cache.conn().execute(
                "INSERT INTO materializations (node_id, run_hash, status, created_at, artifact_path, artifact_format, artifact_size_bytes) VALUES (?1, 'hash', 'success', ?2, ?3, 'json', 1)",
                [format!("p.py:a[key={key}]"), if key == "legacy" {barca_model::time::db_timestamp(at)[..19].to_string()} else {barca_model::time::db_timestamp(at)}, format!("artifact-{key}")],
            ).await.unwrap();
        }
        drop(cache);
        let scope: Vec<_> = ["old", "equal", "new", "legacy"]
            .iter()
            .map(|key| format!("p.py:a[key={key}]"))
            .collect();
        for run in ["refresh", "resumed-refresh"] {
            crate::db::materializations::invalidate_refresh_scope(&path, run, accepted, &scope)
                .await
                .unwrap();
        }
        let cache = crate::db::CacheReader::open(&path).await.unwrap();
        assert_eq!(
            super::super::freshness_proofs::revision(cache.conn())
                .await
                .unwrap(),
            1,
            "resuming the same invalidation does not advance the revision again"
        );
        let rows = cache.key_rows("p.py:a", 5).await.unwrap();
        for (key, eligible) in [
            ("old", false),
            ("equal", true),
            ("new", true),
            ("legacy", false),
            ("outside", true),
        ] {
            let node = format!("p.py:a[key={key}]");
            assert_eq!(
                cache.lookup_output(&node, "hash").await.unwrap().is_some(),
                eligible,
                "single {key}"
            );
            assert_eq!(
                cache.lookup_many(&[(&node, "hash")]).await.unwrap()[0].is_some(),
                eligible,
                "many {key}"
            );
            assert_eq!(rows.get(&node, "hash").is_some(), eligible, "rows {key}");
            assert!(
                crate::db::success_at(&cache, &node, "hash").await.is_some(),
                "explicit pin remains readable: {key}"
            );
        }
    }

    #[tokio::test]
    async fn refresh_acceptance_is_precise_and_requires_matching_success() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").display().to_string();
        crate::db::init_db(&path).await.unwrap();
        let cache = crate::db::CacheReader::open(&path).await.unwrap();
        let accepted: f64 = 1_791_547_200.5;
        for (hash, status, at) in [
            ("before", "success", accepted - 0.1),
            ("equal", "success", accepted),
            ("after", "success", accepted + 0.1),
            ("failed", "failed", accepted + 0.1),
            ("legacy", "success", accepted.floor()),
        ] {
            cache.conn().execute(
                "INSERT INTO materializations (node_id, run_hash, status, created_at, artifact_path) VALUES ('p.py:a', ?1, ?2, ?3, 'artifact')",
                [hash.to_string(), status.to_string(), if hash == "legacy" { barca_model::time::db_timestamp(at)[..19].to_string() } else { barca_model::time::db_timestamp(at) }],
            ).await.unwrap();
        }
        for (hash, expected) in [
            ("before", false),
            ("equal", true),
            ("after", true),
            ("failed", false),
            ("legacy", false),
            ("absent", false),
        ] {
            assert_eq!(
                cache
                    .refreshed_since("p.py:a", hash, "artifact", accepted)
                    .await,
                expected,
                "{hash}"
            );
        }
    }

    #[tokio::test]
    async fn the_latest_sensor_observation_does_not_sort_its_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").display().to_string();
        crate::db::init_db(&path).await.unwrap();
        let cache = crate::db::CacheReader::open(&path).await.unwrap();
        for (definition, digest) in [("old", "first"), ("new", "second"), ("old", "latest")] {
            cache.conn().execute(
                "INSERT INTO materializations (node_id,run_hash,status,artifact_path,artifact_format,artifact_size_bytes,output_hash) VALUES ('p.py:source',?1,'success',?2,'json',1,?2)",
                (definition, digest),
            ).await.unwrap();
        }
        let (revision, output) = cache
            .previous_observation("p.py:source")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(revision, "latest");
        assert_eq!(output.path, "latest");
        let mut plan = cache
            .conn()
            .query(
                &format!("EXPLAIN QUERY PLAN {}", super::PREVIOUS_OBSERVATION),
                ["p.py:source"],
            )
            .await
            .unwrap();
        while let Some(row) = plan.next().await.unwrap() {
            let detail = row.get::<String>(3).unwrap();
            assert!(
                !detail.contains("TEMP B-TREE"),
                "latest observation must not sort every prior poll: {detail}"
            );
        }
    }
}
