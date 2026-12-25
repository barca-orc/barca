//! What a metadata backup must be before `barca state restore` puts it in place of the local
//! database (RFC-0009 section 4.1, #243).
//!
//! A backup is a copy of the database in `.barca/backups/` or in the store. One that is not a
//! database barca can use (cut short in transit, overwritten with something else, damaged in
//! the store, another program's file) must stop there: the restore fails and the local
//! database stays as it was.
//!
//! A copy is **valid** when all of these hold. They are checked in this order, on a staged
//! copy of the backup and before anything is written to the local database:
//!
//! 1. **It is a whole SQLite file** ([`whole_file`]): not empty, starts with the SQLite header,
//!    and its length is a whole number of pages. barca never writes an empty backup (the
//!    write-ahead log is folded into the main file before the copy), so an empty file is damage.
//! 2. **The engine can read every page of it** ([`open`]): it opens, its schema can be read, and
//!    `PRAGMA integrity_check` answers `ok`. This is what finds a file cut short at a page
//!    boundary, pages overwritten in the middle, and an index that no longer matches its table.
//! 3. **It holds barca's history** ([`open`]): it has both the `runs` and the `materializations`
//!    table. Every version of barca creates both before it records anything, so a database
//!    without them was not written by barca.
//! 4. **This version of barca can use it** ([`usable_schema`]), checked after barca's own
//!    additive migrations have been applied to the copy (never to the local database): each of
//!    barca's tables has every column this version reads or writes ([`TABLES`]), and no other
//!    column that an insert by this version could not fill (`NOT NULL` without a default). A
//!    database written by an older barca passes, because the migrations bring it up to date.
//!    One written by a newer barca passes exactly when this version can still read and write it.
//!    A schema-version marker is checked before migrations; unsupported or malformed versions
//!    are refused.
//!
//! Anything else that goes wrong while checking (the disk is full, the file cannot be written)
//! is an error of this machine, not a verdict on the object, and is reported as such.

use barca_model::BarcaError;
use libsql::{Connection, Database, Value};
use std::collections::HashMap;
use std::fs;

/// Every column of `runs` except its row id.
pub(crate) const RUN_COLUMNS: &[&str] = &[
    "parent_run_id",
    "run_attempt",
    "stop_reason",
    "run_id",
    "command",
    "files",
    "target",
    "status",
    "steps_total",
    "steps_executed",
    "steps_cached",
    "started_at",
    "finished_at",
    "elapsed_seconds",
    "pid",
    "host",
    "owner",
    "job",
    "triggered_by",
    "scheduled_at",
    "schedule_id",
    "outcome_json",
    "scope_json",
    "client_run_id",
    "trace",
    "principal",
    "trigger_reason",
    "plan_reasons",
    "worker_failures",
    "cancellation",
    "resolved_from",
    "resolution_set",
    "sinks_mode",
];

/// Every column of `materializations` except its row id.
pub(crate) const STEP_COLUMNS: &[&str] = &[
    "refresh_invalidated_by",
    "skip_reason",
    "node_id",
    "run_hash",
    "output_json",
    "artifact_path",
    "artifact_format",
    "artifact_size_bytes",
    "elapsed_seconds",
    "status",
    "error_message",
    "error_traceback",
    "attempts",
    "sinks_json",
    "created_at",
    "cpu_seconds",
    "max_rss_bytes",
    "output_hash",
    "observation_hash",
    "bytes_changed",
    "run_id",
    "error_type",
    "components",
    "batch_id",
    "error_phase",
    "rows",
    "sink_seconds",
];

/// Every column of `logs` except its row id.
pub(crate) const LOG_COLUMNS: &[&str] = &[
    "run_id",
    "node_id",
    "seq",
    "line",
    "created_at",
    "stream",
    "ts",
];

/// barca's tables and the columns this version reads or writes, besides the `id` row id of
/// the first three. [`crate::db::init_db`] creates exactly these (a test holds the two together).
pub(crate) const TABLES: &[(&str, &[&str])] = &[
    ("runs", RUN_COLUMNS),
    ("materializations", STEP_COLUMNS),
    ("logs", LOG_COLUMNS),
    (
        "cost_estimates",
        &[
            "node_id",
            "base_id",
            "estimate_seconds",
            "cpu_seconds",
            "max_rss_bytes",
            "samples",
            "updated_at",
            "memory_bytes",
            "memory_samples",
        ],
    ),
    (
        "schedule_state",
        &["node_id", "last_fired_at", "paused_at", "paused_until"],
    ),
    (
        "notifications",
        &["job", "integration", "posted_at", "state", "message_ref"],
    ),
    ("definition_components", &["definition_hash", "components"]),
    (
        "pending_uploads",
        &[
            "store_path",
            "node_id",
            "run_hash",
            "run_id",
            "local_path",
            "host",
            "error",
            "attempts",
            "created_at",
            "updated_at",
            "awaited_at",
        ],
    ),
    (
        "schedule_failures",
        &["node_id", "failures", "failed_nodes", "mark"],
    ),
    (
        "run_queue",
        &["run_id", "seq", "state", "spec", "queued_at"],
    ),
    ("server_state", &["key", "value"]),
    ("metadata_info", &["key", "value"]),
    ("asset_pauses", &["node_id", "paused_at", "via"]),
    (
        "schedule_ticks",
        &[
            "schedule_id",
            "scheduled_at",
            "action",
            "skipped_for",
            "run_id",
            "started_at",
            "finished_at",
            "run_status",
            "queue_wait_seconds",
            "rebuilt",
            "up_to_date",
            "failed",
            "not_reached",
            "targets",
            "skipped",
        ],
    ),
    (
        "asset_pins",
        &["node_id", "run_hash", "pinned_at", "pinned_by", "reason"],
    ),
    (
        "asset_uploads",
        &[
            "node_id",
            "run_hash",
            "uploaded_at",
            "uploaded_by",
            "file_name",
            "reason",
        ],
    ),
    (
        "sink_publications",
        &[
            "node_id",
            "sink",
            "run_hash",
            "host",
            "run_id",
            "published_at",
        ],
    ),
];

/// The tables whose rows are identified by an `id` row id column.
const WITH_ROW_ID: [&str; 3] = ["runs", "materializations", "logs"];

/// The tables a database must already have to be a barca history at all (rule 3).
const HISTORY_TABLES: [&str; 2] = ["runs", "materializations"];

/// Rule 1. `Err` says why the file at `path` is not a whole SQLite file.
pub(crate) fn whole_file(path: &str) -> Result<(), String> {
    match fs::metadata(path) {
        Err(e) => Err(format!("it cannot be read: {e}")),
        Ok(m) if m.len() == 0 => Err("it is empty (0 bytes)".to_string()),
        Ok(_) => match crate::db::not_a_database(path) {
            Some(why) => Err(why),
            None => Ok(()),
        },
    }
}

/// Whether [`open`] reads every page of the file (rule 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pages {
    /// Run `PRAGMA integrity_check`.
    Check,
}

/// A copy that passed every rule, open.
pub(crate) type Valid = (Database, Connection);

/// Why a copy is not valid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invalid {
    pub kind: InvalidKind,
    /// One line: which rule failed and how.
    pub why: String,
    /// Every problem the integrity check reported, one per entry, when that is what failed.
    pub details: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidKind {
    Damage,
    Compatibility,
}

impl Invalid {
    fn compatibility(why: String) -> Self {
        Self {
            kind: InvalidKind::Compatibility,
            why,
            details: Vec::new(),
        }
    }
}

impl From<String> for Invalid {
    fn from(why: String) -> Self {
        Invalid {
            kind: InvalidKind::Damage,
            why,
            details: Vec::new(),
        }
    }
}

/// The problems in what `PRAGMA integrity_check` returned: one per line of every row, without
/// the `*** in database main ***` banner SQLite puts before a group of them.
fn integrity_problems(rows: &[String]) -> Vec<String> {
    rows.iter()
        .flat_map(|row| row.lines())
        .map(str::trim)
        .filter(|line| !line.is_empty() && *line != "ok" && !line.starts_with("***"))
        .map(str::to_string)
        .collect()
}

/// Rule 2 on a database read in place: the problems `PRAGMA integrity_check` finds through a
/// [`crate::db::ReadView`] at `view_path`, without copying the database or taking its lock.
/// Rules 1, 3 and 4 hold of any database a view opens (`ReadView::open` answers `None` for
/// anything but a whole database of this release's format with nothing to add).
pub async fn check_in_place(view_path: &str) -> Result<Result<(), Invalid>, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to check the metadata DB: {e}"));
    let (_handle, conn) = crate::db::open_conn(view_path).await?;
    let mut checked = Vec::new();
    let mut rows = conn
        .query("PRAGMA integrity_check", ())
        .await
        .map_err(failed)?;
    while let Some(row) = rows.next().await.map_err(failed)? {
        checked.push(row.get::<String>(0).map_err(failed)?);
    }
    let problems = integrity_problems(&checked);
    if problems.is_empty() {
        return Ok(Ok(()));
    }
    let count = match problems.len() {
        1 => "1 problem".to_string(),
        n => format!("{n} problems, the first"),
    };
    Ok(Err(Invalid {
        kind: InvalidKind::Damage,
        why: format!("its integrity check found {count}: {}", problems[0]),
        details: problems,
    }))
}

/// Rules 1 to 4 on the file at `path`. The outer error is this machine failing to
/// check; the inner `Err` says why the copy is not valid. Afterwards the file has barca's
/// current schema (the migrations are applied to it between rules 3 and 4).
pub async fn open(path: &str, pages: Pages) -> Result<Result<Valid, Invalid>, BarcaError> {
    if let Err(why) = whole_file(path) {
        return Ok(Err(why.into()));
    }
    // Reading only: whatever the engine cannot read here is the file's fault.
    let read = async {
        let db = libsql::Builder::new_local(path).build().await?;
        let conn = db.connect()?;
        let mut tables = Vec::new();
        let mut rows = conn
            .query("SELECT name FROM sqlite_schema WHERE type = 'table'", ())
            .await?;
        while let Some(row) = rows.next().await? {
            tables.push(row.get::<String>(0)?);
        }
        drop(rows);
        let mut checked = Vec::new();
        if pages == Pages::Check {
            let mut rows = conn.query("PRAGMA integrity_check", ()).await?;
            while let Some(row) = rows.next().await? {
                checked.push(row.get::<String>(0)?);
            }
        }
        let problems = integrity_problems(&checked);
        Ok::<_, libsql::Error>((db, conn, tables, problems))
    };
    let (db, conn, tables, problems) = match read.await {
        Ok(read) => read,
        Err(e) => return Ok(Err(format!("it cannot be read as a database: {e}").into())),
    };
    if !problems.is_empty() {
        let count = match problems.len() {
            1 => "1 problem".to_string(),
            n => format!("{n} problems, the first"),
        };
        return Ok(Err(Invalid {
            kind: InvalidKind::Damage,
            why: format!("its integrity check found {count}: {}", problems[0]),
            details: problems,
        }));
    }
    if let Some(missing) = HISTORY_TABLES
        .iter()
        .find(|t| !tables.iter().any(|have| have == *t))
    {
        return Ok(Err(format!(
            "it is a SQLite database but not a barca history: it has no `{missing}` table"
        )
        .into()));
    }
    let version = match crate::db::schema::ddl::compatible_version(
        crate::db::schema::ddl::read_version(&conn).await?,
    ) {
        Ok(version) => version,
        Err(why) => return Ok(Err(Invalid::compatibility(why))),
    };
    // Establish incompatibility independently of migration. If a compatible legacy
    // migration subsequently fails (I/O, commit, etc.), it is an operational error,
    // not a damaged object to restore or remove.
    // A format-1 database may lack what format 1 added since it first shipped; the additive
    // migration below completes it, exactly as for a legacy one.
    let compatible = match usable_schema(&conn).await? {
        Ok(()) if version == crate::db::schema::ddl::VERSION => Ok(()),
        _ => legacy_schema(&conn).await?,
    };
    if let Err(why) = compatible {
        return Ok(Err(Invalid::compatibility(why)));
    }
    crate::db::init_schema(&conn).await.map_err(|e| {
        BarcaError::Db(format!(
            "could not migrate the backup copy {path}; the local history was not replaced: {e}"
        ))
    })?;
    Ok(Ok((db, conn)))
}

/// Rule 4, on a database the migrations have been applied to.
pub(crate) async fn usable_schema(conn: &Connection) -> Result<Result<(), String>, BarcaError> {
    schema_columns(conn, false).await
}

pub(crate) async fn legacy_schema(conn: &Connection) -> Result<Result<(), String>, BarcaError> {
    schema_columns(conn, true).await
}

async fn schema_columns(conn: &Connection, legacy: bool) -> Result<Result<(), String>, BarcaError> {
    Ok(Schema::read(conn).await?.columns_fit(legacy))
}

/// What a database has: the columns of each of barca's [`TABLES`] and every table and index.
/// Read once, with one statement per table and one for the rest, and judged without reading
/// it again (#560: opening the metadata DB read each table's columns twice).
pub(crate) struct Schema {
    /// Each table's (column, must be given a value by every insert); empty for a missing table.
    columns: HashMap<&'static str, Vec<(String, bool)>>,
    /// (type, name) of every table and index.
    objects: std::collections::HashSet<(String, String)>,
}

impl Schema {
    pub(crate) async fn read(conn: &Connection) -> Result<Self, BarcaError> {
        let failed = |e| BarcaError::Db(format!("failed to read the metadata schema: {e}"));
        let mut columns = HashMap::new();
        for (table, _) in TABLES {
            let mut found: Vec<(String, bool)> = Vec::new();
            let mut rows = conn
                .query(&format!("PRAGMA table_info({table})"), ())
                .await
                .map_err(failed)?;
            while let Some(row) = rows.next().await.map_err(failed)? {
                let name = row.get::<String>(1).map_err(failed)?;
                let not_null = row.get::<i64>(3).unwrap_or(0) != 0;
                let no_default = matches!(row.get_value(4), Ok(Value::Null) | Err(_));
                let primary_key = row.get::<i64>(5).unwrap_or(0) != 0;
                found.push((name, not_null && no_default && !primary_key));
            }
            drop(rows);
            columns.insert(*table, found);
        }
        let mut objects = std::collections::HashSet::new();
        let mut rows = conn
            .query("SELECT type, name FROM sqlite_schema", ())
            .await
            .map_err(failed)?;
        while let Some(row) = rows.next().await.map_err(failed)? {
            objects.insert((
                row.get::<String>(0).map_err(failed)?,
                row.get::<String>(1).map_err(failed)?,
            ));
        }
        Ok(Self { columns, objects })
    }

    /// The columns of `table` (empty when there is no such table).
    pub(crate) fn columns(&self, table: &str) -> impl Iterator<Item = &str> {
        self.columns
            .get(table)
            .into_iter()
            .flatten()
            .map(|(name, _)| name.as_str())
    }

    /// Whether there is a `kind` (`table`, `index`) named `name`.
    pub(crate) fn has(&self, kind: &str, name: &str) -> bool {
        self.objects.contains(&(kind.to_string(), name.to_string()))
    }

    /// Rule 4 ([`usable_schema`]), or with `legacy`, before the additive migration
    /// ([`legacy_schema`]).
    pub(crate) fn columns_fit(&self, legacy: bool) -> Result<(), String> {
        for (table, columns) in TABLES {
            let found = &self.columns[table];
            // Older versions did not yet have logs/cost/schedule tables. Missing tables
            // are created by the additive migration; existing malformed tables are not.
            if legacy && found.is_empty() {
                continue;
            }
            // The additive migration adds these, so a database may lack them before it runs.
            let additions = if legacy {
                crate::db::schema::ddl::added_columns(table)
            } else {
                &[]
            };
            let row_id = WITH_ROW_ID.contains(table).then_some("id");
            if let Some(missing) = row_id.iter().chain(columns.iter()).find(|c| {
                !found.iter().any(|(name, _)| name == *c)
                    && !additions
                        .iter()
                        .any(|definition| definition.split_whitespace().next() == Some(**c))
            }) {
                return Err(format!(
                    "its `{table}` table has no `{missing}` column, which this version of barca needs"
                ));
            }
            if let Some((unknown, _)) = found
                .iter()
                .find(|(name, required)| *required && !columns.contains(&name.as_str()))
            {
                return Err(format!(
                    "its `{table}` table has a column `{unknown}` that must be filled and that this \
                     version of barca ({}) does not know: it was written by a newer barca",
                    env!("CARGO_PKG_VERSION")
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn new_db(path: &str, sql: &[&str]) {
        let db = libsql::Builder::new_local(path).build().await.unwrap();
        let conn = db.connect().unwrap();
        for statement in sql {
            conn.execute(statement, ()).await.unwrap();
        }
        crate::db::checkpoint(&conn).await.unwrap();
    }

    /// A barca history with `runs` runs of one step each, as one file.
    async fn history(path: &str, runs: usize) {
        crate::db::init_db(path).await.unwrap();
        let (_h, conn) = crate::db::open_conn(path).await.unwrap();
        for i in 0..runs {
            conn.execute(
                "INSERT INTO runs (run_id, command, files, status) VALUES (?1, 'get', '[]', 'success')",
                [format!("run-{i}")],
            )
            .await
            .unwrap();
            conn.execute(
                "INSERT INTO materializations (node_id, run_hash, run_id) VALUES (?1, ?2, ?3)",
                [format!("p.py:n{i}"), format!("{i:064}"), format!("run-{i}")],
            )
            .await
            .unwrap();
        }
        crate::db::checkpoint(&conn).await.unwrap();
    }

    async fn verdict(path: &str) -> Result<(), String> {
        open(path, Pages::Check)
            .await
            .unwrap()
            .map(|_| ())
            .map_err(|invalid| invalid.why)
    }

    #[test]
    fn integrity_problems_are_one_per_line_without_the_banner() {
        let rows = vec![
            "*** in database main ***\nPage 17: never used\nPage 18: never used".to_string(),
            "wrong # of entries in index idx_mat_run".to_string(),
        ];
        assert_eq!(
            integrity_problems(&rows),
            [
                "Page 17: never used",
                "Page 18: never used",
                "wrong # of entries in index idx_mat_run"
            ]
        );
        assert!(integrity_problems(&["ok".to_string()]).is_empty());
    }

    fn tmp() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pulled.db").to_string_lossy().to_string();
        (dir, path)
    }

    #[tokio::test]
    async fn a_history_written_by_this_version_is_valid_and_is_not_changed_by_the_check() {
        let (_dir, path) = tmp();
        history(&path, 3).await;
        crate::db::remove_sidecars(&path).unwrap();
        let before = fs::read(&path).unwrap();
        assert!(open(&path, Pages::Check).await.unwrap().is_ok());
        // Nothing was written to a database that is current: the log holds no frame (the
        // engine writes its 32-byte header on open).
        let log = fs::metadata(format!("{path}-wal")).map_or(0, |m| m.len());
        assert!(log <= 32, "the check wrote {log} bytes to the log");
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    /// `TABLES` is exactly what `init_db` creates: a column added to one and not the other
    /// would make every restore refuse (or wrongly accept) a backup.
    #[tokio::test]
    async fn the_table_list_is_exactly_the_schema_init_db_creates() {
        let (_dir, path) = tmp();
        crate::db::init_db(&path).await.unwrap();
        let (_h, conn) = crate::db::open_conn(&path).await.unwrap();
        for (table, columns) in TABLES {
            let mut rows = conn
                .query(&format!("PRAGMA table_info({table})"), ())
                .await
                .unwrap();
            let mut have = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                have.push(row.get::<String>(1).unwrap());
            }
            let mut want: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
            if WITH_ROW_ID.contains(table) {
                want.push("id".to_string());
            }
            // This machine's own columns: read and written by the cache size limit, never
            // carried or required of another machine's history.
            if *table == "materializations" {
                want.extend(
                    crate::db::schema::ddl::LOCAL_MATERIALIZATION_COLUMNS
                        .iter()
                        .map(|c| c.to_string()),
                );
            }
            have.sort();
            want.sort();
            assert_eq!(have, want, "table {table}");
        }
    }

    #[tokio::test]
    async fn files_that_are_not_whole_sqlite_files_are_refused_by_name() {
        let (_dir, path) = tmp();
        for (bytes, why) in [
            (&b""[..], "empty (0 bytes)"),
            (&b"garbage"[..], "too short to be a database"),
            (&[b'x'; 5000][..], "does not start with a SQLite header"),
        ] {
            fs::write(&path, bytes).unwrap();
            let refused = verdict(&path).await.unwrap_err();
            assert!(refused.contains(why), "{refused}");
        }

        // Cut short in the middle of a page.
        fs::remove_file(&path).unwrap();
        history(&path, 40).await;
        crate::db::remove_sidecars(&path).unwrap();
        let whole = fs::read(&path).unwrap();
        fs::write(&path, &whole[..whole.len() - 1000]).unwrap();
        let refused = verdict(&path).await.unwrap_err();
        assert!(refused.contains("cut short"), "{refused}");
    }

    /// The header and the length are both right; only reading every page finds these.
    #[tokio::test]
    async fn a_file_cut_at_a_page_boundary_or_overwritten_inside_is_refused() {
        let (_dir, path) = tmp();
        history(&path, 300).await;
        crate::db::remove_sidecars(&path).unwrap();
        let whole = fs::read(&path).unwrap();
        let page = 4096;
        assert!(whole.len() > 12 * page, "{}", whole.len());

        fs::write(&path, &whole[..whole.len() - 4 * page]).unwrap();
        assert_eq!(whole_file(&path), Ok(()));
        let refused = verdict(&path).await.unwrap_err();
        assert!(
            refused.contains("cannot be read as a database") || refused.contains("integrity"),
            "{refused}"
        );

        let mut damaged = whole.clone();
        let middle = (whole.len() / page / 2) * page;
        damaged[middle..middle + 2 * page].fill(0);
        fs::write(&path, &damaged).unwrap();
        crate::db::remove_sidecars(&path).unwrap();
        assert_eq!(whole_file(&path), Ok(()));
        let refused = verdict(&path).await.unwrap_err();
        assert!(
            refused.contains("cannot be read as a database") || refused.contains("integrity"),
            "{refused}"
        );

        // Whole again, it is valid again.
        fs::write(&path, &whole).unwrap();
        crate::db::remove_sidecars(&path).unwrap();
        assert_eq!(verdict(&path).await, Ok(()));
    }

    #[tokio::test]
    async fn sqlite_databases_that_are_not_a_barca_history_are_refused() {
        let (_dir, path) = tmp();
        // No tables at all.
        new_db(&path, &["CREATE TABLE t (v TEXT)", "DROP TABLE t"]).await;
        let refused = verdict(&path).await.unwrap_err();
        assert!(refused.contains("not a barca history"), "{refused}");

        // Another program's database.
        let (_dir, path) = tmp();
        new_db(&path, &["CREATE TABLE notes (body TEXT)"]).await;
        let refused = verdict(&path).await.unwrap_err();
        assert!(refused.contains("no `runs` table"), "{refused}");

        // One of the two tables is not enough.
        let (_dir, path) = tmp();
        new_db(
            &path,
            &["CREATE TABLE runs (id INTEGER PRIMARY KEY, run_id TEXT)"],
        )
        .await;
        let refused = verdict(&path).await.unwrap_err();
        assert!(refused.contains("no `materializations` table"), "{refused}");

        // Tables with barca's names and other columns: the migrations cannot add what the
        // first version of the table already had.
        let (_dir, path) = tmp();
        new_db(
            &path,
            &[
                "CREATE TABLE runs (id INTEGER PRIMARY KEY, name TEXT)",
                "CREATE TABLE materializations (id INTEGER PRIMARY KEY, what TEXT)",
            ],
        )
        .await;
        let refused = verdict(&path).await.unwrap_err();
        assert!(refused.contains("has no `run_id` column"), "{refused}");
    }

    #[tokio::test]
    async fn an_older_barca_schema_is_valid_once_migrated() {
        let (_dir, path) = tmp();
        // The tables as 0.5.0 (the first version with shared state) created them.
        new_db(
            &path,
            &[
                "CREATE TABLE materializations (id INTEGER PRIMARY KEY AUTOINCREMENT, \
                 node_id TEXT NOT NULL, run_hash TEXT, output_json TEXT, \
                 status TEXT NOT NULL DEFAULT 'success', created_at TEXT DEFAULT (datetime('now')))",
                "CREATE TABLE runs (id INTEGER PRIMARY KEY AUTOINCREMENT, \
                 run_id TEXT UNIQUE NOT NULL, command TEXT NOT NULL, files TEXT NOT NULL, \
                 target TEXT, status TEXT NOT NULL DEFAULT 'running', steps_total INTEGER, \
                 steps_executed INTEGER DEFAULT 0, steps_cached INTEGER DEFAULT 0, \
                 started_at TEXT DEFAULT (datetime('now')), finished_at TEXT, elapsed_seconds REAL)",
                "INSERT INTO runs (run_id, command, files) VALUES ('old', 'get', 'a.py')",
            ],
        )
        .await;
        assert_eq!(verdict(&path).await, Ok(()));
    }

    #[tokio::test]
    async fn compatible_extra_columns_are_valid_but_required_unknown_columns_are_refused() {
        // A table and nullable or defaulted columns this version does not know: usable.
        let (_dir, path) = tmp();
        history(&path, 1).await;
        new_db(
            &path,
            &[
                "ALTER TABLE runs ADD COLUMN origin TEXT",
                "ALTER TABLE materializations ADD COLUMN tier INTEGER NOT NULL DEFAULT 0",
            ],
        )
        .await;
        assert_eq!(verdict(&path).await, Ok(()));

        // A column every insert must fill, which this version's inserts do not name.
        let (_dir, path) = tmp();
        new_db(
            &path,
            &[
                "CREATE TABLE materializations (id INTEGER PRIMARY KEY AUTOINCREMENT, \
                 node_id TEXT NOT NULL, run_hash TEXT, output_json TEXT, \
                 status TEXT NOT NULL DEFAULT 'success', created_at TEXT, tenant TEXT NOT NULL)",
                "CREATE TABLE runs (id INTEGER PRIMARY KEY AUTOINCREMENT, \
                 run_id TEXT UNIQUE NOT NULL, command TEXT NOT NULL, files TEXT NOT NULL, \
                 target TEXT, status TEXT NOT NULL DEFAULT 'running', steps_total INTEGER, \
                 steps_executed INTEGER DEFAULT 0, steps_cached INTEGER DEFAULT 0, \
                 started_at TEXT, finished_at TEXT, elapsed_seconds REAL)",
            ],
        )
        .await;
        let refused = verdict(&path).await.unwrap_err();
        assert!(
            refused.contains("`tenant`") && refused.contains("newer barca"),
            "{refused}"
        );
    }
}
