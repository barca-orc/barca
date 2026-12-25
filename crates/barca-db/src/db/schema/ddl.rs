//! Version discipline for persistent history. Checking never migrates or resets data.

use barca_model::BarcaError;
use libsql::Connection;

pub const VERSION: i64 = 1;

pub(crate) const RUN_COLUMNS: &[&str] = &[
    "parent_run_id TEXT",
    "run_attempt INTEGER",
    "stop_reason TEXT",
    "pid INTEGER",
    "host TEXT",
    // What the coordinator knew about itself when it started the run (#290, JSON, see
    // `run_owner::Identity`): which kernel and pid namespace it was in, when it started,
    // and the marker it holds. It lets a reader tell a dead process from a live one
    // where pid and host cannot, in a container. NULL on rows from older versions.
    "owner TEXT",
    // The canonical resolved job ids of a run (`RunReport.job`), set when it starts and again
    // with its outcome. How a notification integration finds the job's previous run, and how
    // `barca serve` sees which nodes a running CLI run covers (#479). NULL on rows from older
    // versions and on runs recorded before they started.
    "job TEXT",
    // What started the run (`manual`, `api`, `schedule`, `client`), and for a scheduled run
    // the tick and the schedule (#393). NULL on rows from older versions.
    "triggered_by TEXT",
    "scheduled_at TEXT",
    "schedule_id TEXT",
    // A run `barca serve` started: its full result, so `GET /runs/{id}` answers after a
    // restart (#393). NULL for every other run.
    "outcome_json TEXT",
    // The original request scope, retained after the durable queue entry is removed.
    "scope_json TEXT",
    // On a server: the run id a laptop gave the run it posted to the ledger
    // (`triggered_by: client`, RFC-0007 section 4.1). A repeated post of the same run is
    // recognised by it. NULL for every other run.
    "client_run_id TEXT",
    // `datadog` when the run sent a Datadog trace per step (`BARCA_TELEMETRY=datadog`): the
    // step trace ids are derived from the run and step (`telemetry::datadog::step_trace_ref`),
    // so this is all a reader needs to link a step to its trace. NULL otherwise and on rows
    // from older versions.
    "trace TEXT",
    // Who asked for a run the server started (`token:<name>` of the request's project token)
    // and the free-text reason the request gave (#925). NULL otherwise and on older rows.
    "principal TEXT",
    "trigger_reason TEXT",
    // Why the run executed what it did, by reason (`barca_model::run_explain::PlanReasons`,
    // JSON): written as each phase is decided and with the outcome (#925). NULL for a run that
    // executed nothing and on older rows.
    "plan_reasons TEXT",
    "worker_failures TEXT",
    // Why a cancelled run was cancelled (`barca_model::run_explain::Cancellation`, JSON; #925).
    // NULL otherwise and on older rows.
    "cancellation TEXT",
    // Which stored result each step and partition key of a successful run resolved to (#1387):
    // the highest `materializations.id` when the run opened, and the digest of its row in
    // `resolution_sets` (`crate::db::resolutions`). NULL on a run that did not succeed, a run
    // decided against a server's ledger, rows from older versions and runs whose record the
    // metadata trim cleared.
    "resolved_from INTEGER",
    "resolution_set TEXT",
    // Where the run wrote its `@sink`s when not at the declared paths (`--sinks`, #1389):
    // `off` or `local:<absolute dir>`. NULL for a run that wrote them as declared and on
    // older rows.
    "sinks_mode TEXT",
];

/// A schedule held back by `POST /schedule/{id}/pause` (#435): since when and until when
/// (unix seconds; `paused_until` NULL means until it is resumed). NULL when not paused.
pub(crate) const SCHEDULE_STATE_COLUMNS: &[&str] = &["paused_at INTEGER", "paused_until INTEGER"];

/// Which stream a recorded line came from (`stdout` / `stderr`) and when it arrived (RFC 3339,
/// UTC, milliseconds). NULL on lines recorded by older versions: stdout, time unknown.
pub(crate) const LOG_COLUMNS: &[&str] = &["stream TEXT", "ts TEXT"];

pub(crate) const MATERIALIZATION_COLUMNS: &[&str] = &[
    // A refresh superseded this cache result; explicit history and pins still retain it.
    "refresh_invalidated_by TEXT",
    "skip_reason TEXT",
    "artifact_path TEXT",
    "artifact_format TEXT",
    "artifact_size_bytes INTEGER",
    "elapsed_seconds REAL",
    "error_message TEXT",
    "error_traceback TEXT",
    "attempts INTEGER DEFAULT 1",
    "sinks_json TEXT",
    "cpu_seconds REAL",
    "max_rss_bytes INTEGER",
    // Content hash of a sensor's output (#183): folded into its consumers' run hashes, and
    // what `--dry-run` / `barca status` assume the sensor returns next.
    "output_hash TEXT",
    // A sensor observation revision, independent of its artifact bytes.
    "observation_hash TEXT",
    // Whether this recompute differed from the last digest for the same node/run hash.
    "bytes_changed INTEGER DEFAULT 0",
    // The run that wrote the row (#214). Steps are recorded as they finish and again in the
    // end-of-run ledger (and its replay after a shared-state conflict); this is how the
    // later writes recognise what is already there. NULL on rows from older versions.
    "run_id TEXT",
    "error_type TEXT",
    // The cache size limit (RFC-0012). When this machine deleted the artifact file to stay under
    // `[cache] max_size` (NULL while the file is kept), and when a step, `barca get` or
    // `barca sql` last read the result. Both describe this machine's disk: they are machine-local
    // and no other machine's history is required to have them (not in `state_validate::STEP_COLUMNS`).
    "evicted_at TEXT",
    "last_read_at TEXT",
    // A short digest of each component of the run hash, as a JSON object (#558, 0.29.0): what
    // `barca status` and `--dry-run` compare to say what changed. Those of the definition are in
    // `definition_components`, named by the `@definition` key; rows from before 0.37.1 hold them
    // here. NULL on older rows, failed rows, rows a server's ledger received from a client and
    // rows `crate::metadata_size` trimmed.
    "components TEXT",
    // The batched call (RFC-0013, 0.32.0) that computed the key: the keys of one call share it.
    // NULL for a step that ran on its own.
    "batch_id TEXT",
    // Where a failed step failed (#664): `load_inputs`, `user_code`, `split_output`,
    // `write_output` or `sink` (`dispatch::ErrorPhase`). NULL on success rows, on failures its
    // worker did not report one for (it died) and on rows from older versions.
    "error_phase TEXT",
    // Rows of a successful tabular result, as its worker counted them (#925): an in-memory
    // frame's length or the row count in the written parquet file's footer. NULL when unknown
    // (not a frame, a CSV of a lazy frame or relation, a failed row, rows from older versions and
    // rows a server's ledger received from a client).
    "rows INTEGER",
    // Seconds the step spent writing its `@sink`s, all of them (#1004), after its own duration
    // (`elapsed_seconds`, which excludes them) was taken. NULL for a step without sinks, a failed
    // row and rows from older versions. Each sink's own time is `seconds` in `sinks_json`.
    "sink_seconds REAL",
];

/// Every table's columns added within format 1, by table. The one list that the pre-migration
/// check ([`crate::state_validate::Schema::columns_fit`]), [`additions_missing_in`] and the
/// additive migration all read, so a column added to one of the lists above is accepted as
/// missing, detected and added together (#629: `logs` was left out of the check, so a database
/// from before 0.29.2 was refused before its `stream` and `ts` columns could be added).
pub(crate) const ADDED_COLUMNS: &[(&str, &[&str])] = &[
    ("materializations", MATERIALIZATION_COLUMNS),
    ("runs", RUN_COLUMNS),
    ("schedule_state", SCHEDULE_STATE_COLUMNS),
    ("logs", LOG_COLUMNS),
    ("schedule_ticks", &["skipped INTEGER"]),
    ("cost_estimates", COST_ESTIMATE_COLUMNS),
    ("pending_uploads", crate::pending_uploads::COLUMNS),
];

/// The memory estimate of a node (#1152): a recent peak in bytes and how many known peaks it
/// rests on. NULL on rows from older versions, which have no estimate.
pub(crate) const COST_ESTIMATE_COLUMNS: &[&str] =
    &["memory_bytes INTEGER", "memory_samples INTEGER"];

/// The columns of `table` added within format 1 (none for a table not in [`ADDED_COLUMNS`]).
pub(crate) fn added_columns(table: &str) -> &'static [&'static str] {
    ADDED_COLUMNS
        .iter()
        .find(|(name, _)| *name == table)
        .map_or(&[], |(_, columns)| columns)
}

/// Columns of `materializations` that describe this machine's disk, not the result: shared
/// history is not required to have them, so `state_validate::STEP_COLUMNS` leaves them out.
#[cfg(test)]
pub(crate) const LOCAL_MATERIALIZATION_COLUMNS: &[&str] = &["evicted_at", "last_read_at"];

/// Indexes added after version 1 was introduced; created with the additive columns.
pub(crate) const INDEXES: &[&str] = &[
    // Status reads one observation per sensor key, independent of its history length.
    "CREATE INDEX IF NOT EXISTS idx_mat_output_latest ON materializations(node_id, id DESC) WHERE status = 'success' AND output_hash IS NOT NULL",
    // A sensor reads only its latest successful observation, across definition changes.
    "CREATE INDEX IF NOT EXISTS idx_mat_node_latest ON materializations(node_id, id DESC) WHERE status = 'success' AND artifact_path IS NOT NULL",
    // Eviction and `last_read_at` address results by artifact path.
    "CREATE INDEX IF NOT EXISTS idx_mat_path ON materializations(artifact_path)",
    // A notification integration finds a job's previous finished run through this index.
    "CREATE INDEX IF NOT EXISTS idx_runs_parent ON runs(parent_run_id, run_attempt)",
    "CREATE INDEX IF NOT EXISTS idx_runs_job ON runs(job, id)",
    // `barca status` finds a node's last change in bytes for the same run hash through this
    // index: only the rows whose bytes changed are in it, so it costs nothing to keep.
    "CREATE INDEX IF NOT EXISTS idx_mat_changed ON materializations(node_id) WHERE bytes_changed = 1",
    // `barca history` sums a run's attempts from `idx_mat_run`'s row count and the rows in
    // this index, the few whose attempts are not 1, instead of reading every row of the run.
    "CREATE INDEX IF NOT EXISTS idx_mat_attempts ON materializations(run_id, attempts) WHERE attempts IS NULL OR attempts != 1",
    // Every dry run asks which results the cache size limit deleted: the rows in this index,
    // not a scan of the table.
    "CREATE INDEX IF NOT EXISTS idx_mat_evicted ON materializations(artifact_path) WHERE evicted_at IS NOT NULL",
    // A run's first failed step, which `GET /runs` and `barca history` show for every run
    // listed: the rows in this index, not every row of the run (115k for a run of a 115k-key
    // node, read again on each poll of the runs list).
    "CREATE INDEX IF NOT EXISTS idx_mat_failed ON materializations(run_id, id) WHERE status = 'failed'",
    // One node's rows in one run, which `GET /state` totals for every node's newest run: a
    // seek to the node's rows, not every row of the run (95k rows across 295 nodes for one
    // run of a real project, read once per node on each poll).
    "CREATE INDEX IF NOT EXISTS idx_mat_run_node ON materializations(run_id, node_id)",
    // The successful results that wrote no rows (#925): `barca status` counts a partitioned
    // node's keys whose latest result is empty from these, a probe each, not every key's rows.
    "CREATE INDEX IF NOT EXISTS idx_mat_empty ON materializations(node_id, id) WHERE rows = 0 AND status = 'success'",
    // A schedule's newest runs (`db::scheduled_runs`): where it stands is read on every poll
    // of `GET /state` and `GET /schedule`, a seek per schedule. Only scheduled runs are in it.
    "CREATE INDEX IF NOT EXISTS idx_runs_schedule ON runs(schedule_id, id) WHERE schedule_id IS NOT NULL",
    // The activity of the Runs page and `barca history --activity` (`db::run_activity`, #991):
    // the runs started in the last 24 hours by hour, status and trigger, read on every poll of
    // `GET /runs`. The index holds the three columns, so the count is a range of it and never
    // the runs table, whatever the history's length.
    "CREATE INDEX IF NOT EXISTS idx_runs_started ON runs(started_at, triggered_by, status)",
    // The run list without the schedule's runs (`GET /runs?triggered_by=`, #991): the newest
    // manual and API runs among tens of thousands of scheduled ones, and their count.
    "CREATE INDEX IF NOT EXISTS idx_runs_trigger ON runs(triggered_by, id)",
    // A text search of the run list (`GET /runs?search=`, `barca history --search`, #969): the
    // three columns it reads, so the scan of every run is of this index and never of the
    // table, whose rows hold each run's stored outcome.
    "CREATE INDEX IF NOT EXISTS idx_runs_search ON runs(target, job, run_id)",
    // The rows `idx_mat_node_latest` leaves out: failures, and successes without an artifact
    // path. With it a node's newest row and newest success are a few seeks, not its history
    // (`db::step_histories`, at every phase boundary of a run, #1009). A healthy history has
    // few such rows, so it costs little to keep.
    "CREATE INDEX IF NOT EXISTS idx_mat_node_rest ON materializations(node_id, id) WHERE status != 'success' OR artifact_path IS NULL",
    // The run a client's post was recorded as (`db::runs::posted_run_id`, every
    // `POST /ledger/runs`, #1357): a seek, not a scan of the runs. Only posted runs are in it.
    "CREATE INDEX IF NOT EXISTS idx_runs_client ON runs(client_run_id) WHERE client_run_id IS NOT NULL",
];

/// Derived per-node freshness witnesses (`barca_service::incremental`); never a second ledger.
pub(crate) const FRESHNESS_PROOFS: &str = "CREATE TABLE IF NOT EXISTS freshness_proofs (id TEXT PRIMARY KEY, generation INTEGER NOT NULL, snapshot TEXT NOT NULL)";

/// The run queue of `barca serve` (`barca_service::run_queue`).
pub const RUN_QUEUE: &str = "CREATE TABLE IF NOT EXISTS run_queue (
    run_id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued',
    spec TEXT NOT NULL,
    queued_at TEXT NOT NULL
)";

/// Settings `barca serve` keeps across restarts (`barca_service::run_queue`).
pub const SERVER_STATE: &str = "CREATE TABLE IF NOT EXISTS server_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
)";

/// Tables added after version 1 was introduced: (name, its `CREATE TABLE IF NOT EXISTS`).
/// Created by `init_db`, and by the additive migration in a version-1 database that lacks one.
pub(crate) const ADDED_TABLES: &[(&str, &str)] = &[
    (
        "metadata_info",
        "CREATE TABLE IF NOT EXISTS metadata_info (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    ),
    // Derived per-node freshness witnesses; never a second ledger.
    ("freshness_proofs", FRESHNESS_PROOFS),
    // Results whose upload failed after their step succeeded (#390).
    ("pending_uploads", crate::pending_uploads::CREATE),
    // The last post a notification integration (Slack) made about a job, so a job that keeps
    // failing is announced once and reminded once a day, across processes and restarts.
    // `message_ref` is reserved for an integration whose posts have ids (empty for a webhook).
    (
        "notifications",
        "CREATE TABLE IF NOT EXISTS notifications (
            job TEXT NOT NULL,
            integration TEXT NOT NULL,
            posted_at TEXT NOT NULL,
            state TEXT NOT NULL,
            message_ref TEXT,
            PRIMARY KEY (job, integration)
        )",
    ),
    // Consecutive failed ticks per scheduled node (RFC-0008 rule 9): how many, which nodes
    // failed in the last one, and the highest materialization id when it was counted. A
    // success recorded after `mark` for one of those nodes, for one of their direct inputs or
    // for the scheduled node itself (an explicit request, or an input change) resets it.
    (
        "schedule_failures",
        "CREATE TABLE IF NOT EXISTS schedule_failures (
            node_id TEXT PRIMARY KEY,
            failures INTEGER NOT NULL,
            failed_nodes TEXT NOT NULL,
            mark INTEGER NOT NULL
        )",
    ),
    // The run queue of `barca serve` (0.29.4): every run it accepted and has not finished, in
    // order, with the request that describes it, so a restart resumes them.
    ("run_queue", RUN_QUEUE),
    // Settings `barca serve` keeps across restarts: whether its run queue is paused.
    ("server_state", SERVER_STATE),
    // The run hash each `@sink` of a step last published (#662, 0.34.0), so a cache hit
    // under another run hash republishes its sinks from the cached artifact.
    ("sink_publications", crate::sink_publications::CREATE),
    // Assets held at an earlier materialization (`barca pin`, 0.41.0).
    ("asset_pins", crate::db::pins::CREATE),
    // Materializations an operator uploaded to pin an asset to (`barca pin --from-file`).
    ("asset_uploads", crate::db::pins::CREATE_UPLOADS),
    // The nodes an operator paused (`barca pause`): scheduled ticks do not compute them.
    ("asset_pauses", crate::db::CREATE_ASSET_PAUSES),
    // What each due tick of a schedule decided and how its run ended (#960); bounded by its
    // writers, written only by the scheduler of `barca serve`.
    ("schedule_ticks", crate::db::CREATE_SCHEDULE_TICKS),
    // The component digests of a definition, once: the rows of its keys name it (`barca_service::changes`).
    (
        "definition_components",
        "CREATE TABLE IF NOT EXISTS definition_components (
            definition_hash TEXT PRIMARY KEY,
            components TEXT NOT NULL
        )",
    ),
    // Where this machine keeps the packed local copy of a result recorded in an artifact store
    // (0.60.0, `crate::db::mirror_packs`).
    ("mirror_packs", crate::db::mirror_packs::CREATE),
    // On a server: the recorded requests of a run a client is still posting in parts (#1357,
    // `crate::db::ledger_parts`).
    ("ledger_parts", crate::db::ledger_parts::CREATE),
    // What a run resolved its steps to beyond "the newest result when it opened", once per
    // distinct content (#1387, `crate::db::resolutions`); the keys a node had, once per
    // distinct list; and the newest result of a step the metadata trim deleted, so a reader
    // never takes an older row for it.
    ("resolution_sets", crate::db::resolutions::CREATE_SETS),
    ("key_sets", crate::db::resolutions::CREATE_KEY_SETS),
    ("trimmed_results", crate::db::resolutions::CREATE_TRIMMED),
    // On a server: the step ids a refresh on another machine named and has not posted yet
    // (#1381, `crate::db::ledger_refreshes`).
    ("ledger_refreshes", crate::db::ledger_refreshes::CREATE),
];

/// Create every table of [`ADDED_TABLES`] that is missing.
pub(crate) async fn add_tables(conn: &Connection) -> Result<(), BarcaError> {
    for (name, create) in ADDED_TABLES {
        conn.execute(create, ())
            .await
            .map_err(|e| BarcaError::Db(format!("failed to create the {name} table: {e}")))?;
    }
    Ok(())
}

/// Read SQLite's built-in format marker without mutating the database. Operational
/// failures stay separate from an unsupported version.
pub async fn read_version(conn: &Connection) -> Result<i64, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read metadata schema version: {e}"));
    let mut rows = conn
        .query("PRAGMA user_version", ())
        .await
        .map_err(failed)?;
    let version = rows
        .next()
        .await
        .map_err(failed)?
        .ok_or_else(|| BarcaError::Db("metadata schema version was not returned".into()))?
        .get::<i64>(0)
        .map_err(failed)?;
    while rows.next().await.map_err(failed)?.is_some() {}
    Ok(version)
}

pub(crate) fn compatible_version(version: i64) -> Result<i64, String> {
    if matches!(version, 0 | VERSION) {
        Ok(version)
    } else {
        Err(format!(
            "metadata schema version {version} is not supported by barca {} \
             (supports version {VERSION} and legacy version 0); use a compatible Barca \
             release. The database was not migrated or reset",
            env!("CARGO_PKG_VERSION")
        ))
    }
}

/// The format version, or [`BarcaError::MetadataUnusable`] (naming no path) for one this
/// release cannot read.
pub(crate) async fn check(conn: &Connection) -> Result<i64, BarcaError> {
    let version = compatible_version(read_version(conn).await?).map_err(crate::db::unusable)?;
    super::writer::warn(conn).await?;
    Ok(version)
}

/// Whether a version-1 database lacks an additive column, table or index of this release, so that
/// [`crate::db::init_schema`] adds them (in one transaction) before using it. Read-only.
#[doc(hidden)]
pub async fn additions_missing(conn: &Connection) -> Result<bool, BarcaError> {
    Ok(additions_missing_in(
        &crate::state_validate::Schema::read(conn).await?,
    ))
}

/// [`additions_missing`], judged from a schema already read.
pub(crate) fn additions_missing_in(schema: &crate::state_validate::Schema) -> bool {
    for (table, definitions) in ADDED_COLUMNS {
        let missing = definitions.iter().any(|definition| {
            let name = definition.split_whitespace().next().unwrap_or_default();
            !schema.columns(table).any(|column| column == name)
        });
        if missing {
            return true;
        }
    }
    let tables = ADDED_TABLES.iter().map(|(name, _)| ("table", *name));
    let indexes = INDEXES.iter().map(|index| {
        let name = index
            .split_whitespace()
            .nth(5)
            .expect("CREATE INDEX IF NOT EXISTS <name> ...");
        ("index", name)
    });
    tables
        .chain(indexes)
        .any(|(kind, name)| !schema.has(kind, name))
}

/// Apply only missing additive columns. Existing columns are not a reason to swallow errors.
pub(crate) async fn add_columns(
    conn: &Connection,
    table: &str,
    definitions: &[&str],
) -> Result<(), BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to migrate `{table}`: {e}"));
    let mut rows = conn
        .query(&format!("PRAGMA table_info({table})"), ())
        .await
        .map_err(failed)?;
    let mut columns = Vec::new();
    while let Some(row) = rows.next().await.map_err(failed)? {
        columns.push(row.get::<String>(1).map_err(failed)?);
    }
    drop(rows);
    for definition in definitions {
        let name = definition
            .split_whitespace()
            .next()
            .expect("static column definition");
        if !columns.iter().any(|column| column == name) {
            conn.execute(&format!("ALTER TABLE {table} ADD COLUMN {definition}"), ())
                .await
                .map_err(failed)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
