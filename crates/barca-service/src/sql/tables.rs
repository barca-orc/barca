//! barca's own records as tables in the `barca` schema of `barca sql`: `barca.runs` (the runs
//! of `barca history --json`), `barca.materializations` (one row per step result),
//! `barca.nodes` (`barca status --json`, one row per node, flattened), `barca.schedules` (one
//! row per scheduled node: the `schedule` block of its status), `barca.ticks` (one row per
//! recorded tick, `schedule_ticks`), `barca.queue` (one row per run in a server's run
//! queue, `GET /queue`) and `barca.resolutions` (one row per step and partition key of the
//! runs the query names: the `key` lines of `barca history RUN_ID --keys --json`). Every row
//! is built here from the values the JSON surfaces print;
//! nothing is derived a second time.
//!
//! A table is loaded only when the query names it (its name as a word, as for remote views);
//! the others are typed placeholders, so `show tables` and `describe` see them, and reading one
//! is an error that says so. On this machine every row is loaded; from a server at most
//! [`SERVER_ROWS`] of each (newest first), with a note when there are more.
//!
//! `barca.resolutions` is the exception ([`resolutions`]): its rows are runs times keys, so
//! it holds only the runs whose ids the query writes as strings, its rows go to the helper in
//! a file, never through this process's memory as a list, and a server does not serve it.

use crate::BarcaError;
use crate::config::ResolvedConfig;
use crate::dag::Dag;
use crate::db::{RunRecord, StepRow, TickRecord};
use crate::results::SqlResolutionNote;
use crate::schedule::Zone;
use crate::status::NodeStatus;
use crate::time::rfc3339_secs;
use serde::Serialize;
use serde_json::{Value, json};
use std::path::Path;

/// The schema barca's tables live in, apart from the views.
pub const SCHEMA: &str = "barca";

/// Most rows of one table `barca sql` reads from a server.
pub const SERVER_ROWS: usize = 10_000;

pub const RUNS: &str = "runs";
pub const MATERIALIZATIONS: &str = "materializations";
pub const NODES: &str = "nodes";
pub const SCHEDULES: &str = "schedules";
pub const TICKS: &str = "ticks";
pub const QUEUE: &str = "queue";
pub const RESOLUTIONS: &str = "resolutions";

/// Every table of the `barca` schema, by name.
pub const NAMES: &[&str] = &[
    RUNS,
    MATERIALIZATIONS,
    NODES,
    SCHEDULES,
    TICKS,
    QUEUE,
    RESOLUTIONS,
];

/// One of barca's tables, as the SQL helper loads it.
#[derive(Debug, Clone, Serialize)]
pub struct Table {
    pub schema: &'static str,
    pub name: &'static str,
    /// (column, DuckDB type), in order.
    pub columns: &'static [(&'static str, &'static str)],
    /// `None`: not named by the query, a placeholder.
    pub rows: Option<Vec<Value>>,
    /// A note for stderr when the query names it (rows left out).
    #[serde(skip)]
    pub note: Option<String>,
    /// The rows as a file of JSON lines, in place of `rows` (which is then `None`): the
    /// helper reads it into the table, and it is deleted with the last copy of this table.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_file: Option<RowsFile>,
    /// What reading the placeholder says, in place of "was not loaded for this query".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unloaded: Option<String>,
    /// Of `barca.resolutions`: the runs it was loaded for.
    #[serde(skip)]
    pub runs: Vec<SqlResolutionNote>,
}

/// A table's rows in a temporary file, one JSON object per line.
#[derive(Debug, Clone)]
pub struct RowsFile(std::sync::Arc<tempfile::TempPath>);

impl Serialize for RowsFile {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0.display())
    }
}

const V: &str = "VARCHAR";
const I: &str = "BIGINT";
const F: &str = "DOUBLE";
const B: &str = "BOOLEAN";
const L: &str = "VARCHAR[]";

/// `barca history --json`'s run keys.
pub const RUN_COLUMNS: &[(&str, &str)] = &[
    ("run_id", V),
    ("command", V),
    ("files", L),
    ("target", V),
    ("job", V),
    ("status", V),
    ("steps_total", I),
    ("steps_executed", I),
    ("steps_cached", I),
    ("attempts", I),
    ("started_at", V),
    ("finished_at", V),
    ("elapsed_seconds", F),
    ("triggered_by", V),
    ("scheduled_at", V),
    ("schedule_id", V),
    ("client_run_id", V),
    ("failure", "STRUCT(node VARCHAR, error VARCHAR)"),
    ("failed_node", V),
    ("error", V),
    ("principal", V),
    ("trigger_reason", V),
    (
        "cancellation",
        "STRUCT(\"by\" VARCHAR, principal VARCHAR, started BOOLEAN, waiting_behind VARCHAR[], same_as VARCHAR)",
    ),
    // Null for a run that wrote its sinks as declared (#1389).
    ("sinks_mode", "STRUCT(mode VARCHAR, dir VARCHAR)"),
];

/// [`StepRow`]'s keys.
pub const MATERIALIZATION_COLUMNS: &[(&str, &str)] = &[
    ("node_id", V),
    ("partition", V),
    ("run_id", V),
    ("run_hash", V),
    ("status", V),
    ("created_at", V),
    ("elapsed_seconds", F),
    ("cpu_seconds", F),
    ("max_rss_bytes", I),
    ("attempts", I),
    ("format", V),
    ("size_bytes", I),
    ("artifact", V),
    ("content_hash", V),
    ("error_type", V),
    ("error_message", V),
    ("rows", I),
];

/// `barca status --json`'s node, flattened: `cache.*` without the prefix, `partitions.*` and
/// `last_materialization.*` as `partitions_*` and `last_*`.
pub const NODE_COLUMNS: &[(&str, &str)] = &[
    ("id", V),
    ("name", V),
    ("kind", V),
    ("partitioned", B),
    ("inputs", L),
    ("env", L),
    ("state", V),
    ("reason", V),
    ("detail", V),
    ("health", V),
    ("health_reason", V),
    ("signals", L),
    ("measured", B),
    ("cause", V),
    ("root_id", V),
    ("root_kind", V),
    ("root_node", V),
    ("gap_seconds", I),
    ("last_check_at", V),
    ("last_check_outcome", V),
    ("refresh_schedule", V),
    ("next_tick", V),
    ("missed_ticks", I),
    ("stale_since", V),
    ("expected_fresh_at", V),
    ("recheck_at", V),
    ("no_estimate", V),
    ("run_hash", V),
    ("artifact", V),
    ("local", B),
    ("partitions_total", I),
    ("partitions_cached", I),
    ("partitions_missing", I),
    ("partitions_empty", I),
    ("last_status", V),
    ("last_created_at", V),
    ("last_elapsed_seconds", F),
    ("last_run_hash", V),
    ("last_artifact", V),
    ("last_format", V),
    ("last_size_bytes", I),
    ("last_rows", I),
    ("last_content_hash", V),
    ("last_error", V),
];

/// A scheduled node's `schedule` block (`barca status --json`, `GET /nodes`) with the node's
/// `id`, `name` and `kind`, how far apart its slots are and the targets of one tick.
pub const SCHEDULE_COLUMNS: &[(&str, &str)] = &[
    ("id", V),
    ("name", V),
    ("kind", V),
    ("cron", V),
    ("interval_seconds", I),
    ("targets", L),
    ("next_fire", V),
    ("last_fired", V),
    ("last_status", V),
    ("last_run_id", V),
    ("state", V),
    ("state_detail", V),
    ("late", B),
    ("late_since", V),
    ("paused", B),
    ("paused_until", V),
    ("failing", B),
    ("failures", I),
    ("max_failures", I),
    ("skip_reason", V),
    ("live", B),
    ("typical_queue_wait_seconds", I),
    ("typical_run_seconds", I),
    ("queue_bound", B),
];

/// A recorded tick ([`TickRecord`]): its times as RFC 3339 UTC (the run's with
/// milliseconds), its counts as columns.
pub const TICK_COLUMNS: &[(&str, &str)] = &[
    ("schedule_id", V),
    ("scheduled_at", V),
    ("action", V),
    ("skipped_for", V),
    ("run_id", V),
    ("run_status", V),
    ("started_at", V),
    ("finished_at", V),
    ("queue_wait_seconds", F),
    ("rebuilt", I),
    ("up_to_date", I),
    ("failed", I),
    ("not_reached", I),
    ("targets", "STRUCT(node VARCHAR, outcome VARCHAR)[]"),
];

/// The columns of `barca.queue` ([`queue`]).
pub const QUEUE_COLUMNS: &[(&str, &str)] = &[
    ("run_id", V),
    ("position", I),
    ("state", V),
    ("queued_at", V),
    ("started_at", V),
    ("estimated_start_at", V),
    ("wait_seconds", I),
    ("command", V),
    ("target", V),
    ("triggered_by", V),
    ("schedule_id", V),
    ("scheduled_at", V),
];

/// A row of `barca.resolutions`: the run's id, then the keys of a `key` line of
/// `barca history RUN_ID --keys --json` (without its `type`).
pub const RESOLUTION_COLUMNS: &[(&str, &str)] = &[
    ("run_id", V),
    ("node_id", V),
    ("node", V),
    ("partition", V),
    ("status", V),
    ("run_hash", V),
    ("artifact", V),
    ("format", V),
    ("size_bytes", I),
    ("content_hash", V),
    ("computed_by", V),
    ("computed_at", V),
    ("exact", B),
];

/// A table of the `barca` schema over rows already in its columns' shape (`None`: a
/// placeholder): what a server's `POST /sql/query` answered for `select * from barca.<name>`.
pub fn table(
    name: &'static str,
    columns: &'static [(&'static str, &'static str)],
    rows: Option<Vec<Value>>,
) -> Table {
    Table {
        schema: SCHEMA,
        name,
        columns,
        rows,
        note: None,
        rows_file: None,
        unloaded: None,
        runs: Vec::new(),
    }
}

fn values<T: Serialize>(rows: &[T]) -> Vec<Value> {
    rows.iter()
        .map(|r| serde_json::to_value(r).unwrap_or(Value::Null))
        .collect()
}

pub fn runs(rows: Option<&[RunRecord]>) -> Table {
    table(
        RUNS,
        RUN_COLUMNS,
        rows.map(|rows| rows.iter().map(crate::report::history_json).collect()),
    )
}

pub fn materializations(rows: Option<&[StepRow]>) -> Table {
    table(MATERIALIZATIONS, MATERIALIZATION_COLUMNS, rows.map(values))
}

pub fn nodes(rows: Option<&[NodeStatus]>) -> Table {
    table(
        NODES,
        NODE_COLUMNS,
        rows.map(|nodes| nodes.iter().map(node_row).collect()),
    )
}

fn node_row(n: &NodeStatus) -> Value {
    let p = n.partitions.as_ref();
    let m = n.last_materialization.as_ref();
    let mut row = json!({
        "id": n.id,
        "name": n.name,
        "kind": n.kind,
        "partitioned": n.partitioned,
        "inputs": n.inputs,
        "env": n.env,
        "state": n.cache.state,
        "reason": n.cache.reason,
        "detail": n.cache.detail,
        "health": n.health,
        "health_reason": n.health_reason,
        "signals": n.signals.iter().map(|s| s.kind()).collect::<Vec<_>>(),
        "measured": n.measured,
        "last_check_at": n.last_check.as_ref().map(|c| &c.at),
        "last_check_outcome": n.last_check.as_ref().map(|c| c.outcome),
        "refresh_schedule": n.refresh_path.as_ref().map(|p| &p.schedule),
        "next_tick": n.refresh_path.as_ref().and_then(|p| p.next_tick.as_ref()),
        "missed_ticks": n.refresh_path.as_ref().map(|p| p.missed_ticks),
        "stale_since": n.stale_since,
        "expected_fresh_at": n.expected_fresh_at,
        "recheck_at": n.recheck_at,
        "no_estimate": n.no_estimate.map(crate::health::NoEstimate::as_str),
        "run_hash": n.cache.run_hash,
        "artifact": n.cache.artifact,
        "local": n.local,
        "partitions_total": p.map(|p| p.total),
        "partitions_cached": p.map(|p| p.cached),
        "partitions_missing": p.map(|p| p.missing),
        "partitions_empty": p.map(|p| p.empty),
        "last_status": m.map(|m| &m.status),
        "last_created_at": m.map(|m| &m.created_at),
        "last_elapsed_seconds": m.and_then(|m| m.elapsed_seconds),
        "last_run_hash": m.and_then(|m| m.run_hash.as_ref()),
        "last_artifact": m.and_then(|m| m.artifact.as_ref()),
        "last_format": m.and_then(|m| m.format.as_ref()),
        "last_size_bytes": m.and_then(|m| m.size_bytes),
        "last_rows": m.and_then(|m| m.rows),
        "last_content_hash": m.and_then(|m| m.content_hash.as_ref()),
        "last_error": m.and_then(|m| m.error.as_ref()),
    });
    // Beside the macro: one more key in it passes its recursion limit.
    let cause = json!({
        "cause": n.cause,
        "root_id": n.root.as_ref().map(|r| &r.id),
        "root_kind": n.root.as_ref().map(|r| r.kind),
        "root_node": n.root.as_ref().map(|r| &r.node),
        "gap_seconds": n.gap_seconds,
    });
    if let (Value::Object(row), Value::Object(cause)) = (&mut row, cause) {
        row.extend(cause);
    }
    row
}

/// `barca.schedules`: one row per scheduled node of `nodes` (the ones with a `schedule`
/// block), in their order.
pub fn schedules(rows: Option<Vec<Value>>) -> Table {
    table(SCHEDULES, SCHEDULE_COLUMNS, rows)
}

/// The rows of [`schedules`]: each scheduled node's `schedule` block as status attached it
/// (this machine's records, or a server's scheduler), with the targets of one tick
/// (`targets`: the scheduler's own list for the scheduled node's id) and the distance between
/// its slots as of `now` ([`crate::schedule_standing::interval_seconds`]).
pub fn schedule_rows(
    nodes: &[NodeStatus],
    targets: impl Fn(&str) -> Vec<String>,
    zone: &Zone,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<Value> {
    nodes
        .iter()
        .filter_map(|n| {
            let s = n.schedule.as_ref()?;
            let interval = crate::CronExpr::parse(&s.cron)
                .ok()
                .and_then(|cron| crate::schedule_standing::interval_seconds(&cron, zone, now));
            let mut row = serde_json::to_value(s).unwrap_or(Value::Null);
            let more = json!({
                "id": n.id,
                "name": n.name,
                "kind": n.kind,
                "interval_seconds": interval,
                "targets": targets(&n.id),
            });
            if let (Value::Object(row), Value::Object(more)) = (&mut row, more) {
                row.extend(more);
            }
            Some(row)
        })
        .collect()
}

/// The targets of one tick of `schedule`, read off the walk kept per graph
/// ([`crate::refresh_path::Paths`], the scheduler's own): the scheduled node, then every other
/// node of `nodes` its ticks have as a target, in their (dependency) order.
pub fn targets_in(
    nodes: &[NodeStatus],
    paths: &crate::refresh_path::Paths,
    schedule: &str,
) -> Vec<String> {
    std::iter::once(schedule.to_string())
        .chain(
            nodes
                .iter()
                .filter(|n| {
                    n.id != schedule && paths.schedules(&n.id).iter().any(|s| s == schedule)
                })
                .map(|n| n.id.clone()),
        )
        .collect()
}

/// `barca.ticks`: one row per recorded tick.
pub fn ticks(rows: Option<&[TickRecord]>) -> Table {
    table(
        TICKS,
        TICK_COLUMNS,
        rows.map(|ticks| ticks.iter().map(tick_row).collect()),
    )
}

fn tick_row(t: &TickRecord) -> Value {
    // The run's times to the millisecond, as a served run's are; the slot is whole seconds.
    let at = |secs: Option<f64>| secs.map(crate::time::rfc3339_millis);
    json!({
        "schedule_id": t.schedule_id,
        "scheduled_at": rfc3339_secs(t.scheduled_at),
        "action": t.action,
        "skipped_for": t.skipped_for,
        "run_id": t.run_id,
        "run_status": t.run_status,
        "started_at": at(t.started_at),
        "finished_at": at(t.finished_at),
        "queue_wait_seconds": t.queue_wait_seconds,
        "rebuilt": t.counts.map(|c| c.rebuilt),
        "up_to_date": t.counts.map(|c| c.up_to_date),
        "failed": t.counts.map(|c| c.failed),
        "not_reached": t.counts.map(|c| c.not_reached),
        "targets": t.targets.as_ref().map(|targets| {
            targets
                .iter()
                .map(|(node, outcome)| json!({"node": node, "outcome": outcome}))
                .collect::<Vec<_>>()
        }),
    })
}

/// `barca.queue`: one row per run in a server's run queue, started runs first, then the
/// waiting ones in order. A row is an entry of `GET /queue` in the table's columns
/// (`served::QueueEntry::table_row`).
pub fn queue(rows: Option<Vec<Value>>) -> Table {
    table(QUEUE, QUEUE_COLUMNS, rows)
}

/// What stderr says when a query names `barca.queue` on a machine without a server.
pub const NO_QUEUE_HERE: &str = "barca.queue is empty: the run queue is a server's, and no \
     server answered this query (`--server <url>` reads one's)";

/// What a query over `barca.resolutions` that names no run is told.
pub const NO_RUN_NAMED: &str = "barca.resolutions holds the runs the query names and this \
     query names none: write each run's id as a string, as in `where run_id in ('<run id>', \
     '<run id>')` (`barca history --json` lists run ids; `barca docs sql`, \"Which result a \
     run read\")";

/// What reading `barca.resolutions` says with a server.
pub const RESOLUTIONS_HERE: &str = "barca.resolutions is read from this machine's metadata \
     database, and this query reads a server's records: query the runs of this machine with \
     `barca sql --local` (`barca docs sql`, \"Which result a run read\")";

/// Whether the query names `barca.resolutions`: `resolutions` as a word after `barca.`, in
/// any case, with or without quotes. Unlike the other tables it is not told by its bare name:
/// a query over a node named `resolutions` does not read it, and reading it has a cost and a
/// rule (a run named) the others do not have.
pub fn names_resolutions(query: &str) -> bool {
    let lower = query.to_lowercase().replace('"', "");
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    lower.match_indices(RESOLUTIONS).any(|(at, _)| {
        let after = lower[at + RESOLUTIONS.len()..].chars().next();
        let Some(schema) = lower[..at].trim_end().strip_suffix('.') else {
            return false;
        };
        let schema = schema.trim_end();
        let before = schema.strip_suffix(SCHEMA);
        !after.is_some_and(word)
            && before.is_some_and(|rest| !rest.chars().next_back().is_some_and(word))
    })
}

/// Whether `query` is one `describe` of `barca.resolutions` and nothing else: the columns,
/// which no run has to be named for.
fn describes_resolutions(query: &str) -> bool {
    let lower = query.to_lowercase().replace('"', "");
    let mut words = lower.trim().trim_end_matches(';').split_whitespace();
    matches!(words.next(), Some("describe" | "desc"))
        && words.collect::<String>() == format!("{SCHEMA}.{RESOLUTIONS}")
}

/// The strings `query` writes in single quotes (`''` is a quote within one), each once, in
/// their order: the candidates for the run ids of `barca.resolutions`. A quote inside a
/// quoted identifier (`"it's"`) opens no string. Strings no run id is (empty, long, with
/// white space) are left out.
pub fn strings(query: &str) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    let mut chars = query.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                for c in chars.by_ref() {
                    if c == '"' {
                        break;
                    }
                }
            }
            '\'' => {
                let mut text = String::new();
                while let Some(c) = chars.next() {
                    if c != '\'' {
                        text.push(c);
                    } else if chars.peek() == Some(&'\'') {
                        chars.next();
                        text.push('\'');
                    } else {
                        break;
                    }
                }
                let id =
                    !text.is_empty() && text.len() <= 128 && !text.chars().any(char::is_whitespace);
                if id && !found.contains(&text) {
                    found.push(text);
                }
            }
            _ => {}
        }
    }
    found
}

/// The most strings of a query asked whether they are run ids.
const MAX_RUN_STRINGS: usize = 256;

/// `barca.resolutions` for `query`: a placeholder unless the query names it; then the rows of
/// every run whose id the query writes as a string ([`strings`]), which are the `key` lines
/// of `barca history RUN_ID --keys --json` with the run's id. The query's own `where` then
/// reads them: this decides only which runs are in the table.
///
/// The rows are written to a file as they are read and never held: a run's rows are its
/// steps and partition keys, and a comparison reads two runs. A run that did not record what
/// its cached keys resolved to has no row, only its entry in [`Table::runs`]: the steps it
/// computed alone would read as the whole run.
///
/// A query that names the table and no run is a usage error here, before DuckDB sees it
/// ([`NO_RUN_NAMED`]). Not a placeholder that fails when read: DuckDB folds a filter over a
/// placeholder's constant columns (`where status = 'cached'`) to no rows without reading it,
/// and a comparison would get an empty answer in place of the error. The one query that gets
/// the placeholder is a `describe` of the table alone, which reads no row.
pub async fn resolutions(cfg: &ResolvedConfig, query: &str) -> Result<Table, BarcaError> {
    use crate::resolutions::Line;
    use std::io::Write;
    let mut table = table(RESOLUTIONS, RESOLUTION_COLUMNS, None);
    if !names_resolutions(query) {
        return Ok(table);
    }
    let none = |mut table: Table| {
        if !describes_resolutions(query) {
            return Err(BarcaError::Usage(NO_RUN_NAMED.to_string()));
        }
        table.unloaded = Some(NO_RUN_NAMED.to_string());
        Ok(table)
    };
    if !Path::new(&cfg.db_path).exists() {
        return none(table);
    }
    #[derive(Serialize)]
    struct Row<'a> {
        run_id: &'a str,
        #[serde(flatten)]
        key: &'a crate::resolutions::KeyLine,
    }
    let failed = |e: std::io::Error| BarcaError::Other(format!("barca.resolutions: {e}"));
    let file = tempfile::Builder::new()
        .prefix("barca-sql-")
        .suffix(".ndjson")
        .tempfile()
        .map_err(failed)?;
    let mut out = std::io::BufWriter::new(file);
    let mut written = Ok(());
    for run_id in strings(query).into_iter().take(MAX_RUN_STRINGS) {
        let mut note = SqlResolutionNote {
            run_id: run_id.clone(),
            status: String::new(),
            recorded: false,
            reason: None,
            rows: 0,
            unknown_keys: 0,
            inexact_keys: 0,
        };
        let found =
            crate::resolutions::visit_recorded(&cfg.db_path, &run_id, None, |line| match line {
                Line::Run(run) => {
                    note.status = run.status;
                    note.recorded = run.recorded;
                    note.reason = run.reason.map(str::to_owned);
                }
                Line::Key(key) if note.recorded && written.is_ok() => {
                    note.rows += 1;
                    note.unknown_keys += u64::from(key.status == "unknown");
                    note.inexact_keys += u64::from(!key.exact);
                    let row = Row {
                        run_id: &run_id,
                        key: &key,
                    };
                    written = serde_json::to_writer(&mut out, &row)
                        .map_err(std::io::Error::from)
                        .and_then(|()| out.write_all(b"\n"));
                }
                Line::Key(_) | Line::Node(_) => {}
            })
            .await?;
        if found {
            table.runs.push(note);
        }
    }
    written.map_err(failed)?;
    if table.runs.is_empty() {
        return none(table);
    }
    if table.runs.iter().all(|run| run.rows == 0) {
        table.rows = Some(Vec::new());
        return Ok(table);
    }
    let file = out.into_inner().map_err(|e| failed(e.into_error()))?;
    table.rows_file = Some(RowsFile(std::sync::Arc::new(file.into_temp_path())));
    Ok(table)
}

/// What stderr says of a run `barca.resolutions` was loaded for, when its rows are not
/// every key of the run with the result it read.
pub fn resolution_note(run: &SqlResolutionNote) -> Option<String> {
    let id = &run.run_id;
    if !run.recorded {
        let why = match run.reason.as_deref() {
            Some("run_not_successful") => "it did not succeed",
            _ => "it ran on an older barca, against a server's ledger, or its record was trimmed",
        };
        return Some(format!(
            "barca.resolutions has no row for run {id} ({}): it did not record what its \
             cached keys resolved to ({why}). `barca history {id} --keys` lists the steps it \
             computed.",
            run.status
        ));
    }
    let mut parts = Vec::new();
    if run.unknown_keys > 0 {
        parts.push(format!(
            "{} with status `unknown` (which result they resolved to is no longer in the \
             history)",
            run.unknown_keys
        ));
    }
    if run.inexact_keys > 0 {
        parts.push(format!(
            "{} with `exact` false (they may not have been keys of the run)",
            run.inexact_keys
        ));
    }
    (!parts.is_empty()).then(|| {
        format!(
            "barca.resolutions: of the {} rows of run {id}, {}. `barca history {id} --keys` \
             says why.",
            run.rows,
            parts.join(" and ")
        )
    })
}

/// Whether the query names table `name` (its name as a word, with or without `barca.`).
pub fn named(query: &str, name: &str) -> bool {
    super::names(query, name)
}

/// The note for a table whose rows were cut off at a server's limit.
pub fn truncated_note(name: &str, shown: usize, total: usize, url: &str) -> Option<String> {
    (total > shown).then(|| {
        format!(
            "barca.{name} holds the newest {shown} of the {total} rows on the server at {url} \
             (barca sql reads at most {SERVER_ROWS} rows of each of barca's tables from a server)"
        )
    })
}

/// barca's tables from this machine's metadata DB, loading the ones `query` names. `status` is
/// the status the views were resolved from, `dag` the graph it was computed over. A database that does not exist yet has no rows.
pub async fn local(
    cfg: &ResolvedConfig,
    query: &str,
    status: &[NodeStatus],
    dag: &Dag,
) -> Result<Vec<Table>, BarcaError> {
    let exists = Path::new(&cfg.db_path).exists();
    let runs_rows = if named(query, RUNS) {
        Some(if exists {
            let total = crate::db::count_runs(&cfg.db_path).await?;
            crate::db::get_recent_runs(&cfg.db_path, total).await?
        } else {
            Vec::new()
        })
    } else {
        None
    };
    let step_rows = if named(query, MATERIALIZATIONS) {
        Some(if exists {
            crate::db::read_step_rows(&cfg.db_path, usize::MAX >> 1, 0)
                .await?
                .0
        } else {
            Vec::new()
        })
    } else {
        None
    };
    let tick_rows = if named(query, TICKS) {
        Some(if exists {
            crate::db::recent_ticks(&cfg.db_path, usize::MAX >> 1)
                .await?
                .0
        } else {
            Vec::new()
        })
    } else {
        None
    };
    // The schedules as this machine's metadata records them: no scheduler runs here.
    let schedule_rows = if named(query, SCHEDULES) {
        let now = chrono::Utc::now();
        let jobs = crate::schedule::jobs_from_dag(dag);
        let mut scheduled: Vec<NodeStatus> = status
            .iter()
            .filter(|n| jobs.iter().any(|j| j.id == n.id))
            .cloned()
            .collect();
        crate::status::attach_schedules_of(
            &mut scheduled,
            &jobs,
            Some(&cfg.db_path),
            &Zone::Local,
            now,
        )
        .await?;
        let targets = |id: &str| {
            jobs.iter()
                .find(|j| j.id == id)
                .map_or_else(Vec::new, |j| j.targets())
        };
        Some(schedule_rows(&scheduled, targets, &Zone::Local, now))
    } else {
        None
    };
    // Only a server holds a run queue: here the table exists and is empty, and says why.
    let mut queue = queue(named(query, QUEUE).then(Vec::new));
    if queue.rows.is_some() {
        queue.note = Some(NO_QUEUE_HERE.to_string());
    }
    Ok(vec![
        runs(runs_rows.as_deref()),
        materializations(step_rows.as_deref()),
        nodes(named(query, NODES).then_some(status)),
        schedules(schedule_rows),
        ticks(tick_rows.as_deref()),
        queue,
        resolutions(cfg, query).await?,
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_columns_are_the_history_keys() {
        let run: RunRecord = serde_json::from_value(json!({
            "run_id": "r", "command": "get", "files": [], "target": null, "status": "success",
            "steps_total": 1, "steps_executed": 1, "steps_cached": 0, "started_at": "t",
            "finished_at": null, "elapsed_seconds": null,
            "sinks_mode": {"mode": "local", "dir": "/x/out"}
        }))
        .unwrap();
        let keys: Vec<String> = crate::report::history_json(&run)
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        let mut columns: Vec<String> = RUN_COLUMNS.iter().map(|(c, _)| c.to_string()).collect();
        // `line` is the run in the words of a list row (#959): computed from these columns, not
        // one of them.
        let mut keys: Vec<String> = keys.into_iter().filter(|k| k != "line").collect();
        keys.sort();
        columns.sort();
        assert_eq!(keys, columns);
    }

    #[test]
    fn materialization_columns_are_the_step_row_keys() {
        let row = StepRow {
            node_id: "p.py:a".into(),
            partition: None,
            run_id: None,
            run_hash: None,
            status: "success".into(),
            created_at: String::new(),
            elapsed_seconds: None,
            cpu_seconds: None,
            max_rss_bytes: None,
            attempts: None,
            format: None,
            size_bytes: None,
            artifact: None,
            content_hash: None,
            error_type: None,
            error_message: None,
            rows: None,
        };
        let value = serde_json::to_value(&row).unwrap();
        let keys: Vec<&String> = value.as_object().unwrap().keys().collect();
        let columns: Vec<&str> = MATERIALIZATION_COLUMNS.iter().map(|(c, _)| *c).collect();
        let mut keys: Vec<&str> = keys.iter().map(|k| k.as_str()).collect();
        let mut sorted = columns.clone();
        keys.sort();
        sorted.sort();
        assert_eq!(keys, sorted);
    }

    fn sorted_keys(row: &Value) -> Vec<String> {
        let mut keys: Vec<String> = row.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }

    fn sorted_columns(columns: &[(&str, &str)]) -> Vec<String> {
        let mut names: Vec<String> = columns.iter().map(|(c, _)| c.to_string()).collect();
        names.sort();
        names
    }

    #[test]
    fn schedule_columns_are_the_schedule_block_and_what_names_the_node() {
        let mut node: NodeStatus = serde_json::from_value(json!({
            "id": "pipeline.py:inbox", "name": "inbox", "kind": "sensor", "inputs": [],
            "partitioned": false,
            "cache": {"state": "always_runs", "reason": "always_runs", "detail": ""}
        }))
        .unwrap();
        node.schedule = Some(crate::status::ScheduleStatus {
            cron: "*/5 * * * *".into(),
            ..Default::default()
        });
        let other = NodeStatus {
            id: "pipeline.py:orders".into(),
            schedule: None,
            ..node.clone()
        };
        let now = chrono::DateTime::from_timestamp(1_794_927_780, 0).unwrap();
        let rows = schedule_rows(
            &[node, other],
            |id| vec![id.to_string(), "pipeline.py:orders".into()],
            &Zone::Utc,
            now,
        );
        // One row per scheduled node; a node without a schedule is not one.
        assert_eq!(rows.len(), 1);
        assert_eq!(sorted_keys(&rows[0]), sorted_columns(SCHEDULE_COLUMNS));
        assert_eq!(rows[0]["interval_seconds"], 300);
        assert_eq!(
            rows[0]["targets"],
            json!(["pipeline.py:inbox", "pipeline.py:orders"])
        );
    }

    #[test]
    fn tick_columns_are_the_tick_record_with_times_as_text() {
        use crate::db::{TickCounts, TickDecision, TickTargetOutcome};
        let tick = TickRecord {
            schedule_id: "pipeline.py:inbox".into(),
            scheduled_at: 1_794_927_600,
            action: TickDecision::Fired,
            skipped_for: None,
            run_id: Some("run-1".into()),
            started_at: Some(1_794_927_602.5),
            finished_at: Some(1_794_927_610.25),
            run_status: Some("success".into()),
            queue_wait_seconds: Some(2.5),
            counts: Some(TickCounts {
                skipped: 0,
                rebuilt: 1,
                up_to_date: 1,
                failed: 0,
                not_reached: 0,
            }),
            targets: Some(vec![
                ("pipeline.py:inbox".into(), TickTargetOutcome::Rebuilt),
                ("pipeline.py:orders".into(), TickTargetOutcome::UpToDate),
            ]),
        };
        let row = tick_row(&tick);
        assert_eq!(sorted_keys(&row), sorted_columns(TICK_COLUMNS));
        assert_eq!(row["scheduled_at"], "2026-11-17T15:00:00Z");
        assert_eq!(row["started_at"], "2026-11-17T15:00:02.500Z");
        assert_eq!(row["action"], "fired");
        assert_eq!(row["up_to_date"], 1);
        assert_eq!(
            row["targets"][1],
            json!({"node": "pipeline.py:orders", "outcome": "up_to_date"})
        );
        // A tick that did not fire has no counts and no targets.
        let paused = tick_row(&TickRecord {
            action: TickDecision::Paused,
            run_id: None,
            counts: None,
            targets: None,
            ..tick
        });
        assert_eq!(paused["rebuilt"], Value::Null);
        assert_eq!(paused["targets"], Value::Null);
    }

    #[test]
    fn queue_columns_are_the_queue_row_keys() {
        let row = crate::served::QueueEntry {
            control: crate::outcome::RunControl::elsewhere(),
            run_id: "run-1".into(),
            status: "pending".into(),
            position: Some(1),
            state: Some(crate::run_queue::QueueState::Queued),
            queued_at: "2026-11-17T15:00:00.000Z".into(),
            started_at: None,
            estimated_start_at: None,
            wait_seconds: None,
            command: "get".into(),
            target: None,
            target_line: "all assets".into(),
            triggered_by: crate::trigger::TriggeredBy::Schedule,
            schedule_id: Some("pipeline.py:inbox".into()),
            scheduled_at: Some("2026-11-17T15:00:00Z".into()),
            waiting_for: None,
            queue: None,
        };
        let table = queue(Some(vec![row.table_row()]));
        let rows = table.rows.unwrap();
        assert_eq!(sorted_keys(&rows[0]), sorted_columns(QUEUE_COLUMNS));
        assert_eq!(rows[0]["triggered_by"], "schedule");
        assert_eq!(rows[0]["state"], "queued");
    }

    #[test]
    fn every_table_is_listed_by_name() {
        let listed = [
            runs(None).name,
            materializations(None).name,
            nodes(None).name,
            schedules(None).name,
            ticks(None).name,
            queue(None).name,
            table(RESOLUTIONS, RESOLUTION_COLUMNS, None).name,
        ];
        assert_eq!(listed, NAMES);
    }

    #[test]
    fn a_table_is_named_with_or_without_its_schema() {
        assert!(named("select * from barca.runs", RUNS));
        assert!(named("SELECT * FROM BARCA.RUNS", RUNS));
        assert!(named("select * from barca.\"nodes\"", NODES));
        assert!(!named("select * from runs_daily", RUNS));
    }

    #[test]
    fn resolutions_is_named_with_its_schema_only() {
        for query in [
            "select * from barca.resolutions where run_id = 'a'",
            "SELECT * FROM BARCA.RESOLUTIONS",
            "select * from barca.\"resolutions\" r",
            "select * from \"barca\" . resolutions",
            "describe barca.resolutions",
        ] {
            assert!(names_resolutions(query), "{query}");
        }
        for query in [
            "select * from resolutions",
            "select resolutions from barca.runs",
            "select * from barca.resolutions_daily",
            "select * from abarca.resolutions",
            "select * from other.resolutions",
            "select 1",
        ] {
            assert!(!names_resolutions(query), "{query}");
        }
    }

    #[test]
    fn only_a_describe_of_resolutions_alone_needs_no_run() {
        for query in [
            "describe barca.resolutions",
            " DESC barca . \"resolutions\" ; ",
        ] {
            assert!(describes_resolutions(query), "{query}");
        }
        for query in [
            "describe select * from barca.resolutions",
            "describe barca.resolutions; select * from barca.resolutions",
            "summarize barca.resolutions",
            "select * from barca.resolutions where status = 'cached'",
        ] {
            assert!(!describes_resolutions(query), "{query}");
        }
    }

    #[test]
    fn the_strings_of_a_query_are_its_single_quoted_text() {
        assert_eq!(
            strings(
                "select * from barca.resolutions where run_id in ('a1', 'b2') or run_id = 'a1'"
            ),
            ["a1", "b2"]
        );
        // A doubled quote is a quote; a quote in a quoted identifier opens nothing.
        assert_eq!(strings("select 'it''s', \"it's\", 'x'"), ["it's", "x"]);
        // Not run ids: empty, with white space, long.
        assert_eq!(
            strings(&format!("select '', 'a b', '{}', 'ok'", "x".repeat(129))),
            ["ok"]
        );
        // An unclosed string ends with the text.
        assert_eq!(strings("select 'open"), ["open"]);
        assert!(strings("select 1").is_empty());
    }

    #[test]
    fn resolution_columns_are_the_key_line_and_the_run() {
        let line = crate::resolutions::Line::Key(crate::resolutions::KeyLine {
            node_id: "p.py:n[k=a]".into(),
            node: "p.py:n".into(),
            partition: Some("k=a".into()),
            status: "cached".into(),
            run_hash: None,
            artifact: None,
            format: None,
            size_bytes: None,
            content_hash: None,
            computed_by: None,
            computed_at: None,
            exact: true,
        });
        let mut keys = sorted_keys(&serde_json::to_value(&line).unwrap());
        keys.retain(|key| key != "type");
        keys.push("run_id".into());
        keys.sort();
        assert_eq!(keys, sorted_columns(RESOLUTION_COLUMNS));
    }

    #[test]
    fn a_run_is_noted_when_its_rows_are_not_the_whole_of_it() {
        let run = SqlResolutionNote {
            run_id: "r1".into(),
            status: "success".into(),
            recorded: true,
            reason: None,
            rows: 5,
            unknown_keys: 0,
            inexact_keys: 0,
        };
        assert_eq!(resolution_note(&run), None);
        let unknown = SqlResolutionNote {
            unknown_keys: 2,
            inexact_keys: 1,
            ..run.clone()
        };
        let note = resolution_note(&unknown).unwrap();
        assert!(
            note.contains("of the 5 rows of run r1, 2 with status `unknown`"),
            "{note}"
        );
        assert!(note.contains("and 1 with `exact` false"), "{note}");
        let failed = SqlResolutionNote {
            status: "failed".into(),
            recorded: false,
            reason: Some("run_not_successful".into()),
            rows: 0,
            ..run
        };
        let note = resolution_note(&failed).unwrap();
        assert!(note.contains("no row for run r1 (failed)"), "{note}");
        assert!(note.contains("it did not succeed"), "{note}");
    }
}
