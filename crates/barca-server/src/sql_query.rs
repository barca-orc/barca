//! `POST /sql/query`: a query over barca's own tables (`barca.runs`, `barca.materializations`,
//! `barca.nodes`, `barca.schedules`, `barca.ticks`, `barca.queue`), answered by the server so that a browser, which cannot run DuckDB over the
//! server's records, can ask an aggregate question. `barca sql --server` sends a query that
//! names only those tables here too.
//!
//! The server never runs SQL over results or files: the database the query runs in holds
//! barca's tables and nothing else, and cannot open a file, a URL or an extension
//! (`python/barca/_sql_server.py` states how each of that is enforced).
//!
//! **One helper.** [`QueryHelper`] owns one `python -m barca._sql_server` per server: started
//! by the first query, started again when it is found dead, killed with the server (its stdin
//! is a pipe only this process holds, so it also exits when the server is killed outright).
//! Queries run one at a time; up to [`MAX_PENDING`] are admitted (one running, the others
//! waiting inside their own time limit) and a query beyond them is answered `429` at once, so
//! one client sending slow queries holds a bounded number of requests, not every one.
//! The helper runs outside the project: its working directory and `HOME` are an empty
//! directory of its own, removed with it.
//!
//! **Size.** The helper refuses a query whose rows pass a few megabytes
//! (`MAX_ANSWER_BYTES` in the helper), and this side reads no line of it longer than
//! `sql_helper::MAX_LINE`: a longer one is a helper that lost the protocol, and is replaced. DuckDB's
//! memory limit bounds only its own buffers; these bound what Python and the server hold.
//!
//! **Tables.** [`SOURCES`] lists them. A table is handed to the helper when a query names it
//! and it is not loaded for the current state: the metadata database on disk
//! (`Reads::db_state`) and, for a table computed from the graph, the inspected graph
//! (`Reads::inspect_dag`). A query on an unchanged server sends the helper nothing but
//! the query. A new table is one more entry in [`SOURCES`].
//!
//! **Time.** A query has `sql_helper::TIMEOUT`, waiting for the helper and loading tables included. Past
//! it the helper is told to interrupt the query; if it has not answered [`CANCEL_GRACE`]
//! later it is killed. Either way the answer is `408` and no query keeps running.

use crate::error::ApiError;
use crate::read_cache::Stamp;
use crate::snapshot::SnapshotDb;
use crate::sql_helper::{
    CANCEL_GRACE, Ended, Loaded, Lost, MAX_PENDING, Process, QueryHelper, Shape,
};
use crate::state::AppState;
use axum::Json;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use barca_service::dag::Dag;
use barca_service::sql::{SqlResult, tables};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::time::Instant;

/// Rows answered when the request names no `limit`.
pub const DEFAULT_LIMIT: usize = 1_000;
/// The most rows one answer holds.
pub const MAX_LIMIT: usize = 10_000;

/// The most rows of one table the helper holds: the newest ones. More are named in `notes`.
pub const TABLE_ROWS: usize = 100_000;

/// What a `429` tells the client to wait, in seconds.
const BUSY_RETRY_AFTER: u64 = 1;

/// What a table is loaded from.
pub(crate) struct Inputs {
    pub(crate) state: AppState,
    /// The metadata database to read.
    pub(crate) snapshot: Arc<SnapshotDb>,
    /// The state of the database on disk the rows are of.
    pub(crate) db: Stamp,
    /// The inspected graph: given to a [`Source`] with `graph` set.
    pub(crate) dag: Option<Arc<Dag>>,
}

/// A table's rows, newest first, and how many there are in all.
pub(crate) struct Rows {
    pub(crate) rows: Vec<Value>,
    pub(crate) total: usize,
}

type Load = for<'a> fn(&'a Inputs) -> BoxFuture<'a, Result<Rows, ApiError>>;

/// One of barca's tables as the route serves it.
pub(crate) struct Source {
    /// Its name in the `barca` schema.
    pub(crate) name: &'static str,
    /// (column, DuckDB type), in order: the columns `barca sql` gives the table.
    pub(crate) columns: &'static [(&'static str, &'static str)],
    /// Whether its rows are computed from the graph as well as the database. Such a table is
    /// loaded again when the inspected graph changes, and at least every `STATUS_MAX_AGE`
    /// (what it shows also moves with the clock: a schedule turning late).
    pub(crate) graph: bool,
    /// Whether its rows are the server's own state in memory (the run queue), which neither
    /// the database's stamp nor the graph tells apart: loaded for every query that names it.
    pub(crate) live: bool,
    /// Read at most [`TABLE_ROWS`] rows, newest first.
    pub(crate) load: Load,
}

/// The tables of `POST /sql/query`. To serve another one, add its columns and row builder to
/// `barca_service::sql::tables` (where `barca sql` on a machine reads them too) and an entry
/// here that reads its rows from [`Inputs`]; nothing else names the tables.
pub(crate) const SOURCES: &[Source] = &[
    Source {
        name: tables::RUNS,
        columns: tables::RUN_COLUMNS,
        graph: false,
        live: false,
        load: runs,
    },
    Source {
        name: tables::MATERIALIZATIONS,
        columns: tables::MATERIALIZATION_COLUMNS,
        graph: false,
        live: false,
        load: materializations,
    },
    Source {
        name: tables::NODES,
        columns: tables::NODE_COLUMNS,
        graph: true,
        live: false,
        load: nodes,
    },
    Source {
        name: tables::SCHEDULES,
        columns: tables::SCHEDULE_COLUMNS,
        graph: true,
        live: false,
        load: schedules,
    },
    Source {
        name: tables::TICKS,
        columns: tables::TICK_COLUMNS,
        graph: false,
        live: false,
        load: ticks,
    },
    // The queue is the server's own state, not the database's: loaded for every query that
    // names it ([`Source::live`]).
    Source {
        name: tables::QUEUE,
        columns: tables::QUEUE_COLUMNS,
        graph: false,
        live: true,
        load: queue,
    },
];

fn rows_of(table: tables::Table, total: usize) -> Rows {
    Rows {
        rows: table.rows.unwrap_or_default(),
        total,
    }
}

fn runs(inputs: &Inputs) -> BoxFuture<'_, Result<Rows, ApiError>> {
    Box::pin(async move {
        let path = &inputs.snapshot.path;
        let total = barca_service::db::count_runs(path).await?;
        let rows = barca_service::db::get_recent_runs(path, TABLE_ROWS).await?;
        Ok(rows_of(tables::runs(Some(&rows)), total))
    })
}

fn materializations(inputs: &Inputs) -> BoxFuture<'_, Result<Rows, ApiError>> {
    Box::pin(async move {
        let (rows, total) =
            barca_service::db::read_step_rows(&inputs.snapshot.path, TABLE_ROWS, 0).await?;
        Ok(rows_of(tables::materializations(Some(&rows)), total))
    })
}

/// The nodes of `GET /nodes`: the kept status result, so a table loaded for an unchanged graph
/// and database computes no status.
fn nodes(inputs: &Inputs) -> BoxFuture<'_, Result<Rows, ApiError>> {
    Box::pin(async move {
        let dag = inputs
            .dag
            .as_ref()
            .expect("a graph table is given the graph");
        let status = crate::health_view::node_status(
            &inputs.state,
            dag,
            &inputs.db,
            &inputs.snapshot,
            Vec::new(),
            0,
            None,
        )
        .await?;
        let total = status.nodes.len();
        Ok(rows_of(tables::nodes(Some(&status.nodes)), total))
    })
}

/// The scheduled nodes of `GET /nodes` with their `schedule` block (the scheduler's own state
/// on a server that runs one), and each one's targets from the walk kept per graph.
fn schedules(inputs: &Inputs) -> BoxFuture<'_, Result<Rows, ApiError>> {
    Box::pin(async move {
        let dag = inputs
            .dag
            .as_ref()
            .expect("a graph table is given the graph");
        let status = crate::health_view::node_status(
            &inputs.state,
            dag,
            &inputs.db,
            &inputs.snapshot,
            Vec::new(),
            0,
            None,
        )
        .await?;
        let paths = inputs.state.reads.cached_paths(dag).await?;
        let zone = crate::config::zone_of(&inputs.state.config);
        let rows = tables::schedule_rows(
            &status.nodes,
            |id| tables::targets_in(&status.nodes, &paths, id),
            &zone,
            chrono::Utc::now(),
        );
        let total = rows.len();
        Ok(rows_of(tables::schedules(Some(rows)), total))
    })
}

fn ticks(inputs: &Inputs) -> BoxFuture<'_, Result<Rows, ApiError>> {
    Box::pin(async move {
        let (rows, total) =
            barca_service::db::recent_ticks(&inputs.snapshot.path, TABLE_ROWS).await?;
        Ok(rows_of(tables::ticks(Some(&rows)), total))
    })
}

/// The runs of `GET /queue`, as that route lists them now.
fn queue(inputs: &Inputs) -> BoxFuture<'_, Result<Rows, ApiError>> {
    Box::pin(async move {
        let rows = crate::queue_view::table_rows(&inputs.state).await?;
        let total = rows.len();
        Ok(rows_of(
            tables::queue(Some(rows.iter().map(|row| row.table_row()).collect())),
            total,
        ))
    })
}

/// Every table as the helper is told of it when it starts.
fn shapes() -> Vec<Shape> {
    SOURCES.iter().map(|s| (s.name, s.columns)).collect()
}

fn table_list() -> String {
    SOURCES
        .iter()
        .map(|s| format!("barca.{}", s.name))
        .collect::<Vec<_>>()
        .join(", ")
}

impl QueryHelper {
    /// Run `query` over barca's tables as they are now, for at most `limit` rows.
    pub(crate) async fn run(
        &self,
        state: &AppState,
        query: &str,
        limit: usize,
    ) -> Result<SqlResult, ApiError> {
        let Ok(_admitted) = self.pending.try_acquire() else {
            return Err(ApiError::Busy {
                message: format!(
                    "the server is answering {MAX_PENDING} queries already (one at a time, \
                     the others waiting)\n\
                     Send the query again in a moment."
                ),
                retry_after: BUSY_RETRY_AFTER,
            });
        };
        let deadline = Instant::now() + self.timeout();
        let Ok(mut slot) = tokio::time::timeout_at(deadline, self.process.lock()).await else {
            return Err(self.timed_out());
        };
        if slot.as_mut().is_some_and(Process::exited) {
            *slot = None;
        }
        if slot.is_none() {
            self.starts.fetch_add(1, Ordering::Relaxed);
            *slot = Some(
                Process::start(&state.config.python, &shapes())
                    .await
                    .map_err(Lost::into_api)?,
            );
        }
        let process = slot.as_mut().expect("a helper was started");
        match self.serve(process, state, query, limit, deadline).await {
            Ok(result) => Ok(result),
            Err(Ended::Api(e)) => Err(e),
            Err(Ended::Replace(e)) => {
                // Dropped: killed. The next query starts another.
                *slot = None;
                Err(e)
            }
        }
    }

    /// Hand the helper the tables `query` names that it does not hold for the current state.
    async fn refresh(
        &self,
        process: &mut Process,
        state: &AppState,
        query: &str,
    ) -> Result<Vec<String>, Ended> {
        // `query('...')` and `query_table(...)` read a table by a name built at run time, which
        // the text does not show: a query that calls either gets every table.
        let indirect = ["query", "query_table"]
            .iter()
            .any(|function| barca_service::sql::names(query, function));
        let named: Vec<&Source> = SOURCES
            .iter()
            .filter(|s| indirect || tables::named(query, s.name))
            .collect();
        if named.is_empty() {
            return Ok(Vec::new());
        }
        let db = state.reads.db_state();
        let dag = match named.iter().any(|s| s.graph) {
            true => Some(state.reads.inspect_dag().await?),
            false => None,
        };
        let mut inputs: Option<Inputs> = None;
        let mut notes = Vec::new();
        for source in named {
            let graph = dag.as_ref().filter(|_| source.graph);
            let current = process
                .loaded
                .get(source.name)
                .is_some_and(|l| l.current(source.graph, source.live, &db, graph));
            if !current {
                if inputs.is_none() {
                    inputs = Some(Inputs {
                        state: state.clone(),
                        snapshot: state.reads.snapshot_db().await?,
                        db: db.clone(),
                        dag: dag.clone(),
                    });
                }
                let Rows { rows, total } =
                    (source.load)(inputs.as_ref().expect("just set")).await?;
                process.loaded.remove(source.name);
                process
                    .load((source.name, source.columns), Some(&rows))
                    .await?;
                self.loads.fetch_add(1, Ordering::Relaxed);
                let note = (total > rows.len()).then(|| {
                    format!(
                        "barca.{} holds the newest {} of its {total} rows (the server's query \
                         route loads at most {TABLE_ROWS} rows of each table)",
                        source.name,
                        rows.len()
                    )
                });
                // A database written within the last moment may not show its next write in
                // the stamp: answer from these rows, and read them again for the next query.
                if db.db_settled() {
                    process.loaded.insert(
                        source.name,
                        Loaded {
                            db: db.clone(),
                            dag: graph.cloned(),
                            at: Instant::now(),
                            note: note.clone(),
                        },
                    );
                }
                notes.extend(note);
            } else if let Some(note) = process.loaded.get(source.name).and_then(|l| l.note.clone())
            {
                notes.push(note);
            }
        }
        Ok(notes)
    }

    async fn serve(
        &self,
        process: &mut Process,
        state: &AppState,
        query: &str,
        limit: usize,
        deadline: Instant,
    ) -> Result<SqlResult, Ended> {
        let notes = self.refresh(process, state, query).await?;
        // The tables stay loaded: the same query sent again starts with its whole time.
        if Instant::now() >= deadline {
            return Err(Ended::Api(self.timed_out()));
        }
        let id = process.id();
        process
            .say(&json!({"op": "query", "id": id, "query": query, "limit": limit}))
            .await?;
        let answer = match tokio::time::timeout_at(deadline, process.answer(id)).await {
            Ok(answer) => answer?,
            Err(_) => {
                // Interrupt it. A helper that does not stop is killed: either way nothing
                // keeps running for a client that is no longer waiting.
                process.say(&json!({"op": "cancel", "id": id})).await?;
                return Err(
                    match tokio::time::timeout(CANCEL_GRACE, process.answer(id)).await {
                        Ok(Ok(_)) => Ended::Api(self.timed_out()),
                        _ => Ended::Replace(self.timed_out()),
                    },
                );
            }
        };
        let Some(error) = answer.get("error") else {
            let columns = serde_json::from_value(answer["columns"].clone()).unwrap_or_default();
            let rows = match &answer["rows"] {
                Value::Array(rows) => rows.clone(),
                _ => Vec::new(),
            };
            return Ok(SqlResult {
                columns,
                rows,
                total: answer["total"].as_u64().unwrap_or_default(),
                truncated: answer["truncated"].as_bool().unwrap_or_default(),
                notes,
                view_notes: Vec::new(),
                resolution_notes: Vec::new(),
            });
        };
        let message = process.scrub(error["message"].as_str().unwrap_or("SQL error"));
        let first = message.lines().next().unwrap_or("SQL error");
        let only = format!(
            "The server answers one SELECT over barca's tables ({}). It reads no result view \
             and no file: run such a query with `barca sql`, on a machine with the project.",
            table_list()
        );
        Err(match error["kind"].as_str().unwrap_or_default() {
            "refused" => Ended::Api(ApiError::BadRequest(format!(
                "the server does not run this query: {first}\n{only}"
            ))),
            "missing_table" => Ended::Api(ApiError::BadRequest(format!(
                "no table named '{}' on the server\n{only}",
                process.scrub(error["table"].as_str().unwrap_or_default())
            ))),
            "interrupted" => Ended::Api(self.timed_out()),
            // The transaction is rolled back and the memory released: the helper and the
            // tables it holds stay.
            "out_of_memory" => Ended::Api(ApiError::BadRequest(format!(
                "the query needs more memory than the server gives a query: {first}\n\
                 Narrow it (a filter, an aggregate over fewer rows, fewer or narrower columns) \
                 and send it again."
            ))),
            "internal" => Ended::Replace(Lost::Dead(first.to_string()).into_api()),
            _ => Ended::Api(ApiError::BadRequest(format!("{first}\n{only}"))),
        })
    }
}

/// The body of `POST /sql/query`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct SqlQuery {
    /// One `SELECT` over barca's tables (DuckDB dialect).
    pub query: String,
    /// Rows to answer: 1000 when absent, at most 10000 (a larger value is lowered to it).
    #[serde(default)]
    #[cfg_attr(feature = "ts", ts(optional, type = "number"))]
    pub limit: Option<usize>,
}

/// The answer of `POST /sql/query`: the document `barca sql --json` prints.
#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct SqlAnswer {
    /// The first `limit` rows, one object per row, keyed by column.
    #[cfg_attr(feature = "ts", ts(type = "Array<Record<string, unknown>>"))]
    pub rows: Vec<Value>,
    /// How many rows the query returns in all.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub total: u64,
    /// True when `rows` holds fewer than `total`.
    pub truncated: bool,
    /// What to send to see more; only when truncated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub hint: Option<String>,
    /// Column names, in order.
    pub columns: Vec<String>,
    /// What the rows leave out (a table cut at the server's row limit); absent when nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub notes: Option<Vec<String>>,
}

/// `POST /sql/query` — one `SELECT` over barca's tables, answered as `barca sql --json`
/// prints it. A read: a `--read-only` server serves it.
pub async fn query(
    State(state): State<AppState>,
    body: Result<Json<SqlQuery>, JsonRejection>,
) -> Result<Json<SqlAnswer>, ApiError> {
    let Json(body) = body.map_err(|e| {
        ApiError::BadRequest(format!(
            "expected a JSON body {{\"query\": \"...\", \"limit\": N}}: {}",
            e.body_text()
        ))
    })?;
    if body.query.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "the query is empty\nSend one SELECT over barca's tables in `query`.".into(),
        ));
    }
    let limit = body.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
    // In a task of its own: a client that goes away must not leave a request half sent to the
    // helper, whose next answer would then be read as someone else's.
    let (helper, server) = (state.sql.clone(), state.clone());
    let result = tokio::spawn(async move { helper.run(&server, &body.query, limit).await })
        .await
        .map_err(|e| {
            ApiError::Barca(barca_service::BarcaError::Other(format!("sql query: {e}")))
        })??;
    let truncated = (result.rows.len() as u64) < result.total;
    Ok(Json(SqlAnswer {
        hint: truncated.then(|| {
            format!(
                "send a larger limit (at most {MAX_LIMIT}) for more of the {} rows, or \
                 aggregate in the query",
                result.total
            )
        }),
        rows: result.rows,
        total: result.total,
        truncated,
        columns: result.columns,
        notes: (!result.notes.is_empty()).then_some(result.notes),
    }))
}

#[cfg(test)]
mod tests;
