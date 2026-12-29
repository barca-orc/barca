//! What exists only for `barca serve`: the durable run queue, the capacity its runs share
//! (#628), the asset steps they share while in flight (#654) and the server's auth mode.
//! A `barca get` or `barca run` on its own uses none of it: the hot loop reaches what is
//! here only through [`crate::run_host::RunHost`], as [`ServeHost`].

pub mod capacity;
pub mod claims;
mod host;
pub mod ticks;
#[cfg(test)]
mod wakeup_tests;

pub use crate::config::AuthMode;
// The queue's rows are storage (`crate::run_queue`), read by `barca status` as well; a server
// names them here.
pub use crate::run_queue;
pub use host::ServeHost;

/// A run the server accepted and never started, as [`record_unstarted_run`] records it.
pub struct UnstartedRun<'a> {
    pub scope: Option<&'a crate::run_scope::RunScope>,
    pub run_id: &'a str,
    pub command: &'a str,
    pub files: &'a [String],
    /// The run's targets joined with `,`, `None` for every node.
    pub target: Option<&'a str>,
    pub trigger: &'a crate::outcome::Trigger,
}

/// Record `run` in the metadata DB at `db_path` as ended with `status` and `outcome_json`
/// although no step of it started (refused, cancelled while queued, or interrupted by a
/// stopped server), so the run list and `barca history` show it.
pub async fn record_unstarted_run(
    db_path: &str,
    run: UnstartedRun<'_>,
    status: &str,
    outcome_json: &str,
) -> Result<(), crate::BarcaError> {
    crate::db::record_unstarted_run(
        db_path,
        crate::db::NewRun {
            run_id: run.run_id,
            command: run.command,
            files: &crate::db::encode_files(run.files),
            target: run.target,
            steps_total: None,
            job: None,
            trigger: run.trigger,
            traced: false,
            sinks: None,
            scope: run.scope,
        },
        status,
        outcome_json,
    )
    .await
}

/// Record a get served entirely from cache, including its ordinary history counters.
pub async fn record_cached_run(
    db_path: &str,
    run: UnstartedRun<'_>,
    job: &str,
    steps: usize,
    elapsed_seconds: f64,
    outcome_json: &str,
) -> Result<(), crate::BarcaError> {
    crate::db::record_cached_run(
        db_path,
        crate::db::NewRun {
            run_id: run.run_id,
            command: run.command,
            files: &crate::db::encode_files(run.files),
            target: run.target,
            steps_total: Some(steps),
            job: Some(job),
            trigger: run.trigger,
            traced: false,
            sinks: None,
            scope: run.scope,
        },
        elapsed_seconds,
        outcome_json,
    )
    .await
}

/// Record how an evaluation ended on the pending row its acceptance wrote
/// ([`crate::db::finish_evaluation_run`]): `outcome_json` is its outcome without the values
/// it returned.
pub async fn finish_evaluation_run(
    db_path: &str,
    run_id: &str,
    status: &str,
    elapsed_seconds: f64,
    steps_executed: usize,
    outcome_json: &str,
) -> Result<bool, crate::BarcaError> {
    crate::db::finish_evaluation_run(
        db_path,
        run_id,
        status,
        elapsed_seconds,
        steps_executed,
        outcome_json,
    )
    .await
}

/// Accept a queue entry and its pending history record in one transaction.
pub async fn record_queued_run(
    db_path: &str,
    run: UnstartedRun<'_>,
    spec: &str,
    queued_at: &str,
    slot: Option<(&str, i64)>,
) -> Result<i64, crate::BarcaError> {
    run_queue::push_with_record(
        db_path,
        run.run_id,
        spec,
        queued_at,
        slot,
        Some(crate::db::NewRun {
            run_id: run.run_id,
            command: run.command,
            files: &crate::db::encode_files(run.files),
            target: run.target,
            steps_total: None,
            job: None,
            trigger: run.trigger,
            traced: false,
            sinks: None,
            scope: run.scope,
        }),
    )
    .await
}
