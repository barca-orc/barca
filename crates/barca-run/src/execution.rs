//! Run preparation, phase dispatch, and finalization.
use barca_compile::dispatch;
use barca_compile::dispatch::OutputRef;
use barca_compile::planner::{ExecutionPlan, Phase, ResourceConfig};
use barca_compile::targets::{
    blocking_failure, final_output_of, plan_for_targets, resolve_targets, short_name,
    skipped_tasks_note, target_outcomes, validate_refresh_names,
};
use barca_db::db;
use barca_db::db::materializations::NewMaterialization;
use barca_decide::cache::{
    BLOCKED_ARTIFACT_PATH, CachePolicy, DecideState, Decision, decide_step, in_dependency_order,
    localize_decision,
};
use barca_decide::cache::{merge_partition_reports, report_for, stale_warning};
use barca_decide::freshness::{Planned, pin_manual};
use barca_decide::recover::{self, Work};
use barca_decide::sizing::{planned_weights, sizing_for, warn_over_capacity};
use barca_model::BarcaError;
use barca_model::dag::Dag;
use barca_model::model::kind_str;
use barca_model::step_status::StepStatus;
use barca_store::transfer::TransferClient;
use std::collections::{HashMap, VecDeque};
use std::time::Instant;
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;

use barca_store::results::{GetResult, MultiResult, StepReport, TargetOutcome};

use crate::persist::{
    BackupCheckpoints, RunLedger, StepRecorder, cancel_recorded_run, canonical_job, persist_run,
    telemetry_report,
};
use barca_store::store_sync::{StoreSync, transfer_remedy};

macro_rules! trace_point {
    ($trace:expr, $($arg:tt)*) => {
        if $trace.enabled {
            barca_model::errln!("[trace] {:>8.1}ms  {}  [db opens {}, cpu {:.1}ms]", $trace.start.elapsed().as_secs_f64() * 1000.0, format_args!($($arg)*), db::opens(), trace_cpu_ms());
        }
    };
}

mod advance;
mod blocked;
mod bookkeeping;
mod calls;
mod closing;
mod collect;
mod drive;
mod finalize;
mod frontier;
mod in_flight;
mod key_prep;
mod open;
mod phase;
mod prepare;
mod progress;
mod publisher;
mod republish;
mod returned;
mod select;
mod session;
mod sinks;
mod spilled_outputs;
mod trace;
mod window;
mod workers;
use advance::*;
use bookkeeping::{LedgerContext, RunEvidence, RunResults};
use calls::*;
use closing::*;
use collect::*;
use drive::*;
use finalize::*;
use in_flight::*;
use open::*;
pub(crate) use phase::note;
use phase::*;
use prepare::*;
pub use progress::cached_step_line;
use progress::{
    RunOutcome, batch_line, divided_line, end_of_run_line, env_suffix, failed_step_line, fmt_eta,
    reconcile_total,
};
use returned::*;
use select::*;
use session::*;
use sinks::*;
use trace::*;
pub use workers::refuse_other_runtimes;
pub(crate) use workers::upload_pending;
use workers::*;

/// What `execute` produced: the run, each target's outcome, and the first step failure.
/// Single-target runs turn that failure into an `Err`; multi-target runs report it per target.
pub(crate) struct Executed {
    result: GetResult,
    targets: Vec<(String, TargetOutcome)>,
    step_failure: Option<barca_model::FailedStep>,
}

impl Executed {
    /// A step failure ends a single-target run: exit 1, with the node, its traceback, and what
    /// the run did before it stopped (the failed step's status is `failed`).
    pub(crate) fn into_single(self) -> Result<GetResult, BarcaError> {
        match self.step_failure {
            Some(mut failed) => {
                let r = self.result;
                failed.run = Some(Box::new(barca_model::PartialRun {
                    run_id: r.run_id,
                    elapsed_seconds: r.elapsed_seconds,
                    steps_executed: r.steps_executed,
                    phases: r.phases,
                    steps: r.steps,
                    warnings: r.warnings,
                    partitions: r.partitions,
                    key_summary: r.key_summary,
                    uploads: r.uploads,
                }));
                Err(BarcaError::WorkerFailed(Box::new(failed)))
            }
            None => Ok(self.result),
        }
    }

    pub(crate) fn into_multi(self) -> MultiResult {
        let r = self.result;
        MultiResult {
            run_id: r.run_id,
            elapsed_seconds: r.elapsed_seconds,
            steps_executed: r.steps_executed,
            phases: r.phases,
            steps: r.steps,
            warnings: r.warnings,
            targets: self.targets,
            cache: r.cache,
            uploads: r.uploads,
            sinks: r.sinks,
            sinks_mode: r.sinks_mode,
            timings: r.timings,
            metadata_seconds: r.metadata_seconds,
            partition_selection: r.partition_selection,
        }
    }
}

/// What a run asks of the Python frontend, as functions its caller hands it
/// (`barca_service::commands`): this crate takes a graph and does not name `barca-python`
/// outside its tests. They are functions and not values because each is called only when the
/// run needs it, at the point it did so itself before (#1239): the files are loaded after the
/// transfer helper is started, so the two overlap; `Manual` nodes are read only when `.barca/`
/// is over its limit; labels are evaluated for the keys that run, when their phase is prepared.
#[derive(Clone, Copy)]
pub struct Frontend {
    /// Loads the graph of a run started from files (`barca_python::load::build_dag_blocking_until`).
    /// Not called for a run that is given its graph (`barca serve`).
    pub load: LoadDag,
    /// The reader of `Manual` nodes the cache size limit is handed after the run
    /// (`barca_python::manual::manual_nodes`).
    pub manual_nodes: barca_store::gc::ManualNodes,
    /// Evaluates `batches_by` labels (`barca_python::batch_spec::evaluate_labels_of`).
    pub labels: barca_engine::batch::Labels,
}

/// Loads a run's graph from the files it was given, blocking; `until` stops its resolver
/// subprocesses.
pub type LoadDag = fn(
    file_args: &[String],
    python: &std::path::Path,
    until: barca_model::process::Until<'_>,
) -> Result<Dag, BarcaError>;

pub(crate) struct ExecuteRequest<'a> {
    pub(crate) frontend: Frontend,
    pub(crate) dag: Option<std::sync::Arc<Dag>>,
    pub(crate) cfg: &'a barca_model::config::ResolvedConfig,
    pub(crate) target_names: &'a [String],
    pub(crate) file_args: &'a [String],
    pub(crate) python: &'a std::path::Path,
    pub(crate) agent_mode: bool,
    pub(crate) policy: CachePolicy,
    pub(crate) command_label: &'a str,
    pub(crate) interrupt: barca_engine::interrupt::Interrupt,
    pub(crate) event_tx: Option<UnboundedSender<barca_model::RunEvent>>,
    /// `--partition`: the keys every narrowed node of the cone computes (all keys when `None`).
    pub(crate) partition: Option<barca_compile::selection::PartitionSelection>,
    /// The run id to use and what started the run.
    pub(crate) options: RunOptions,
    /// Freshness rules (RFC-0008): whether `Manual` upstreams are read as they are, and
    /// whether this is a scheduled tick.
    pub(crate) rules: barca_decide::freshness::RunRules,
}

impl ExecuteRequest<'_> {
    fn scope(&self) -> barca_model::run_scope::RunScope {
        if let Some(scope) = &self.options.scope {
            return scope.clone();
        }
        let (refresh, refresh_all, cascade) = match &self.policy {
            CachePolicy::CacheAware => (Vec::new(), false, false),
            CachePolicy::RefreshAll { .. } => (Vec::new(), true, false),
            CachePolicy::RefreshSelective { names, cascade, .. } => {
                (names.clone(), false, *cascade)
            }
        };
        barca_model::run_scope::RunScope {
            command: self.command_label.to_owned(),
            targets: self.target_names.to_vec(),
            files: self.file_args.to_vec(),
            refresh,
            refresh_all,
            cascade,
            partition: self.partition.as_ref().map(|p| p.to_json().to_string()),
            with_upstream: self.partition.as_ref().is_some_and(|p| p.with_upstream),
            batch: self.options.batch.to_flags(),
            pin_manual: self.rules.pin_manual,
            hold_paused: self.rules.hold_paused,
            allow_paused_targets: self.rules.allow_paused_targets,
            tick: self.rules.tick.clone(),
            values: false,
            timeout: None,
            queue: "next".to_owned(),
        }
    }
}

pub(crate) async fn execute(request: ExecuteRequest<'_>) -> Result<Executed, BarcaError> {
    let lines = barca_model::lines::Lines::new(request.event_tx.clone());
    // Boxed: the run's future is large, and a debug build would copy it through the stack.
    lines.scope(Box::pin(execute_run(request))).await
}
async fn execute_run(request: ExecuteRequest<'_>) -> Result<Executed, BarcaError> {
    let started = RunStart::begin(&request)?;
    // Lines written from here on belong to this run (`BARCA_LOG=json` under serve). Boxed: the
    // run's state machine is large, and wrapping it inline in the task-local scope doubled the
    // future a serve run task carries, which overflowed a worker thread's stack in debug builds.
    let run_id = started.run_id.clone();
    barca_model::jsonlog::in_run(run_id, Box::pin(execute_started(request, started))).await
}

async fn execute_started(
    mut request: ExecuteRequest<'_>,
    mut started: RunStart,
) -> Result<Executed, BarcaError> {
    // Held from before anything is decided: until the plan is known, eviction in this process
    // keeps to leftovers and superseded results.
    let pin = barca_store::gc::pin(&started.run_id);
    let prepared = prepare_run(request.dag.take(), &request, |point| {
        trace_point!(started.trace, "{point}")
    })
    .await?;
    // A tick whose every target reads a `Manual` node that has never been computed: nothing
    // to run, and not an error of the tick.
    if prepared.targets.is_empty() && !prepared.blocked.is_empty() {
        return Ok(Executed {
            result: GetResult {
                run_id: started.run_id.clone(),
                elapsed_seconds: 0.0,
                steps_executed: 0,
                phases: 0,
                final_output: None,
                steps: blocked_steps(&prepared.dag, &prepared.blocked, &prepared.paused),
                warnings: Vec::new(),
                partitions: None,
                key_summary: None,
                cache: None,
                uploads: None,
                sinks: None,
                sinks_mode: request.cfg.sinks.report(),
                timings: None,
                metadata_seconds: None,
                partition_selection: None,
            },
            targets: prepared.blocked,
            step_failure: None,
        });
    }
    pin.nodes(
        prepared
            .exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .map(|st| st.step_id.base_id().to_string()),
    );
    // With a server, its ledger answers the cache lookups (RFC-0007 section 4.1): check the
    // server, post what this machine could not post before, then ask once for every run hash
    // known before anything runs.
    if let Some(ledger) = barca_store::ledger::attached(request.cfg) {
        // Read before the lookup: a result pending now may be uploaded, and its run posted,
        // by another run on this machine after the lookup has answered "not computed".
        started.pending_at_lookup = barca_db::pending_uploads::list(&request.cfg.db_path)
            .await?
            .into_iter()
            .map(|p| p.store_path)
            .collect();
        ledger.prepare(request.cfg, true).await?;
        ledger.check_graph(prepared.dag.ledger_digest()).await?;
        ledger
            .prefetch(barca_decide::cache::cone_keys(
                &prepared.dag,
                &prepared.exec_plan.phases,
            ))
            .await?;
        trace_point!(started.trace, "ledger_lookup");
    }
    // `--batch NODE=V` names nodes that declare batch= (RFC-0013), checked before the run starts.
    request
        .options
        .batch
        .check(&prepared.dag)
        .map_err(BarcaError::Usage)?;
    let planned = started.trace.start.elapsed().as_secs_f64();
    let mut session = open_run(&request, &prepared, started).await?;
    session.state.pin = Some(pin);
    let opened = session.started.trace.start.elapsed().as_secs_f64();
    session.state.timings.plan_seconds = planned;
    session.state.timings.start_seconds = opened - planned;
    // The time since the server accepted the run, less the time since the run began.
    session.state.timings.queued_seconds = request
        .options
        .accepted_at
        .map(|at| (barca_model::time::now_secs_f64() - at - opened).max(0.0));
    drive_phases(&mut session).await?;
    // Recovery has finished, including checks of the artifacts returned to the caller.
    session.state.cached_steps = Default::default();
    session.state.decide_state.finish_decisions();
    session.state.timed_to = session.started.trace.start.elapsed().as_secs_f64();
    session.state.timings.steps_seconds = session.state.timed_to - opened;
    if request.options.host.shared_capacity().is_some() {
        // No pool: nothing ran, so nothing waited.
        session.state.timings.capacity_wait_seconds = Some(
            session
                .pool
                .as_ref()
                .map_or(0.0, |pool| pool.capacity_waited().as_secs_f64()),
        );
    }
    trace_point!(
        session.started.trace,
        "incremental identities {}",
        session.state.decide_state.run_hashes().len()
    );
    // Before the keys an asset no longer has are deleted: every sink the steps prepared is
    // at its path, or owed.
    publish_sinks(&mut session).await;
    prune_dataset_sinks(&mut session).await;
    note_stale_pins(&mut session).await?;
    // What the run read (its inputs, and the outputs it returns) gets its `last_read_at` before
    // the run is recorded, so that the run's backup carries it and nothing is written locally
    // after it (RFC-0012).
    // A tick returns its targets to nobody, so it reads none of them by returning them (#1129).
    let returned: Option<std::collections::HashSet<String>> =
        request.rules.tick.is_none().then(|| {
            let ids: Vec<&str> = prepared.targets.iter().map(|(_, id)| id.as_str()).collect();
            recover::requested(&prepared.exec_plan, &ids)
        });
    // Their `last_read_at` is written with the run's ledger, on its connection.
    let elapsed = record_and_publish(&mut session, returned.as_ref()).await?;
    if let Some(error) = session.state.usage_error.take() {
        return Err(BarcaError::Usage(error));
    }
    // Once the ledger has consumed intermediate results, explicit target outcomes and their
    // store fetches need only exact target IDs and their partitions. GC still protects paths.
    let mut protected_paths =
        (request.cfg.cache_max_size != barca_model::cache_size::MaxSize::Off).then(Vec::new);
    if let Some(paths) = &mut protected_paths {
        session
            .state
            .spilled_outputs
            .protect_paths(&session.state.results.outputs, paths)?;
    }
    if !prepared.targets.is_empty() {
        let target_ids: std::collections::HashSet<&str> =
            prepared.targets.iter().map(|(_, id)| id.as_str()).collect();
        let outputs = &mut session.state.results.outputs;
        for (_, output) in outputs.extract_if(|id, _| {
            !target_ids.contains(id.as_str())
                && !id
                    .match_indices('[')
                    .any(|(i, _)| target_ids.contains(&id[..i]))
        }) {
            if let Some(paths) = &mut protected_paths {
                paths.push(output.path);
            }
        }
    }
    let mut executed = return_outputs(&mut session, elapsed).await?;
    let outputs = std::mem::take(&mut session.state.results.outputs);
    if let Some(paths) = &mut protected_paths {
        paths.extend(outputs.into_values().map(|output| output.path));
    } else {
        drop(outputs);
    }
    if session.state.phase_error.is_none()
        && session.state.step_failure.is_none()
        && session.state.transfer_error.is_none()
        && !session.started.cancel.is_cancelled()
        && executed.step_failure.is_none()
        // A run that owes a sink proves nothing about the next one: its steps are validated
        // again, which is where a cache hit's owed sink is published (`republish`).
        && session.state.results.owed_sinks.is_empty()
        && let Some(incremental) = &session.state.incremental
    {
        incremental
            .save(
                request.cfg,
                &executed.result.run_id,
                executed.result.steps_executed > 0,
                session.state.decide_state.run_hashes(),
                &session.state.cached_node_ids,
            )
            .await?;
    }
    let own = cache_check_inputs(&mut session, protected_paths);
    let pin = session.state.pin.take();
    let cfg = request.cfg;
    drop(session);
    // The cache size limit after a run: evict if `.barca/` is over its limit. What the run
    // produced, read or returns is never evicted.
    executed.result.cache =
        barca_store::gc::after_command(cfg, &own, pin.as_ref(), request.frontend.manual_nodes)
            .await;
    if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
        let waits = db::lock_waits();
        barca_model::errln!(
            "[trace] metadata db opens {}, lock waits {} (total {:.1}ms, longest {:.1}ms)",
            db::opens(),
            waits.waits,
            waits.total.as_secs_f64() * 1000.0,
            waits.longest.as_secs_f64() * 1000.0
        );
        trace_resources();
    }
    Ok(executed)
}

/// `get` or `run`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
#[serde(rename_all = "snake_case")]
pub enum RunCommand {
    Get,
    Run,
}

impl RunCommand {
    pub fn as_str(self) -> &'static str {
        match self {
            RunCommand::Get => "get",
            RunCommand::Run => "run",
        }
    }
}

/// What a run is given besides its targets: the id to record it under (allocated by the
/// caller, so the id a server answers with is the database id) and what started it.
#[derive(Clone, Debug)]
pub struct RunOptions {
    /// The run id to use; a new one when `None`.
    pub run_id: Option<String>,
    /// Exact server request, including host-only options. Local runs derive their scope.
    pub scope: Option<barca_model::run_scope::RunScope>,
    pub trigger: barca_model::trigger::Trigger,
    /// What hosts the run: [`barca_engine::run_host::LocalHost`] for a run on its own, a
    /// [`barca_model::serve::ServeHost`] for a run of `barca serve`, whose runs share a capacity
    /// (#628) and in-flight asset steps (#654) and whose end is routine (the server owns the
    /// final shutdown backup).
    pub host: std::sync::Arc<dyn barca_engine::run_host::RunHost>,
    /// `--batch` (RFC-0013): the run's override of the `batch=` of the nodes that declare one.
    pub batch: barca_engine::batch::BatchOverride,
    /// Set by `barca serve` for a run its scheduler did not start, while the scheduler is
    /// running: the run reads a sensor as the scheduler last polled it (#1160).
    pub polling: Option<barca_decide::schedule::Polling>,
    /// Set by `barca serve`: when it accepted the run, in seconds since the epoch, for the
    /// run's `timings.queued_seconds` (#951).
    pub accepted_at: Option<f64>,
    /// `barca evaluate`: the nodes this run reads at an artifact chosen for it, as a pin that
    /// lasts the run. A given value, and each input outside what is evaluated at the result
    /// the project recorded. Empty for every other run.
    pub given: Vec<barca_store::pins::Seed>,
}

impl RunOptions {
    /// Whether this run is an evaluation (`barca evaluate`): it holds nodes at artifacts
    /// chosen for the request. Such a run has no effect outside its own state: it reports to
    /// no telemetry integration and publishes no sink (`specs/behavior/evaluate.md`).
    pub fn is_evaluation(&self) -> bool {
        !self.given.is_empty()
    }
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            run_id: None,
            scope: None,
            trigger: barca_model::trigger::Trigger::default(),
            host: barca_engine::run_host::LocalHost::shared(),
            batch: barca_engine::batch::BatchOverride::default(),
            polling: None,
            accepted_at: None,
            given: Vec::new(),
        }
    }
}

#[cfg(test)]
mod store_tests;
