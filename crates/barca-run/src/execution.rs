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

use barca_python::load::build_dag_until;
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

mod blocked;
mod bookkeeping;
mod finalize;
mod frontier;
mod phase;
mod prepare;
mod progress;
mod publisher;
mod republish;
mod select;
mod workers;
use bookkeeping::{LedgerContext, RunEvidence, RunResults};
use finalize::*;
pub(crate) use phase::note;
use phase::*;
use prepare::*;
pub use progress::cached_step_line;
use progress::{
    RunOutcome, batch_line, divided_line, end_of_run_line, env_suffix, failed_step_line, fmt_eta,
    reconcile_total,
};
use select::*;
pub(crate) use workers::upload_pending;
use workers::*;

/// Total schedulable steps in a phase: 1 per unpartitioned step, `partition_keys.len()`
/// for late-expanded ones. Used to keep the live progress-bar total in sync with
/// `dispatch::expand_pending_partitions`, which turns a single planned
/// (`partitions_from`) step into its real per-key count only at dispatch time.
fn phase_step_count(phase: &Phase) -> usize {
    phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .map(|st| {
            if st.partition_keys.is_empty() {
                1
            } else {
                st.partition_keys.len()
            }
        })
        .sum()
}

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
            timings: r.timings,
            metadata_seconds: r.metadata_seconds,
            partition_selection: r.partition_selection,
        }
    }
}

pub(crate) struct ExecuteRequest<'a> {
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

struct Trace {
    start: Instant,
    enabled: bool,
}
/// Flat PID-owned staging, shared with Python's dead-owner cleanup. One prefix
/// per run permits concurrent server runs; no live run's files are swept.
struct UploadSnapshots {
    prefix: std::path::PathBuf,
}
impl UploadSnapshots {
    fn new(run_id: &str) -> Result<Self, BarcaError> {
        let prefix = barca_store::transfer::upload_snapshot_prefix(run_id)?;
        std::fs::create_dir_all(prefix.parent().expect("snapshot prefix has a parent"))
            .map_err(|e| BarcaError::Other(format!("create upload staging: {e}")))?;
        Ok(Self { prefix })
    }
}
impl Drop for UploadSnapshots {
    fn drop(&mut self) {
        let Some(parent) = self.prefix.parent() else {
            return;
        };
        let Some(prefix) = self.prefix.file_name() else {
            return;
        };
        if let Ok(entries) = std::fs::read_dir(parent) {
            for entry in entries.flatten() {
                if entry
                    .file_name()
                    .to_string_lossy()
                    .trim_start_matches('.')
                    .starts_with(prefix.to_string_lossy().as_ref())
                {
                    std::fs::remove_file(entry.path()).ok();
                }
            }
        }
        // Keep the empty PID directory while this process lives. Removing it
        // races another server run that created its guard but has not written
        // a snapshot yet. Python's existing dead-PID cleanup removes it later.
    }
}

struct RunStart {
    trace: Trace,
    cancel: CancellationToken,
    run_id: String,
    run_started: std::time::SystemTime,
    telemetry: Vec<(String, Box<dyn crate::telemetry::Integration>)>,
    transfer_start: Option<barca_store::transfer::Launching>,
    /// The artifact store was checked less than five minutes ago and this run does not
    /// refresh: its transfer helper is started only if the run transfers something (#593).
    store_checked: bool,
    upload_snapshots: Option<UploadSnapshots>,
    /// Where this run's steps prepare their sinks for its publisher (`publisher`).
    sink_staging: std::path::PathBuf,
}
impl RunStart {
    fn begin(request: &ExecuteRequest<'_>) -> Result<Self, BarcaError> {
        let cancel = request.interrupt.cancel.clone();
        let trace = Trace {
            start: Instant::now(),
            enabled: std::env::var("BARCA_TRACE_TIMING").is_ok(),
        };
        let run_id = request
            .options
            .run_id
            .clone()
            .unwrap_or_else(db::generate_run_id);
        let run_started = std::time::SystemTime::now();
        let telemetry = crate::telemetry::configured();
        let cfg = request.cfg;
        let python = request.python;
        // Start remote I/O first so it overlaps parsing and planning: the artifact transfer
        // helper's startup (joined before workers start). Nothing is pulled: this machine's
        // database is the truth for this machine (RFC-0009).
        // Not a task on this stack frame: the helper connects on its own while this function
        // goes on, and the value stops it if this function returns before using it (see
        // `transfer::Launching`, which accepts the hello in a background task).
        let upload_snapshots = cfg
            .remote_artifacts()
            .then(|| UploadSnapshots::new(&run_id))
            .transpose()?;
        // A store checked in the last five minutes is not checked again by a run that does not
        // refresh (#593); `start_workers` still checks it when uploads are pending.
        let store_checked = cfg.remote_artifacts()
            && matches!(request.policy, CachePolicy::CacheAware)
            && !cfg.check_store
            && barca_store::gc::store_checked_recently(cfg);
        let transfer_start = match cfg.remote_artifacts() && !store_checked {
            true => Some(TransferClient::launch(python, cfg, &run_id)?),
            false => None,
        };

        Ok(Self {
            trace,
            cancel,
            run_started,
            telemetry,
            transfer_start,
            store_checked,
            upload_snapshots,
            sink_staging: publisher::staging_dir(&run_id)
                .map_err(|e| BarcaError::Other(format!("sink staging: {e}")))?,
            run_id,
        })
    }
}
#[derive(Default)]
struct RunState {
    results: RunResults,
    incremental: Option<crate::incremental::Incremental>,
    cached_node_ids: std::collections::HashSet<String>,
    decide_state: DecideState,
    phase_error: Option<String>,
    usage_error: Option<String>,
    step_failure: Option<(String, String)>,
    /// Where `step_failure` failed, when its worker said so.
    step_failure_phase: Option<barca_compile::dispatch::ErrorPhase>,
    failed_bases: std::collections::HashSet<String>,
    skipped_bases: std::collections::HashSet<String>,
    /// The keys whose step failed, by base (`PartitionKey::suffix`), and whether a step failed
    /// whole (a run with one target stops at that; a failed key stops only what reads it, #764).
    failed_keys: blocked::Keys,
    whole_failure: bool,
    /// The keys not computed because the same key of an input failed or was blocked, by base.
    blocked_keys: blocked::Keys,
    logs_buffer: barca_db::run_logs::Recorder,
    steps_executed: usize,
    total_steps: usize,
    total_estimated: f64,
    elapsed_so_far: f64,
    completed_steps: usize,
    recorded_progress: Option<(usize, usize)>,
    store_paths: HashMap<String, String>,
    transfer_error: Option<String>,
    /// What this run left unpublished in the artifact store (#390), for the run JSON.
    uploads: Option<barca_store::results::UploadsReport>,
    /// The sinks this run left unpublished (#1006), for the run JSON.
    sinks: Option<barca_store::results::SinksReport>,
    /// Where the run's wall time went (#1160), for the run JSON: filled as the run goes.
    timings: barca_store::results::RunTimings,
    /// When the last span of `timings` ended, in seconds since the run began.
    timed_to: f64,
    /// Coordinator time recording results, when the run made a batched call, for the run JSON.
    metadata_seconds: Option<f64>,
    /// Targets whose copy here and copy in the store differed, re-uploaded from here without
    /// a step running (RFC-0009 `mismatch`); each gets the changed-bytes warning.
    repaired_mismatches: Vec<String>,
    cached_steps: recover::CachedSteps,
    held_cached_lines: Vec<String>,
    /// The results this run holds while it is in flight (the cache size limit leaves them).
    pin: Option<barca_store::gc::Pin>,
    /// Artifact paths (as recorded) handed to steps as inputs: `last_read_at` moves for them.
    read_paths: std::collections::HashSet<String>,
    /// `--partition`: the plan's narrowing, with the counts of keys known once a source ran.
    narrowing: Option<barca_compile::selection::Narrowing>,
    /// Every key of each partitioned asset with a dataset sink, for deleting removed keys.
    dataset_keys: HashMap<String, barca_engine::dataset_sinks::DatasetKeys>,
    /// The next run-local batched call number (RFC-0013).
    next_call: u64,
    /// How many of the coordinator's batched call attempts the run has recorded.
    call_attempts_read: usize,
    /// Steps another run of the server computed (#654), until their node is read.
    from_others: Vec<String>,
    /// The planned phase of the work being prepared or read, and of `step_failure`: of
    /// failures in several phases, the run reports the one in the earliest (as a run that
    /// finished each phase before the next did), whichever failed first (#1192).
    failure_rank: usize,
    step_failure_rank: usize,
    /// Exact cost history read while steps were prepared, for the cost model: applied when
    /// the steps are loaded (a preparation beside running steps does not hold the model).
    cost_seeds: Vec<(String, barca_model::node_estimate::NodeEstimate)>,
    /// What the workers reported while the run was preparing steps (`prepare_beside`), in
    /// order: handed to the step and event callbacks as soon as the preparation is over.
    reported: Vec<Reported>,
}

/// One call the worker pool made to the run's callbacks while they could not be run.
enum Reported {
    Step(String, serde_json::Value, u32),
    Event(barca_model::RunEvent),
}

impl RunState {
    /// Remember a step failure as the one the run reports, unless it already has one from
    /// an earlier planned phase or the same one.
    fn note_step_failure(
        &mut self,
        node: String,
        message: String,
        phase: Option<barca_compile::dispatch::ErrorPhase>,
    ) {
        if self.step_failure.is_none() || self.failure_rank < self.step_failure_rank {
            self.step_failure = Some((node, message));
            self.step_failure_phase = phase;
            self.step_failure_rank = self.failure_rank;
        }
    }
}
// Fields drop in the same order as the original run locals: recorder, workers, store.
struct RunSession<'a, 'r> {
    request: &'a ExecuteRequest<'r>,
    prepared: &'a Prepared,
    state: RunState,
    recorder: Option<StepRecorder>,
    /// Publishes the sinks the steps prepared, while the steps go on (`publisher`).
    publisher: publisher::SinkPublisher,
    pool: Option<barca_engine::io_loop::WorkerPool>,
    /// The run's Datadog exporter, when that integration is on.
    datadog: Option<std::sync::Arc<crate::telemetry::datadog::Dispatch>>,
    store: Option<StoreSync>,
    pb: Option<indicatif::ProgressBar>,
    cost_model: barca_engine::cost::CostModel,
    started: RunStart,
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
    started: RunStart,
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
        ledger.prepare(request.cfg, true).await?;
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
    let returned: Vec<String> = if request.rules.tick.is_some() {
        Vec::new()
    } else {
        let ids: Vec<&str> = prepared.targets.iter().map(|(_, id)| id.as_str()).collect();
        let requested = recover::requested(&prepared.exec_plan, &ids);
        session
            .state
            .results
            .outputs
            .iter()
            .filter(|(id, _)| requested.contains(recover::base_of(id)))
            .map(|(_, o)| o.path.clone())
            .collect()
    };
    session.state.read_paths.extend(returned);
    // A result read within the last hour keeps its stamp (`cache::READ_STAMP_REFRESH`).
    let recent = &session.state.decide_state.recently_read;
    let mut read: Vec<String> = session
        .state
        .read_paths
        .iter()
        .filter(|p| !recent.contains(*p))
        .cloned()
        .collect();
    read.sort();
    // Their `last_read_at` is written with the run's ledger, on its connection.
    let elapsed = record_and_publish(&mut session, &read).await?;
    if let Some(error) = session.state.usage_error.take() {
        return Err(BarcaError::Usage(error));
    }
    let mut executed = return_outputs(&mut session, elapsed).await?;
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
    let own = cache_check_inputs(&session, &executed);
    let pin = session.state.pin.take();
    let cfg = request.cfg;
    drop(session);
    // The cache size limit after a run: evict if `.barca/` is over its limit. What the run
    // produced, read or returns is never evicted.
    executed.result.cache =
        barca_store::gc::after_command(cfg, &own, pin.as_ref(), barca_python::manual::manual_nodes)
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

#[cfg(unix)]
fn trace_cpu_ms() -> f64 {
    // SAFETY: getrusage writes only this initialized output struct.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
        return 0.;
    }
    (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) as f64 * 1000.
        + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64 / 1000.
}
#[cfg(not(unix))]
fn trace_cpu_ms() -> f64 {
    0.
}

#[cfg(unix)]
fn trace_resources() {
    // SAFETY: rusage is a plain C output struct and the pointer stays valid for the call.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
        return;
    }
    let cpu_ms = (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) as f64 * 1000.
        + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64 / 1000.;
    #[cfg(target_os = "macos")]
    let peak_kib = usage.ru_maxrss / 1024;
    #[cfg(not(target_os = "macos"))]
    let peak_kib = usage.ru_maxrss;
    // Linux rusage can retain a spawning interpreter's pre-exec high-water mark.
    // VmHWM belongs to this executable's address space alone.
    #[cfg(target_os = "linux")]
    let peak_kib = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|n| n.parse::<i64>().ok())
        })
        .unwrap_or(peak_kib);
    barca_model::errln!("[trace] coordinator resources peak_kib={peak_kib} cpu_ms={cpu_ms:.3}");
}
#[cfg(not(unix))]
fn trace_resources() {}

/// Wait for the run's publisher (`publisher`): every sink the steps prepared is then at its
/// path, or owed. An owed sink fails neither its step nor the run (#1006): it is warned
/// about, reported in the run JSON's `sinks`, and published by the next run.
async fn publish_sinks(session: &mut RunSession<'_, '_>) {
    let waiting = session.publisher.waiting();
    let started = Instant::now();
    let cancel = session.started.cancel.clone();
    let cancelled = {
        let drain = session.publisher.drain();
        tokio::pin!(drain);
        let mut progress = tokio::time::interval_at(
            tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(10),
        );
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break true,
                _ = &mut drain => break false,
                _ = progress.tick(), if waiting > 0 => note(
                    &session.pb,
                    &format!(
                        "[barca] still publishing sinks ({:.0}s)",
                        started.elapsed().as_secs_f64()
                    ),
                ),
            }
        }
    };
    let published = session
        .publisher
        .stop(if cancelled {
            "the run was cancelled before the sink was published"
        } else {
            "the sink publisher stopped before it published the sink"
        })
        .await;
    trace_point!(
        session.started.trace,
        "sinks_published ({} sinks, {waiting} waited for)",
        published.len()
    );
    session.state.results.settle_sinks(published);
    // With what a cache hit's republishing left owed (`republish`).
    warn_owed_sinks(session);
}

/// One warning for the sinks that are owed, and the run JSON's `sinks`.
fn warn_owed_sinks(session: &mut RunSession<'_, '_>) {
    let owed = &session.state.results.owed_sinks;
    let Some(report) = session.state.results.sinks_report() else {
        return;
    };
    let shown: Vec<String> = owed
        .iter()
        .take(3)
        .map(|(node, sink, _)| format!("{node} -> {sink}"))
        .collect();
    note(
        &session.pb,
        &format!(
            "[barca] warning: {} sink{} not published ({}{}): {}; the steps' results are \
             recorded, and the next run publishes the sink{}",
            owed.len(),
            if owed.len() == 1 { "" } else { "s" },
            shown.join(", "),
            if owed.len() > shown.len() {
                ", ..."
            } else {
                ""
            },
            report.error.as_deref().unwrap_or("unknown"),
            if owed.len() == 1 { "" } else { "s" },
        ),
    );
    session.state.sinks = Some(report);
}

/// Delete the keys that assets with a dataset sink no longer have (`barca_engine::dataset_sinks`).
/// Not after a cancelled or broken run: its key sets may be incomplete.
async fn prune_dataset_sinks(session: &mut RunSession<'_, '_>) {
    let datasets = std::mem::take(&mut session.state.dataset_keys);
    if datasets.is_empty()
        || session.started.cancel.is_cancelled()
        || session.state.phase_error.is_some()
        || session.state.usage_error.is_some()
        || session.state.transfer_error.is_some()
    {
        return;
    }
    let lines = barca_engine::dataset_sinks::prune(
        datasets,
        session.request.python,
        session.request.cfg.storage_options_json.as_deref(),
    )
    .await;
    for line in lines {
        note(&session.pb, &line);
    }
}

/// What a run protects from the cache size limit: everything it produced, read or returns (as
/// recorded paths), its run hashes, and the `Manual` nodes of its DAG.
fn cache_check_inputs(session: &RunSession<'_, '_>, executed: &Executed) -> barca_store::gc::Own {
    // Every path `get` prints or returns, including each partition key of a partitioned target.
    let returned = executed
        .result
        .final_output
        .iter()
        .chain(executed.result.partitions.iter().flatten().map(|(_, o)| o))
        .chain(executed.targets.iter().flat_map(|(_, t)| {
            t.final_output
                .iter()
                .chain(t.partitions.iter().flatten().map(|(_, o)| o))
        }))
        .map(|o| o.path.clone())
        // A tick's targets are handed to nobody: only what it produced or read is its own.
        .filter(|_| session.request.rules.tick.is_none());
    let mut read: Vec<String> = session
        .state
        .read_paths
        .iter()
        .cloned()
        .chain(returned)
        .collect();
    read.sort();
    read.dedup();
    barca_store::gc::Own {
        nodes: session
            .state
            .incremental
            .as_ref()
            .map(|i| i.cached.keys().cloned().collect())
            .unwrap_or_default(),
        recorded: read
            .into_iter()
            .chain(
                session
                    .state
                    .results
                    .outputs
                    .values()
                    .map(|o| o.path.clone()),
            )
            .chain(session.state.store_paths.values().cloned())
            .collect(),
        run_hashes: session
            .state
            .decide_state
            .run_hashes()
            .values()
            .cloned()
            .collect(),
        manual: session
            .prepared
            .dag
            .graph
            .node_weights()
            .filter(|n| n.decl.freshness == barca_model::model::Freshness::Manual)
            .map(|n| n.id.clone())
            .collect(),
        wrote_nothing: session.state.steps_executed == 0 && session.store.is_none(),
    }
}
/// After the steps ran: say which `Manual` nodes this run read as they are although they are
/// stale, now that the sensors it polled are known (not under a tick, which reads them
/// silently). The step report of each gets the stale wording too.
async fn note_stale_pins(session: &mut RunSession<'_, '_>) -> Result<(), BarcaError> {
    let request = session.request;
    if session.prepared.pinned.is_empty() || request.rules.tick.is_some() {
        return Ok(());
    }
    let cache = barca_decide::cache::CacheReader::for_config(request.cfg).await?;
    let dag = &session.prepared.dag;
    let state = &session.state.decide_state;
    let mut found: Vec<(&str, bool)> = Vec::new();
    for id in dag.topo_order() {
        let Some(pin) = session.prepared.pinned.get(id) else {
            continue;
        };
        if pin.user.is_some() || session.prepared.paused.contains(id) {
            continue;
        }
        let stale = barca_decide::freshness::is_stale(
            &cache,
            dag,
            id,
            &pin.run_hash,
            state.run_hashes(),
            &state.sensor_outputs,
        )
        .await;
        found.push((id, stale));
    }
    drop(cache);
    for (id, stale) in found {
        if stale {
            note(
                &session.pb,
                &barca_decide::freshness::stale_note(dag, id, request.file_args),
            );
        }
        if let Some(report) = session
            .state
            .results
            .reports
            .iter_mut()
            .find(|r| r.id == id)
        {
            report.detail = Some(
                barca_decide::cache::Held::Manual { stale }
                    .detail()
                    .to_string(),
            );
        }
    }
    Ok(())
}

/// Average step times by node id, for the ETA.
type AvgTimes = HashMap<String, f64>;

async fn open_state(
    request: &ExecuteRequest<'_>,
    prepared: &Prepared,
    started: &mut RunStart,
) -> Result<(barca_engine::cost::CostModel, AvgTimes, AvgTimes), BarcaError> {
    let cfg = request.cfg;
    let run_id = &started.run_id;
    let command_label = request.command_label;
    let file_args = request.file_args;
    let target_label = &prepared.target_label;
    let exec_plan = &prepared.exec_plan;
    barca_model::layout::ensure_env_dirs(&cfg.env)?;
    let db_path = cfg.db_path.clone();

    // One visit to the database: initialize it, record the run, and read the cost estimates
    // and the average step times the progress bar's ETA is made of.
    let (node_ids, base_ids) = eta_ids(exec_plan);
    let definitions = barca_decide::changes::definition_rows(
        &prepared.dag,
        exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .map(|st| st.step_id.base_id()),
    );
    let db::StartedRun {
        cost_estimates,
        avg_elapsed,
        partitioned_avg_elapsed,
    } = db::start_run(
        &db_path,
        db::NewRun {
            run_id,
            command: command_label,
            files: &db::encode_files(file_args),
            target: target_label.as_deref(),
            steps_total: Some(exec_plan.total_steps),
            job: Some(&prepared.job_name),
            trigger: &request.options.trigger,
            // The run's steps are traced with the integration `execution::workers` starts for
            // the same `BARCA_TELEMETRY`.
            traced: crate::telemetry::is_on("datadog"),
            scope: Some(&request.scope()),
        },
        &node_ids,
        &base_ids,
        &definitions,
    )
    .await?;
    if let Some(tx) = &request.event_tx {
        let _ = tx.send(barca_model::RunEvent::RunStarted {
            run_id: run_id.clone(),
        });
    }
    trace_point!(
        started.trace,
        "db_run_started ({} unpartitioned, {} partitioned base ids)",
        node_ids.len(),
        base_ids.len()
    );

    if let CachePolicy::RefreshAll { since } | CachePolicy::RefreshSelective { since, .. } =
        &request.policy
    {
        let scope = {
            let cache = barca_decide::cache::CacheReader::for_config(cfg).await?;
            barca_decide::cache::refresh_scope(
                &prepared.dag,
                &request.policy,
                exec_plan,
                &cache,
                &prepared.pinned,
                &prepared.user_pins,
                request.partition.as_ref(),
            )
            .await?
        };
        if let Some(ledger) = barca_store::ledger::attached(cfg) {
            ledger
                .invalidate_refresh(&barca_store::ledger::RefreshRequest {
                    run_id: run_id.to_string(),
                    accepted_at: *since,
                    nodes: scope.clone(),
                })
                .await?;
            ledger
                .prefetch(barca_decide::cache::cone_keys(
                    &prepared.dag,
                    &exec_plan.phases,
                ))
                .await?;
        }
        db::materializations::invalidate_refresh_scope(&db_path, run_id, *since, &scope).await?;
    }

    // Measured-cost model: seed from persisted estimates so batch sizing is
    // pre-warmed — the cold-start probe is paid once ever per stable node,
    // not once per run.
    let mut cost_model = barca_engine::cost::CostModel::new();
    cost_model.seed(cost_estimates);

    Ok((cost_model, avg_elapsed, partitioned_avg_elapsed))
}

/// The ids whose average step time the ETA needs: the unpartitioned nodes (exact lookup), and
/// the base ids of partitioned ones (a `LIKE` lookup).
fn eta_ids(exec_plan: &ExecutionPlan) -> (Vec<String>, Vec<String>) {
    let steps = || {
        exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
    };
    let unpartitioned = steps()
        .filter(|st| st.partition_keys.is_empty())
        .map(|st| st.step_id.display())
        .collect();
    let partitioned = steps()
        .filter(|st| !st.partition_keys.is_empty())
        .map(|st| st.step_id.base_id().to_string())
        .collect();
    (unpartitioned, partitioned)
}
fn prepare_progress(
    exec_plan: &ExecutionPlan,
    avg_times: &AvgTimes,
    partitioned_avg_times: &AvgTimes,
    agent_mode: bool,
) -> (Option<indicatif::ProgressBar>, f64) {
    // Progress bar setup. `total_steps` starts as the plan-time estimate and
    // grows as dynamic (`partitions_from`) phases expand at dispatch time —
    // see the `phase_step_count` reconciliation below.
    let total_steps = exec_plan.total_steps;
    let (unpartitioned_node_ids, _) = eta_ids(exec_plan);
    let total_estimated: f64 = unpartitioned_node_ids
        .iter()
        .filter_map(|nid| avg_times.get(nid))
        .sum::<f64>()
        + exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .filter(|st| !st.partition_keys.is_empty())
            .filter_map(|st| {
                let base = st.step_id.base_id().to_string();
                partitioned_avg_times
                    .get(&base)
                    .map(|avg| avg * st.partition_keys.len() as f64)
            })
            .sum::<f64>();

    // Create indicatif progress bar for human mode, plain text for agent mode.
    let pb = if !agent_mode && total_steps > 0 {
        use indicatif::{ProgressBar, ProgressStyle};
        let bar = ProgressBar::new(total_steps as u64);
        bar.set_style(
            ProgressStyle::with_template(
                "[barca] {prefix} {bar:20.cyan/dim} {pos}/{len} | {wide_msg}",
            )
            .unwrap()
            .progress_chars("█▓░"),
        );
        if total_estimated > 0.0 {
            bar.set_prefix(format!("{}left", fmt_eta(total_estimated)));
        } else {
            bar.set_prefix("        ");
        }
        bar.set_message("");
        // Every stderr line from here on (the store check, a fetch, a warning) is written above
        // the bar, not into it.
        barca_model::term::above_progress_bar(&bar);
        Some(bar)
    } else {
        None
    };

    (pb, total_estimated)
}
async fn open_run<'a, 'r>(
    request: &'a ExecuteRequest<'r>,
    prepared: &'a Prepared,
    mut started: RunStart,
) -> Result<RunSession<'a, 'r>, BarcaError> {
    if let Some(wait) = barca_model::test_hooks::before_start_workers() {
        tokio::time::sleep(wait).await;
    }
    let (cost_model, avg_times, partitioned_avg_times) =
        open_state(request, prepared, &mut started).await?;
    let (pb, total_estimated) = prepare_progress(
        &prepared.exec_plan,
        &avg_times,
        &partitioned_avg_times,
        request.agent_mode,
    );
    let (store, pool, datadog, recorder) =
        match start_workers(request, prepared, &mut started, &pb).await {
            Ok(workers) => workers,
            Err(error) => {
                if let Some(bar) = &pb {
                    bar.finish_and_clear();
                }
                let status = if matches!(error, BarcaError::Cancelled) {
                    "cancelled"
                } else {
                    "failed"
                };
                let line = match barca_engine::interrupt::cancel_reason() {
                    Some(reason) if matches!(error, BarcaError::Cancelled) => {
                        format!("[barca] run cancelled: {reason}")
                    }
                    _ => format!("[barca] {error}"),
                };
                db::insert_logs(
                    &request.cfg.db_path,
                    &started.run_id,
                    &[barca_db::run_logs::RecordedLine::barca(line)],
                )
                .await?;
                db::finish_run(
                    &request.cfg.db_path,
                    &started.run_id,
                    status,
                    0,
                    0,
                    started.trace.start.elapsed().as_secs_f64(),
                )
                .await?;
                return Err(error);
            }
        };
    let mut state = RunState {
        total_steps: prepared.exec_plan.total_steps,
        total_estimated,
        narrowing: prepared.narrowing.clone(),
        ..Default::default()
    };
    // Lines are spooled as they arrive, so `barca logs -f` can read a run still in progress.
    state.logs_buffer.spool_to(barca_db::run_logs::spool_path(
        &request.cfg.db_path,
        &started.run_id,
    ));
    state.incremental = crate::incremental::Incremental::open(
        &prepared.dag,
        &prepared.exec_plan,
        request.cfg,
        &request.policy,
        request.partition.is_some(),
        // What a pin or a pause holds. A `Manual` node holds itself by its declaration,
        // which its proof's signature covers.
        prepared
            .pinned
            .iter()
            .filter(|(id, pin)| {
                pin.user.is_some()
                    || prepared
                        .dag
                        .get_node(id)
                        .is_some_and(|n| n.decl.freshness != barca_model::model::Freshness::Manual)
            })
            .map(|(id, _)| id.clone())
            .collect(),
    )
    .await?;
    state.decide_state.pinned = prepared.pinned.clone();
    state.decide_state.tick = request.rules.tick.clone();
    if let Some(polling) = &request.options.polling
        && request.rules.tick.is_none()
    {
        state.decide_state.polled_due = barca_decide::schedule::last_due(&prepared.dag, polling);
    }
    Ok(RunSession {
        publisher: publisher::SinkPublisher::new(
            request.python,
            request.cfg.storage_options_json.as_deref(),
            started.sink_staging.clone(),
        ),
        request,
        prepared,
        started,
        state,
        cost_model,
        pb,
        store,
        pool: Some(pool),
        datadog,
        recorder: Some(recorder),
    })
}
/// Run what the coordinator holds until a node of it is over (or nothing is left). With
/// `run` false, only hand the callbacks what the workers reported during a preparation.
async fn run_pool(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    run: bool,
) {
    let cached = cached_count(&session.state);
    let reported = std::mem::take(&mut session.state.reported);
    if !run && reported.is_empty() {
        return;
    }
    session
        .cost_model
        .seed_exact(std::mem::take(&mut session.state.cost_seeds));
    let (phase_err, phase_elapsed, phase_completed, phase_total) = dispatch_phase(DispatchPhase {
        reported,
        run,
        coord,
        pool: session.pool.as_mut().expect("workers started"),
        datadog: session.datadog.clone(),
        cost_model: &mut session.cost_model,
        decide_state: &session.state.decide_state,
        store: &mut session.store,
        publisher: &mut session.publisher,
        recorder: session.recorder.as_ref().expect("recorder started"),
        run_id: &session.started.run_id,
        store_paths: &mut session.state.store_paths,
        dag: &session.prepared.dag,
        pb: &session.pb,
        agent_mode: session.request.agent_mode,
        total_estimated: session.state.total_estimated,
        elapsed_so_far: session.state.elapsed_so_far,
        completed_steps: session.state.completed_steps + cached,
        cached_steps: cached,
        total_steps: session.state.total_steps,
        event_tx: &session.request.event_tx,
        logs_buffer: &mut session.state.logs_buffer,
        step_durations: &mut session.state.results.durations,
        cancel: &session.started.cancel,
    })
    .await;
    session.state.elapsed_so_far = phase_elapsed;
    session.state.completed_steps = phase_completed.saturating_sub(cached);
    session.state.total_steps = phase_total;
    if let Err(e) = phase_err
        && session.state.phase_error.is_none()
    {
        session.state.phase_error = Some(e);
    }
}
/// Steps another run of the server finished while this run waited for them (#654): cache
/// hits here. The owner recorded them; this run records no row and uploads nothing. A step
/// is told when its node is read (`phase_outputs` has it); until then it waits in
/// `from_others`.
fn computed_by_other_runs(
    session: &mut RunSession<'_, '_>,
    phase_outputs: &HashMap<String, OutputRef>,
) {
    let Some(pool) = session.pool.as_mut() else {
        return;
    };
    session
        .state
        .from_others
        .extend(pool.take_from_other_runs());
    let (read, waiting): (Vec<String>, Vec<String>) =
        std::mem::take(&mut session.state.from_others)
            .into_iter()
            .partition(|id| phase_outputs.contains_key(id));
    session.state.from_others = waiting;
    for node_id in read {
        session.state.steps_executed = session.state.steps_executed.saturating_sub(1);
        // Not executed here: no attempts of this run's.
        session.state.results.attempts.remove(&node_id);
        barca_decide::cache::computed_by_another_run(
            &mut session.state.results.reports,
            &node_id,
            phase_outputs.get(&node_id).map(|o| o.path.as_str()),
        );
        if session.request.agent_mode {
            barca_model::run_line!(
                Agent,
                "{}",
                cached_step_line(&session.prepared.dag, &node_id)
            );
        }
        session.state.cached_node_ids.insert(node_id);
    }
}
/// Read the outputs of `items`: the items of the nodes that are over.
fn collect_outputs(
    session: &mut RunSession<'_, '_>,
    coord: &barca_engine::coordinator::Coordinator,
    items: &[barca_engine::coordinator::ItemId],
) -> HashMap<String, OutputRef> {
    let mut phase_outputs: HashMap<String, dispatch::OutputRef> = HashMap::new();
    for &item_id in items {
        let Some(artifact) = coord.output(item_id) else {
            continue;
        };
        let item = coord.item(item_id);
        let node_id = item.step_id.display();
        let artifact_val = &serde_json::to_value(artifact).unwrap_or_default();
        let oref = session
            .state
            .results
            .record_output(&node_id, artifact_val, item.attempts);
        // A sensor's or `Manual` asset's output hash: its consumers, decided once it is over,
        // fold it into their run hashes (#183, #548).
        if barca_decide::cache::folds_output(&session.prepared.dag, item.step_id.base_id())
            && session
                .state
                .decide_state
                .run_hashes()
                .contains_key(&node_id)
            && let Some(h) = artifact_val.get("content_hash").and_then(|v| v.as_str())
        {
            let revision = barca_engine::observation::from_artifact(
                artifact_val,
                session.state.decide_state.sensor_outputs.get(&node_id),
                &session.started.run_id,
                &node_id,
            )
            .unwrap_or_else(|| h.to_owned());
            session
                .state
                .decide_state
                .sensor_outputs
                .insert(node_id.clone(), revision);
        }
        phase_outputs.insert(node_id, oref);
    }

    phase_outputs
}
/// Read the failures and skips of `items`. True when a step among them failed whole.
async fn collect_failures(
    session: &mut RunSession<'_, '_>,
    coord: &barca_engine::coordinator::Coordinator,
    items: &[barca_engine::coordinator::ItemId],
) -> bool {
    // Collect failures — parallel branch failures (group members) are
    // contained within the group and surfaced as ParallelError to the parent,
    // so they should NOT abort the entire phase.
    //
    // A Ctrl-C in a terminal reaches the workers as well as this process, and a worker
    // may report its step's KeyboardInterrupt before the cancellation is seen here. That
    // step was interrupted, not failed: it gets no `failed` line and no failed row. When
    // such a report came first, give this process's own signal a moment to arrive.
    let interrupted = |message: &str| message.starts_with("KeyboardInterrupt");
    let failed_items: Vec<(barca_engine::coordinator::ItemId, &str)> = items
        .iter()
        .filter_map(|&id| coord.failure(id).map(|message| (id, message)))
        .collect();
    if !session.started.cancel.is_cancelled() && failed_items.iter().any(|(_, m)| interrupted(m)) {
        let grace = std::time::Duration::from_millis(250);
        let _ = tokio::time::timeout(grace, session.started.cancel.cancelled()).await;
    }
    let remaining = barca_model::run_explain::WORKER_FAILURE_LIMIT
        .saturating_sub(session.state.results.worker_failures.len());
    for (id, first_error) in items
        .iter()
        .filter_map(|id| Some((id, coord.worker_failures().get(id)?)))
        .take(remaining)
    {
        let retry_error = coord
            .failure(*id)
            .map(barca_model::run_explain::bounded_worker_error);
        session
            .state
            .results
            .worker_failures
            .push(barca_model::run_explain::WorkerFailure {
                node_id: coord.item(*id).step_id.display(),
                first_error: first_error.clone(),
                retry_error,
                recovered: coord.output(*id).is_some(),
            });
    }
    session
        .state
        .results
        .worker_failures
        .sort_by(|a, b| a.node_id.cmp(&b.node_id));
    let cancelled = session.started.cancel.is_cancelled();
    let mut first_non_group_failure: Option<(String, String)> = None;
    let mut first_failure_phase = None;
    let mut whole = false;
    for (item_id, error_msg) in failed_items {
        let item = coord.item(item_id);
        if item.group.is_some() {
            // Parallel branch failure — handled by the group/parent, not a phase error.
            continue;
        }
        if cancelled && interrupted(error_msg) {
            continue;
        }
        let node_id = item.step_id.display();
        session
            .state
            .results
            .attempts
            .insert(node_id.clone(), item.attempts);
        if error_msg.starts_with(BLOCKED_ARTIFACT_PATH) {
            // The step ran; its result could not be written because barca's artifact
            // directory is in a state barca cannot repair. Infrastructure (exit 3), not a
            // failed step: there is nothing in the step to fix.
            let why = error_msg
                .strip_prefix(BLOCKED_ARTIFACT_PATH)
                .map_or(error_msg, |m| m.trim_start_matches([':', ' ']));
            session.state.transfer_error.get_or_insert(format!(
                "the result of {node_id} could not be written: {why}"
            ));
            session
                .state
                .failed_bases
                .insert(item.step_id.base_id().to_string());
            session.state.whole_failure = true;
            whole = true;
            continue;
        }
        if session.request.agent_mode {
            barca_model::run_line!(
                Agent,
                "{}{}",
                failed_step_line(&node_id, error_msg),
                if item.attempts > 1 {
                    format!(" attempts={}", item.attempts)
                } else {
                    String::new()
                }
            );
        }
        let phase = coord.failure_phase(item_id);
        if first_non_group_failure.is_none() {
            first_non_group_failure = Some((node_id.clone(), error_msg.to_string()));
            first_failure_phase = phase;
        }
        session
            .state
            .failed_bases
            .insert(item.step_id.base_id().to_string());
        if item.step_id.partition.is_empty() {
            session.state.whole_failure = true;
            whole = true;
        } else {
            session
                .state
                .failed_keys
                .entry(item.step_id.base_id().to_string())
                .or_default()
                .insert(item.step_id.partition.suffix());
        }
        let failure = session.state.results.record_failure(
            node_id,
            "WorkerError",
            error_msg.to_string(),
            item.attempts,
            coord.failure_clock(item_id),
            phase,
        );
        // The failed step's trace goes out now, not at the end of the run.
        if let Some(datadog) = &session.datadog {
            datadog.step_failed(failure);
        }
    }

    // Steps the coordinator skipped because an input loaded with them failed.
    // They never executed, so they do not count in `steps_executed`. A skipped key is
    // reported on its own (#764); its node is skipped only when none of its keys ran.
    let ran: std::collections::HashSet<&str> = items
        .iter()
        .filter(|id| coord.output(**id).is_some())
        .map(|id| coord.item(*id).step_id.base_id())
        .collect();
    let mut keyed: std::collections::HashSet<String> = std::collections::HashSet::new();
    for &item_id in items.iter().filter(|id| coord.was_skipped(**id)) {
        let item = coord.item(item_id);
        if item.group.is_some() {
            continue;
        }
        if let Some((reason, elapsed)) = coord.explicit_skips().get(&item_id) {
            session
                .state
                .results
                .task_skips
                .push(barca_model::step_result::TaskSkip {
                    node_id: item.step_id.display(),
                    reason: reason.clone(),
                    elapsed_seconds: *elapsed,
                    attempts: item.attempts,
                });
        } else {
            session.state.steps_executed = session.state.steps_executed.saturating_sub(1);
        }
        let base = item.step_id.base_id().to_string();
        if item.step_id.partition.is_empty() {
            session.state.skipped_bases.insert(base);
            continue;
        }
        let key = item.step_id.partition.suffix();
        let cause = blocked::cause(&failures(session), &base, &key);
        let report = blocked::report(&session.prepared.dag, &base, &cause);
        // Its node's report counted the key among those that run: it was decided before
        // the input's key failed (they were loaded together, or the node beside its input).
        if let Some(counted) = session
            .state
            .results
            .reports
            .iter_mut()
            .filter(|r| r.id == base)
            .filter_map(|r| r.partitions.as_mut())
            .filter(|p| p.will_run > 0)
            .max_by_key(|p| p.will_run_keys.contains(&key))
        {
            counted.will_run -= 1;
            counted.will_run_keys.retain(|k| *k != key);
        }
        session.state.results.reports.push(report);
        session
            .state
            .blocked_keys
            .entry(base.clone())
            .or_default()
            .insert(key);
        keyed.insert(base);
    }
    for base in keyed {
        if !ran.contains(base.as_str()) && !session.state.failed_bases.contains(&base) {
            session.state.skipped_bases.insert(base);
        }
    }

    // Remember the step failure the run reports (it does not overwrite an infrastructure
    // error).
    if let Some((node, message)) = first_non_group_failure {
        session
            .state
            .note_step_failure(node, message, first_failure_phase);
    }
    whole
}
/// Everything the run keeps of `items`, which are over: their outputs, the attempts of their
/// batched calls, their failures and skips. True when a step among them failed whole.
async fn collect_items(
    session: &mut RunSession<'_, '_>,
    coord: &barca_engine::coordinator::Coordinator,
    items: &[barca_engine::coordinator::ItemId],
    bases: &[&str],
) -> Result<bool, BarcaError> {
    let phase_outputs = collect_outputs(session, coord, items);
    for attempt in &coord.call_attempts()[session.state.call_attempts_read..] {
        session.state.results.record_call_attempt(attempt);
        if let Some(line) = attempt.line() {
            session.state.logs_buffer.push_note(line);
        }
    }
    session.state.call_attempts_read = coord.call_attempts().len();
    computed_by_other_runs(session, &phase_outputs);
    record_cached_progress(session).await?;
    let whole = collect_failures(session, coord, items).await;
    // Everything the run keeps of these items is recorded now: their outputs go before the
    // items are released, not after (#655).
    session
        .state
        .results
        .merge_plan_outputs(phase_outputs, session.state.decide_state.run_hashes());
    if let Some(incremental) = &mut session.state.incremental {
        incremental.observe_nodes(
            &session.prepared.dag,
            bases.iter().copied(),
            &session.state.results.outputs,
            session.state.decide_state.run_hashes(),
            &session.state.decide_state.sensor_outputs,
            &session.state.results.observations,
        );
    }
    Ok(whole)
}
fn finish_queue<'p>(session: &mut RunSession<'_, '_>, queue: impl Iterator<Item = Work<'p>>) {
    // Whatever is still queued when the loop ends was never dispatched, whatever ended it (a
    // failed step, a failed recompute, cancellation, an infrastructure error). A step that had
    // been decided to run and was waiting for an input must not be reported as having run: it
    // is skipped, like a step the coordinator never started.
    for work in queue {
        if let Work::Ready(phase) = work {
            for step in phase.streams.iter().flat_map(|s| &s.steps) {
                session
                    .state
                    .skipped_bases
                    .insert(step.step_id.base_id().to_string());
            }
        }
    }
    // A cached step whose `cached` line was held back and that was not computed again after
    // all is announced now.
    for id in std::mem::take(&mut session.state.held_cached_lines) {
        if session.state.cached_node_ids.contains(&id)
            || (session
                .state
                .incremental
                .as_ref()
                .is_some_and(|i| i.unseeded_fresh(&id))
                && !session.state.results.attempts.contains_key(&id))
        {
            barca_model::run_line!(Agent, "{}", cached_step_line(&session.prepared.dag, &id));
            barca_model::lines::Lines::current().cached_step(&id);
        }
    }
}
struct PlannedCalls {
    calls: Vec<(String, Vec<String>)>,
    errors: Vec<(String, String)>,
}

struct BatchKeys {
    base: String,
    ordered: Vec<(usize, String)>,
}

/// Group the keys of each batched node in `phase` into calls (RFC-0013): `(call id, the
/// display ids of its keys in key order)`. Only the keys that run are in the phase, so only
/// those are grouped. A node whose grouping cannot be made (a `batches_by` function that
/// raises, `strict=True` with a key in no group) is returned with why, to be failed.
async fn plan_calls(
    dag: &Dag,
    over: &barca_engine::batch::BatchOverride,
    phase: &Phase,
    python: &std::path::Path,
    next_call: &mut u64,
    cancel: &CancellationToken,
) -> PlannedCalls {
    let mut keys_of: Vec<BatchKeys> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for step in phase.streams.iter().flat_map(|s| &s.steps) {
        if step.partition_keys.is_empty() {
            continue;
        }
        let base = step.step_id.base_id();
        let Some(node) = dag.get_node(base) else {
            continue;
        };
        if node.decl.batch.is_none() {
            continue;
        }
        let i = *index.entry(base.to_string()).or_insert_with(|| {
            keys_of.push(BatchKeys {
                base: base.to_string(),
                ordered: Vec::new(),
            });
            keys_of.len() - 1
        });
        keys_of[i]
            .ordered
            .extend(step.partition_keys.iter().map(|pk| {
                let key = pk.suffix();
                let position = step
                    .keyed
                    .order
                    .as_ref()
                    .and_then(|order| order.get(&key))
                    .copied()
                    .unwrap_or(usize::MAX);
                (position, key)
            }));
    }
    let mut calls = Vec::new();
    let mut errors = Vec::new();
    for BatchKeys { base, mut ordered } in keys_of {
        ordered.sort_by_key(|(position, _)| *position);
        let keys: Vec<String> = ordered.into_iter().map(|(_, key)| key).collect();
        let node = dag.get_node(&base).expect("found above");
        let Some(grouping) = barca_engine::batch::effective(node, over) else {
            continue;
        };
        let labels = match &grouping {
            barca_engine::batch::Grouping::By { source_text, .. } => {
                let evaluated = match barca_engine::batch::labels_module(node) {
                    Ok(module) => {
                        barca_engine::batch::evaluate_labels_until(
                            python,
                            module,
                            source_text,
                            &keys,
                            barca_model::process::Until::cancelled(cancel),
                        )
                        .await
                    }
                    Err(e) => Err(e),
                };
                match evaluated {
                    Ok(labels) => Some(labels),
                    Err(e) => {
                        errors.push((base.clone(), format!("could not group the keys: {e}")));
                        continue;
                    }
                }
            }
            _ => None,
        };
        let groups = match barca_engine::batch::group_keys(&keys, &grouping, labels.as_deref()) {
            Ok(groups) => groups,
            Err(e) => {
                errors.push((base.clone(), format!("could not group the keys: {e}")));
                continue;
            }
        };
        for group in groups {
            *next_call += 1;
            calls.push((
                format!("b{next_call}"),
                group
                    .into_iter()
                    .map(|i| format!("{base}[{}]", keys[i]))
                    .collect(),
            ));
        }
    }
    PlannedCalls { calls, errors }
}

/// The same count used by terminal persistence, including compact freshness proofs.
fn cached_count(state: &RunState) -> usize {
    state.cached_node_ids.len()
        + state
            .incremental
            .as_ref()
            .map_or(0, |i| i.unseeded_cached())
}

async fn record_cached_progress(session: &mut RunSession<'_, '_>) -> Result<(), BarcaError> {
    let cached = cached_count(&session.state);
    let total = session.state.total_steps;
    if session.state.recorded_progress != Some((cached, total)) {
        db::runs::set_cached_progress(
            &session.request.cfg.db_path,
            &session.started.run_id,
            cached,
            total,
        )
        .await?;
        session.state.recorded_progress = Some((cached, total));
        if let Some(bar) = &session.pb {
            bar.set_position((session.state.completed_steps + cached) as u64);
        }
    }
    Ok(())
}

/// One piece of the plan the run is working on: steps of one planned phase whose inputs are
/// done, and the work they turn out to need, in order (an input computed again before they
/// run, their cache hits' sinks republished after). Several are in flight at once (#1192).
struct Batch<'p> {
    /// The planned phase its steps are from (past the last one for the returned output).
    planned: usize,
    /// The planned nodes it covers.
    nodes: Vec<&'p str>,
    /// Its work still to do, front first.
    queue: VecDeque<Work<'p>>,
    /// The nodes of its dispatch in flight that are not over yet, by tag.
    open: HashMap<barca_engine::coordinator::Tag, String>,
    /// Every tag of that dispatch: released from the coordinator together.
    load: Vec<barca_engine::coordinator::Tag>,
    /// The dispatch in flight computes cached steps again (`Work::Recompute`), not its own.
    recompute: bool,
}

impl Batch<'_> {
    /// Whether the run, stopping at planned phase `stop_at`, does no more of this batch's work.
    fn past(&self, stop_at: Option<usize>) -> bool {
        stop_at.is_some_and(|stop| self.planned > stop)
    }

    /// The nodes whose missing result this batch is computing again (`in_flight`), or has
    /// queued to (`queued`; none for a batch past `stop_at`, which does no more work). A node
    /// computed again is neither a cache hit nor a result until it is read.
    fn recovering(&self, stop_at: Option<usize>) -> (Vec<&str>, Vec<&str>) {
        let in_flight = if self.recompute {
            self.open.values().map(String::as_str).collect()
        } else {
            Vec::new()
        };
        let queued = if self.past(stop_at) {
            Vec::new()
        } else {
            self.recompute_ids().map(recover::base_of).collect()
        };
        (in_flight, queued)
    }

    /// The steps this batch has queued to compute again.
    fn recompute_ids(&self) -> impl Iterator<Item = &str> {
        self.queue
            .iter()
            .filter_map(|work| match work {
                Work::Recompute(ids) => Some(ids),
                _ => None,
            })
            .flatten()
            .map(String::as_str)
    }

    /// Whether the work this batch does next reads, or is, one of `nodes`: its own nodes and
    /// what they read, the steps it has queued to compute again and what those read.
    fn touches(&self, dag: &Dag, nodes: &std::collections::HashSet<&str>) -> bool {
        self.nodes
            .iter()
            .copied()
            .chain(self.recompute_ids().map(recover::base_of))
            .any(|node| {
                nodes.contains(node) || dag.upstream(node).iter().any(|up| nodes.contains(up))
            })
    }
}

/// Whether batch `at` waits for another batch that is computing a missing result again
/// (#1192): one that it reads or would compute again itself. Any other batch is prepared and
/// loaded meanwhile. A batch waits for what is in flight anywhere, and for what a batch before
/// it has queued (never the other way round, so two batches that lost the same input do not
/// wait for each other).
fn held_by_recovery(dag: &Dag, batches: &[Batch<'_>], at: usize, stop_at: Option<usize>) -> bool {
    let mut nodes: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for (other, batch) in batches.iter().enumerate() {
        if other == at {
            continue;
        }
        let (in_flight, queued) = batch.recovering(stop_at);
        nodes.extend(in_flight);
        if other < at {
            nodes.extend(queued);
        }
    }
    !nodes.is_empty() && batches[at].touches(dag, &nodes)
}

enum Advanced {
    /// Steps were handed to the coordinator: the batch waits for them.
    Loaded,
    /// The batch has nothing left to do.
    Done,
    /// The batch has more work, which may have to wait for another batch's.
    Again,
    /// The run cannot go on (cancelled, an infrastructure or usage error).
    Stopped,
}

/// What preparing the front of a batch came to.
enum Front {
    /// Steps to hand to the coordinator.
    Load {
        phase: Phase,
        provided: HashMap<String, dispatch::ProvidedInput>,
        calls: Vec<(String, Vec<String>)>,
        recompute: bool,
        phase_idx: usize,
    },
    /// The batch has nothing left to do.
    Done,
    /// The batch queued more work for itself, to be looked at again.
    Again,
    /// The run cannot go on (cancelled, an infrastructure or usage error).
    Stopped,
}

/// Do the work at the front of `batch` until some of it is ready for the coordinator: decide,
/// expand, recover the inputs, group the batched calls. Nothing here touches the worker pool
/// or the coordinator, so it runs beside them (`prepare_beside`). `running` are the nodes
/// loaded and not read yet.
async fn prepare<'p>(
    session: &mut RunSession<'_, '_>,
    batch: &mut Batch<'p>,
    requested: &std::collections::HashSet<String>,
    prepared_count: &mut usize,
    running: &std::collections::HashSet<String>,
) -> Result<Front, BarcaError> {
    let prepared = session.prepared;
    session.state.failure_rank = batch.planned;
    loop {
        if session.started.cancel.is_cancelled() {
            session
                .state
                .phase_error
                .get_or_insert_with(|| "run cancelled".to_string());
            return Ok(Front::Stopped);
        }
        let Some(work) = batch.queue.pop_front() else {
            return Ok(Front::Done);
        };
        let phase_idx = *prepared_count;
        *prepared_count += 1;
        trace_point!(session.started.trace, "phase{phase_idx}_start");
        let selected = select_work(session, work, &mut batch.queue, requested, phase_idx).await?;
        record_cached_progress(session).await?;
        if session.state.transfer_error.is_some() {
            return Ok(Front::Stopped);
        }
        let Some((phase, recompute)) = selected else {
            // An input to compute again was queued in front: whether this batch may do that
            // now is the run loop's to say (`held_by_recovery`).
            if matches!(batch.queue.front(), Some(Work::Recompute(_))) {
                return Ok(Front::Again);
            }
            continue;
        };
        let recovered = recover_phase_inputs(
            session,
            phase,
            recompute,
            &mut batch.queue,
            phase_idx,
            running,
        )
        .await?;
        record_cached_progress(session).await?;
        if session.state.transfer_error.is_some() {
            return Ok(Front::Stopped);
        }
        let Some((phase, provided)) = recovered else {
            if matches!(batch.queue.front(), Some(Work::Recompute(_))) {
                return Ok(Front::Again);
            }
            continue;
        };
        let PlannedCalls {
            calls,
            errors: ungrouped,
        } = plan_calls(
            &prepared.dag,
            &session.request.options.batch,
            &phase,
            session.request.python,
            &mut session.state.next_call,
            &session.started.cancel,
        )
        .await;
        if session.started.cancel.is_cancelled() {
            session.state.phase_error = Some("run cancelled".into());
            return Ok(Front::Stopped);
        }
        if let Some((base, message)) = ungrouped.first() {
            session.state.usage_error = Some(format!("{base}: {message}"));
            for (base, message) in ungrouped {
                fail_step(session, base, message, "BatchError");
            }
            return Ok(Front::Stopped);
        }
        return Ok(Front::Load {
            phase,
            provided,
            calls,
            recompute,
            phase_idx,
        });
    }
}

/// [`prepare`] while the steps already loaded go on (#1192): finished steps are taken from
/// their workers and what they unblock is started, so a slow preparation (a store fetch, a
/// `batches_by` subprocess, cache lookups for many keys) holds up no worker. What the workers
/// report meanwhile is kept and handed to the run's callbacks when the preparation is over.
async fn prepare_beside<'p>(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    batch: &mut Batch<'p>,
    requested: &std::collections::HashSet<String>,
    prepared_count: &mut usize,
    running: &std::collections::HashSet<String>,
) -> Result<Front, BarcaError> {
    let mut pool = session.pool.take().expect("workers started");
    // The pool keeps the cost model meanwhile; what the preparation learns for it waits in
    // `cost_seeds`.
    let mut cost = std::mem::take(&mut session.cost_model);
    let cancel = session.started.cancel.clone();
    let reported = std::sync::Mutex::new(Vec::new());
    let mut out = None;
    let ran = {
        let work = async {
            out = Some(prepare(session, batch, requested, prepared_count, running).await);
        };
        let mut work = std::pin::pin!(work);
        pool.run_beside(
            coord,
            &mut cost,
            Some(Box::new(|id, artifact, attempts| {
                reported.lock().unwrap().push(Reported::Step(
                    id.to_string(),
                    artifact.clone(),
                    attempts,
                ));
            })),
            Some(Box::new(|event| {
                reported.lock().unwrap().push(Reported::Event(event));
            })),
            &cancel,
            work.as_mut(),
        )
        .await
    };
    session.pool = Some(pool);
    session.cost_model = cost;
    session
        .state
        .reported
        .extend(reported.into_inner().unwrap_or_default());
    run_pool(session, coord, false).await;
    match (ran, out) {
        (Ok(()), Some(front)) => front,
        (Err(e), _) => {
            session.state.phase_error.get_or_insert(e);
            Ok(Front::Stopped)
        }
        (Ok(()), None) => Err(BarcaError::Other(
            "the worker pool returned before the preparation it ran beside".into(),
        )),
    }
}

/// Do the work at the front of `batch` until some of it is handed to the coordinator.
async fn advance<'p>(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    batch: &mut Batch<'p>,
    requested: &std::collections::HashSet<String>,
    prepared_count: &mut usize,
    running: &std::collections::HashSet<String>,
) -> Result<Advanced, BarcaError> {
    // With nothing loaded there is no worker to keep busy.
    let work = if coord.has_open() {
        prepare_beside(session, coord, batch, requested, prepared_count, running).await?
    } else {
        prepare(session, batch, requested, prepared_count, running).await?
    };
    let (phase, provided, calls, recompute, phase_idx) = match work {
        Front::Load {
            phase,
            provided,
            calls,
            recompute,
            phase_idx,
        } => (phase, provided, calls, recompute, phase_idx),
        Front::Done => return Ok(Advanced::Done),
        Front::Again => return Ok(Advanced::Again),
        Front::Stopped => return Ok(Advanced::Stopped),
    };
    session.state.results.batches.extend(
        calls
            .iter()
            .flat_map(|(id, keys)| keys.iter().map(move |k| (k.clone(), id.clone()))),
    );
    session.state.steps_executed += phase_step_count(&phase);
    let tags = load_phase(
        coord,
        LoadPhase {
            filtered_phase: &phase,
            calls,
            next_call: &mut session.state.next_call,
            batches: &mut session.state.results.batches,
            provided: &provided,
            decide_state: &session.state.decide_state,
            dag: &session.prepared.dag,
            pb: &session.pb,
        },
    );
    trace_point!(session.started.trace, "phase{phase_idx}_loaded");
    batch.load = tags.iter().map(|(tag, _)| *tag).collect();
    batch.open = tags.into_iter().collect();
    batch.recompute = recompute;
    Ok(Advanced::Loaded)
}

/// Read the nodes that are over, in dependency order, and tell the frontier. Returns the
/// planned phase of the earliest batch in which a step failed whole. `open` has the nodes
/// loaded and not read yet (`drive_phases` keeps it): a node read here leaves it.
///
/// This runs once for every node that ends, so nothing in it may walk the nodes still open:
/// a run of 50,000 unpartitioned steps has that many open at once (#1237). What it does look
/// at is counted in `open.work`.
async fn collect_closed(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    batches: &mut [Batch<'_>],
    frontier: &mut frontier::Frontier<'_>,
    held: &mut Vec<barca_engine::coordinator::Tag>,
    open: &mut OpenNodes,
) -> Result<Option<usize>, BarcaError> {
    // A worker's KeyboardInterrupt can be reported before this process sees its own signal
    // (`collect_failures`). Such a node is read when the run is cancelled or nothing else is
    // running, as it was at the end of its phase: reading it now would record a failure.
    let wait_for_cancel = !session.started.cancel.is_cancelled() && coord.has_open();
    let mut closed: Vec<(usize, barca_engine::coordinator::Tag, usize, String)> =
        std::mem::take(held)
            .into_iter()
            .chain(coord.take_closed())
            .filter(|&tag| {
                let hold = wait_for_cancel
                    && coord.items_of(tag).iter().any(|&id| {
                        coord
                            .failure(id)
                            .is_some_and(|m| m.starts_with("KeyboardInterrupt"))
                    });
                if hold {
                    held.push(tag);
                }
                !hold
            })
            .filter_map(|tag| {
                let at = batches.iter().position(|b| b.open.contains_key(&tag))?;
                open.work += at as u64 + 1;
                let base = batches[at].open[&tag].clone();
                Some((frontier.order_of(&base), tag, at, base))
            })
            .collect();
    closed.sort();
    if closed.is_empty()
        && held.is_empty()
        && !coord.has_open()
        && session.state.phase_error.is_none()
    {
        // Nothing is running and nothing was read: waiting again would wait for ever.
        session.state.phase_error =
            Some("the coordinator has no step left, but the run still waits for some".into());
    }
    let mut failed_in = None;
    let dag = &session.prepared.dag;
    for (_, tag, at, base) in closed {
        // A node is read after the nodes it reads: a key skipped because its input's key
        // failed names that failure, which is recorded when the input is read. A reader
        // loaded beside its input can be over before it (its keys are a part of the input's).
        let upstream = dag.upstream(&base);
        open.work += upstream.len() as u64;
        let unread = upstream.into_iter().any(|up| open.nodes.contains(up));
        if unread {
            held.push(tag);
            continue;
        }
        let items = coord.items_of(tag).to_vec();
        session.state.failure_rank = batches[at].planned;
        if collect_items(session, coord, &items, &[base.as_str()]).await? {
            failed_in =
                Some(failed_in.map_or(batches[at].planned, |p: usize| p.min(batches[at].planned)));
        }
        open.read += 1;
        let batch = &mut batches[at];
        batch.open.remove(&tag);
        if !batch.recompute {
            open.nodes.remove(&base);
            frontier.finish(&base);
        }
        if batch.open.is_empty() {
            coord.release(&std::mem::take(&mut batch.load));
        }
    }
    Ok(failed_in)
}

/// The nodes loaded and not read, and what the run loop has done to follow them (#1237).
#[derive(Default)]
struct OpenNodes {
    nodes: std::collections::HashSet<String>,
    /// Nodes read as they ended (`collect_closed`).
    read: u64,
    /// What the loop looked at to read them: the batches in flight each time it went round
    /// and for each node that ended, and each upstream of such a node. A few per node read;
    /// it was the number of open nodes per node read while the loop walked them. Reported
    /// with the coordinator's own count as `run_loop_work` (`BARCA_TRACE_TIMING`), which
    /// `scripts/perf-gate.py` and `test_phase_barriers.py` hold to a multiple of `read`.
    work: u64,
}

/// Whether `down` can be loaded while `up`, which it reads, is still running: the coordinator
/// then starts each of its keys after its own key of `up`. True for an edge the planner would
/// keep in one phase (`planner::reads_in_step`), and for a batched reader only when its calls
/// do not depend on which of its other keys run: a call of its own per key, one call for all,
/// or groups given by name or by label. `batch=N` and a `max_size` cut the keys that run into
/// calls by count, so a key left out (its input failed) moves every later key: those are
/// grouped once every key of the input is over, as before.
fn reads_in_step(
    dag: &Dag,
    over: &barca_engine::batch::BatchOverride,
    up: &str,
    down: &str,
) -> bool {
    use barca_engine::batch::Grouping;
    if !barca_compile::planner::reads_in_step(dag, up, down) {
        return false;
    }
    let Some(node) = dag.get_node(down) else {
        return false;
    };
    match barca_engine::batch::effective(node, over) {
        None | Some(Grouping::One | Grouping::All | Grouping::Size(0 | 1)) => true,
        Some(Grouping::Groups { strict, .. }) => !strict,
        Some(Grouping::By { max_size, .. }) => max_size.is_none(),
        Some(Grouping::Size(_)) => false,
    }
}

async fn drive_phases(session: &mut RunSession<'_, '_>) -> Result<(), BarcaError> {
    let prepared = session.prepared;
    let target_ids: Vec<&str> = prepared.targets.iter().map(|(_, id)| id.as_str()).collect();
    let requested = recover::requested(&prepared.exec_plan, &target_ids);
    let phases = &prepared.exec_plan.phases;
    let batch_override = &session.request.options.batch;
    let mut frontier = frontier::Frontier::new(&prepared.dag, phases, |up, down| {
        reads_in_step(&prepared.dag, batch_override, up, down)
    });
    // One coordinator for the run: steps are loaded into it as their inputs are done, beside
    // the steps still running (#1192).
    let mut coord = barca_engine::coordinator::Coordinator::new();
    let mut batches: Vec<Batch<'_>> = Vec::new();
    let mut prepared_count = 0;
    let mut returned = false;
    // After a step failed whole in a run with one target: the planned phase the run stops at.
    // Steps of that phase and of the phases before it still start; no later one does.
    let mut stop_at: Option<usize> = None;
    let mut held: Vec<barca_engine::coordinator::Tag> = Vec::new();
    // The nodes loaded and not read: a step prepared now reads them in step, and a node that
    // ended is read after those of them it reads. Kept as nodes are loaded and read, not
    // gathered from the batches each time it is asked (#1237). A node is open in one batch
    // that runs its own steps at a time (the frontier starts it once; a sink republished or
    // the returned output is loaded after its batch's steps are read), and a batch computing
    // a lost input again (`recompute`) is left out: its nodes are not results yet.
    let mut open = OpenNodes::default();
    let stop_at_earliest = |stop_at: &mut Option<usize>, phase: usize| {
        *stop_at = Some(stop_at.map_or(phase, |p| p.min(phase)));
    };
    loop {
        if session.started.cancel.is_cancelled() {
            session
                .state
                .phase_error
                .get_or_insert_with(|| "run cancelled".to_string());
            break;
        }
        // Prepare and load everything that can start now. An infrastructure or usage error
        // starts nothing more: what is running finishes first.
        let mut stopped = false;
        while !stopped
            && session.state.transfer_error.is_none()
            && session.state.usage_error.is_none()
        {
            let mut progressed = false;
            let mut at = 0;
            open.work += batches.len() as u64;
            while at < batches.len() {
                let batch = &batches[at];
                if !batch.open.is_empty()
                    || batch.past(stop_at)
                    || held_by_recovery(&prepared.dag, &batches, at, stop_at)
                {
                    at += 1;
                    continue;
                }
                progressed = true;
                let whole_before = session.state.whole_failure;
                let outcome = advance(
                    session,
                    &mut coord,
                    &mut batches[at],
                    &requested,
                    &mut prepared_count,
                    &open.nodes,
                )
                .await?;
                // A step that could not be expanded failed whole without running.
                if session.state.whole_failure && !whole_before && !prepared.keep_going {
                    stop_at_earliest(&mut stop_at, batches[at].planned);
                }
                match outcome {
                    Advanced::Loaded => {
                        let batch = &batches[at];
                        if !batch.recompute {
                            open.nodes.extend(batch.open.values().cloned());
                            // Its other steps are cache hits, proven fresh or blocked: over.
                            let loaded: std::collections::HashSet<&str> =
                                batch.open.values().map(String::as_str).collect();
                            for node in &batch.nodes {
                                if loaded.contains(node) {
                                    frontier.loaded(node);
                                } else {
                                    frontier.finish(node);
                                }
                            }
                        }
                        at += 1;
                    }
                    Advanced::Done => {
                        for node in batches.remove(at).nodes {
                            frontier.finish(node);
                        }
                    }
                    // Looked at again in this pass: it may now wait for another batch.
                    Advanced::Again => {}
                    Advanced::Stopped => {
                        stopped = true;
                        break;
                    }
                }
            }
            if stopped {
                break;
            }
            for (planned, nodes) in frontier.take_startable(stop_at) {
                progressed = true;
                batches.push(Batch {
                    planned,
                    queue: VecDeque::from([Work::Planned(frontier.steps(planned, &nodes))]),
                    nodes,
                    open: HashMap::new(),
                    load: Vec::new(),
                    recompute: false,
                });
            }
            // Every step is over: check the output the command returns.
            if !progressed
                && batches.is_empty()
                && !returned
                && stop_at.is_none()
                && frontier.all_started()
            {
                returned = true;
                progressed = true;
                batches.push(Batch {
                    planned: phases.len(),
                    queue: VecDeque::from([Work::Returned]),
                    nodes: Vec::new(),
                    open: HashMap::new(),
                    load: Vec::new(),
                    recompute: false,
                });
            }
            if !progressed {
                break;
            }
        }
        if session.state.phase_error.is_some() || batches.iter().all(|b| b.open.is_empty()) {
            break;
        }
        run_pool(session, &mut coord, true).await;
        trace_point!(session.started.trace, "run_until_closed_done");
        if let Some(phase) = collect_closed(
            session,
            &mut coord,
            &mut batches,
            &mut frontier,
            &mut held,
            &mut open,
        )
        .await?
            && !prepared.keep_going
        {
            // A failed key blocks only the keys that read it: the run goes on and what reads
            // them drops those keys (`blocked`). A step that failed whole stops a run with
            // one target at its phase.
            stop_at_earliest(&mut stop_at, phase);
        }
        if session.state.phase_error.is_some() {
            break;
        }
    }
    // What following the nodes cost, beside how many were read: a few per node, whatever
    // the number loaded at once (#1237).
    trace_point!(
        session.started.trace,
        "run_loop_work {} for {} nodes read",
        open.work + coord.tag_work(),
        open.read
    );
    // A run that ended early (cancelled, a pool that failed) keeps what finished of the
    // steps that were in flight.
    let open: Vec<barca_engine::coordinator::Tag> = held
        .into_iter()
        .chain(coord.take_closed())
        .chain(coord.open_tags())
        .collect();
    if !open.is_empty() {
        let items: Vec<barca_engine::coordinator::ItemId> = open
            .iter()
            .flat_map(|tag| coord.items_of(*tag).iter().copied())
            .collect();
        let bases: Vec<&str> = batches
            .iter()
            .flat_map(|b| b.open.values().map(String::as_str))
            .collect();
        session.state.failure_rank = usize::MAX;
        collect_items(session, &coord, &items, &bases).await?;
    }
    drop(coord);
    finish_queue(session, batches.into_iter().flat_map(|b| b.queue));
    Ok(())
}
async fn record_and_publish(
    session: &mut RunSession<'_, '_>,
    touched: &[String],
) -> Result<f64, BarcaError> {
    let cached = cached_count(&session.state);
    let elapsed = finalize_run(
        FinalizeRun {
            results: &mut session.state.results,
            touched,
            pool: session.pool.take().expect("workers started"),
            recorder: session.recorder.take().expect("recorder started"),
            pb: &session.pb,
            agent_mode: session.request.agent_mode,
            incremental: session.state.incremental.as_ref(),
            proven_cached: session
                .state
                .incremental
                .as_ref()
                .map_or(0, |i| i.unseeded_cached()),
            steps_executed: session.state.steps_executed,
            completed_steps: session.state.completed_steps + cached,
            total_steps: session.state.total_steps,
            cancel: &session.started.cancel,
            phase_error: &session.state.phase_error,
            step_failure: &session.state.step_failure,
            store: &mut session.store,
            store_paths: &mut session.state.store_paths,
            transfer_error: &mut session.state.transfer_error,
            uploads: &mut session.state.uploads,
            metadata_seconds: &mut session.state.metadata_seconds,
            timings: &mut session.state.timings,
            timed_to: session.state.timed_to,
            cached_node_ids: &session.state.cached_node_ids,
            t0: session.started.trace.start,
            cost_model: &session.cost_model,
            run_id: &session.started.run_id,
            command_label: session.request.command_label,
            file_args: session.request.file_args,
            target_label: &session.prepared.target_label,
            decide_state: &session.state.decide_state,
            db_path: &session.request.cfg.db_path,
            logs_buffer: &mut session.state.logs_buffer,
            telemetry: &session.started.telemetry,
            dag: &session.prepared.dag,
            run_started: session.started.run_started,
            skipped_bases: &session.state.skipped_bases,
            job_name: &session.prepared.job_name,
            targets: &session.prepared.targets,
            repaired_mismatches: &mut session.state.repaired_mismatches,
            python: session.request.python,
            cfg: session.request.cfg,
            interrupt: &session.request.interrupt,
            trigger: &session.request.options.trigger,
            server_owned: session.request.options.host.server_owned(),
        },
        |point| trace_point!(session.started.trace, "{point}"),
    )
    .await?;

    Ok(elapsed)
}
async fn return_outputs(
    session: &mut RunSession<'_, '_>,
    elapsed: f64,
) -> Result<Executed, BarcaError> {
    let (mut step_reports, mut outcomes, final_output, mut partitions, mut key_summary) =
        finalize_outputs(
            &session.prepared.dag,
            &session.prepared.targets,
            &session.prepared.exec_plan,
            session.prepared.keep_going,
            session.request.partition.as_ref(),
            &session.state.results.outputs,
            &session.state.results.failures,
            std::mem::take(&mut session.state.results.reports),
            &session.state.failed_bases,
            &session.state.skipped_bases,
            &session.state.cached_node_ids,
            &mut session.store,
            &session.started.cancel,
            // With a server, its ledger holds the record (#576).
            session
                .request
                .cfg
                .ledger
                .is_none()
                .then_some(session.request.cfg.db_path.as_str()),
            session.request.rules.tick.is_none(),
        )
        .await?;

    if let Some(incremental) = &session.state.incremental {
        let ids: Vec<&str> = session
            .prepared
            .targets
            .iter()
            .map(|(_, id)| id.as_str())
            .collect();
        if let Some(node) = returned_node(
            &session.prepared.exec_plan,
            &ids,
            session.prepared.keep_going,
        ) && let Some(summary) =
            incremental.summary(&node, partitions.as_deref(), &session.state.cached_node_ids)
        {
            key_summary = Some(summary);
            partitions.get_or_insert_with(Vec::new);
        }
        for ((_, id), (_, outcome)) in session.prepared.targets.iter().zip(outcomes.iter_mut()) {
            if let Some(summary) = incremental.summary(
                id,
                outcome.partitions.as_deref(),
                &session.state.cached_node_ids,
            ) {
                if outcome.error.as_deref() == Some("did not run") {
                    outcome.status = StepStatus::Success.to_string();
                    outcome.error = None;
                }
                outcome.key_summary = Some(summary);
                outcome.partitions.get_or_insert_with(Vec::new);
            }
        }
    }

    session.state.results.annotate_reports(&mut step_reports);
    for report in &mut step_reports {
        if report.reason.as_deref() == Some("upstream_failed")
            && blocking_failure(
                &session.prepared.dag,
                &report.id,
                &session.state.failed_bases,
            )
            .is_none()
        {
            report.reason = Some("upstream_skipped".into());
            report.detail = Some("a task it depends on skipped".into());
        }
    }
    for skip in &session.state.results.task_skips {
        if let Some(report) = step_reports.iter_mut().find(|r| r.id == skip.node_id) {
            report.status = Some("skipped".into());
            report.skip_reason = Some(skip.reason.clone());
            report.reason = Some("task_skipped".into());
            report.detail = Some(skip.reason.clone());
            report.attempts = Some(skip.attempts);
            report.elapsed_seconds = Some(skip.elapsed_seconds);
        }
    }
    for ((_, id), (_, outcome)) in session.prepared.targets.iter().zip(outcomes.iter_mut()) {
        if session.state.skipped_bases.contains(id)
            && !session.state.failed_bases.contains(id)
            && blocking_failure(&session.prepared.dag, id, &session.state.failed_bases).is_none()
        {
            outcome.status = "skipped".into();
            outcome.error = None;
            outcome.failed_node = None;
        }
    }

    // Only a step that ran can record changed bytes: a run that executed none (every step
    // cached) is not looked up.
    let mut changed = if session.state.steps_executed > 0 {
        db::changed_bytes_in_run(&session.request.cfg.db_path, &session.started.run_id).await?
    } else {
        Vec::new()
    };
    // With a server, the run is posted to its ledger now that its uploads are confirmed. A
    // step the ledger already held with other bytes gets the same warning.
    if let Some(ledger) = barca_store::ledger::attached(session.request.cfg) {
        for node in ledger
            .record_run(
                session.request.cfg,
                &session.started.run_id,
                &session.prepared.dag,
            )
            .await
        {
            if !changed.contains(&node) {
                changed.push(node);
            }
        }
    }
    // Only an asset promises the same bytes for the same code and inputs. A sensor returns a
    // new value under the same run hash whenever the data it watches changes, a task runs
    // every time, and a `Manual` asset is refreshed by hand to pick up new data (#548): none
    // of them is a nondeterministic function.
    changed.retain(|node| {
        let base = barca_model::StepId::parse(node).base_id().to_string();
        session
            .prepared
            .dag
            .get_node(&base)
            .is_none_or(barca_decide::cache::checks_bytes)
    });
    for node in changed.iter().chain(&session.state.repaired_mismatches) {
        barca_model::run_line!(
            Always,
            "{}",
            barca_store::ledger::bytes_changed_warning(node)
        );
        let base = barca_model::StepId::parse(node).base_id().to_string();
        if let Some(report) = step_reports.iter_mut().find(|report| report.id == base) {
            report.bytes_changed = Some(true);
        }
    }

    // Under a tick, a target blocked on a never-computed `Manual` node is a skipped step.
    step_reports.extend(blocked_steps(
        &session.prepared.dag,
        &session.prepared.blocked,
        &session.prepared.paused,
    ));
    // Under --partition, a fan-in over a narrowed node (and what is below it) is not run.
    if let Some(n) = &session.state.narrowing {
        step_reports.extend(n.skipped_reports(&session.prepared.dag, false));
    }
    let mut timings = std::mem::take(&mut session.state.timings);
    for step in step_reports.iter().filter(|s| s.kind == "sensor") {
        if let Some(seconds) = step.elapsed_seconds {
            timings.sensor_seconds += seconds;
            timings.sensors += 1;
        }
    }
    Ok(Executed {
        result: GetResult {
            run_id: std::mem::take(&mut session.started.run_id),
            elapsed_seconds: elapsed,
            steps_executed: session.state.steps_executed,
            phases: session.prepared.exec_plan.phases.len(),
            final_output,
            steps: step_reports,
            warnings: session.prepared.plan_warnings.clone(),
            partitions,
            key_summary,
            cache: None,
            uploads: session.state.uploads.take(),
            sinks: session.state.sinks.take(),
            timings: Some(timings),
            metadata_seconds: session.state.metadata_seconds,
            partition_selection: session.state.narrowing.as_ref().map(|n| n.report()),
        },
        targets: outcomes
            .into_iter()
            .chain(session.prepared.blocked.iter().cloned())
            .collect(),
        step_failure: session.state.step_failure.take().map(|(node, message)| {
            barca_model::FailedStep {
                phase: session.state.step_failure_phase,
                artifact_dir: Some(format!(
                    "{}/{}",
                    session.request.cfg.artifact_root.trim_end_matches('/'),
                    barca_model::artifact_asset_dir(&node)
                )),
                node,
                message,
                run: None,
            }
        }),
    })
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
        }
    }
}

#[cfg(test)]
mod store_tests;
