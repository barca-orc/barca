//! A run's state: what `RunStart::begin` starts before anything is planned, what the run keeps
//! while its steps go on (`RunState`), and the session that owns its workers, recorder and
//! store (`RunSession`).

use super::*;

pub(super) struct Trace {
    pub(super) start: Instant,
    pub(super) enabled: bool,
}
/// Flat PID-owned staging, shared with Python's dead-owner cleanup. One prefix
/// per run permits concurrent server runs; no live run's files are swept.
pub(super) struct UploadSnapshots {
    pub(super) prefix: std::path::PathBuf,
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

pub(super) struct RunStart {
    pub(super) trace: Trace,
    pub(super) cancel: CancellationToken,
    pub(super) run_id: String,
    pub(super) run_started: std::time::SystemTime,
    pub(super) telemetry: Vec<(String, Box<dyn crate::telemetry::Integration>)>,
    pub(super) transfer_start: Option<barca_store::transfer::Launching>,
    /// The artifact store was checked less than five minutes ago and this run does not
    /// refresh: its transfer helper is started only if the run transfers something (#593).
    pub(super) store_checked: bool,
    pub(super) upload_snapshots: Option<UploadSnapshots>,
    /// Where this run's steps prepare their sinks for its publisher (`publisher`).
    pub(super) sink_staging: std::path::PathBuf,
    /// The step ids whose earlier results this run's `--refresh` supersedes; empty for a run
    /// that does not refresh.
    pub(super) refresh_scope: Vec<String>,
    /// With a server: the store locations of this machine's pending uploads when the run
    /// asked the ledger for its cache hits. Another run may have uploaded one and posted its
    /// run since, so a run that had any asks again once it has taken its own
    /// ([`super::workers`]).
    pub(super) pending_at_lookup: std::collections::HashSet<String>,
}
impl RunStart {
    pub(super) fn begin(request: &ExecuteRequest<'_>) -> Result<Self, BarcaError> {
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
        // An evaluation reports nowhere, whatever the environment switches on: no Slack
        // post, no Datadog trace of the run or of a step (the given values are in its errors
        // and its logs), and so no notification state in its scratch database.
        let telemetry = if request.options.is_evaluation() {
            Vec::new()
        } else {
            crate::telemetry::configured()
        };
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
            refresh_scope: Vec::new(),
            pending_at_lookup: Default::default(),
        })
    }
}
#[derive(Default)]
pub(super) struct RunState {
    pub(super) intermediate_keys: HashMap<String, usize>,
    pub(super) spilled_outputs: super::spilled_outputs::SpilledOutputs,
    pub(super) results: RunResults,
    /// What the run's expansions read of its `partitions_from` sources, shared by the nodes
    /// that take their keys from one source (#655).
    pub(super) source_reads: dispatch::SourceReads,
    pub(super) incremental: Option<crate::incremental::Incremental>,
    /// The metadata generation the run opened at, when it records what its steps resolved
    /// to (`crate::resolutions`): not against a server's ledger, whose rows are not here.
    pub(super) resolved_from: Option<i64>,
    pub(super) cached_node_ids: std::collections::HashSet<String>,
    pub(super) decide_state: DecideState,
    pub(super) phase_error: Option<String>,
    pub(super) usage_error: Option<String>,
    pub(super) step_failure: Option<(String, String)>,
    /// Where `step_failure` failed, when its worker said so.
    pub(super) step_failure_phase: Option<barca_compile::dispatch::ErrorPhase>,
    pub(super) failed_bases: std::collections::HashSet<String>,
    pub(super) skipped_bases: std::collections::HashSet<String>,
    /// The nodes a key of which ran and was read, and those in `skipped_bases` only because
    /// the keys read so far were all skipped: a node loaded in windows (`window`) is read a
    /// window at a time, and is skipped only if no window ran a key of it.
    pub(super) ran_bases: std::collections::HashSet<String>,
    pub(super) key_skipped_bases: std::collections::HashSet<String>,
    /// The keys whose step failed, by base (`PartitionKey::suffix`), and whether a step failed
    /// whole (a run with one target stops at that; a failed key stops only what reads it, #764).
    pub(super) failed_keys: blocked::Keys,
    pub(super) whole_failure: bool,
    /// The keys not computed because the same key of an input failed or was blocked, by base.
    pub(super) blocked_keys: blocked::Keys,
    pub(super) logs_buffer: barca_db::run_logs::Recorder,
    pub(super) steps_executed: usize,
    pub(super) total_steps: usize,
    pub(super) total_estimated: f64,
    pub(super) elapsed_so_far: f64,
    pub(super) completed_steps: usize,
    pub(super) recorded_progress: Option<(usize, usize)>,
    pub(super) store_paths: HashMap<String, String>,
    pub(super) transfer_error: Option<String>,
    /// What this run left unpublished in the artifact store (#390), for the run JSON.
    pub(super) uploads: Option<barca_store::results::UploadsReport>,
    /// The sinks this run left unpublished (#1006), for the run JSON.
    pub(super) sinks: Option<barca_store::results::SinksReport>,
    /// Where the run's wall time went (#1160), for the run JSON: filled as the run goes.
    pub(super) timings: barca_store::results::RunTimings,
    /// When the last span of `timings` ended, in seconds since the run began.
    pub(super) timed_to: f64,
    /// Coordinator time recording results, when the run made a batched call, for the run JSON.
    pub(super) metadata_seconds: Option<f64>,
    /// Targets whose copy here and copy in the store differed, re-uploaded from here without
    /// a step running (RFC-0009 `mismatch`); each gets the changed-bytes warning.
    pub(super) repaired_mismatches: Vec<String>,
    pub(super) cached_steps: recover::CachedSteps,
    pub(super) held_cached_lines: Vec<String>,
    /// The results this run holds while it is in flight (the cache size limit leaves them).
    pub(super) pin: Option<barca_store::gc::Pin>,
    /// Artifact paths (as recorded) handed to steps as inputs: `last_read_at` moves for them.
    pub(super) read_paths: std::collections::HashSet<String>,
    /// `--partition`: the plan's narrowing, with the counts of keys known once a source ran.
    pub(super) narrowing: Option<barca_compile::selection::Narrowing>,
    /// Every key of each partitioned asset with a dataset sink, for deleting removed keys.
    pub(super) dataset_keys: HashMap<String, barca_engine::dataset_sinks::DatasetKeys>,
    /// The next run-local batched call number (RFC-0013).
    pub(super) next_call: u64,
    /// How many of the coordinator's batched call attempts the run has recorded.
    pub(super) call_attempts_read: usize,
    /// Steps another run of the server computed (#654), until their node is read.
    pub(super) from_others: Vec<String>,
    /// The planned phase of the work being prepared or read, and of `step_failure`: of
    /// failures in several phases, the run reports the one in the earliest (as a run that
    /// finished each phase before the next did), whichever failed first (#1192).
    pub(super) failure_rank: usize,
    pub(super) step_failure_rank: usize,
    /// Exact cost history read while steps were prepared, for the cost model: applied when
    /// the steps are loaded (a preparation beside running steps does not hold the model).
    pub(super) cost_seeds: Vec<(String, barca_model::node_estimate::NodeEstimate)>,
    /// What the workers reported while the run was preparing steps (`prepare_beside`), in
    /// order: handed to the step and event callbacks as soon as the preparation is over.
    pub(super) reported: Vec<Reported>,
}

/// One call the worker pool made to the run's callbacks while they could not be run.
pub(super) enum Reported {
    Step(String, serde_json::Value, u32),
    Event(barca_model::RunEvent),
}

impl RunState {
    /// Remember a step failure as the one the run reports, unless it already has one from
    /// an earlier planned phase or the same one.
    pub(super) fn note_step_failure(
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
pub(super) struct RunSession<'a, 'r> {
    pub(super) request: &'a ExecuteRequest<'r>,
    pub(super) prepared: &'a Prepared,
    pub(super) state: RunState,
    pub(super) recorder: Option<StepRecorder>,
    /// Publishes the sinks the steps prepared, while the steps go on (`publisher`).
    pub(super) publisher: publisher::SinkPublisher,
    pub(super) pool: Option<barca_engine::io_loop::EngineLoop>,
    /// The run's Datadog exporter, when that integration is on.
    pub(super) datadog: Option<std::sync::Arc<crate::telemetry::datadog::Dispatch>>,
    pub(super) store: Option<StoreSync>,
    pub(super) pb: Option<indicatif::ProgressBar>,
    pub(super) cost_model: barca_engine::cost::CostModel,
    pub(super) started: RunStart,
}

/// The same count used by terminal persistence, including compact freshness proofs.
pub(super) fn cached_count(state: &RunState) -> usize {
    state.cached_node_ids.len()
        + state
            .incremental
            .as_ref()
            .map_or(0, |i| i.unseeded_cached())
}

pub(super) async fn record_cached_progress(
    session: &mut RunSession<'_, '_>,
) -> Result<(), BarcaError> {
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
