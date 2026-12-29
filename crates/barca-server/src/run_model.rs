//! A run as the server holds it: what was asked for ([`RunSpec`]), and its live record while
//! it waits, runs and for a while after ([`RunState`]).

use barca_service::CancellationToken;
use barca_service::cache::CachePolicy;
use barca_service::outcome::{RunCommand, Trigger};
use barca_service::results::GetResult;
use serde::Serialize;

/// Lifecycle of an async run tracked by the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    /// Accepted, not yet started.
    Pending,
    /// Executing in a background task.
    Running,
    /// Finished successfully.
    Success,
    Skipped,
    /// Finished with an error.
    Failed,
    /// Stopped mid-flight via `DELETE /runs/{id}` or server shutdown.
    Cancelled,
}

/// In-memory record of a single run, kept while it runs and for a while after. `handle` is
/// the database run id, allocated when the run is accepted.
#[derive(Clone, Debug, Serialize)]
pub struct RunState {
    /// The run id (see `/runs/{run_id}`); the older `/status/{run_id}` calls it the handle.
    pub handle: String,
    /// The same id, once the run has written its database row.
    #[serde(skip)]
    pub db_run_id: Option<String>,
    #[serde(skip)]
    pub command: String,
    /// The targets as given, comma-separated (`None`: every asset and sensor).
    #[serde(skip)]
    pub target: Option<String>,
    /// The full node ids the targets resolved to when the run was accepted; empty for a run of
    /// every asset and sensor. The scheduler matches a due job against them, so a run counts
    /// as in flight for its node however the target was spelled.
    #[serde(skip)]
    pub nodes: Vec<String>,
    /// What started the run.
    #[serde(skip)]
    pub trigger: barca_service::outcome::Trigger,
    /// Where the request asked to join the queue.
    #[serde(skip)]
    pub queue: barca_service::outcome::QueuePlace,
    /// The run was asked to compute again what is cached (`--refresh`, `--refresh-all`): a
    /// cached node of it is not one it will serve from cache.
    #[serde(skip)]
    pub refreshes: bool,
    /// The files the request named (`[]`: the deployed set).
    #[serde(skip)]
    pub files: Vec<String>,
    pub status: RunStatus,
    /// Populated when `status == Success` for a single-target run. Carries the DB run id,
    /// timing, output.
    pub result: Option<GetResult>,
    /// Populated when the run did not succeed.
    pub error: Option<String>,
    /// Unix epoch seconds when the run was accepted.
    pub started_at: f64,
    /// Unix epoch seconds when the run finished (success or failure).
    pub finished_at: Option<f64>,
    /// The run's full result once it finished.
    #[serde(skip)]
    pub outcome: Option<barca_service::outcome::Outcome>,
    /// Cancels this run's execution future. `DELETE /runs/{id}` triggers it;
    /// the run task observes it, terminates workers, and marks the run
    /// cancelled. Not part of the JSON status payload.
    #[serde(skip)]
    pub cancel: CancellationToken,
    /// `DELETE /runs/{id}` asked for it: a stopping server does not put it back in the queue.
    #[serde(skip)]
    pub cancel_requested: bool,
    /// Who cancelled it and whether it had started (#925), recorded with its outcome.
    #[serde(skip)]
    pub cancellation: Option<barca_service::run_explain::Cancellation>,
    /// For an evaluation (`POST /evaluate`): what only this server's memory holds of it.
    #[serde(skip)]
    pub(crate) evaluation: Option<std::sync::Arc<Evaluating>>,
}

/// What an evaluation (`POST /evaluate`) is beyond a run, kept in memory only: the given
/// values are never written to the run queue, to the run's recorded scope or outcome, or
/// anywhere else in the metadata database, so an evaluation cannot be started again by
/// another server.
pub(crate) struct Evaluating {
    /// The value of each given node.
    pub given: Vec<barca_service::evaluate::Given>,
    /// `timeout_seconds` of the request.
    pub timeout: std::time::Duration,
    /// When the request was accepted plus `timeout`: past it the evaluation is cancelled.
    pub deadline: tokio::time::Instant,
    /// Set when the evaluation was stopped at its deadline, before it is cancelled: it then
    /// ends `failed` with the timeout as its error, not `cancelled`.
    pub timed_out: std::sync::atomic::AtomicBool,
    /// How it ended, with the values it returned: what the waiting request answers with,
    /// whatever became of the run's entry in the registry meanwhile.
    pub outcome: std::sync::OnceLock<barca_service::outcome::Outcome>,
}

impl std::fmt::Debug for Evaluating {
    /// Without the values.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Evaluating")
            .field("given", &self.given.len())
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

/// A run to start: what to run, how, and what asked for it.
#[derive(Clone)]
pub(crate) struct RunSpec {
    pub command: RunCommand,
    /// As given (`[]`: every asset and sensor).
    pub targets: Vec<String>,
    /// The full node ids the targets resolved to.
    pub nodes: Vec<String>,
    /// As given in the request (`[]`: the deployed set).
    pub files: Vec<String>,
    pub policy: CachePolicy,
    pub trigger: Trigger,
    /// `get -o value`: the outcome's `final_output` holds values, not pointers.
    pub values: bool,
    /// `--partition`, with `--with-upstream` on it (`with_upstream` of `POST /runs`).
    pub partition: Option<barca_service::selection::PartitionSelection>,
    /// `--batch` (RFC-0013), each as the flag takes it.
    pub batch: Vec<String>,
    /// The freshness rules (RFC-0008): a `Manual` node read as it is (`POST /runs`, as the CLI
    /// does), and whether this is a scheduled tick.
    pub rules: barca_service::freshness::RunRules,
    /// `Schedule(..., timeout_seconds=N)` of the tick that started it: how long the run may
    /// take (0: no limit). `None`: the server's run timeout (`runs::run_timeout`).
    pub timeout: Option<u64>,
    /// How many times a server killed during its drain left this run unfinished, and the next
    /// server put it back in the queue (`runs::resume_at_startup`).
    pub kill_requeues: u32,
    /// `queue` of `POST /runs`: `last` orders the run with scheduled work.
    pub queue: barca_service::outcome::QueuePlace,
    /// The submitted graphs in force when the run was accepted: it runs those, whatever is
    /// submitted before it starts. Set by `runs::admit_as`.
    pub graphs: barca_service::submitted::Active,
    /// For an evaluation (`POST /evaluate`): its given values and deadline, in memory only.
    /// `None` for every other run, and for an evaluation read back from the run queue (its
    /// trigger still says what it was: [`Self::is_evaluation`]).
    pub evaluation: Option<std::sync::Arc<Evaluating>>,
}

impl RunSpec {
    /// Whether this is an evaluation (`POST /evaluate`), also when its given values are gone
    /// (a row of the run queue another server wrote).
    pub fn is_evaluation(&self) -> bool {
        self.trigger.triggered_by == barca_service::outcome::TriggeredBy::Evaluation
    }

    /// The command as the run's row and the views name it: `evaluate` for an evaluation.
    pub fn command_name(&self) -> &'static str {
        if self.is_evaluation() {
            "evaluate"
        } else {
            self.command.as_str()
        }
    }

    /// The scope recorded with the run, from which it can be replayed: none for an
    /// evaluation, whose given values are not recorded.
    pub fn recorded_scope(
        &self,
        default_files: &[String],
    ) -> Option<barca_service::run_scope::RunScope> {
        (!self.is_evaluation()).then(|| self.scope(default_files))
    }

    pub fn scope(&self, default_files: &[String]) -> barca_service::run_scope::RunScope {
        let (refresh, refresh_all, cascade) = match &self.policy {
            CachePolicy::CacheAware => (Vec::new(), false, false),
            CachePolicy::RefreshAll { .. } => (Vec::new(), true, false),
            CachePolicy::RefreshSelective { names, cascade, .. } => {
                (names.clone(), false, *cascade)
            }
        };
        barca_service::run_scope::RunScope {
            command: self.command.as_str().to_owned(),
            targets: self.targets.clone(),
            files: if self.files.is_empty() {
                default_files.to_vec()
            } else {
                self.files.clone()
            },
            refresh,
            refresh_all,
            cascade,
            partition: self.partition.as_ref().map(|p| p.to_json().to_string()),
            with_upstream: self.partition.as_ref().is_some_and(|p| p.with_upstream),
            batch: self.batch.clone(),
            pin_manual: self.rules.pin_manual,
            hold_paused: self.rules.hold_paused,
            allow_paused_targets: self.rules.allow_paused_targets,
            tick: self.rules.tick.clone(),
            values: self.values,
            timeout: self.timeout,
            queue: self.queue.as_str().to_owned(),
        }
    }

    /// A run started over HTTP.
    pub fn api(command: RunCommand, targets: Vec<String>, nodes: Vec<String>) -> Self {
        Self {
            command,
            targets,
            nodes,
            files: Vec::new(),
            policy: CachePolicy::CacheAware,
            trigger: Trigger::api(),
            values: false,
            partition: None,
            batch: Vec::new(),
            // The older trigger routes compute what they are asked for, as before RFC-0008.
            rules: barca_service::freshness::RunRules::default(),
            timeout: None,
            kill_requeues: 0,
            queue: Default::default(),
            graphs: Default::default(),
            evaluation: None,
        }
    }
}
