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
    /// Fast cache reads have no execution ledger. Keep the versions beside the listed outputs.
    #[serde(skip)]
    pub cached_versions: std::collections::BTreeMap<String, String>,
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
    /// The value of each given node, until the run takes them ([`Self::take_given`]) or ends
    /// without starting ([`Self::forget_given`]): a finished evaluation holds none.
    given: std::sync::Mutex<Option<HeldGiven>>,
    /// `timeout_seconds` of the request.
    pub timeout: std::time::Duration,
    /// When the request was accepted plus `timeout`: past it the evaluation is cancelled.
    pub deadline: tokio::time::Instant,
    /// Whether its deadline stopped it or its own result stands ([`Ending`]).
    pub ending: Ending,
    /// The answer for the request that waits, with the values returned ([`Answer`]).
    answer: std::sync::Mutex<Answer>,
}

/// The given values of an evaluation that has not finished, and their place in the server's
/// budget for them ([`GivenBudget`]), given back when this is dropped.
pub(crate) struct HeldGiven {
    pub values: Vec<barca_service::evaluate::Given>,
    pub reserved: Reserved,
}

/// How many bytes of given values the evaluations that have not finished may hold together
/// (queued, or running): the queue has no bound of its own, and each request may bring
/// [`barca_service::evaluate::MAX_REQUEST_BYTES`].
pub(crate) const MAX_HELD_GIVEN_BYTES: usize = 256 << 20;

/// The bytes of given values held by this server's unfinished evaluations.
#[derive(Default)]
pub(crate) struct GivenBudget(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl GivenBudget {
    /// Take `bytes` of a budget of `max`, or `None` when the evaluations under way hold too
    /// much for them. One evaluation alone always fits.
    pub fn reserve(&self, bytes: usize, max: usize) -> Option<Reserved> {
        use std::sync::atomic::Ordering;
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |held| {
                (held == 0 || held + bytes <= max).then_some(held + bytes)
            })
            .ok()?;
        Some(Reserved {
            bytes,
            held: self.0.clone(),
        })
    }

    pub fn held(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// A share of the [`GivenBudget`], given back when dropped.
pub(crate) struct Reserved {
    bytes: usize,
    held: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl Drop for Reserved {
    fn drop(&mut self) {
        self.held
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::SeqCst);
    }
}

/// How an evaluation ends, decided once: its deadline stops it, or its own result stands.
/// One that finished just as its deadline passed is recorded as what its caller was told.
#[derive(Default)]
pub(crate) struct Ending(std::sync::atomic::AtomicU8);

impl Ending {
    const OPEN: u8 = 0;
    const TIMED_OUT: u8 = 1;
    const SETTLED: u8 = 2;

    /// The deadline passed. `true` when that ends the evaluation: it is recorded `failed`
    /// with the timeout as its error. `false` when its result already stands.
    pub fn time_out(&self) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        match self
            .0
            .compare_exchange(Self::OPEN, Self::TIMED_OUT, SeqCst, SeqCst)
        {
            Ok(_) => true,
            Err(now) => now == Self::TIMED_OUT,
        }
    }

    /// The run ended. `true` when its own result stands; `false` when the deadline stopped
    /// it first, whatever it had computed by then.
    pub fn settle(&self) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        match self
            .0
            .compare_exchange(Self::OPEN, Self::SETTLED, SeqCst, SeqCst)
        {
            Ok(_) => true,
            Err(now) => now == Self::SETTLED,
        }
    }

    pub fn timed_out(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst) == Self::TIMED_OUT
    }
}

/// The outcome of an evaluation with the values it returned, for the request that waits for
/// it. That request has the values in its answer, so they are in no view of the run: not in
/// `GET /runs/{run_id}`, not in the `run_finished` event.
enum Answer {
    /// A request waits: the outcome is kept for it when the run ends.
    Wanted,
    Ready(barca_service::outcome::Outcome),
    /// Nobody waits (`"wait": false`, the answer was taken, or the client went away): the
    /// values are read from the run while this server keeps it.
    Unwanted,
}

impl Evaluating {
    pub fn new(
        given: HeldGiven,
        timeout: std::time::Duration,
        waited: bool,
    ) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            given: std::sync::Mutex::new(Some(given)),
            timeout,
            deadline: tokio::time::Instant::now() + timeout,
            ending: Ending::default(),
            answer: std::sync::Mutex::new(if waited {
                Answer::Wanted
            } else {
                Answer::Unwanted
            }),
        })
    }

    /// The given values, for the run that starts: `None` when they are gone already.
    pub fn take_given(&self) -> Option<HeldGiven> {
        self.given.lock().unwrap().take()
    }

    /// Drop the given values of an evaluation that ended.
    pub fn forget_given(&self) {
        self.given.lock().unwrap().take();
    }

    /// Keep `outcome` for the request that waits. `false` when none does.
    pub fn answer_with(&self, outcome: &barca_service::outcome::Outcome) -> bool {
        let mut answer = self.answer.lock().unwrap();
        if !matches!(*answer, Answer::Wanted) {
            return false;
        }
        *answer = Answer::Ready(outcome.clone());
        true
    }

    /// The outcome kept for the waiting request, which has it from here on.
    pub fn take_answer(&self) -> Option<barca_service::outcome::Outcome> {
        match std::mem::replace(&mut *self.answer.lock().unwrap(), Answer::Unwanted) {
            Answer::Ready(outcome) => Some(outcome),
            _ => None,
        }
    }

    /// About how many bytes of values this holds: given values not yet taken, and an answer
    /// nobody took.
    pub fn retained_bytes(&self) -> usize {
        let given = self
            .given
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |held| held.reserved.bytes);
        let answer = match &*self.answer.lock().unwrap() {
            Answer::Ready(outcome) => outcome.text().len(),
            _ => 0,
        };
        given + answer
    }
}

impl std::fmt::Debug for Evaluating {
    /// Without the values.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Evaluating")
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

#[cfg(test)]
mod evaluating_tests {
    use super::*;
    use barca_service::evaluate::{Given, Supplied};
    use barca_service::outcome::Outcome;

    fn held(budget: &GivenBudget, bytes: usize) -> HeldGiven {
        HeldGiven {
            values: vec![Given {
                node: "raw".into(),
                value: Supplied::Json(serde_json::json!("x".repeat(bytes))),
            }],
            reserved: budget.reserve(bytes, usize::MAX).unwrap(),
        }
    }

    fn outcome() -> Outcome {
        Outcome::from_text(
            r#"{"run_id":"r","status":"success","values":{"t":"returned"},"targets":{}}"#,
        )
        .unwrap()
    }

    /// The given values of unfinished evaluations are counted against one bound, and each
    /// evaluation gives its share back when it lets go of them.
    #[test]
    fn the_given_values_held_are_bounded_and_given_back() {
        let budget = GivenBudget::default();
        let first = budget.reserve(60, 100).unwrap();
        assert_eq!(budget.held(), 60);
        assert!(budget.reserve(41, 100).is_none(), "over the bound together");
        assert_eq!(budget.held(), 60, "a refusal takes nothing");
        let second = budget.reserve(40, 100).unwrap();
        assert_eq!(budget.held(), 100);
        drop(first);
        assert_eq!(budget.held(), 40);
        drop(second);
        // One evaluation alone is taken whatever its size: a request is bounded by the route.
        let alone = budget.reserve(500, 100).unwrap();
        assert!(budget.reserve(1, 100).is_none());
        drop(alone);
        assert_eq!(budget.held(), 0);
    }

    /// A finished evaluation holds no given value, and what it still holds is counted.
    #[test]
    fn an_evaluation_holds_its_given_values_until_it_starts_or_ends_and_no_longer() {
        let budget = GivenBudget::default();
        let second = std::time::Duration::from_secs(1);
        // Taken by the run that starts: the entry holds nothing, the run holds the share.
        let started = Evaluating::new(held(&budget, 1000), second, false);
        assert_eq!(started.retained_bytes(), 1000);
        let taken = started.take_given().unwrap();
        assert_eq!((started.retained_bytes(), budget.held()), (0, 1000));
        assert!(started.take_given().is_none());
        drop(taken);
        assert_eq!(budget.held(), 0);
        // Ended without starting (cancelled in the queue): forgotten, and given back.
        let queued = Evaluating::new(held(&budget, 700), second, false);
        assert_eq!(budget.held(), 700);
        queued.forget_given();
        assert_eq!((queued.retained_bytes(), budget.held()), (0, 0));
        // Nobody waits: the outcome is not kept here a second time.
        assert!(!queued.answer_with(&outcome()));
        assert!(queued.take_answer().is_none());
    }

    /// The values returned go to the request that waits, once, and are counted while kept.
    #[test]
    fn the_answer_is_kept_for_the_request_that_waits_and_taken_once() {
        let budget = GivenBudget::default();
        let waited = Evaluating::new(held(&budget, 10), std::time::Duration::from_secs(1), true);
        waited.forget_given();
        assert!(waited.answer_with(&outcome()));
        assert_eq!(waited.retained_bytes(), outcome().text().len());
        assert!(waited.take_answer().unwrap().text().contains("returned"));
        assert_eq!(waited.retained_bytes(), 0);
        assert!(waited.take_answer().is_none());
        // The client went away before the run ended: nothing is kept for it afterwards.
        let gone = Evaluating::new(held(&budget, 10), std::time::Duration::from_secs(1), true);
        assert!(gone.take_answer().is_none());
        assert!(!gone.answer_with(&outcome()));
        assert!(
            !format!("{gone:?}").contains("raw"),
            "no value in its debug text"
        );
    }

    /// How an evaluation ended is decided once: what the caller was told is what is recorded.
    #[test]
    fn an_evaluation_is_stopped_by_its_deadline_or_its_result_stands_never_both() {
        let late = Ending::default();
        assert!(late.time_out(), "the deadline stops it");
        assert!(!late.settle(), "what it computed after that does not stand");
        assert!(late.timed_out() && late.time_out());
        let done = Ending::default();
        assert!(done.settle(), "it ended first");
        assert!(!done.time_out(), "the deadline stops nothing");
        assert!(!done.timed_out() && done.settle());
    }
}
