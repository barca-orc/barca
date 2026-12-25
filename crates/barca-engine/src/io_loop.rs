//! The engine loop — leases batches of the coordinator's global ready queue to the workers of
//! the run's runtimes ([`crate::runtime`]) and applies what they report.
//!
//! The loop schedules and a runtime executes. What is here holds for any runtime: leases,
//! the capacity and the memory budget, what a run's host shares between runs, retries,
//! `parallel()` groups and the directory their results are handed back through, progress and
//! tracing. A step goes to the runtime its `invoke.runtime` names; a batch is of one runtime,
//! and only the head of the ready queue is ever considered, whatever runtime it names.
//!
//! Workers are long-lived across phases of a run and stateless between tasks. Each pull
//! leases `K` tasks, where `K` comes from the measured-cost model
//! ([`crate::cost::CostModel`]): heavy tasks pull one-at-a-time (fully
//! parallel), light tasks batch enough to amortize the per-pull coordination
//! cost. The completion event closes the lease, carries the output ref, and
//! feeds the cost estimator.
//!
//! Lease state machine (at-least-once):
//! `queued → leased → done`, with `failed / worker-died → requeued`. When a
//! worker dies mid-batch only its in-flight task consumes retry budget — the
//! unstarted remainder returns to the queue front untouched.
//!
//! Workers start together: when ready work has no idle worker, every worker the ready
//! queue can use (up to `pool_size` for each runtime) is asked for at once, and each is taken
//! as it joins, so start-ups overlap instead of adding up (#560). Work goes to whichever
//! worker joins first.
//!
//! When a unit asks for children (`parallel()`), its worker is suspended, a replacement is
//! started, and the children enter the ready queue. When all children complete,
//! the original is resumed; the pool is then one worker over strength, and
//! the next worker that has nothing leased is retired.
//!
//! Everything runs on the caller's runtime — no tokio runtime is constructed here.
//! Cancellation is cooperative: `run_phase` returns early when the token
//! fires, and `shutdown` ends every worker.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::coordinator::{
    Coordinator, FailureAction, GroupId, ItemId, ItemSpec, NodeSpec, Schedulable,
};
use crate::cost::CostModel;
use crate::runtime::{Event, Runtimes, WorkerId};
use barca_model::events::RunEvent;

mod events;
mod leases;
mod lifecycle;
mod parallel;
mod phase;
mod shared;
mod work;

use parallel::*;
use shared::{Share, Steps, share_changed, share_due};
pub(crate) use work::work_of;

// ─── Configuration ───────────────────────────────────────────────────────────

/// What the loop schedules with. What a runtime's workers are started with is that
/// runtime's own (`crate::runtime::python::PythonConfig`).
pub struct IoConfig {
    pub pool_size: usize,
    /// How many workers the run may have while sensors that are not counted against the
    /// capacity are next in line or running (#1160): the cores, or `pool_size` when the pool
    /// was set by hand. Never below `pool_size`.
    pub sensor_pool: usize,
    /// The most the weights of the steps running at once may add up to (#436): the pool size
    /// unless `[execution] capacity` or `BARCA_CAPACITY` sets it.
    pub capacity: usize,
    /// The most the memory estimates of the steps running at once may add up to, in bytes
    /// (`[execution] memory_budget`, `BARCA_MEMORY_BUDGET`, #1152). `None`: no budget.
    pub memory_budget: Option<u64>,
    /// What a step with no memory estimate is admitted and held at under a memory budget, the
    /// run's or its server's, in bytes (`[execution] memory_default`, `BARCA_MEMORY_DEFAULT`,
    /// #1152). 0: nothing, so such a step is never held back by memory.
    pub memory_default: u64,
    /// What hosts the run ([`crate::run_host`]). Under `barca serve`: a step is leased only once
    /// the capacity the server's runs share admits it too (`[server] capacity`, #628), and a
    /// step another run is executing is waited for instead of executed again (#654).
    pub host: std::sync::Arc<dyn crate::run_host::RunHost>,
    pub run_id: String,
    /// Present only when the Datadog integration successfully configured.
    pub datadog: Option<std::sync::Arc<crate::step_trace::StepTrace>>,
}

/// Callback invoked on each step completion with (node_id, artifact_json, attempts made).
/// `Send` so the whole run future can be spawned onto a multi-thread runtime.
pub type StepCallback<'a> = Box<dyn FnMut(&str, &serde_json::Value, u32) + Send + 'a>;

/// Callback invoked with each live [`RunEvent`] as a run progresses.
pub type EventCallback<'a> = Box<dyn FnMut(RunEvent) + Send + 'a>;

/// What a run does while its steps go on ([`EngineLoop::run_beside`]).
pub type Beside<'a> = std::pin::Pin<&'a mut (dyn std::future::Future<Output = ()> + Send + 'a)>;

/// Called periodically while steps are running, with `(node_id, seconds running)` for each
/// step that has been in flight longer than the progress interval.
pub(crate) type RunningHook = Box<dyn FnMut(&[(String, f64)]) + Send + 'static>;

// ─── Workers, as the loop sees them ──────────────────────────────────────────

/// One worker of one registered runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct WorkerKey {
    /// Which runtime, as [`Runtimes`] numbers them.
    pub(crate) runtime: usize,
    pub(crate) id: WorkerId,
}

/// What the loop keeps of a worker that joined: what it has leased. The worker itself (a
/// process, a connection) is its runtime's.
struct WorkerHandle {
    /// Items leased to this worker, in execution order (front = in-flight).
    leases: VecDeque<ItemId>,
    batch_open: bool,
    /// The leases are the keys of one batched call (RFC-0013): they all run at once, so a
    /// worker that dies fails all of them.
    call: bool,
    /// When the current front lease became the in-flight item (assignment or the previous
    /// completion). Drives the "still running" progress report.
    front_since: std::time::Instant,
}

impl WorkerHandle {
    fn idle() -> Self {
        Self {
            leases: VecDeque::new(),
            batch_open: false,
            call: false,
            front_since: std::time::Instant::now(),
        }
    }
}

// ─── A worker suspended while the children of its unit run ───────────────────

struct FrozenWorker {
    /// The worker, by the key it had while it ran: its events still arrive under it.
    key: WorkerKey,
    parent_item: ItemId,
    front_since: std::time::Instant,
    group_id: GroupId,
    /// What the worker had leased behind the step that called `parallel()`. It has those
    /// steps in hand (a batch is sent whole) and runs them when it is resumed, so they stay
    /// leased to it: returned to the queue they would run a second time on another worker.
    rest: VecDeque<ItemId>,
    batch_open: bool,
}

// ─── The loop's own events ───────────────────────────────────────────────────

/// What the loop is told by its own timers and by the run's host. What a runtime tells it is
/// an [`Event`], on the registry's queue.
enum LoopEvent {
    /// A retry-backoff timer elapsed — the item may be re-queued.
    RetryReady { item_id: ItemId },
    /// Another run's claim on a step this run waited for ended (`barca_service::serve::claims`): with the
    /// owner's artifact when it finished the step, `None` when this run must execute it.
    Settled {
        item_id: ItemId,
        artifact: Option<serde_json::Value>,
    },
}

/// What the loop woke for.
enum IoEvent {
    Runtime { runtime: usize, event: Event },
    Loop(LoopEvent),
}

/// Re-deliver an item to the ready queue after its retry backoff elapses.
/// The sleep runs off the event loop so independent work keeps flowing.
fn schedule_retry(timers: &mpsc::Sender<LoopEvent>, item_id: ItemId, delay: Duration) {
    let tx = timers.clone();
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        let _ = tx.send(LoopEvent::RetryReady { item_id }).await;
    });
}

// ─── The loop ────────────────────────────────────────────────────────────────

/// The engine loop of one run: it leases the coordinator's ready items to the workers of the
/// run's runtimes ([`Runtimes`]) and applies what they report. Persistent across the phases
/// of a run, so the workers are too.
pub struct EngineLoop {
    config: IoConfig,
    /// The run's runtimes, by name, and the queue their events arrive on.
    runtimes: Runtimes,
    /// The loop's own events: retry timers and settled claims.
    timers_tx: mpsc::Sender<LoopEvent>,
    timers_rx: mpsc::Receiver<LoopEvent>,
    /// The workers that joined and are not suspended, with what each has leased.
    workers: HashMap<WorkerKey, WorkerHandle>,
    frozen: Vec<FrozenWorker>,
    /// How many workers the run asked its runtimes for.
    workers_started: usize,
    trace_start: std::time::Instant,
    trace_on: bool,
    /// How long a step must run before it is reported as "still running" (0 = never).
    /// `BARCA_PROGRESS_SECS`, default 15.
    progress_interval: Duration,
    running_hook: Option<RunningHook>,
    /// The beat of the "still running" report, kept between calls of `run_until_closed`.
    ticker: Option<tokio::time::Interval>,
    /// Library warnings the workers suppressed as repeats: (first line, times suppressed).
    repeated_warnings: Vec<(String, u64)>,
    /// Where this run's `parallel()` branches write their results: see [`branch_results_root`].
    branch_root: PathBuf,
    /// Numbers the run's parallel groups, across phases: each gets a directory of its own.
    next_branch_group: u64,
    /// The result directories of the groups each step started, removed when the step ends.
    branch_dirs: HashMap<ItemId, Vec<PathBuf>>,
    /// Failed steps whose worker went on to its next step instead of being replaced (#523).
    failures_survived: usize,
    /// Steps encoded and sent to a worker, counting a step again each time it is re-sent
    /// after its worker stopped with it still leased. Each failed step used to stop its
    /// worker and re-send the rest of its batch, so with many failures this grew with keys
    /// × batch size (#523).
    steps_dispatched: usize,
    /// Why nothing more is dispatched: a ready step had a declared input that nothing
    /// supplies (`work::unresolved_input`). The loop ends with it as its error.
    unresolved_input: Option<String>,
    /// Under a capacity the server's runs share: this run's part of it.
    share: Option<Share>,
    /// Under `barca serve`: this run's claims on the asset steps its runs share.
    steps: Option<Steps>,
    /// Under a memory budget (the run's own or the server's, #1152): the memory estimate of
    /// each leased item, in bytes, taken when it was leased so that what a worker holds does
    /// not change while it runs. Items with no estimate are not in it.
    reserved: HashMap<ItemId, u64>,
    /// The nodes (base ids) the run has said wait for memory, so it says so once per node.
    memory_waits: std::collections::HashSet<String>,
}

#[cfg(test)]
mod fake_runtime;

#[cfg(test)]
mod tests;
