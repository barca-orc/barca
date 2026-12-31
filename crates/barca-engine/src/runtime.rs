//! The runtime contract (#1205, stage 3): what the engine loop asks of whatever executes a
//! step, and what comes back.
//!
//! The loop ([`crate::io_loop::EngineLoop`]) schedules: it owns the ready queue's leases, the
//! capacity, the memory budget, retries and `parallel()` groups. A [`Runtime`] executes: it
//! has workers, is handed [`Batch`]es of [`Work`] for one of them, and reports what happened
//! as [`Event`]s. The loop reads a step's `invoke.runtime` to pick the runtime and hands over
//! `invoke.content` unread. The Python worker pool ([`python::PythonPool`]) is the first
//! runtime; the tests of `io_loop` drive a second one that has no process.
//!
//! Everything here was taken from what the loop used of the Python pool, and nothing was
//! added for a runtime that does not exist yet. This module names `barca-model` and the
//! artifact reference of `barca-proc`, and nothing of the coordinator or the loop.
//!
//! # A worker
//!
//! A worker is one place a runtime runs work: a process, a thread, a slot. It runs the units
//! of one batch in order, one batch at a time. The loop asks for workers
//! ([`Runtime::start_workers`]), is told they joined ([`Event::Poll`], [`Runtime::poll`]),
//! keeps what each has leased, and decides which are surplus ([`Runtime::retire`]). The
//! runtime names them ([`WorkerId`]) and owns what they are made of.
//!
//! # What ends a unit
//!
//! Exactly one of [`Event::Completed`], [`Event::Failed`], [`Event::Skipped`] and
//! [`Event::Blocked`], naming the worker and the unit's step id as [`Work::step`] displays
//! it. A batch of several units, or a call ([`Batch::call`]), is also followed by
//! [`Event::BatchDone`] once its last unit is reported: until then the worker is not idle. A
//! worker that ends with units unreported says [`Event::Gone`]; the unit it was running
//! failed, the rest go back to the queue.
//!
//! # Cancellation
//!
//! There is no cancel operation. A cancelled run stops leasing and its caller calls
//! [`Runtime::shutdown`], which ends every worker, whatever it is doing. A cancelled run that
//! keeps some workers for another run's sake first ends the others one by one
//! ([`Runtime::stop`]).

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;

use tokio::sync::mpsc;

use barca_model::ir::Invocation;

pub mod duckdb;
pub mod python;

/// A finished unit's artifact and measurements, as its runtime reports them and the
/// coordinator keeps them. The type is the one the Python worker's wire names, which is where
/// it is defined; a runtime fills what it knows (`path`, `format` and `size_bytes` at least).
pub use barca_proc::protocol::ArtifactRef;

/// Where an attempt failed, when the runtime can tell.
pub use barca_model::step_result::ErrorPhase;

/// A sensor's last output ([`Work::previous`]) and a collected input's artifacts.
pub use barca_model::step_result::OutputRef;

/// A future a runtime returns from an operation that waits.
pub type Waiting<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One worker of one runtime, as that runtime numbers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WorkerId(pub usize);

impl std::fmt::Display for WorkerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

// ─── What a runtime is asked to do ────────────────────────────────────────────

/// One input of a unit of work, by the parameter that takes it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Input<'a> {
    /// The artifact at this path. Empty when the upstream left none.
    Artifact(&'a str),
    /// Every partition's artifact of an upstream read whole (`collect()`), in key order.
    Collected(&'a [OutputRef]),
    /// The value under `key` in the JSON artifact at `path` (a dict `partitions_from` source).
    Keyed { path: &'a str, key: &'a str },
}

/// One unit of work: a step, a partition key of one, or a child another unit asked for. It
/// borrows from the coordinator's item for the length of [`Runtime::dispatch`].
#[derive(Debug, Clone)]
pub struct Work<'a> {
    /// The unit's identity: its node and its partition key. Results name it by its display.
    pub step: &'a barca_model::StepId,
    /// What to do. `runtime` is this runtime's name; `content` is its own to read.
    pub invoke: &'a Invocation,
    /// `asset`, `sensor` or `task`.
    pub kind: &'a str,
    /// The inputs, resolved to artifacts. A later entry for a parameter replaces an earlier one.
    pub inputs: Vec<(&'a str, Input<'a>)>,
    /// Arguments given directly (a child's).
    pub args: &'a [serde_json::Value],
    pub kwargs: &'a HashMap<String, serde_json::Value>,
    /// The unit is one partition key of its step: `step.partition` holds the key's values,
    /// which the unit is to be given.
    pub by_partition: bool,
    /// Limits and how the result is written.
    pub timeout_seconds: u32,
    pub serializer: Option<&'a str>,
    pub sinks: &'a [barca_model::model::SinkDecl],
    /// What addresses the unit's artifact under the artifact root the runtime was started
    /// with (`barca_model::artifact_rel_path`). `None` for a child, which writes to `output`.
    pub run_hash: Option<&'a str>,
    /// The unit is a child ([`Event::Children`]): its result goes back to the unit that asked.
    pub child: bool,
    /// Where a child writes that result, without an extension. `None`: the runtime's default.
    pub output: Option<PathBuf>,
    /// The output is read for partition keys: it must be a list or a dict writable as JSON.
    pub partition_source: bool,
    /// A sensor's last output.
    pub previous: Option<&'a OutputRef>,
    /// The step takes several keys in one call ([`Batch::call`]): the parameters whose input
    /// is the same key of a partitioned upstream, sorted. `None` for a step that does not.
    pub aligned: Option<Vec<&'a str>>,
    /// The columns a table the unit returns is sorted by before it is written (`sort_by=` on
    /// a step whose function is called once per unit, #1294). A call's keys carry theirs on
    /// [`Call::sort_by`]. `None` for a child and for a step that declares none.
    pub sort_by: Option<&'a [String]>,
    /// The trace context the unit's execution is reported under, when the run is traced.
    pub trace: Option<serde_json::Value>,
}

/// The units of a batch are the keys of one call of a batched step: computed together.
#[derive(Debug, Clone, Copy)]
pub struct Call<'a> {
    /// The call's id, unique in the run.
    pub id: &'a str,
    /// What the call returns for keys outside it is left out (`extra_keys="drop"`).
    pub drop_extra_keys: bool,
    /// The columns each key's rows are sorted by (`sort_by=`).
    pub sort_by: Option<&'a [String]>,
}

/// What one worker is handed at a time: units it runs in order, or together as one call.
#[derive(Debug, Clone)]
pub struct Batch<'a> {
    pub work: Vec<Work<'a>>,
    pub call: Option<Call<'a>>,
}

/// How one child of a unit ended, for the unit that asked for it ([`Runtime::resume`]).
pub type ChildOutcome<'a> = Result<Option<&'a ArtifactRef>, &'a str>;

// ─── What a runtime reports ───────────────────────────────────────────────────

/// The state of a worker after an attempt failed on it.
#[derive(Debug, Clone, PartialEq)]
pub enum WorkerAfter {
    /// The worker goes on with its batch.
    Sound,
    /// The worker may not be sound: the loop retires it and returns what it had not started.
    Unsound,
    /// The failure was the worker's and not the unit's, for the reason given: the loop
    /// retires it and tries the unit once more on another, outside the unit's retries.
    Spoiled(String),
}

/// A failed attempt.
#[derive(Debug, Clone)]
pub struct Failure {
    /// The error recorded for the attempt.
    pub error: String,
    /// What the attempt adds to the unit's log (its stderr), when it adds anything.
    pub log: Option<String>,
    /// How long the attempt ran, in seconds.
    pub elapsed: f64,
    /// The part of `elapsed` spent importing, when the runtime measures it.
    pub import_seconds: Option<f64>,
    pub phase: Option<ErrorPhase>,
    pub worker: WorkerAfter,
}

/// Work a running unit asks to have done before it goes on (`parallel()`).
#[derive(Debug, Clone)]
pub struct Child {
    /// The base of the child's step id.
    pub base: String,
    /// What it does: a runtime name (any registered one) and its content.
    pub invoke: Invocation,
    pub args: Vec<serde_json::Value>,
    pub kwargs: HashMap<String, serde_json::Value>,
}

/// What a runtime tells the loop.
#[derive(Debug)]
pub enum Event {
    /// Workers that were starting have news: the loop calls [`Runtime::poll`].
    Poll,
    /// `step` finished on `worker` and left `artifact`.
    Completed {
        worker: WorkerId,
        step: String,
        artifact: Box<ArtifactRef>,
    },
    /// An attempt of `step` failed on `worker`.
    Failed {
        worker: WorkerId,
        step: String,
        failure: Box<Failure>,
    },
    /// `step` chose not to do its work. No artifact, no retry.
    Skipped {
        worker: WorkerId,
        step: String,
        reason: String,
        elapsed: f64,
    },
    /// `step` did not run because an input of it failed.
    Blocked {
        worker: WorkerId,
        step: String,
        reason: String,
    },
    /// The unit `worker` is running asks for `children` and waits for them. The loop calls
    /// [`Runtime::suspend`] for it, runs the children and then calls [`Runtime::resume`].
    Children {
        worker: WorkerId,
        children: Vec<Child>,
    },
    /// The batch `worker` was handed is over (see the module's "What ends a unit").
    BatchDone { worker: WorkerId },
    /// `worker` is gone with its work unreported. The loop calls [`Runtime::lost`].
    Gone { worker: WorkerId },
    /// A line a unit wrote, and when (seconds since the epoch; `None`: now).
    Log {
        step: String,
        line: String,
        stream: barca_model::LogStream,
        t: Option<f64>,
    },
    /// Lines the workers left out as repeats: the first line of each and how many times.
    Repeated { counts: HashMap<String, u64> },
}

/// Where a runtime sends its events: handed to it when it is registered
/// ([`Runtimes::add`]). Cloned freely; the loop reads them in the order they were sent.
#[derive(Debug, Clone)]
pub struct Events {
    runtime: usize,
    tx: mpsc::Sender<(usize, Event)>,
}

impl Events {
    /// Send `event` to the loop, waiting while its queue is full. False when the loop is
    /// gone: the sender has nothing left to do.
    pub async fn send(&self, event: Event) -> bool {
        self.tx.send((self.runtime, event)).await.is_ok()
    }
}

#[cfg(test)]
impl Events {
    /// A place to send events and the queue they arrive on, for a test with no registry.
    pub(crate) fn test(capacity: usize) -> (Self, mpsc::Receiver<(usize, Event)>) {
        let (tx, rx) = mpsc::channel(capacity);
        (Self { runtime: 0, tx }, rx)
    }
}

// ─── The contract ─────────────────────────────────────────────────────────────

/// What executes work for the loop. Every operation but [`Runtime::lost`] and
/// [`Runtime::shutdown`] returns at once: the loop is never held up by a worker.
pub trait Runtime: Send {
    /// Start `n` more workers, none of them waited for. Returns how many were started; a
    /// worker that cannot be started is reported by the runtime, on stderr.
    fn start_workers(&mut self, n: usize) -> usize;

    /// How many workers have been started and have not joined.
    fn starting(&self) -> usize;

    /// The workers that joined since the last call, each idle. A starting worker that failed
    /// (its process ended, it did not join in time) is dropped here and reported on stderr.
    /// Called on [`Event::Poll`], and every 10 ms while [`Runtime::starting`] is not zero.
    fn poll(&mut self) -> Vec<WorkerId>;

    /// Hand `batch` to `worker`, which is idle. False when the worker cannot take it: the
    /// loop keeps the units and retires the worker.
    fn dispatch(&mut self, worker: WorkerId, batch: Batch<'_>) -> bool;

    /// `worker`'s unit waits for the children it asked for ([`Event::Children`]): the worker
    /// does nothing until [`Runtime::resume`].
    fn suspend(&mut self, worker: WorkerId);

    /// The children are over, in the order they were asked for: `worker` goes on with its
    /// unit and the rest of its batch.
    fn resume(&mut self, worker: WorkerId, children: Vec<ChildOutcome<'_>>);

    /// Stop `worker`, which has nothing leased or is no longer sound. Not waited for.
    fn retire(&mut self, worker: WorkerId);

    /// Stop `worker` whatever it is doing, as [`Runtime::retire`] does, and say when it is
    /// gone: the answer ends once nothing of the worker runs any more, so what it was running
    /// can be started somewhere else without running beside it. The loop does not wait for
    /// it. For a worker the runtime no longer has, the answer ends at once.
    fn stop(&mut self, worker: WorkerId) -> Waiting<'static, ()>;

    /// `worker` said [`Event::Gone`]: stop what is left of it. With `running`, a unit was in
    /// its hands, and the answer is how the worker ended when that is known (`exited with
    /// code 3`), for the unit's error. May wait a moment for that.
    fn lost(&mut self, worker: WorkerId, running: bool) -> Waiting<'_, Option<String>>;

    /// End every worker, suspended ones and those still starting included, and wait until
    /// they are gone. The end of the run, however it ended.
    fn shutdown(self: Box<Self>) -> Waiting<'static, ()>;
}

// ─── The registry ─────────────────────────────────────────────────────────────

/// The runtimes of one run, by the name a step's `invoke.runtime` gives.
pub struct Runtimes {
    tx: mpsc::Sender<(usize, Event)>,
    pub(crate) rx: mpsc::Receiver<(usize, Event)>,
    pub(crate) list: Vec<(String, Box<dyn Runtime>)>,
}

impl Runtimes {
    /// An empty registry for a run of `pool_size` workers (the size of its event queue).
    pub fn new(pool_size: usize) -> Self {
        let (tx, rx) = mpsc::channel(pool_size.max(1) * 8);
        Self {
            tx,
            rx,
            list: Vec::new(),
        }
    }

    /// Register the runtime `start` makes as `name`. `start` is handed where the runtime
    /// sends its events. Must be called from within a tokio runtime.
    pub fn add<R: Runtime + 'static>(
        &mut self,
        name: &str,
        start: impl FnOnce(Events) -> Result<R, String>,
    ) -> Result<(), String> {
        if self.index(name).is_some() {
            return Err(format!("the runtime '{name}' is registered twice"));
        }
        let events = Events {
            runtime: self.list.len(),
            tx: self.tx.clone(),
        };
        self.list.push((name.to_string(), Box::new(start(events)?)));
        Ok(())
    }

    /// The registered names, in the order they were added.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.list.iter().map(|(name, _)| name.as_str())
    }

    /// Which runtime is `name`.
    #[inline]
    pub(crate) fn index(&self, name: &str) -> Option<usize> {
        self.list.iter().position(|(n, _)| n == name)
    }

    #[inline]
    pub(crate) fn get(&mut self, runtime: usize) -> &mut dyn Runtime {
        &mut *self.list[runtime].1
    }

    /// How many workers are starting, over every runtime.
    pub(crate) fn starting(&self) -> usize {
        self.list.iter().map(|(_, r)| r.starting()).sum()
    }
}

/// Refuse a plan that names a runtime the run will not have: `steps` are (step id, what it
/// does), `registered` the names. `Err` is the message for the first step that names another,
/// with how many more do. Made before a run starts anything, so that a graph no runtime can
/// execute is a usage error and not a step that fails halfway.
pub fn refuse_unregistered<'a>(
    registered: &[&str],
    steps: impl IntoIterator<Item = (String, &'a Invocation)>,
) -> Result<(), String> {
    let mut unknown = steps
        .into_iter()
        .filter(|(_, invoke)| !registered.contains(&invoke.runtime.as_str()));
    let Some((step, invoke)) = unknown.next() else {
        return Ok(());
    };
    let more = match unknown.count() {
        0 => String::new(),
        n => format!(" ({n} more step{} too)", if n == 1 { "" } else { "s" }),
    };
    Err(unregistered(&step, &invoke.runtime, registered) + &more)
}

/// The message for `step`, whose runtime is not one of `registered`.
pub(crate) fn unregistered(step: &str, runtime: &str, registered: &[&str]) -> String {
    format!(
        "{step} is a step of the runtime '{runtime}', which this barca does not have \
         (runtimes: {})",
        registered.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_of_registered_runtimes_passes_and_another_is_refused_by_name() {
        let python = barca_model::python_content::function("p.py", "a");
        let sql = Invocation::new("duckdb", serde_json::json!({"sql": "select 1"}));
        fn steps<'a>(with: &[(&str, &'a Invocation)]) -> Vec<(String, &'a Invocation)> {
            with.iter()
                .map(|(id, invoke)| (id.to_string(), *invoke))
                .collect()
        }
        assert_eq!(
            refuse_unregistered(&["python"], steps(&[("p.py:a", &python)])),
            Ok(())
        );
        assert_eq!(
            refuse_unregistered(
                &["python"],
                steps(&[("p.py:a", &python), ("daily", &sql), ("weekly", &sql)])
            ),
            Err(
                "daily is a step of the runtime 'duckdb', which this barca does not have \
                 (runtimes: python) (1 more step too)"
                    .to_string()
            )
        );
        assert_eq!(
            refuse_unregistered(&["python", "duckdb"], steps(&[("daily", &sql)])),
            Ok(())
        );
    }
}
