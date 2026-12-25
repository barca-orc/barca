//! What a run asks of whatever hosts it: a capacity shared with other runs, and asset steps
//! other runs may be computing.
//!
//! A `barca get` or `barca run` on its own is hosted by [`LocalHost`], which shares nothing:
//! it has no shared capacity, so the worker pool never asks for one, and it shares no steps,
//! so every step is the run's own. Under `barca serve` every run is hosted by
//! `barca_service::serve::ServeHost`, which wraps the server's `barca_service::serve::capacity` (#628) and
//! `barca_service::serve::claims` (#654). The pool asks [`RunHost::shared_capacity`] and
//! [`RunHost::shares_steps`] once, when it starts, and keeps no per-run state for what the
//! host does not share, so a local run pays nothing for either.

use std::future::Future;
use std::pin::Pin;

/// What identifies shared work: the step's display id (with its partition key) and its run hash.
pub type StepKey = (String, String);

/// A wait for a step another run is computing: its artifact when that run finished it, `None`
/// when its claim ended without one.
pub type Settled = Pin<Box<dyn Future<Output = Option<serde_json::Value>> + Send>>;

/// The outcome of [`RunHost::claim_step`].
pub enum StepClaim {
    /// The step is this run's to execute.
    Mine,
    /// Another run is executing it: wait for `settled`.
    Theirs { owner: String, settled: Settled },
}

/// The capacity a host shares between its runs: its total weight and where it was set, and
/// the memory budget its runs share, when one is set (#1152).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SharedBudget {
    pub total: u32,
    pub source: &'static str,
    pub memory: Option<u64>,
}

/// What a run holds of a shared capacity, or asks of it: the weight of its steps and the
/// memory estimates of its steps (#1152). `parked` is the part of `memory` held by steps
/// stopped in `parallel()` until their branches end: still counted against the budget, but
/// not memory that a step running to its end will give back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Load {
    pub weight: u32,
    pub memory: u64,
    pub parked: u64,
}

impl Load {
    /// A load of `weight` and no memory.
    pub fn weight(weight: u32) -> Self {
        Self {
            weight,
            ..Self::default()
        }
    }

    pub fn is_zero(self) -> bool {
        self == Self::default()
    }

    /// What `self` has beyond `other`, part by part (0 where it has less).
    pub fn beyond(self, other: Self) -> Self {
        Self {
            weight: self.weight.saturating_sub(other.weight),
            memory: self.memory.saturating_sub(other.memory),
            parked: self.parked.saturating_sub(other.parked),
        }
    }

    pub fn plus(self, other: Self) -> Self {
        Self {
            weight: self.weight.saturating_add(other.weight),
            memory: self.memory.saturating_add(other.memory),
            parked: self.parked.saturating_add(other.parked),
        }
    }

    /// The larger of each part.
    pub fn max(self, other: Self) -> Self {
        Self {
            weight: self.weight.max(other.weight),
            memory: self.memory.max(other.memory),
            parked: self.parked.max(other.parked),
        }
    }
}

/// The answer to [`RunHost::try_acquire`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admit {
    /// The weight is the run's until it gives it back.
    Admitted,
    /// The run waits in line, and asks again when [`RunHost::capacity_changes`] says something
    /// changed. The order of the line can also change with nothing happening (a scheduled step
    /// that has waited its limit goes first, #1152): `ask_again` is the earliest moment it
    /// does, and the run asks again then too. `None` when the order does not depend on time.
    Refused {
        ask_again: Option<tokio::time::Instant>,
    },
}

impl Admit {
    pub fn admitted(self) -> bool {
        self == Admit::Admitted
    }
}

/// What the local loop calls on the host of a run. The capacity operations are only called
/// when [`Self::shared_capacity`] is `Some`, the step operations only when
/// [`Self::shares_steps`]; their arguments are as `barca_service::serve::capacity::SharedCapacity`
/// and `barca_service::serve::claims::SharedSteps` take them.
pub trait RunHost: Send + Sync + std::fmt::Debug {
    /// Replace this run's snapshot of active worker steps, grouped by base node.
    fn set_executing(&self, _run_id: &str, _nodes: std::collections::HashMap<String, usize>) {}
    /// Whether the run may start a step now, other than a `parallel()` branch of a step it is
    /// running. A server whose drain timeout passed says no: the steps already running get a
    /// grace to finish, and nothing new starts (#951).
    fn starts_steps(&self) -> bool {
        true
    }
    /// Whether the run belongs to a server, which owns terminal signals and the final
    /// shutdown backup: workers stay outside the terminal's job to let the server drain,
    /// and the run's own end takes a routine backup instead.
    fn server_owned(&self) -> bool;

    /// The capacity the host's runs share, if any.
    fn shared_capacity(&self) -> Option<SharedBudget>;
    /// A receiver that sees every change after which a run waiting for capacity may be
    /// admitted.
    fn capacity_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>>;
    /// What a step of `weight` counts for against the shared capacity.
    fn weight_of(&self, weight: u32) -> u32;
    /// What a step whose memory estimate is `bytes` counts for against the shared memory
    /// budget: at most the whole budget, 0 without one.
    fn memory_of(&self, _bytes: u64) -> u64 {
        0
    }
    /// The weight in use now, all runs together.
    fn capacity_in_use(&self) -> u32;
    /// Give back `release` of what `run_id` holds (the load of steps that ended) and ask for
    /// `want` for its head step `node`, in one step: admitted, or `run_id` waits in line. No
    /// other run is admitted to what is given back before this run's ask is ranked, so the
    /// line's order decides who gets it (#1003). A refusal says when to ask again besides a
    /// change ([`Admit::Refused`]).
    fn try_acquire(&self, run_id: &str, release: Load, node: &str, want: Load) -> Admit;
    /// `run_id`'s head step no longer waits for the shared capacity.
    fn withdraw(&self, run_id: &str);
    /// Give back `load` of what `run_id` holds.
    fn release_capacity(&self, run_id: &str, load: Load);
    /// Take `load` for `run_id` whether or not it fits (a step resumed after `parallel()`, or
    /// memory that a step stopped in `parallel()` parks).
    fn force_capacity(&self, run_id: &str, load: Load);
    /// `run_id` ended: give back all it holds of the shared capacity and leave the line.
    fn leave_capacity(&self, run_id: &str);

    /// Whether the host's runs share in-flight asset steps.
    fn shares_steps(&self) -> bool;
    /// Claim `key` for `run_id` as it is leased to one of its workers.
    fn claim_step(&self, run_id: &str, key: &StepKey) -> StepClaim;
    /// Another run's claim on `key`, which `run_id` has ready and has not leased: its owner
    /// and the wait for it, when [`Self::claim_step`] would answer [`StepClaim::Theirs`], and
    /// `None` otherwise. Nothing is claimed. The loop asks it for the step at the head of its
    /// ready queue before that step needs capacity or a worker, so a run counts among a
    /// step's waiters ([`Self::step_wanted`]) from the moment it reaches the step.
    fn step_elsewhere(&self, _run_id: &str, _key: &StepKey) -> Option<(String, Settled)> {
        None
    }
    /// A worker of `run_id` reported `key` finished with `artifact`. The runs waiting on it
    /// take it as a cache hit once whoever records the run says its row is written
    /// ([`Self::step_recorded`], [`Self::steps_recorded`]), not before: the loop has no
    /// database and cannot know.
    fn finish_step(&self, run_id: &str, key: &StepKey, artifact: serde_json::Value);
    /// The row of `key`, which a worker of `run_id` reported, is in the metadata database.
    /// Called for every step row written, shared or not, from the thread that wrote it.
    fn step_recorded(&self, _run_id: &str, _key: &StepKey) {}
    /// `run_id` wrote its last rows: every step its workers reported is recorded.
    fn steps_recorded(&self, _run_id: &str) {}
    /// The rows of `run_id` cannot be written for now: release its claims on the steps its
    /// workers reported that another run is waiting for, so that run executes them. Returns
    /// how many. A claim nobody waits for is kept, for the row that may still be written.
    fn release_unrecorded(&self, _run_id: &str) -> usize {
        0
    }
    /// `run_id` no longer executes `key` and has no result for it.
    fn release_step(&self, run_id: &str, key: &StepKey);
    /// Whether another run is waiting now for `key`, which `run_id` claimed and is executing:
    /// a cancelled run keeps such a step going ([`crate::io_loop::EngineLoop::run_wanted`]).
    fn step_wanted(&self, _run_id: &str, _key: &StepKey) -> bool {
        false
    }
    /// The workers of `run_id` are gone: release its claims on the steps none of them reported.
    fn leave_steps(&self, run_id: &str);
}

/// A run on its own: no shared capacity (every step is admitted), no shared steps (every
/// step is the run's own), and the run owns its final backup.
#[derive(Clone, Copy, Debug, Default)]
pub struct LocalHost;

impl LocalHost {
    /// The host of a run on its own.
    pub fn shared() -> std::sync::Arc<dyn RunHost> {
        std::sync::Arc::new(Self)
    }
}

impl RunHost for LocalHost {
    fn server_owned(&self) -> bool {
        false
    }
    fn shared_capacity(&self) -> Option<SharedBudget> {
        None
    }
    fn capacity_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
    fn weight_of(&self, weight: u32) -> u32 {
        weight
    }
    fn capacity_in_use(&self) -> u32 {
        0
    }
    fn try_acquire(&self, _run_id: &str, _release: Load, _node: &str, _want: Load) -> Admit {
        Admit::Admitted
    }
    fn withdraw(&self, _run_id: &str) {}
    fn release_capacity(&self, _run_id: &str, _load: Load) {}
    fn force_capacity(&self, _run_id: &str, _load: Load) {}
    fn leave_capacity(&self, _run_id: &str) {}
    fn shares_steps(&self) -> bool {
        false
    }
    fn claim_step(&self, _run_id: &str, _key: &StepKey) -> StepClaim {
        StepClaim::Mine
    }
    fn finish_step(&self, _run_id: &str, _key: &StepKey, _artifact: serde_json::Value) {}
    fn release_step(&self, _run_id: &str, _key: &StepKey) {}
    fn leave_steps(&self, _run_id: &str) {}
}
