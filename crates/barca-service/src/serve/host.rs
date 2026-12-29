//! The host of every run `barca serve` starts: the server's shared capacity (when it has one)
//! and its in-flight asset steps.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::capacity::{Origin, SharedCapacity};
use super::claims::{self, Claim, SharedSteps};
use crate::run_host::{Admit, Load, RunHost, SharedBudget, StepClaim, StepKey};

/// A run of `barca serve`: admitted against the server's capacity as well as its own, and
/// waiting for an asset step another of the server's runs is computing instead of computing it
/// again.
#[derive(Debug)]
pub struct ServeHost {
    capacity: Option<Arc<SharedCapacity>>,
    steps: Arc<SharedSteps>,
    /// When the run started ([`SharedSteps::now`]): a step another run finishes after this is
    /// taken from that run.
    started: u64,
    /// Where the run came from: a requested run's ready steps go ahead of a scheduled run's.
    origin: Origin,
    /// Set by a draining server whose deadline passed: the run starts no new step (#951).
    stop_starting: Option<Arc<AtomicBool>>,
    /// The run's id, once one of its workers reported a shared step: what it reported and
    /// did not record is released when the run is over.
    reported_as: std::sync::Mutex<Option<String>>,
    /// Whether the run shares asset steps with the server's other runs ([`Self::alone`]).
    shares: bool,
}

impl ServeHost {
    /// The host of one run, made as the run starts.
    pub fn new(
        capacity: Option<Arc<SharedCapacity>>,
        steps: Arc<SharedSteps>,
        origin: Origin,
    ) -> Self {
        let started = steps.enter();
        Self {
            capacity,
            steps,
            started,
            origin,
            stop_starting: None,
            reported_as: std::sync::Mutex::new(None),
            shares: true,
        }
    }

    /// The run shares no asset step: it computes every step itself, waits for no other run's
    /// and hands none of its own to another run. For an evaluation, whose steps are recorded
    /// in a scratch state of their own and not in the server's metadata database, where a
    /// run that took one as a cache hit would look for its row. It still waits for the
    /// server's shared capacity.
    pub fn alone(mut self) -> Self {
        self.shares = false;
        self
    }

    /// The run starts no new step once `flag` is set ([`RunHost::starts_steps`]); the steps it
    /// is running go on.
    pub fn stop_starting_on(mut self, flag: Arc<AtomicBool>) -> Self {
        self.stop_starting = Some(flag);
        self
    }
}

impl Drop for ServeHost {
    /// The run is over: the steps finished since it started are no longer kept for it, and a
    /// step it reported and never recorded (its last write failed) is its waiters' to execute.
    fn drop(&mut self) {
        let reported_as = self
            .reported_as
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(run_id) = reported_as.take() {
            self.steps.abandon(&run_id);
        }
        self.steps.exit(self.started);
    }
}

impl RunHost for ServeHost {
    fn set_executing(&self, run_id: &str, nodes: std::collections::HashMap<String, usize>) {
        // A run that shares no step is not shown computing the server's nodes either.
        if self.shares {
            self.steps.set_executing(run_id, nodes);
        }
    }
    fn server_owned(&self) -> bool {
        true
    }
    fn starts_steps(&self) -> bool {
        !self
            .stop_starting
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    }
    fn shared_capacity(&self) -> Option<SharedBudget> {
        self.capacity.as_ref().map(|c| SharedBudget {
            total: c.total(),
            source: c.source(),
            memory: c.memory_budget(),
        })
    }
    fn capacity_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        self.capacity.as_ref().map(|c| c.subscribe())
    }
    fn weight_of(&self, weight: u32) -> u32 {
        match &self.capacity {
            Some(c) => c.weight_of(weight),
            None => weight,
        }
    }
    fn memory_of(&self, bytes: u64) -> u64 {
        self.capacity.as_ref().map_or(0, |c| c.memory_of(bytes))
    }
    fn capacity_in_use(&self) -> u32 {
        self.capacity.as_ref().map_or(0, |c| c.snapshot().in_use)
    }
    fn try_acquire(&self, run_id: &str, release: Load, node: &str, want: Load) -> Admit {
        match &self.capacity {
            Some(c) => c.release_and_try_acquire(run_id, release, node, want, self.origin),
            None => Admit::Admitted,
        }
    }
    fn withdraw(&self, run_id: &str) {
        if let Some(c) = &self.capacity {
            c.withdraw(run_id);
        }
    }
    fn release_capacity(&self, run_id: &str, load: Load) {
        if let Some(c) = &self.capacity {
            c.release_load(run_id, load);
        }
    }
    fn force_capacity(&self, run_id: &str, load: Load) {
        if let Some(c) = &self.capacity {
            c.force_load(run_id, load);
        }
    }
    fn leave_capacity(&self, run_id: &str) {
        if let Some(c) = &self.capacity {
            c.leave(run_id);
        }
    }
    fn shares_steps(&self) -> bool {
        self.shares
    }
    fn claim_step(&self, run_id: &str, key: &StepKey) -> StepClaim {
        match self.steps.claim(run_id, key, self.started) {
            Claim::Mine => StepClaim::Mine,
            Claim::Theirs { owner, result } => StepClaim::Theirs {
                owner,
                settled: Box::pin(claims::settled(result)),
            },
        }
    }
    fn step_elsewhere(
        &self,
        run_id: &str,
        key: &StepKey,
    ) -> Option<(String, crate::run_host::Settled)> {
        match self.steps.elsewhere(run_id, key, self.started)? {
            Claim::Theirs { owner, result } => Some((owner, Box::pin(claims::settled(result)))),
            Claim::Mine => None,
        }
    }
    fn finish_step(&self, run_id: &str, key: &StepKey, artifact: serde_json::Value) {
        let mut reported_as = self
            .reported_as
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if reported_as.is_none() {
            *reported_as = Some(run_id.to_string());
        }
        drop(reported_as);
        self.steps.finish(run_id, key, artifact);
    }
    fn step_recorded(&self, run_id: &str, key: &StepKey) {
        self.steps.recorded(run_id, key);
    }
    fn steps_recorded(&self, run_id: &str) {
        self.steps.recorded_all(run_id);
    }
    fn release_unrecorded(&self, run_id: &str) -> usize {
        self.steps.unrecorded(run_id)
    }
    fn release_step(&self, run_id: &str, key: &StepKey) {
        self.steps.release(run_id, key);
    }
    fn step_wanted(&self, run_id: &str, key: &StepKey) -> bool {
        self.steps.wanted(run_id, key)
    }
    fn leave_steps(&self, run_id: &str) {
        self.steps.leave(run_id);
    }
}
