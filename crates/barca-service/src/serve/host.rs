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
        }
    }

    /// The run starts no new step once `flag` is set ([`RunHost::starts_steps`]); the steps it
    /// is running go on.
    pub fn stop_starting_on(mut self, flag: Arc<AtomicBool>) -> Self {
        self.stop_starting = Some(flag);
        self
    }
}

impl Drop for ServeHost {
    /// The run is over: the steps finished since it started are no longer kept for it.
    fn drop(&mut self) {
        self.steps.exit(self.started);
    }
}

impl RunHost for ServeHost {
    fn set_executing(&self, run_id: &str, nodes: std::collections::HashMap<String, usize>) {
        self.steps.set_executing(run_id, nodes);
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
        true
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
    fn finish_step(&self, run_id: &str, key: &StepKey, artifact: serde_json::Value) {
        self.steps.finish(run_id, key, artifact);
    }
    fn release_step(&self, run_id: &str, key: &StepKey) {
        self.steps.release(run_id, key);
    }
    fn leave_steps(&self, run_id: &str) {
        self.steps.leave(run_id);
    }
}
