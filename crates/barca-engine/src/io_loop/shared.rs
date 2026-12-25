//! The worker pool's side of what a run's host shares between runs ([`crate::run_host`]):
//! this run's part of a shared capacity (#628) and its claims on shared asset steps (#654).
//! Under [`crate::run_host::LocalHost`] the pool holds neither and every method here returns
//! at once.

use std::collections::HashMap;

use tokio::task::JoinHandle;

use super::{EngineLoop, EventCallback, LoopEvent};
use crate::coordinator::{Coordinator, ItemId, Schedulable};
use crate::cost::CostModel;
use crate::run_host::Load;
use barca_model::events::RunEvent;

/// This run's part of a capacity the server's runs share (`barca_service::serve::capacity`).
///
/// `held` is what the run has taken from it: the weight of the steps its workers have leased
/// (as [`EngineLoop::running_weight`] counts them, against the shared capacity) and, under a
/// shared memory budget, their memory estimates, plus `grant`, what was admitted for the head
/// of the ready queue while a worker starts to take it. It is
/// brought back in line with what the run is running after every event
/// ([`EngineLoop::sync_share`]); everything is given back when the run's pool goes.
pub(super) struct Share {
    pub(super) host: std::sync::Arc<dyn crate::run_host::RunHost>,
    /// The shared capacity's total weight.
    pub(super) total: u32,
    pub(super) changed: tokio::sync::watch::Receiver<u64>,
    pub(super) run_id: String,
    /// The shared memory budget, when there is one (#1152).
    pub(super) memory: Option<u64>,
    pub(super) held: Load,
    pub(super) grant: Option<Load>,
    /// The run's head step waits in the shared capacity's line.
    pub(super) waiting: bool,
    /// While it waits: when the line's order next changes with nothing happening
    /// ([`crate::run_host::Admit::Refused`]). The run asks again then, as it does on a change.
    pub(super) ask_again: Option<tokio::time::Instant>,
    /// Since when it has waited this time, and for how long in all before that (#951).
    pub(super) waiting_since: Option<tokio::time::Instant>,
    pub(super) waited: std::time::Duration,
}

impl Share {
    /// The head step waits in the line, or no longer does: its waits are added up.
    fn set_waiting(&mut self, waiting: bool) {
        self.waiting = waiting;
        match (waiting, self.waiting_since) {
            (true, None) => self.waiting_since = Some(tokio::time::Instant::now()),
            (false, Some(since)) => {
                self.waited += since.elapsed();
                self.waiting_since = None;
            }
            _ => {}
        }
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        self.host.leave_capacity(&self.run_id);
    }
}

/// This run's claims on the asset steps the server's runs share (`barca_service::serve::claims`).
pub(super) struct Steps {
    pub(super) host: std::sync::Arc<dyn crate::run_host::RunHost>,
    pub(super) run_id: String,
    /// The claims this run holds on steps its workers have leased. A step a worker reported
    /// is not here any more: its claim ends when its row is recorded.
    pub(super) held: std::collections::HashSet<crate::run_host::StepKey>,
    /// Steps of this run waiting on another run's claim, and the task that waits.
    pub(super) awaiting: HashMap<ItemId, JoinHandle<()>>,
    /// Steps another run finished for this one, by display id: cache hits, not executed here.
    pub(super) from_others: Vec<String>,
    /// For a cancelled run: each task that waits for a worker the run stopped to be gone and
    /// then releases the claims on what the worker had leased ([`EngineLoop::keep_wanted`]).
    pub(super) releasing: Vec<JoinHandle<()>>,
}

impl Drop for Steps {
    fn drop(&mut self) {
        for (_, task) in self.awaiting.drain() {
            task.abort();
        }
        // The workers are gone: what these would release, `leave_steps` releases.
        for task in self.releasing.drain(..) {
            task.abort();
        }
        self.host.leave_steps(&self.run_id);
    }
}

/// What identifies `item` as work runs may share: the identity its work says it may be
/// shared under ([`Schedulable::shared_as`]), with its step id. `None` for work that names
/// none, and for a child a running unit asked for (a `parallel()` branch), which is part of
/// its caller's attempt.
fn share_key<W: Schedulable>(
    item: &crate::coordinator::Item<W>,
) -> Option<crate::run_host::StepKey> {
    if item.group.is_some() {
        return None;
    }
    let identity = item.spec.shared_as()?;
    Some((item.step_id.display(), identity.to_string()))
}

/// Start the wait of `item_id` (the step `node`) for the claim run `owner` holds on it: the
/// loop is told when the claim ends ([`LoopEvent::Settled`]). With `trace`, when the loop's
/// trace began, the wait is said there.
fn wait_for(
    tx: &tokio::sync::mpsc::Sender<LoopEvent>,
    trace: Option<std::time::Instant>,
    item_id: ItemId,
    node: &str,
    owner: &str,
    settled: crate::run_host::Settled,
) -> JoinHandle<()> {
    if let Some(start) = trace {
        barca_model::errln!(
            "[trace]  {:>8.1}ms  {node} waits for run {owner}, which is computing it",
            start.elapsed().as_secs_f64() * 1000.0,
        );
    }
    let tx = tx.clone();
    tokio::spawn(async move {
        let artifact = settled.await;
        let _ = tx.send(LoopEvent::Settled { item_id, artifact }).await;
    })
}

/// Wait until the shared capacity changes, when the run waits in its line; never otherwise.
pub(super) async fn share_changed(share: &mut Option<Share>) {
    match share {
        Some(s) if s.waiting => {
            if s.changed.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
        _ => std::future::pending::<()>().await,
    }
}

/// Wait until the order of the shared capacity's line changes by time alone, when the run waits
/// in it and the last refusal named such a moment; never otherwise.
pub(super) fn share_due(share: &Option<Share>) -> impl Future<Output = ()> + use<> {
    let at = share
        .as_ref()
        .filter(|s| s.waiting)
        .and_then(|s| s.ask_again);
    async move {
        match at {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending::<()>().await,
        }
    }
}

impl EngineLoop {
    /// The steps another run of the server finished while this run waited for them
    /// (`barca_service::serve::claims`), by display id, since the last call: cache hits for this run.
    /// How long this run has had a step at the head of its ready queue waiting for the
    /// capacity its host shares between runs, up to now (#951). Zero for a run on its own.
    pub fn capacity_waited(&self) -> std::time::Duration {
        self.share.as_ref().map_or_else(Default::default, |s| {
            s.waited
                + s.waiting_since
                    .map_or_else(Default::default, |since| since.elapsed())
        })
    }

    pub fn take_from_other_runs(&mut self) -> Vec<String> {
        self.steps
            .as_mut()
            .map(|s| std::mem::take(&mut s.from_others))
            .unwrap_or_default()
    }

    /// Another run's claim on `item_id`, which this run waited for, ended
    /// ([`LoopEvent::Settled`]). With the owner's artifact the step is a cache hit here, as if it
    /// had been found cached when this run planned it; without one this run executes it (the
    /// wait cost it no attempt). False when the run no longer waits for it (nothing changed).
    pub(super) fn settle(
        &mut self,
        coord: &mut Coordinator,
        item_id: ItemId,
        artifact: Option<serde_json::Value>,
        on_event: &mut Option<EventCallback<'_>>,
    ) -> bool {
        let Some(steps) = self.steps.as_mut() else {
            return false;
        };
        if steps.awaiting.remove(&item_id).is_none() {
            return false;
        }
        // The owner's artifact is one this build serialized (`finish_claim`), so it reads back;
        // one that did not would be treated as no artifact: this run executes the step.
        let artifact = artifact
            .and_then(|a| serde_json::from_value::<Box<crate::runtime::ArtifactRef>>(a).ok());
        match artifact {
            Some(artifact) => {
                let node_id = coord.item(item_id).step_id.display();
                steps.from_others.push(node_id.clone());
                coord.record_output(item_id, artifact);
                if let Some(ev) = on_event {
                    ev(RunEvent::StepFinished {
                        node_id,
                        ok: true,
                        cached: true,
                        elapsed_seconds: None,
                        error: None,
                        import_seconds: None,
                    });
                }
                coord.on_item_completed(item_id);
            }
            None => coord.return_leased(item_id),
        }
        true
    }

    /// Claim the asset steps of `batch` for this run (`barca_service::serve::claims`) and return the ones
    /// to lease. A step another run is executing is kept out: it waits for that run's claim
    /// to end ([`LoopEvent::Settled`]), leased to no worker.
    pub(super) fn claim_batch(&mut self, coord: &Coordinator, batch: Vec<ItemId>) -> Vec<ItemId> {
        let Some(steps) = self.steps.as_mut() else {
            return batch;
        };
        let mut lease = Vec::with_capacity(batch.len());
        for item_id in batch {
            let Some(key) = share_key(coord.item(item_id)) else {
                lease.push(item_id);
                continue;
            };
            match steps.host.claim_step(&steps.run_id, &key) {
                crate::run_host::StepClaim::Mine => {
                    steps.held.insert(key);
                    lease.push(item_id);
                }
                crate::run_host::StepClaim::Theirs { owner, settled } => {
                    let task = wait_for(
                        &self.timers_tx,
                        self.trace_on.then_some(self.trace_start),
                        item_id,
                        &key.0,
                        &owner,
                        settled,
                    );
                    steps.awaiting.insert(item_id, task);
                }
            }
        }
        lease
    }

    /// The step at the head of the ready queue waits for another run of the server that is
    /// executing it, or takes what one finished since this run started: true when it did, and
    /// the head is another step now. Asked before the head needs this run's capacity, the
    /// shared one or a worker, none of which a wait takes: a run is among a step's waiters as
    /// soon as it reaches the step, not when it could have started it, so a cancelled owner
    /// keeps the step going for it (`barca_service::serve::claims`). Nothing is claimed for a
    /// head that is this run's own to execute: that happens when it is leased
    /// ([`Self::claim_batch`]).
    pub(super) fn await_head(&mut self, coord: &mut Coordinator) -> bool {
        let Some(steps) = self.steps.as_mut() else {
            return false;
        };
        let Some(head) = coord.ready_items().next() else {
            return false;
        };
        let Some(key) = share_key(coord.item(head)) else {
            return false;
        };
        let Some((owner, settled)) = steps.host.step_elsewhere(&steps.run_id, &key) else {
            return false;
        };
        let item_id = coord.next_ready().expect("the head is ready");
        let task = wait_for(
            &self.timers_tx,
            self.trace_on.then_some(self.trace_start),
            item_id,
            &key.0,
            &owner,
            settled,
        );
        steps.awaiting.insert(item_id, task);
        // What the shared capacity admitted for this head goes back, as for a lease that
        // claimed nothing.
        if let Some(share) = self.share.as_mut() {
            share.grant = None;
        }
        true
    }

    /// `item_id` finished on one of this run's workers: its claim keeps `artifact` for the
    /// runs waiting on it, which get it when the run has recorded the step
    /// ([`crate::run_host::RunHost::step_recorded`]). The claim is the host's from here: this
    /// pool no longer counts it among the steps it has leased.
    pub(super) fn finish_claim(
        &mut self,
        coord: &Coordinator,
        item_id: ItemId,
        artifact: &serde_json::Value,
    ) {
        let Some(steps) = self.steps.as_mut() else {
            return;
        };
        let Some(key) = share_key(coord.item(item_id)) else {
            return;
        };
        if steps.held.remove(&key) {
            let mut artifact = artifact.clone();
            // This run's own upload copy, removed once uploaded: not the waiters' to read.
            if let Some(map) = artifact.as_object_mut() {
                map.remove("upload_snapshot");
            }
            steps.host.finish_step(&steps.run_id, &key, artifact);
        }
    }

    /// Release the claims on steps no worker of this run has leased any more (they failed,
    /// their worker died, or they went back to the queue): a run waiting on one executes it.
    pub(super) fn sync_claims(&mut self, coord: &Coordinator) {
        let Some(steps) = self.steps.as_mut() else {
            return;
        };
        if steps.held.is_empty() {
            return;
        }
        let leased: std::collections::HashSet<crate::run_host::StepKey> = self
            .workers
            .values()
            .flat_map(|w| w.leases.iter().copied())
            .chain(
                self.frozen
                    .iter()
                    .flat_map(|f| std::iter::once(f.parent_item).chain(f.rest.iter().copied())),
            )
            .filter_map(|id| share_key(coord.item(id)))
            .collect();
        let host = &steps.host;
        let run_id = &steps.run_id;
        steps.held.retain(|key| {
            let keep = leased.contains(key);
            if !keep {
                host.release_step(run_id, key);
            }
            keep
        });
    }

    /// The run waits for no other run's step any more (it was cancelled): the waits are
    /// dropped, so the runs that own those steps no longer count this run among their waiters.
    pub(super) fn stop_waiting(&mut self) {
        if let Some(steps) = self.steps.as_mut() {
            for (_, task) in steps.awaiting.drain() {
                task.abort();
            }
        }
    }

    /// For a cancelled run ([`Self::run_wanted`]): stop every worker that holds no step
    /// another run is waiting for, and return the display ids of the steps that are waited
    /// for, sorted. A worker that holds one keeps what else it has leased (a batch is sent
    /// whole). A step stopped in `parallel()` is not kept: its branches would have to start.
    ///
    /// The claim on a stopped worker's step is released when the worker is gone
    /// ([`crate::runtime::Runtime::stop`]), not here: released here, a run that came for the
    /// step would start it while this run's attempt is still being stopped. Released then, and
    /// not when the pool is shut down, another run can execute the step while this run still
    /// keeps a different one going. The claim of a step stopped in `parallel()` does stay
    /// until the pool is shut down: its worker is not stopped before that.
    pub(super) fn keep_wanted(&mut self, coord: &Coordinator) -> Vec<String> {
        let Some(steps) = self.steps.as_mut() else {
            return Vec::new();
        };
        let mut kept = Vec::new();
        let mut stop = Vec::new();
        for (worker, handle) in &self.workers {
            let before = kept.len();
            for &id in &handle.leases {
                if let Some(key) = share_key(coord.item(id))
                    && steps.held.contains(&key)
                    && steps.host.step_wanted(&steps.run_id, &key)
                {
                    kept.push(key.0);
                }
            }
            if kept.len() == before {
                stop.push(*worker);
            }
        }
        steps.releasing.retain(|task| !task.is_finished());
        for worker in stop {
            let handle = self.workers.remove(&worker).expect("listed above");
            let claimed: Vec<crate::run_host::StepKey> = handle
                .leases
                .iter()
                .filter_map(|&id| share_key(coord.item(id)))
                .filter(|key| steps.held.remove(key))
                .collect();
            let gone = self.runtimes.get(worker.runtime).stop(worker.id);
            if claimed.is_empty() {
                continue;
            }
            let host = steps.host.clone();
            let run_id = steps.run_id.clone();
            steps.releasing.push(tokio::spawn(async move {
                gone.await;
                for key in &claimed {
                    host.release_step(&run_id, key);
                }
            }));
        }
        kept.sort();
        kept
    }

    /// What the head of the ready queue asks of the shared capacity: its weight and, under a
    /// shared memory budget, its memory estimate (a batched call's, for the head of one).
    fn head_share_load(&self, coord: &Coordinator, cost: &CostModel) -> Option<(Load, String)> {
        let share = self.share.as_ref()?;
        let head = coord.ready_items().next()?;
        let item = coord.item(head);
        let memory = match share.memory {
            Some(_) => share.host.memory_of(self.head_memory(coord, cost)),
            None => 0,
        };
        Some((
            Load {
                weight: share.host.weight_of(item.spec.weight()),
                memory,
                parked: 0,
            },
            item.step_id.display(),
        ))
    }

    /// What this run's leased steps hold of the shared capacity: their weight (each at most
    /// the shared capacity) and, under a shared memory budget, their memory estimates (each at
    /// most the budget), with what steps stopped in `parallel()` hold as `parked`.
    fn running_share_load(&self, coord: &Coordinator, share: &Share) -> Load {
        let weight = self.weight_against(coord, share.total);
        match share.memory {
            Some(budget) => {
                let (active, parked) = self.memory_against(budget);
                Load {
                    weight,
                    memory: active + parked,
                    parked,
                }
            }
            None => Load::weight(weight),
        }
    }

    /// Whether the head of the ready queue is admitted by the capacity the server's runs share
    /// (always, without one). Admitted, its load is held as `grant` until a worker leases it;
    /// not admitted, the run waits in the line and tries again when the capacity changes, or
    /// when the refusal says the line's order changes ([`share_due`]).
    ///
    /// What the steps that ended since the last sync held is given back in the same call that
    /// asks for the head ([`crate::run_host::RunHost::try_acquire`]): another run woken by a
    /// release cannot take it before this run's ask is ranked (#1003).
    pub(super) fn admit_head(&mut self, coord: &Coordinator, cost: &CostModel) -> bool {
        let Some((want, node)) = self.head_share_load(coord, cost) else {
            return true;
        };
        let running = {
            let share = self.share.as_ref().expect("head_share_load found one");
            self.running_share_load(coord, share)
        };
        let share = self.share.as_mut().expect("head_share_load found one");
        match share.grant {
            Some(granted) if granted == want => {
                // Admitted already: only what ended goes back.
                let ended = share.held.beyond(running.plus(granted));
                if !ended.is_zero() {
                    share.host.release_capacity(&share.run_id, ended);
                    share.held = share.held.beyond(ended);
                }
                return true;
            }
            // The head changed since it was admitted (a step returned to the front, or its
            // estimate moved): what was granted goes back with the ask for the new head's.
            Some(_) => share.grant = None,
            None => {}
        }
        let give_back = share.held.beyond(running);
        // Seen before asking, so a change after this is not missed by `share_changed`.
        share.changed.borrow_and_update();
        let answer = share
            .host
            .try_acquire(&share.run_id, give_back, &node, want);
        share.held = share.held.beyond(give_back);
        share.ask_again = None;
        match answer {
            crate::run_host::Admit::Admitted => {
                share.held = share.held.plus(want);
                share.grant = Some(want);
            }
            crate::run_host::Admit::Refused { ask_again } => share.ask_again = ask_again,
        }
        share.set_waiting(!answer.admitted());
        answer.admitted()
    }

    /// The head of the ready queue does not wait for the shared capacity any more (nothing is
    /// ready, the run is cancelled, or the step does not fit the run's own capacity): leave the
    /// line, and give back what was admitted for a head that is not going to be leased and
    /// what the steps that ended held.
    pub(super) fn leave_line(&mut self, coord: &Coordinator) {
        let Some(share) = self.share.as_mut() else {
            return;
        };
        if share.waiting {
            share.host.withdraw(&share.run_id);
            share.set_waiting(false);
            share.ask_again = None;
        }
        share.grant = None;
        self.sync_share(coord);
    }

    /// Bring what this run holds of the shared capacity in line with what it runs: the load
    /// of its leased steps and the load admitted for its head. Ended steps give theirs back
    /// here; a step resumed after its `parallel()` branches takes its weight back here, and a
    /// step stopped in `parallel()` parks its memory here
    /// ([`crate::run_host::RunHost::force_capacity`]).
    pub(super) fn sync_share(&mut self, coord: &Coordinator) {
        self.sync_share_with(coord, true);
    }

    /// [`Self::sync_share`] that takes what a resumed step needs but keeps what the steps
    /// that ended held: [`Self::admit_head`] gives it back with the run's next ask, or
    /// [`Self::leave_line`] when the run asks for nothing.
    pub(super) fn sync_share_keeping(&mut self, coord: &Coordinator) {
        self.sync_share_with(coord, false);
    }

    fn sync_share_with(&mut self, coord: &Coordinator, release: bool) {
        let Some(running) = self
            .share
            .as_ref()
            .map(|share| self.running_share_load(coord, share))
        else {
            return;
        };
        let share = self.share.as_mut().expect("checked above");
        let wanted = running.plus(share.grant.unwrap_or_default());
        // Part by part: a step stopped in `parallel()` gives back its weight while its memory
        // moves to `parked`.
        let more = wanted.beyond(share.held);
        if !more.is_zero() {
            share.host.force_capacity(&share.run_id, more);
        }
        let less = share.held.beyond(wanted);
        if release && !less.is_zero() {
            share.host.release_capacity(&share.run_id, less);
            share.held = wanted;
        } else {
            share.held = share.held.max(wanted);
        }
    }
}
