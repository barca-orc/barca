//! What the loop does with each event of a runtime: a step that ended on its worker, a unit
//! that asked for children (`parallel()`), a worker that is gone. Each handler changes the
//! leases and the coordinator and answers what the loop does next ([`Then`]); none of them
//! waits for a worker.

use super::lifecycle::disconnect_message;
use super::phase::{PhaseRun, Then};
use super::*;
use crate::runtime::{ArtifactRef, Child, Failure, WorkerAfter};

impl EngineLoop {
    /// A step ended with its artifact: close its lease, feed the estimator, record the output
    /// and tell the callbacks, then mark the item completed.
    #[inline]
    pub(super) fn step_completed(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker: WorkerKey,
        node_id: &str,
        artifact: Box<ArtifactRef>,
    ) -> Then {
        if self.trace_on {
            barca_model::errln!(
                "[trace]  {:>8.1}ms  StepCompleted <- worker {}: {node_id} (self-reported elapsed={:.1}ms cpu={:.1}ms)",
                self.trace_start.elapsed().as_secs_f64() * 1000.0,
                worker.id,
                artifact.elapsed_seconds.unwrap_or(0.0) * 1000.0,
                artifact.cpu_seconds.unwrap_or(0.0) * 1000.0,
            );
        }
        let Some(item_id) = self.take_lease(worker, node_id, run.coord) else {
            barca_model::errln!(
                "[barca] StepCompleted for '{node_id}' from worker {} \
                 with no matching lease — ignoring",
                worker.id
            );
            return Then::Wait;
        };

        // Feed the estimator: within-run adaptation means the
        // very next pull sizes K from this observation.
        if let Some(wall) = artifact.elapsed_seconds {
            run.cost.observe(
                node_id,
                wall,
                artifact.cpu_seconds.unwrap_or(wall),
                artifact.max_rss_bytes,
            );
        }

        // Record output and fire progress callback
        // The JSON form is for the callbacks and lives only as long as they
        // run; the coordinator keeps the typed artifact (#655).
        let artifact_val = serde_json::to_value(&artifact).unwrap_or_default();
        self.finish_claim(run.coord, item_id, &artifact_val);
        let (elapsed_seconds, import_seconds) = (artifact.elapsed_seconds, artifact.import_seconds);
        run.coord.record_output(item_id, artifact);
        if let Some(ref mut cb) = run.on_step {
            cb(node_id, &artifact_val, run.coord.item(item_id).attempts);
        }
        drop(artifact_val);
        if let Some(ref mut ev) = run.on_event {
            ev(RunEvent::StepFinished {
                node_id: node_id.to_owned(),
                ok: true,
                cached: false,
                elapsed_seconds,
                error: None,
                import_seconds,
            });
        }
        run.coord.on_item_completed(item_id);
        self.drop_branch_results(item_id);
        Then::ResumeAndAssign
    }

    /// A step raised: report the attempt, let the coordinator decide on a retry, and stop the
    /// worker unless it is still sound.
    pub(super) fn step_failed(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker: WorkerKey,
        node_id: &str,
        failure: Failure,
    ) -> Then {
        let Failure {
            error,
            log,
            elapsed,
            import_seconds,
            phase,
            worker: worker_after,
        } = failure;
        let Some(item_id) = self.take_lease(worker, node_id, run.coord) else {
            barca_model::errln!(
                "[barca] StepError for '{node_id}' from worker {} \
                 with no matching lease — ignoring",
                worker.id
            );
            return Then::Wait;
        };

        if let Some(ref mut ev) = run.on_event {
            // What the attempt adds to the step's stderr. Recorded, not echoed: the failure
            // line says it already.
            if let Some(log) = log {
                ev(RunEvent::log(
                    node_id.to_owned(),
                    log,
                    barca_model::LogStream::Stderr,
                ));
            }
            ev(RunEvent::StepFinished {
                node_id: node_id.to_owned(),
                ok: false,
                cached: false,
                elapsed_seconds: Some(elapsed),
                error: Some(error.clone()),
                import_seconds,
            });
        }
        if let WorkerAfter::Spoiled(why) = &worker_after {
            run.coord.record_worker_failure(item_id, &error);
            if run.coord.grant_fresh_retry(item_id) {
                barca_model::errln!(
                    "[barca] {node_id}: {why}; the worker is replaced and the step tried once \
                     more in a fresh one"
                );
            }
        }
        if let FailureAction::RetryAfter(delay) = run.coord.on_item_failed_in(
            item_id,
            error,
            Duration::from_secs_f64(elapsed.max(0.0)),
            phase,
        ) {
            schedule_retry(&self.timers_tx, item_id, delay);
        }
        self.drop_branch_results(item_id);

        // A failed attempt that leaves its worker sound lets it go on with its batch
        // (#523). A worker that may not be sound is retired, so retries and remaining work
        // get a fresh one: unstarted leases go back to the queue front, and stopping it
        // runs off the event loop.
        if worker_after == WorkerAfter::Sound {
            self.failures_survived += 1;
        } else if let Some(mut handle) = self.workers.remove(&worker) {
            Self::return_leases(&mut handle, run.coord);
            self.runtimes.get(worker.runtime).retire(worker.id);
        }
        Then::ResumeAndAssign
    }

    /// A task chose not to do its work.
    pub(super) fn step_skipped(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker: WorkerKey,
        node_id: &str,
        reason: String,
        elapsed: f64,
    ) -> Then {
        let Some(item_id) = self.take_lease(worker, node_id, run.coord) else {
            return Then::Wait;
        };
        run.coord.on_item_skipped(item_id, reason.clone(), elapsed);
        if let Some(ref mut ev) = run.on_event {
            ev(RunEvent::StepSkipped {
                node_id: node_id.to_owned(),
                skip_reason: reason,
                elapsed_seconds: elapsed,
            });
        }
        Then::Assign
    }

    /// A step did not run because an upstream failed.
    pub(super) fn step_blocked(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker: WorkerKey,
        node_id: &str,
        reason: String,
    ) -> Then {
        let ran_for = self
            .workers
            .get(&worker)
            .map_or(Duration::ZERO, |h| h.front_since.elapsed());
        let Some(item_id) = self.take_lease(worker, node_id, run.coord) else {
            barca_model::errln!(
                "[barca] Blocked for '{node_id}' from worker {} \
                 with no matching lease — ignoring",
                worker.id
            );
            return Then::Wait;
        };

        if let FailureAction::RetryAfter(delay) =
            run.coord
                .on_item_failed(item_id, format!("blocked: {reason}"), ran_for)
        {
            schedule_retry(&self.timers_tx, item_id, delay);
        }
        Then::ResumeAndAssign
    }

    /// A step called `parallel()`: its branches join the ready queue under a new group and
    /// the worker is frozen until they are over.
    pub(super) fn parallel_requested(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker: WorkerKey,
        children: Vec<Child>,
    ) -> Then {
        let Some(handle) = self.workers.get(&worker) else {
            barca_model::errln!("[barca] Submit from unknown worker {}, ignoring", worker.id);
            return Then::Wait;
        };
        let Some(&item_id) = handle.leases.front() else {
            barca_model::errln!(
                "[barca] Submit from worker {} with no lease, ignoring",
                worker.id
            );
            return Then::Wait;
        };

        let specs = child_specs(children);

        let (group_id, _child_ids) = run.coord.on_parallel_requested(item_id, specs);
        // The group's own directory for what its branches return, removed
        // when the step that called parallel() ends (`drop_branch_results`).
        let result_dir = self.branch_root.join(self.next_branch_group.to_string());
        self.next_branch_group += 1;
        if let Err(e) = std::fs::create_dir_all(&result_dir) {
            barca_model::errln!("[barca] could not create {}: {e}", result_dir.display());
        }
        run.coord.set_group_result_dir(group_id, result_dir.clone());
        self.branch_dirs
            .entry(item_id)
            .or_default()
            .push(result_dir);

        // The parent blocks frozen on its group. Whatever else this
        // worker had leased stays leased to it (see `FrozenWorker::rest`).
        let mut handle = self
            .workers
            .remove(&worker)
            .expect("worker existence checked above");
        handle.leases.pop_front();
        let rest = std::mem::take(&mut handle.leases);

        // The requesting worker does nothing until its children are over.
        self.runtimes.get(worker.runtime).suspend(worker.id);

        // The suspended worker no longer counts towards the pool: the
        // `assign_ready` below starts its replacement when the branches
        // need one (no idle worker), without waiting for it to join.
        self.frozen.push(FrozenWorker {
            key: worker,
            parent_item: item_id,
            front_since: handle.front_since,
            group_id,
            rest,
            batch_open: handle.batch_open,
        });

        // Assign ready items (children are now in the ready queue)
        Then::Assign
    }

    /// A worker's connection ended: what it was executing failed, what it had not started
    /// goes back to the queue.
    pub(super) async fn worker_disconnected(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker: WorkerKey,
    ) {
        // Worker crashed — its in-flight item failed; unstarted
        // leases return to the queue for another worker.
        if let Some(handle) = self.workers.remove(&worker) {
            self.running_worker_died(run, worker, handle).await;
        } else if let Some(at) = self.frozen.iter().position(|fw| fw.key == worker) {
            let fw = self.frozen.swap_remove(at);
            self.frozen_worker_died(run, fw).await;
        }
    }

    /// A worker died with steps leased to it.
    async fn running_worker_died(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker: WorkerKey,
        mut handle: WorkerHandle,
    ) {
        // A batched call runs all its keys at once: a dead worker fails each.
        let in_flight_items: Vec<ItemId> = if handle.call {
            handle.leases.drain(..).collect()
        } else {
            handle.leases.pop_front().into_iter().collect()
        };
        // The runtime stops what is left of the worker, and says how it ended when a step
        // was in its hands.
        let how = self
            .runtimes
            .get(worker.runtime)
            .lost(worker.id, !in_flight_items.is_empty())
            .await;
        for in_flight in in_flight_items {
            let ran_for = handle.front_since.elapsed();
            let node_id = run.coord.item(in_flight).step_id.display();
            let error = disconnect_message(&node_id, how.as_deref(), false);
            if let Some(ref mut ev) = run.on_event {
                ev(RunEvent::StepFinished {
                    node_id,
                    ok: false,
                    cached: false,
                    elapsed_seconds: Some(ran_for.as_secs_f64()),
                    error: Some(error.clone()),
                    import_seconds: None,
                });
            }
            if let FailureAction::RetryAfter(delay) =
                run.coord.on_item_failed(in_flight, error, ran_for)
            {
                schedule_retry(&self.timers_tx, in_flight, delay);
            }
            self.drop_branch_results(in_flight);
        }
        Self::return_leases(&mut handle, run.coord);
    }

    /// A worker died while frozen in `parallel()`.
    async fn frozen_worker_died(&mut self, run: &mut PhaseRun<'_, '_>, mut fw: FrozenWorker) {
        // A worker that died while frozen in parallel() (killed, out of
        // memory). It is a dead worker like any other: its step failed. This
        // used to go unnoticed, since only running workers were looked up,
        // and when its branches finished there was nobody to resume: the run
        // never ended (#333).
        let ran_for = fw.front_since.elapsed();
        let node_id = run.coord.item(fw.parent_item).step_id.display();
        let how = self
            .runtimes
            .get(fw.key.runtime)
            .lost(fw.key.id, true)
            .await;
        let error = disconnect_message(&node_id, how.as_deref(), true);
        if let Some(ref mut ev) = run.on_event {
            ev(RunEvent::StepFinished {
                node_id,
                ok: false,
                cached: false,
                elapsed_seconds: Some(ran_for.as_secs_f64()),
                error: Some(error.clone()),
                import_seconds: None,
            });
        }
        run.coord.abandon_group(fw.group_id);
        if let FailureAction::RetryAfter(delay) =
            run.coord.on_item_failed(fw.parent_item, error, ran_for)
        {
            schedule_retry(&self.timers_tx, fw.parent_item, delay);
        }
        self.drop_branch_results(fw.parent_item);
        // The rest of its batch never started and nobody has it in hand now.
        while let Some(item_id) = fw.rest.pop_back() {
            run.coord.return_leased(item_id);
        }
    }
}

/// The children a unit asked for as items: tasks, each with the base of its step id and what
/// it does, as the runtime that reported them said. Nothing of that content is read here.
fn child_specs(children: Vec<Child>) -> Vec<(std::sync::Arc<str>, ItemSpec)> {
    children
        .into_iter()
        .map(|child| {
            let base = std::sync::Arc::from(child.base.as_str());
            let spec = ItemSpec {
                direct_args: child.args,
                direct_kwargs: child.kwargs,
                ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
                    invoke: std::sync::Arc::new(child.invoke),
                    timeout_seconds: 300,
                    retries: 1,
                    // Set to the caller's by `on_parallel_requested`.
                    weight: 1,
                    retry_backoff_seconds: 0.0,
                    serializer: None,
                    sinks: Vec::new(),
                    kind: "task".to_string(),
                    partition_source: false,
                    keyed_sources: Vec::new(),
                }))
            };
            (base, spec)
        })
        .collect()
}
