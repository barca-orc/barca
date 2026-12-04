//! What the loop does with each event: a step that ended on its worker, a `parallel()` call,
//! a worker that died. Each handler changes the pool and the coordinator and answers what the
//! loop does next ([`Then`]); none of them waits for a worker.

use super::phase::{PhaseRun, Then};
use super::*;
use barca_proc::protocol::{ArtifactRef, SubmitItem};

/// A `StepError` message without the step it names.
pub(super) struct StepFailure {
    pub(super) error_type: String,
    pub(super) message: String,
    pub(super) traceback: String,
    pub(super) elapsed: f64,
    pub(super) import_seconds: Option<f64>,
    pub(super) worker_continues: bool,
    pub(super) retry_fresh: bool,
    pub(super) phase: Option<String>,
}

impl WorkerPool {
    /// A step ended with its artifact: close its lease, feed the estimator, record the output
    /// and tell the callbacks, then mark the item completed.
    #[inline]
    pub(super) fn step_completed(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker_id: usize,
        node_id: &str,
        artifact: Box<ArtifactRef>,
    ) -> Then {
        if self.trace_on {
            barca_model::errln!(
                "[trace]  {:>8.1}ms  StepCompleted <- worker {worker_id}: {node_id} (self-reported elapsed={:.1}ms cpu={:.1}ms)",
                self.trace_start.elapsed().as_secs_f64() * 1000.0,
                artifact.elapsed_seconds.unwrap_or(0.0) * 1000.0,
                artifact.cpu_seconds.unwrap_or(0.0) * 1000.0,
            );
        }
        let Some(item_id) = self.take_lease(worker_id, node_id, run.coord) else {
            barca_model::errln!(
                "[barca] StepCompleted for '{node_id}' from worker {worker_id} \
                 with no matching lease — ignoring"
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
        worker_id: usize,
        node_id: &str,
        failure: StepFailure,
    ) -> Then {
        let StepFailure {
            error_type,
            message,
            traceback,
            elapsed,
            import_seconds,
            worker_continues,
            retry_fresh,
            phase,
        } = failure;
        let Some(item_id) = self.take_lease(worker_id, node_id, run.coord) else {
            barca_model::errln!(
                "[barca] StepError for '{node_id}' from worker {worker_id} \
                 with no matching lease — ignoring"
            );
            return Then::Wait;
        };

        // Surface the full picture: exception type, message, and
        // the (barca-frame-filtered) traceback from the worker.
        let mut error = format!("{error_type}: {message}");
        if !traceback.trim().is_empty() {
            error.push('\n');
            error.push_str(&traceback);
        }
        if let Some(ref mut ev) = run.on_event {
            // The attempt's traceback is part of the step's stderr, as Python
            // would have printed it. Recorded, not echoed: the failure line
            // says it already.
            ev(RunEvent::log(
                node_id.to_owned(),
                traceback_lines(&error_type, &message, &traceback).join("\n"),
                barca_model::LogStream::Stderr,
            ));
            ev(RunEvent::StepFinished {
                node_id: node_id.to_owned(),
                ok: false,
                cached: false,
                elapsed_seconds: Some(elapsed),
                error: Some(error.clone()),
                import_seconds,
            });
        }
        if retry_fresh {
            run.coord.record_worker_failure(item_id, &error);
        }
        if retry_fresh && run.coord.grant_fresh_retry(item_id) {
            barca_model::errln!(
                "[barca] {node_id}: duckdb invalidated its worker's database \
                 ({error_type}); the worker is replaced and the step tried once \
                 more in a fresh one"
            );
        }
        if let FailureAction::RetryAfter(delay) = run.coord.on_item_failed_in(
            item_id,
            error,
            Duration::from_secs_f64(elapsed.max(0.0)),
            phase
                .as_deref()
                .and_then(barca_compile::dispatch::ErrorPhase::parse),
        ) {
            schedule_retry(&self.event_tx, item_id, delay);
        }
        self.drop_branch_results(item_id);

        // A step that raised leaves its worker sound, and the worker goes on
        // with its batch (#523). One that may not be sound (a failed import,
        // `sys.exit()`, still running past its timeout, an invalidated duckdb
        // database) is stopped so retries
        // and remaining work get a fresh interpreter: unstarted leases go back
        // to the queue front, and the 200ms SIGTERM grace runs off the event
        // loop.
        if worker_continues && !retry_fresh {
            self.failures_survived += 1;
        } else if let Some(mut handle) = self.workers.remove(&worker_id) {
            Self::return_leases(&mut handle, run.coord);
            self.reap(handle.child, Some(handle.cmd_tx));
        }
        Then::ResumeAndAssign
    }

    /// A task chose not to do its work.
    pub(super) fn step_skipped(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker_id: usize,
        node_id: &str,
        reason: String,
        elapsed: f64,
    ) -> Then {
        let Some(item_id) = self.take_lease(worker_id, node_id, run.coord) else {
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
        worker_id: usize,
        node_id: &str,
        reason: String,
    ) -> Then {
        let ran_for = self
            .workers
            .get(&worker_id)
            .map_or(Duration::ZERO, |h| h.front_since.elapsed());
        let Some(item_id) = self.take_lease(worker_id, node_id, run.coord) else {
            barca_model::errln!(
                "[barca] Blocked for '{node_id}' from worker {worker_id} \
                 with no matching lease — ignoring"
            );
            return Then::Wait;
        };

        if let FailureAction::RetryAfter(delay) =
            run.coord
                .on_item_failed(item_id, format!("blocked: {reason}"), ran_for)
        {
            schedule_retry(&self.event_tx, item_id, delay);
        }
        Then::ResumeAndAssign
    }

    /// A step called `parallel()`: its branches join the ready queue under a new group and
    /// the worker is frozen until they are over.
    pub(super) fn parallel_requested(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker_id: usize,
        items: Vec<SubmitItem>,
        artifact_results: bool,
    ) -> Then {
        let Some(handle) = self.workers.get(&worker_id) else {
            barca_model::errln!("[barca] Submit from unknown worker {worker_id}, ignoring");
            return Then::Wait;
        };
        let Some(&item_id) = handle.leases.front() else {
            barca_model::errln!("[barca] Submit from worker {worker_id} with no lease, ignoring");
            return Then::Wait;
        };

        let specs = branch_specs(items);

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
            .remove(&worker_id)
            .expect("worker existence checked above");
        handle.leases.pop_front();
        let rest = std::mem::take(&mut handle.leases);

        // SIGSTOP the requesting worker, move it to frozen list
        #[cfg(unix)]
        unsafe {
            libc::kill(handle.child.id() as i32, libc::SIGSTOP);
        }

        // The frozen worker no longer counts towards the pool: the
        // `assign_ready` below starts its replacement when the branches
        // need one (no idle worker), without waiting for it to connect.
        self.frozen.push(FrozenWorker {
            child: handle.child,
            cmd_tx: handle.cmd_tx,
            _task: handle._task,
            parent_item: item_id,
            front_since: handle.front_since,
            group_id,
            original_worker_id: worker_id,
            rest,
            artifact_results,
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
        worker_id: usize,
    ) {
        // Worker crashed — its in-flight item failed; unstarted
        // leases return to the queue for another worker.
        if let Some(handle) = self.workers.remove(&worker_id) {
            self.running_worker_died(run, handle).await;
        } else if let Some(at) = self
            .frozen
            .iter()
            .position(|fw| fw.original_worker_id == worker_id)
        {
            let fw = self.frozen.swap_remove(at);
            self.frozen_worker_died(run, fw).await;
        }
    }

    /// A worker died with steps leased to it.
    async fn running_worker_died(&mut self, run: &mut PhaseRun<'_, '_>, mut handle: WorkerHandle) {
        // A batched call runs all its keys at once: a dead worker fails each.
        let in_flight_items: Vec<ItemId> = if handle.call {
            handle.leases.drain(..).collect()
        } else {
            handle.leases.pop_front().into_iter().collect()
        };
        let status = if in_flight_items.is_empty() {
            None
        } else {
            Some(reap_briefly(&mut handle.child).await)
        };
        for in_flight in in_flight_items {
            let ran_for = handle.front_since.elapsed();
            let node_id = run.coord.item(in_flight).step_id.display();
            let error = disconnect_message(&node_id, status.flatten(), false);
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
                schedule_retry(&self.event_tx, in_flight, delay);
            }
            self.drop_branch_results(in_flight);
        }
        Self::return_leases(&mut handle, run.coord);
        self.reap(handle.child, Some(handle.cmd_tx));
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
        // A stopped process is not reported by `try_wait` (no WUNTRACED), so
        // a frozen worker is only named here once it has really exited.
        let status = reap_briefly(&mut fw.child).await;
        let error = disconnect_message(&node_id, status, true);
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
            schedule_retry(&self.event_tx, fw.parent_item, delay);
        }
        self.drop_branch_results(fw.parent_item);
        // The rest of its batch never started and nobody has it in hand now.
        while let Some(item_id) = fw.rest.pop_back() {
            run.coord.return_leased(item_id);
        }
        self.reap(fw.child, Some(fw.cmd_tx));
    }
}

/// The branches of a `parallel()` call as items: tasks, each with the base of its step id,
/// which is its `fn_ref`.
fn branch_specs(items: Vec<SubmitItem>) -> Vec<(std::sync::Arc<str>, ItemSpec)> {
    items
        .into_iter()
        .map(|si| {
            let (source_file, function_name) = si
                .fn_ref
                .rsplit_once(':')
                .map(|(f, n)| (f.to_string(), n.to_string()))
                .unwrap_or_else(|| (String::new(), si.fn_ref.clone()));
            let base = std::sync::Arc::from(si.fn_ref.as_str());
            let spec = ItemSpec {
                direct_args: si.args,
                direct_kwargs: si.kwargs,
                ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
                    fn_ref: si.fn_ref,
                    function_name,
                    source_file,
                    timeout_seconds: 300,
                    retries: 1,
                    // Set to the caller's by `on_parallel_requested`.
                    weight: 1,
                    retry_backoff_seconds: 0.0,
                    serializer: None,
                    sinks: Vec::new(),
                    param_types: HashMap::new(),
                    return_type: None,
                    kind: "task".to_string(),
                    partition_source: false,
                    keyed_sources: Vec::new(),
                }))
            };
            (base, spec)
        })
        .collect()
}
