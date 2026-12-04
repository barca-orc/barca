//! Running one phase: the event loop over worker messages, progress and tracing hooks.

use super::events::StepFailure;
use super::*;

impl WorkerPool {
    /// Library warnings the workers printed once and then suppressed, with how many times
    /// each was suppressed, most repeated first. Drains the tally.
    pub fn take_repeated_warnings(&mut self) -> Vec<(String, u64)> {
        let mut out = std::mem::take(&mut self.repeated_warnings);
        out.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        out
    }

    /// Report steps that stay in flight longer than the progress interval, so a long
    /// step does not look like a hang.
    pub fn on_running(&mut self, hook: RunningHook) {
        self.running_hook = Some(hook);
    }

    /// Add the step's trace context without requiring a Python SDK.
    pub(super) fn traced_step(
        &self,
        item: &crate::coordinator::Item,
        coord: &Coordinator,
    ) -> serde_json::Value {
        let mut step = build_step_json(item, coord);
        if let Some(dispatch) = &self.config.datadog {
            // Dynamic parallel items have no trace of their own. Attach their Python
            // execution to the nearest reported ancestor's.
            let mut parent = item;
            while let Some(group) = parent.group {
                parent = coord.item(coord.group(group).parent);
            }
            step["datadog"] = dispatch.context(&parent.step_id, item.attempts);
        }
        step
    }

    /// `(node_id, seconds)` for every worker's in-flight step older than the interval.
    pub(super) fn running_steps(&self, coord: &Coordinator) -> Vec<(String, f64)> {
        let mut out: Vec<(String, f64)> = self
            .workers
            .values()
            .filter_map(|w| {
                let &iid = w.leases.front()?;
                let secs = w.front_since.elapsed();
                (secs >= self.progress_interval)
                    .then(|| (coord.item(iid).step_id.display(), secs.as_secs_f64()))
            })
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// Publish the front of each worker's lease queue. A batched call executes its keys
    /// together, while parallel children share their parent's planned step.
    fn publish_executing(&self, coord: &Coordinator) {
        let Some(steps) = &self.steps else { return };
        let mut nodes = std::collections::HashMap::new();
        let mut parents = std::collections::HashSet::new();
        for worker in self.workers.values() {
            let Some(&id) = worker.leases.front() else {
                continue;
            };
            let mut item = coord.item(id);
            if item.group.is_some() {
                while let Some(group) = item.group {
                    item = coord.item(coord.group(group).parent);
                }
                if !parents.insert(item.id) {
                    continue;
                }
            }
            let count = if worker.call { worker.leases.len() } else { 1 };
            *nodes.entry(item.step_id.base_id().to_owned()).or_default() += count;
        }
        steps.host.set_executing(&steps.run_id, nodes);
    }

    /// Drive one phase's coordinator to completion against the (persistent)
    /// pool. `cost` supplies batch sizes and absorbs the timings coming back.
    ///
    /// Cancelling `cancel` returns `Err("run cancelled")` promptly; workers
    /// stay alive until [`WorkerPool::shutdown`], which the caller runs on
    /// every exit path.
    pub async fn run_phase(
        &mut self,
        coord: &mut Coordinator,
        cost: &mut CostModel,
        on_step: Option<StepCallback<'_>>,
        on_event: Option<EventCallback<'_>>,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        self.run(coord, cost, on_step, on_event, cancel, false, None)
            .await
    }

    /// [`Self::run_phase`] that also returns, `Ok`, as soon as every item of a node is terminal
    /// ([`Coordinator::has_closed`]), with the other steps still running on their workers: the
    /// run reads that node's results and loads what was waiting for it, then calls this again
    /// (#1192). Nothing is lost between calls: the workers' messages wait in the pool's queue.
    pub async fn run_until_closed(
        &mut self,
        coord: &mut Coordinator,
        cost: &mut CostModel,
        on_step: Option<StepCallback<'_>>,
        on_event: Option<EventCallback<'_>>,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        self.run(coord, cost, on_step, on_event, cancel, true, None)
            .await
    }

    /// Keep what is loaded going while `beside` runs, and return, `Ok`, when it is done: the
    /// run prepares its next steps (cache lookups, store fetches, `batches_by`) without the
    /// workers waiting for it (#1192). Steps that end are handed to the callbacks and their
    /// dependents started; a node that is over stays for the next
    /// [`Self::run_until_closed`]. `beside` is polled only between events, so nothing of the
    /// pool is left half done when it ends. `Err` (cancelled, no worker) leaves `beside`
    /// unfinished.
    pub async fn run_beside(
        &mut self,
        coord: &mut Coordinator,
        cost: &mut CostModel,
        on_step: Option<StepCallback<'_>>,
        on_event: Option<EventCallback<'_>>,
        cancel: &CancellationToken,
        beside: Beside<'_>,
    ) -> Result<(), String> {
        self.run(coord, cost, on_step, on_event, cancel, false, Some(beside))
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run(
        &mut self,
        coord: &mut Coordinator,
        cost: &mut CostModel,
        on_step: Option<StepCallback<'_>>,
        on_event: Option<EventCallback<'_>>,
        cancel: &CancellationToken,
        until_closed: bool,
        beside: Option<Beside<'_>>,
    ) -> Result<(), String> {
        // The "still running" report keeps its beat across calls: made anew by each, a run
        // that returns more often than the interval would never say a step is still running.
        let mut ticker = match self.ticker.take() {
            Some(t) => Some(t),
            None if self.running_hook.is_some() && !self.progress_interval.is_zero() => {
                let mut t = tokio::time::interval(self.progress_interval);
                t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                t.tick().await; // the first tick fires immediately
                Some(t)
            }
            None => None,
        };
        let mut run = PhaseRun {
            coord,
            cost,
            on_step,
            on_event,
            cancel,
        };
        let result = self
            .drive(&mut run, until_closed, &mut ticker, beside)
            .await;
        self.ticker = ticker;
        result
    }

    /// The loop: check whether the call is over, wait for something to happen
    /// ([`Self::wake`]), handle it ([`Self::handle`]) and start what it made ready.
    async fn drive(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        until_closed: bool,
        ticker: &mut Option<tokio::time::Interval>,
        mut beside: Option<Beside<'_>>,
    ) -> Result<(), String> {
        if run.cancel.is_cancelled() {
            return Err("run cancelled".to_string());
        }
        self.assign_ready(run.coord, run.cost, run.cancel).await;

        // Polls the workers still starting (`fail_dead_starts`).
        let mut start_watch = tokio::time::interval(Duration::from_millis(10));
        start_watch.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            self.publish_executing(run.coord);
            if run.coord.is_finished() {
                // Nothing is left to keep going: only `beside` is waited for.
                if let Some(beside) = beside.as_mut() {
                    beside.as_mut().await;
                }
                break;
            }
            // Before the check below: a worker whose start was cancelled is not a pool that
            // failed to start.
            if run.cancel.is_cancelled() {
                return Err("run cancelled".to_string());
            }
            // Give the shared capacity back what the last event ended, and the claims on steps
            // that are no longer leased.
            self.sync_share(run.coord);
            self.sync_claims(run.coord);
            // A node is over: its results are the run's to read now, the rest goes on.
            if until_closed && run.coord.has_closed() {
                break;
            }
            let waiting_for_share = self.share.as_ref().is_some_and(|s| s.waiting);
            if self.cannot_start(run.coord, waiting_for_share) {
                // Ready work exists but spawning failed — nothing will ever
                // produce a completion event.
                return Err("no workers available and work remains".to_string());
            }

            let event = match self
                .wake(
                    run,
                    &mut beside,
                    ticker,
                    &mut start_watch,
                    waiting_for_share,
                )
                .await
            {
                Wake::Event(event) => event,
                Wake::Again => continue,
                // Cooperative cancellation: the caller's shutdown()
                // terminates every worker (frozen ones included).
                Wake::Cancelled => return Err("run cancelled".to_string()),
                Wake::BesideDone => return Ok(()),
                Wake::Closed => break,
            };

            let then = self.handle(run, event).await;
            if then == Then::ResumeAndAssign {
                // Check if any frozen worker's group is now complete
                self.resume_frozen(run.coord).await;
            }
            if then != Then::Wait {
                self.assign_ready(run.coord, run.cost, run.cancel).await;
            }
        }

        Ok(())
    }

    /// Ready work that nothing will ever run: no worker is running, starting or frozen, and
    /// the run is not waiting for the capacity the server's runs share.
    #[inline]
    fn cannot_start(&self, coord: &Coordinator, waiting_for_share: bool) -> bool {
        self.workers.is_empty()
            && self.pending.is_empty()
            && self.frozen.is_empty()
            && coord.ready_count() > 0
            && !waiting_for_share
            // A draining server past its deadline starts nothing (#951): the run waits,
            // with no worker, until the server stops it.
            && self.config.host.starts_steps()
    }

    /// Wait for the next thing the loop acts on. An event from a worker is handed back; what
    /// only needs the loop to look again (the shared capacity moved, a starting worker is
    /// checked, the "still running" beat) is done here.
    async fn wake(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        beside: &mut Option<Beside<'_>>,
        ticker: &mut Option<tokio::time::Interval>,
        start_watch: &mut tokio::time::Interval,
        waiting_for_share: bool,
    ) -> Wake {
        let cancel = run.cancel;
        let share_due = share_due(&self.share);
        tokio::select! {
            _ = cancel.cancelled() => Wake::Cancelled,
            _ = async {
                match beside.as_mut() {
                    Some(beside) => beside.as_mut().await,
                    None => std::future::pending::<()>().await,
                }
            } => Wake::BesideDone,
            ev = self.event_rx.recv() => match ev {
                Some(e) => Wake::Event(e),
                None => Wake::Closed,
            },
            // A worker that is starting fails when its process exits or its deadline
            // passes, whichever comes first.
            // The capacity the server's runs share moved: the step this run waits with may
            // be admitted now.
            _ = share_changed(&mut self.share), if waiting_for_share => {
                self.assign_ready(run.coord, run.cost, cancel).await;
                Wake::Again
            }
            // The order of that line changed with nothing happening (a scheduled step
            // reached its limit, #1152): no run is told, so this one asks at that moment.
            _ = share_due, if waiting_for_share => {
                self.assign_ready(run.coord, run.cost, cancel).await;
                Wake::Again
            }
            _ = start_watch.tick(), if !self.pending.is_empty() => {
                // Not started again here: a worker that cannot start would be started
                // over and over. With no worker left, the check in `drive` ends the phase.
                self.fail_dead_starts();
                Wake::Again
            }
            _ = async {
                match ticker.as_mut() {
                    Some(t) => { t.tick().await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                let running = self.running_steps(run.coord);
                if !running.is_empty()
                    && let Some(hook) = self.running_hook.as_mut() {
                        hook(&running);
                    }
                Wake::Again
            }
        }
    }

    /// Act on one event and answer what the loop does next.
    #[inline]
    async fn handle(&mut self, run: &mut PhaseRun<'_, '_>, event: IoEvent) -> Then {
        match event {
            IoEvent::Message { worker_id, msg } => self.on_message(run, worker_id, *msg),
            IoEvent::BatchFinished { worker_id } => {
                if let Some(handle) = self.workers.get_mut(&worker_id) {
                    handle.batch_open = false;
                }
                Then::ResumeAndAssign
            }
            IoEvent::Disconnected { worker_id } => {
                self.worker_disconnected(run, worker_id).await;
                Then::ResumeAndAssign
            }
            IoEvent::RetryReady { item_id } => {
                run.coord.requeue(item_id);
                Then::Assign
            }
            IoEvent::Settled { item_id, artifact } => {
                if self.settle(run.coord, item_id, artifact, &mut run.on_event) {
                    Then::Assign
                } else {
                    Then::Wait
                }
            }
            IoEvent::Connected {
                worker_id,
                pid,
                stream,
            } => {
                // A connection that fails its handshake starts nobody new here: a worker
                // that cannot start would be started over and over.
                if self.on_connected(worker_id, pid, stream) {
                    Then::Assign
                } else {
                    Then::Wait
                }
            }
        }
    }

    /// Act on one message from a worker.
    #[inline]
    fn on_message(
        &mut self,
        run: &mut PhaseRun<'_, '_>,
        worker_id: usize,
        msg: WorkerMessage,
    ) -> Then {
        match msg {
            WorkerMessage::StepCompleted {
                ref node_id,
                artifact,
            } => self.step_completed(run, worker_id, node_id, artifact),
            WorkerMessage::StepError {
                ref node_id,
                error_type,
                message,
                traceback,
                elapsed,
                import_seconds,
                worker_continues,
                retry_fresh,
                phase,
            } => self.step_failed(
                run,
                worker_id,
                node_id,
                StepFailure {
                    error_type,
                    message,
                    traceback,
                    elapsed,
                    import_seconds,
                    worker_continues,
                    retry_fresh,
                    phase,
                },
            ),
            WorkerMessage::StepSkipped {
                ref node_id,
                reason,
                elapsed,
            } => self.step_skipped(run, worker_id, node_id, reason, elapsed),
            WorkerMessage::Blocked {
                ref node_id,
                reason,
            } => self.step_blocked(run, worker_id, node_id, reason),
            WorkerMessage::Submit {
                items,
                artifact_results,
            } => self.parallel_requested(run, worker_id, items, artifact_results),
            WorkerMessage::Heartbeat => Then::Wait,
            WorkerMessage::Log {
                node_id,
                line,
                stream,
                t,
            } => {
                // A line of user stdout or stderr — forward live, stamped with when
                // the worker wrote it; the caller persists it. Does not change
                // worker/coordinator state.
                if let Some(ref mut ev) = run.on_event {
                    ev(RunEvent::Log {
                        node_id,
                        line,
                        stream,
                        ts: Some(t.map_or_else(
                            barca_model::events::log_timestamp,
                            barca_model::events::epoch_timestamp,
                        )),
                    });
                }
                Then::Wait
            }
            WorkerMessage::RepeatedWarnings { counts } => {
                for (text, n) in counts {
                    match self.repeated_warnings.iter_mut().find(|(t, _)| *t == text) {
                        Some((_, total)) => *total += n,
                        None => self.repeated_warnings.push((text, n)),
                    }
                }
                Then::Wait
            }
        }
    }
}

/// What one call of the loop works on, borrowed together so that a handler takes one argument
/// for them: the phase's coordinator, the cost model, and the caller's callbacks and
/// cancellation.
pub(super) struct PhaseRun<'a, 'cb> {
    pub(super) coord: &'a mut Coordinator,
    pub(super) cost: &'a mut CostModel,
    pub(super) on_step: Option<StepCallback<'cb>>,
    pub(super) on_event: Option<EventCallback<'cb>>,
    pub(super) cancel: &'a CancellationToken,
}

/// What the loop does once an event is handled.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Then {
    /// Nothing that could start a step changed: wait for the next event.
    Wait,
    /// Hand what is ready to the workers.
    Assign,
    /// Resume the callers of `parallel()` whose branches are over, then hand out what is ready.
    ResumeAndAssign,
}

/// Why [`WorkerPool::wake`] returned.
enum Wake {
    /// A worker or a timer of the pool has something for the loop.
    Event(IoEvent),
    /// It was dealt with where it was noticed: the loop looks at the phase again.
    Again,
    /// The caller cancelled the run.
    Cancelled,
    /// What the run did beside its steps is done ([`WorkerPool::run_beside`]).
    BesideDone,
    /// Nothing can send an event any more.
    Closed,
}
