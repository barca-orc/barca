//! Assigning ready items to idle workers: leases, the pool's capacity and weights, and how
//! many keys of a batched call one worker takes.

use super::*;

/// The memory `id` is admitted and held at, in bytes (#1152): its node's estimate, `default`
/// when it has none (`[execution] memory_default`, 0 unless set), and 0 for a sensor that is
/// not counted against the capacity (#1160), a poll and not a load.
pub(super) fn item_memory(coord: &Coordinator, cost: &CostModel, id: ItemId, default: u64) -> u64 {
    let item = coord.item(id);
    if item.spec.weight() == 0 {
        return 0;
    }
    cost.memory_estimate(&item.step_id.display())
        .map_or(default, |m| m.bytes)
}

/// The most sensors that are not counted against the capacity a worker leases at once: a
/// sensor that takes far longer than its record says holds up at most three others. One to a
/// worker would start a worker per sensor up to the pool, which a run whose sensors answer
/// in a millisecond pays for and does not need (0.23 s against 0.18 s for a run of 40
/// sensors and nothing else on 32 workers).
pub(super) const SENSORS_PER_LEASE: usize = 4;

impl EngineLoop {
    /// Close a worker's lease for `node_id`. Workers execute their batch in
    /// order, so this is normally the front of the deque; matching by node id
    /// keeps us honest if a worker ever reports out of order.
    pub(super) fn take_lease(
        &mut self,
        worker: WorkerKey,
        node_id: &str,
        coord: &Coordinator,
    ) -> Option<ItemId> {
        let handle = self.workers.get_mut(&worker)?;
        let pos = handle
            .leases
            .iter()
            .position(|&iid| coord.item(iid).step_id.display() == node_id)?;
        let taken = handle.leases.remove(pos);
        handle.front_since = std::time::Instant::now();
        if let Some(id) = taken {
            self.reserved.remove(&id);
        }
        taken
    }

    /// Return every unstarted lease on a dead/frozen worker to the queue front.
    /// Popping from the back preserves the original order across push_fronts.
    pub(super) fn return_leases(handle: &mut WorkerHandle, coord: &mut Coordinator) {
        while let Some(item_id) = handle.leases.pop_back() {
            coord.return_leased(item_id);
        }
    }

    /// Assign ready items to idle workers in cost-sized batches, starting
    /// workers on demand up to `pool_size`.
    ///
    /// When ready work finds no idle worker, every worker it can use is started at once
    /// ([`Self::start_workers`]) and none is waited for: each joins the pool when its runtime
    /// says so ([`Event::Poll`]), and this runs again then. Starting them one at a time, each
    /// waited for before the next, cost 30-40 ms per worker (#560).
    ///
    /// The step at the head of the queue goes to a worker of the runtime it names.
    pub(super) fn assign_ready(
        &mut self,
        coord: &mut Coordinator,
        cost: &CostModel,
        cancel: &CancellationToken,
    ) {
        // A batched call whose failed keys run again says why, once (#1181).
        for line in coord.untold_call_attempts().iter().filter_map(|a| a.line()) {
            barca_model::errln!("{line}");
        }
        self.retire_surplus(coord);
        // What ended goes back with the next ask (`admit_head`), or as the run leaves the line.
        self.sync_share_keeping(coord);
        loop {
            // A cancelled run starts nothing more: no worker, no step.
            if coord.ready_count() == 0 || cancel.is_cancelled() {
                self.leave_line(coord);
                return;
            }
            // A draining server past its deadline lets the steps running finish and starts no
            // other (#951), a `parallel()` branch included: its caller, stopped in
            // `parallel()`, is cancelled with the run when the grace ends.
            if !self.config.host.starts_steps() {
                self.leave_line(coord);
                return;
            }
            // A step another run of the server is executing waits for that run from here
            // (#654): the wait takes no capacity and no worker, and the next step is the head.
            if self.await_head(coord) {
                continue;
            }
            // The capacity is full for the step next in line: nothing starts until enough of
            // what is running finishes, and nothing queued behind it goes first (#436).
            if !coord.head_fits(self.running_weight(coord), self.capacity()) {
                self.leave_line(coord);
                return;
            }
            // The same for the run's memory budget, when it has one (#1152): the step next in
            // line waits until its estimate fits what the running steps leave of it.
            if !self.head_fits_memory(coord, cost) {
                self.leave_line(coord);
                return;
            }
            // And the capacity the server's runs share, when there is one (#628): the step
            // waits in its line until it is admitted.
            if !self.admit_head(coord, cost) {
                return;
            }

            // The runtime the head names. A plan that names one the run does not have is
            // refused before the run starts (`runtime::refuse_unregistered`), so only a child
            // a unit asked for gets here: it fails, with no worker.
            let head = coord.ready_items().next().expect("ready_count is not 0");
            let Some(runtime) = self.runtime_of(coord, head) else {
                self.fail_unroutable(coord);
                // No event follows a failure made here: the caller that waited for this
                // child alone is resumed now.
                self.resume_frozen(coord);
                continue;
            };
            // Find an idle worker of it, or start the ones the ready work can use.
            let Some(wid) = self
                .workers
                .iter()
                .find(|(k, w)| k.runtime == runtime && w.leases.is_empty() && !w.batch_open)
                .map(|(&id, _)| id)
            else {
                self.start_workers(coord, cost, runtime);
                return;
            };

            // Lease a batch: K sized from the head item's measured cost.
            let len = self.batch_len(
                coord,
                cost,
                &mut coord.ready_items().peekable(),
                coord.ready_count(),
            );
            let batch: Vec<ItemId> = (0..len)
                .map(|_| coord.next_ready().expect("batch_len counts ready items"))
                .collect();
            // Steps another run of the server is executing wait for it instead (#654).
            let batch = self.claim_batch(coord, batch);
            if batch.is_empty() {
                // Nothing is leased: what the shared capacity admitted for the head goes back,
                // with the ask for the next head (`admit_head`) or as the run leaves the line.
                if let Some(share) = self.share.as_mut() {
                    share.grant = None;
                }
                continue;
            }

            // A step about to be called without one of its declared inputs is not called:
            // the run stops as barca's failure, not as the step's `TypeError` (#1386).
            if let Some(why) = batch.iter().find_map(|&iid| {
                let item = coord.item(iid);
                work::unresolved_input(item, coord).map(|(param, upstream)| {
                    format!(
                        "internal error: step '{}' has no value for its input '{param}' \
                         (from '{upstream}'); this is a bug in barca, please report it",
                        item.step_id.display()
                    )
                })
            }) {
                for &item_id in batch.iter().rev() {
                    coord.return_leased(item_id);
                }
                self.unresolved_input = Some(why);
                self.leave_line(coord);
                return;
            }

            if self.trace_on {
                let names: Vec<String> = batch
                    .iter()
                    .map(|&iid| coord.item(iid).step_id.display())
                    .collect();
                barca_model::errln!(
                    "[trace]  {:>8.1}ms  dispatch -> worker {}: {names:?}",
                    self.trace_start.elapsed().as_secs_f64() * 1000.0,
                    wid.id
                );
            }

            // A batched call (RFC-0013): its keys go together, as one call of the function.
            let call = coord.call_id(batch[0]).map(|id| crate::runtime::Call {
                id,
                drop_extra_keys: coord.drops_extra_keys(batch[0]),
                sort_by: coord.sorted_by(batch[0]),
            });
            let is_call = call.is_some();
            let handed = crate::runtime::Batch {
                work: batch
                    .iter()
                    .map(|&iid| self.traced_work(coord.item(iid), coord))
                    .collect(),
                call,
            };
            self.steps_dispatched += batch.len();
            if !self.runtimes.get(runtime).dispatch(wid.id, handed) {
                // The worker cannot take it — undo the lease and drop the
                // worker; its `Gone` does no further harm.
                for &item_id in batch.iter().rev() {
                    coord.return_leased(item_id);
                }
                if self.workers.remove(&wid).is_some() {
                    self.runtimes.get(runtime).retire(wid.id);
                }
                continue;
            }
            let handle = self
                .workers
                .get_mut(&wid)
                .expect("worker inserted or found above");
            handle.batch_open = batch.len() > 1 || is_call;
            handle.call = is_call;
            // Each leased step holds the memory it was estimated at as it was admitted, until
            // it ends (`memory_against`).
            if self.config.memory_budget.is_some()
                || self.share.as_ref().is_some_and(|s| s.memory.is_some())
            {
                for &id in &batch {
                    let bytes = item_memory(coord, cost, id, self.config.memory_default);
                    if bytes > 0 {
                        self.reserved.insert(id, bytes);
                    }
                }
            }
            let handle = self
                .workers
                .get_mut(&wid)
                .expect("worker inserted or found above");
            handle.leases = batch.into_iter().collect();
            handle.front_since = std::time::Instant::now();
            // The admitted weight is the leased step's now (`running_weight` counts it).
            if let Some(share) = self.share.as_mut() {
                share.grant = None;
            }
        }
    }

    /// A step is at the head of the ready queue whose runtime the run does not have: it fails
    /// here, once for each attempt it is allowed, and what waits for it is skipped.
    fn fail_unroutable(&mut self, coord: &mut Coordinator) {
        let Some(id) = coord.next_ready() else {
            return;
        };
        let item = coord.item(id);
        let registered: Vec<&str> = self.runtimes.names().collect();
        let error = crate::runtime::unregistered(
            &item.step_id.display(),
            &item.spec.invoke.runtime,
            &registered,
        );
        if let FailureAction::RetryAfter(delay) = coord.on_item_failed(id, error, Duration::ZERO) {
            schedule_retry(&self.timers_tx, id, delay);
        }
    }

    /// How many workers each runtime may have now: `pool_size`, or `sensor_pool` while the step
    /// next in line, or one that is running, is a sensor that is not counted against the
    /// capacity. Sensors run in the first phases, so the pool is back at `pool_size` (and
    /// the workers over it are retired) once they are done.
    pub(super) fn strength(&self, coord: &Coordinator) -> usize {
        let pool = self.config.pool_size.max(1);
        let uncounted = |id: ItemId| coord.item(id).spec.weight() == 0;
        if self.config.sensor_pool > pool
            && (coord.ready_items().next().is_some_and(uncounted)
                || self
                    .workers
                    .values()
                    .any(|w| w.leases.iter().any(|&id| uncounted(id))))
        {
            self.config.sensor_pool
        } else {
            pool
        }
    }

    /// The capacity as a weight, at least 1.
    pub fn capacity(&self) -> u32 {
        u32::try_from(self.config.capacity.max(1)).unwrap_or(u32::MAX)
    }

    /// The total weight of the steps running now: for each worker in the pool, the weight of
    /// what it has leased (a step with a weight above 1 is always leased alone, `batch_len`).
    /// A worker stopped in `parallel()` is not counted while its branches run, which take its
    /// weight (`Coordinator::on_parallel_requested`): counting both, a step could never get
    /// its branches started.
    pub(super) fn running_weight(&self, coord: &Coordinator) -> u32 {
        self.weight_against(coord, self.capacity())
    }

    /// [`Self::running_weight`], each step's weight at most `capacity`.
    pub(super) fn weight_against(&self, coord: &Coordinator, capacity: u32) -> u32 {
        self.workers
            .values()
            .map(|w| {
                let weight = |&id: &ItemId| {
                    crate::coordinator::effective_weight(coord.item(id).spec.weight(), capacity)
                };
                // The keys of a batched call are one node's and weigh the same: the first
                // says it for all of them. Looking at each made this a fifth of the
                // coordinator's time in a run of calls of 1,000 keys (#655).
                if w.call {
                    debug_assert!(
                        w.leases.iter().map(weight).max() == w.leases.front().map(weight)
                    );
                    return w.leases.front().map(weight).unwrap_or(0);
                }
                w.leases.iter().map(weight).max().unwrap_or(0)
            })
            .sum()
    }

    /// Whether the run or its server has a memory budget (#1152).
    pub(super) fn memory_counted(&self) -> bool {
        self.config.memory_budget.is_some()
            || self.share.as_ref().is_some_and(|s| s.memory.is_some())
    }

    /// The memory estimate of the head of the ready queue, in bytes: for the head of a batched
    /// call, the largest of the call's keys' (one call, one peak: its keys share it). 0 when it
    /// has none.
    pub(super) fn head_memory(&self, coord: &Coordinator, cost: &CostModel) -> u64 {
        coord
            .head_call()
            .into_iter()
            .map(|id| item_memory(coord, cost, id, self.config.memory_default))
            .max()
            .unwrap_or(0)
    }

    /// The memory the run's leased steps hold under a budget of `budget`, as (held by steps
    /// running, held by steps stopped in `parallel()`): for each worker, the largest estimate
    /// of what it has leased (its steps run one after another, or as one call), at most the
    /// budget.
    pub(super) fn memory_against(&self, budget: u64) -> (u64, u64) {
        let held = |leases: &mut dyn Iterator<Item = &ItemId>| {
            leases
                .filter_map(|id| self.reserved.get(id).copied())
                .max()
                .unwrap_or(0)
                .min(budget)
        };
        let active = self
            .workers
            .values()
            .map(|w| held(&mut w.leases.iter()))
            .sum();
        let parked = self
            .frozen
            .iter()
            .map(|f| held(&mut std::iter::once(&f.parent_item).chain(f.rest.iter())))
            .sum();
        (active, parked)
    }

    /// Whether the head of the ready queue fits the run's memory budget (always, without one):
    /// [`crate::coordinator::memory_fits`]. Not fitting, the run says so on stderr, once per
    /// node.
    pub(super) fn head_fits_memory(&mut self, coord: &Coordinator, cost: &CostModel) -> bool {
        let Some(budget) = self.config.memory_budget else {
            return true;
        };
        let need = self.head_memory(coord, cost);
        let (active, parked) = self.memory_against(budget);
        if crate::coordinator::memory_fits(active, parked, need, budget) {
            return true;
        }
        let Some(head) = coord.ready_items().next() else {
            return true;
        };
        let node = coord.item(head).step_id.base_id().to_string();
        if self.trace_on || self.memory_waits.insert(node.clone()) {
            // A step with no estimate waits only under `memory_default`, and says which.
            let estimated = coord.head_call().into_iter().any(|id| {
                cost.memory_estimate(&coord.item(id).step_id.display())
                    .is_some()
            });
            barca_model::run_line!(
                Always,
                "[barca] {} waits for memory: {} {}, {} of the {} memory budget in use",
                barca_model::names::short_name(&node),
                if estimated {
                    "estimated"
                } else {
                    "no estimate, the default"
                },
                barca_model::cache_size::human(need),
                barca_model::cache_size::human(active + parked),
                barca_model::cache_size::human(budget),
            );
        }
        false
    }

    /// How many of the ready items `ready` yields (in queue order, `remaining` of them)
    /// make the next batch. Consumes those items from the iterator.
    ///
    /// K is sized from the head item's measured cost. The ceiling input is the pull-eligible
    /// pool (ready items), not pending work blocked on upstreams — items that can't be pulled
    /// this wave mustn't let one worker drain the whole ready queue. The batch is filled up
    /// to K, but estimated-heavy items are never packed behind a light head: the batch has a
    /// work budget of K × the head's cost (what K was computed for), and an item that would
    /// blow it waits for its own pull. Guards the over-batch tail-block when a phase mixes
    /// light and heavy nodes.
    pub(super) fn batch_len(
        &self,
        coord: &Coordinator,
        cost: &CostModel,
        ready: &mut std::iter::Peekable<impl Iterator<Item = ItemId>>,
        remaining: usize,
    ) -> usize {
        let Some(first) = ready.next() else {
            return 0;
        };
        // The keys of a batched call are leased together and alone (RFC-0013): they were
        // queued together once all of them were ready.
        if coord.call_id(first).is_some() {
            let mut len = 1;
            while let Some(&id) = ready.peek() {
                if !coord.same_call(first, id) {
                    break;
                }
                ready.next();
                len += 1;
            }
            return len;
        }
        // A step with a weight above 1 is leased on its own, and none is leased behind a
        // lighter one, so a worker's weight is the weight of the step it is running (#436).
        if coord.item(first).spec.weight() > 1 {
            return 1;
        }
        let head_node = coord.item(first).step_id.display();
        let head_runtime = &coord.item(first).spec.invoke.runtime;
        // The run's other steps count toward whether the work is trivial, not toward the
        // ceiling: those waiting on upstreams or on their stream, those a caller counting
        // batches has already put in earlier ones (`remaining` is what it has left), and
        // those already dispatched. The last ready steps of a large phase are not a trivial
        // workload to pack into two pulls: one worker ran ten 50 ms steps in turn while the
        // rest of the pool had nothing to do (#1253).
        let backlog = coord.remaining_count().saturating_sub(remaining) + self.steps_dispatched;
        let k = cost
            .batch_size_with_backlog(&head_node, remaining, backlog, self.config.pool_size.max(1))
            .max(1);
        // Sensors that are not counted go at most `SENSORS_PER_LEASE` to a worker (#1160).
        // What one took last time says little about this time: it waits for a system outside
        // the run. Sized from that record alone, 40 sensors that had answered in milliseconds
        // were a trivial workload packed into six pulls, and when each then took half a
        // second one worker ran twenty of them in turn: 10 s for what the pool does in 1.
        let k = if coord.item(first).spec.weight() == 0 {
            k.min(SENSORS_PER_LEASE)
        } else {
            k
        };
        let head_est = cost.estimate(&head_node);
        let head_memory = item_memory(coord, cost, first, self.config.memory_default);
        let budget = head_est * k as f64 * 1.5;
        let mut acc = head_est;
        let mut len = 1;
        while len < k {
            let Some(&id) = ready.peek() else {
                break;
            };
            // A key of a call is sent with its call (a batched node's function takes a list
            // of keys): never in a lease of other steps, which is sent without one, so its
            // function would get a single key.
            if coord.item(id).spec.weight() > 1 || coord.call_id(id).is_some() {
                break;
            }
            // A batch is one runtime's: a step of another waits for a worker of its own.
            if coord.item(id).spec.invoke.runtime != *head_runtime {
                break;
            }
            // A sensor that is not counted is never leased with a step that is: the lease
            // would run a counted step the capacity did not admit.
            if coord.item(id).spec.weight() != coord.item(first).spec.weight() {
                break;
            }
            // Under a memory budget, nothing estimated above the head is leased behind it:
            // the worker holds the largest estimate of its lease, and only the head's was
            // admitted (#1152).
            if self.memory_counted()
                && item_memory(coord, cost, id, self.config.memory_default) > head_memory
            {
                break;
            }
            let est = cost.estimate(&coord.item(id).step_id.display());
            if acc + est > budget {
                break;
            }
            ready.next();
            acc += est;
            len += 1;
        }
        len
    }
}
