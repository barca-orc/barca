//! The loop's start and end, and how many workers it has: asking the runtimes for the
//! workers the ready queue can use, taking those that joined, retiring surplus ones.

use super::*;

impl EngineLoop {
    /// The loop of a run over `runtimes`, which are started. Workers are asked for on demand
    /// during phases.
    pub fn start(config: IoConfig, runtimes: Runtimes) -> Result<Self, String> {
        let (timers_tx, timers_rx) = mpsc::channel::<LoopEvent>(config.pool_size.max(1) * 8);
        sweep_branch_results(&branch_results_parent());
        let branch_root = branch_results_root(&config.run_id);
        let share = config.host.capacity_changes().map(|changed| Share {
            host: config.host.clone(),
            total: config.host.shared_capacity().map_or(1, |b| b.total),
            changed,
            run_id: config.run_id.clone(),
            memory: config.host.shared_capacity().and_then(|b| b.memory),
            held: crate::run_host::Load::default(),
            grant: None,
            waiting: false,
            ask_again: None,
            waiting_since: None,
            waited: Default::default(),
        });
        let steps = config.host.shares_steps().then(|| Steps {
            host: config.host.clone(),
            run_id: config.run_id.clone(),
            held: Default::default(),
            awaiting: HashMap::new(),
            from_others: Vec::new(),
            releasing: Vec::new(),
        });
        Ok(Self {
            config,
            runtimes,
            timers_tx,
            timers_rx,
            workers: HashMap::new(),
            frozen: Vec::new(),
            workers_started: 0,
            trace_start: std::time::Instant::now(),
            trace_on: std::env::var("BARCA_TRACE_TIMING").is_ok(),
            progress_interval: Duration::from_secs(
                std::env::var("BARCA_PROGRESS_SECS")
                    .ok()
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .unwrap_or(15),
            ),
            running_hook: None,
            ticker: None,
            repeated_warnings: Vec::new(),
            branch_root,
            next_branch_group: 0,
            branch_dirs: HashMap::new(),
            failures_survived: 0,
            steps_dispatched: 0,
            unresolved_input: None,
            share,
            steps,
            reserved: HashMap::new(),
            memory_waits: Default::default(),
        })
    }

    /// End every worker of every runtime ([`crate::runtime::Runtime::shutdown`]) and remove
    /// what the run kept on disk for them.
    pub async fn shutdown(self) {
        if self.trace_on {
            // How many workers the run started, against the failed steps that kept theirs (a
            // failing step costs no worker start), and how many steps were sent to workers,
            // re-sends included (#523).
            barca_model::errln!(
                "[trace]  {:>8.1}ms  workers started {}, failed steps that kept their worker {}, steps dispatched {}",
                self.trace_start.elapsed().as_secs_f64() * 1000.0,
                self.workers_started,
                self.failures_survived,
                self.steps_dispatched
            );
        }
        // The runs waiting on this run's steps execute them themselves, once the workers that
        // ran them are gone (below): released first, a waiter's attempt would start while this
        // run's attempt still runs (#654).
        let steps = self.steps;
        for (_, runtime) in self.runtimes.list {
            runtime.shutdown().await;
        }
        drop(steps);
        // Every worker is gone, so nothing writes or reads a branch result any more: the
        // run's directory goes, whatever way the run ended.
        let branch_root = self.branch_root;
        let _ = tokio::task::spawn_blocking(move || {
            std::fs::remove_dir_all(&branch_root).ok();
        })
        .await;
    }

    /// The runtime that runs `id`: the one its step's invocation names. `None` when the run
    /// has no such runtime.
    #[inline]
    pub(super) fn runtime_of(&self, coord: &Coordinator, id: ItemId) -> Option<usize> {
        self.runtimes.index(&coord.item(id).spec.invoke.runtime)
    }

    /// How many workers of `runtime` the loop counts: those that joined and are not
    /// suspended, and those still starting.
    fn headcount(&self, runtime: usize) -> usize {
        self.workers.keys().filter(|k| k.runtime == runtime).count()
            + self.runtimes.list[runtime].1.starting()
    }

    /// Stop workers that have nothing leased while a runtime is over strength.
    ///
    /// A worker that calls `parallel()` is suspended and another is started in its place.
    /// When it is resumed there is one worker more than `pool_size`. The one that goes is
    /// whichever has no step leased, now or when it next finishes its batch: never one in the
    /// middle of a step.
    pub(super) fn retire_surplus(&mut self, coord: &Coordinator) {
        let strength = self.strength(coord);
        for runtime in 0..self.runtimes.list.len() {
            while self.headcount(runtime) > strength {
                let Some(idle) = self
                    .workers
                    .iter()
                    .find(|(k, w)| k.runtime == runtime && w.leases.is_empty() && !w.batch_open)
                    .map(|(&key, _)| key)
                else {
                    break;
                };
                self.workers.remove(&idle);
                self.runtimes.get(runtime).retire(idle.id);
            }
        }
    }

    /// Ask `runtime`, all at once, for the workers the ready queue can use that no worker
    /// of it already joined or starting will take: one per batch it would be leased as, up
    /// to `pool_size` in all. A one-step run starts one worker. None is waited for.
    ///
    /// The head of the ready queue is a step of `runtime`; the count stops at the first
    /// ready step of another.
    pub(super) fn start_workers(&mut self, coord: &Coordinator, cost: &CostModel, runtime: usize) {
        let starting = self.runtimes.list[runtime].1.starting();
        let room = self.strength(coord).saturating_sub(self.headcount(runtime));
        if room == 0 {
            return;
        }
        // Each worker still starting takes the first batch left when it joins.
        // Only as many as the capacity lets start: a worker for a step that has to wait would
        // sit idle (#436).
        let capacity = self.capacity();
        let mut running = self.running_weight(coord);
        // Under a shared capacity, no more than it has room for beside what this run holds:
        // the head's admitted weight and what is free (#628).
        let mut shared_room = self.share.as_ref().map(|s| {
            let free = s.total.saturating_sub(s.host.capacity_in_use());
            s.grant.map_or(0, |g| g.weight) + free
        });
        // And no more than the run's memory budget leaves room for (#1152).
        let mut memory = self
            .config
            .memory_budget
            .map(|budget| (budget, self.memory_against(budget)));
        let mut ready = coord.ready_items().peekable();
        let mut taken = 0;
        let mut batches = 0;
        while taken < coord.ready_count() && batches < starting + room {
            let Some(&head) = ready.peek() else {
                break;
            };
            if self.runtime_of(coord, head) != Some(runtime) {
                break;
            }
            let weight = coord.item(head).spec.weight();
            if !crate::coordinator::fits(running, weight, capacity) {
                break;
            }
            if let (Some(left), Some(share)) = (shared_room.as_mut(), self.share.as_ref()) {
                let w = share.host.weight_of(weight);
                // The head was admitted, so its worker always starts.
                if batches > 0 && w > *left {
                    break;
                }
                *left = left.saturating_sub(w);
            }
            if let Some((budget, (active, parked))) = memory.as_mut() {
                let need =
                    super::leases::item_memory(coord, cost, head, self.config.memory_default);
                // The head was admitted, so its worker always starts.
                if batches > 0 && !crate::coordinator::memory_fits(*active, *parked, need, *budget)
                {
                    break;
                }
                *active += need.min(*budget);
            }
            running += crate::coordinator::effective_weight(weight, capacity);
            taken += self.batch_len(coord, cost, &mut ready, coord.ready_count() - taken);
            batches += 1;
        }
        let wanted = batches.saturating_sub(starting).min(room);
        if wanted == 0 {
            return;
        }
        if self.trace_on {
            barca_model::errln!(
                "[trace]  {:>8.1}ms  starting {wanted} worker(s) ({starting} already starting)",
                self.trace_start.elapsed().as_secs_f64() * 1000.0,
            );
        }
        self.workers_started += self.runtimes.get(runtime).start_workers(wanted);
    }

    /// Take the workers of `runtime` that joined since it was last asked
    /// ([`crate::runtime::Runtime::poll`]), each with nothing leased. True when any did.
    pub(super) fn take_joined(&mut self, runtime: usize) -> bool {
        let joined = self.runtimes.get(runtime).poll();
        for &id in &joined {
            self.workers
                .insert(WorkerKey { runtime, id }, WorkerHandle::idle());
        }
        !joined.is_empty()
    }
}

/// The error of a step whose worker is gone ([`Event::Gone`]): how the worker ended when its
/// runtime could tell, so a worker killed by the kernel reads as such and not as a bare
/// disconnect (#433). `frozen`: it was suspended, waiting for its `parallel()` branches.
pub(super) fn disconnect_message(node: &str, how: Option<&str>, frozen: bool) -> String {
    let waiting = if frozen {
        " while it waited for its parallel() branches"
    } else {
        ""
    };
    match how {
        Some(how) => format!("worker for {node} {how}{waiting}"),
        None => format!("worker disconnected{waiting}"),
    }
}
