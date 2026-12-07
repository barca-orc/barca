//! Doing the work at the front of a batch until some of it is handed to the coordinator:
//! `prepare` (beside the running steps, `prepare_beside`) and `advance`.

use super::*;

/// Total schedulable steps in a phase: 1 per unpartitioned step, `partition_keys.len()`
/// for late-expanded ones. Used to keep the live progress-bar total in sync with
/// `dispatch::expand_pending_partitions`, which turns a single planned
/// (`partitions_from`) step into its real per-key count only at dispatch time.
pub(super) fn phase_step_count(phase: &Phase) -> usize {
    phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .map(|st| {
            if st.partition_keys.is_empty() {
                1
            } else {
                st.partition_keys.len()
            }
        })
        .sum()
}

pub(super) enum Advanced {
    /// Steps were handed to the coordinator: the batch waits for them.
    Loaded,
    /// The full domain is expanded; key preparation owns the remaining decisions.
    Domains(Phase),
    /// The next window of the batch's dispatch was handed to the coordinator (`window`).
    Window,
    /// The batch has nothing left to do.
    Done,
    /// The batch has more work, which may have to wait for another batch's.
    Again,
    /// The run cannot go on (cancelled, an infrastructure or usage error).
    Stopped,
}

/// What preparing the front of a batch came to.
enum Front {
    Domains(Phase),
    /// Steps to hand to the coordinator.
    Load {
        phase: Phase,
        provided: HashMap<String, dispatch::ProvidedInput>,
        calls: Vec<(String, Vec<String>)>,
        deferred: Vec<barca_engine::coordinator::DeferredCalls>,
        recompute: bool,
        phase_idx: usize,
    },
    /// The batch has nothing left to do.
    Done,
    /// The batch queued more work for itself, to be looked at again.
    Again,
    /// The run cannot go on (cancelled, an infrastructure or usage error).
    Stopped,
}

/// Do the work at the front of `batch` until some of it is ready for the coordinator: decide,
/// expand, recover the inputs, group the batched calls. Nothing here touches the worker pool
/// or the coordinator, so it runs beside them (`prepare_beside`). `running` are the nodes
/// loaded and not read yet.
async fn prepare<'p>(
    session: &mut RunSession<'_, '_>,
    batch: &mut Batch<'p>,
    requested: &std::collections::HashSet<String>,
    prepared_count: &mut usize,
    running: &std::collections::HashSet<String>,
) -> Result<Front, BarcaError> {
    let prepared = session.prepared;
    session.state.failure_rank = batch.planned;
    loop {
        if session.started.cancel.is_cancelled() {
            session
                .state
                .phase_error
                .get_or_insert_with(|| "run cancelled".to_string());
            return Ok(Front::Stopped);
        }
        let Some(work) = batch.queue.pop_front() else {
            return Ok(Front::Done);
        };
        let phase_idx = *prepared_count;
        *prepared_count += 1;
        trace_point!(session.started.trace, "phase{phase_idx}_start");
        let selected = select_work(session, work, &mut batch.queue, requested, phase_idx).await?;
        record_cached_progress(session).await?;
        if session.state.transfer_error.is_some() {
            return Ok(Front::Stopped);
        }
        let Some(selected) = selected else {
            // An input to compute again was queued in front: whether this batch may do that
            // now is the run loop's to say (`held_by_recovery`).
            if matches!(batch.queue.front(), Some(Work::Recompute(_))) {
                return Ok(Front::Again);
            }
            continue;
        };
        let (phase, recompute) = match selected {
            select::Selected::Run(phase, recompute) => (phase, recompute),
            select::Selected::Domains(phase) => return Ok(Front::Domains(phase)),
        };
        let recovered = recover_phase_inputs(
            session,
            phase,
            recompute,
            &mut batch.queue,
            phase_idx,
            running,
        )
        .await?;
        record_cached_progress(session).await?;
        if session.state.transfer_error.is_some() {
            return Ok(Front::Stopped);
        }
        let Some((phase, provided)) = recovered else {
            if matches!(batch.queue.front(), Some(Work::Recompute(_))) {
                return Ok(Front::Again);
            }
            continue;
        };
        let PlannedCalls {
            calls,
            deferred,
            errors: ungrouped,
        } = plan_calls(
            &prepared.dag,
            &session.request.options.batch,
            CallPreparation {
                phase: &phase,
                running,
                streamed: batch
                    .fragment
                    .as_ref()
                    .filter(|_| batch.streamed_calls && !batch.strict_validation && !recompute)
                    .map(|(base, _)| *base),
                closed_groups: if !recompute && !batch.strict_validation {
                    &batch.closed_groups
                } else {
                    &[]
                },
            },
            session.request.python,
            &mut session.state.next_call,
            &session.started.cancel,
            session.request.frontend.labels,
        )
        .await;
        if session.started.cancel.is_cancelled() {
            session.state.phase_error = Some("run cancelled".into());
            return Ok(Front::Stopped);
        }
        if let Some((base, message)) = ungrouped.first() {
            session.state.usage_error = Some(format!("{base}: {message}"));
            for (base, message) in ungrouped {
                fail_step(session, base, message, "BatchError");
            }
            return Ok(Front::Stopped);
        }
        return Ok(Front::Load {
            phase,
            provided,
            calls,
            deferred,
            recompute,
            phase_idx,
        });
    }
}

/// [`prepare`] while the steps already loaded go on (#1192): finished steps are taken from
/// their workers and what they unblock is started, so a slow preparation (a store fetch, a
/// `batches_by` subprocess, cache lookups for many keys) holds up no worker. What the workers
/// report meanwhile is kept and handed to the run's callbacks when the preparation is over.
async fn prepare_beside<'p>(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    batch: &mut Batch<'p>,
    requested: &std::collections::HashSet<String>,
    prepared_count: &mut usize,
    running: &std::collections::HashSet<String>,
) -> Result<Front, BarcaError> {
    let mut pool = session.pool.take().expect("workers started");
    // The pool keeps the cost model meanwhile; what the preparation learns for it waits in
    // `cost_seeds`.
    let mut cost = std::mem::take(&mut session.cost_model);
    let cancel = session.started.cancel.clone();
    let reported = std::sync::Mutex::new(Vec::new());
    let mut out = None;
    let ran = {
        let work = async {
            out = Some(prepare(session, batch, requested, prepared_count, running).await);
        };
        let mut work = std::pin::pin!(work);
        pool.run_beside(
            coord,
            &mut cost,
            Some(Box::new(|id, artifact, attempts| {
                reported.lock().unwrap().push(Reported::Step(
                    id.to_string(),
                    artifact.clone(),
                    attempts,
                ));
            })),
            Some(Box::new(|event| {
                reported.lock().unwrap().push(Reported::Event(event));
            })),
            &cancel,
            work.as_mut(),
        )
        .await
    };
    session.pool = Some(pool);
    session.cost_model = cost;
    session
        .state
        .reported
        .extend(reported.into_inner().unwrap_or_default());
    run_pool(session, coord, false).await;
    match (ran, out) {
        (Ok(()), Some(front)) => front,
        (Err(e), _) => {
            session.state.phase_error.get_or_insert(e);
            Ok(Front::Stopped)
        }
        (Ok(()), None) => Err(BarcaError::Other(
            "the worker pool returned before the preparation it ran beside".into(),
        )),
    }
}

/// Do the work at the front of `batch` until some of it is handed to the coordinator.
pub(super) async fn advance<'p>(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    batch: &mut Batch<'p>,
    requested: &std::collections::HashSet<String>,
    prepared_count: &mut usize,
    running: &std::collections::HashSet<String>,
) -> Result<Advanced, BarcaError> {
    if !batch.windows.is_empty() {
        load_window(session, coord, batch);
        return Ok(Advanced::Window);
    }
    // With nothing loaded there is no worker to keep busy.
    let work = if coord.has_open() {
        prepare_beside(session, coord, batch, requested, prepared_count, running).await?
    } else {
        prepare(session, batch, requested, prepared_count, running).await?
    };
    let (phase, provided, calls, deferred, recompute, phase_idx) = match work {
        Front::Load {
            phase,
            provided,
            calls,
            deferred,
            recompute,
            phase_idx,
        } => (phase, provided, calls, deferred, recompute, phase_idx),
        Front::Domains(phase) => return Ok(Advanced::Domains(phase)),
        Front::Done => return Ok(Advanced::Done),
        Front::Again => return Ok(Advanced::Again),
        Front::Stopped => return Ok(Advanced::Stopped),
    };
    session.state.steps_executed += phase_step_count(&phase);
    // A large dispatch is handed over a window at a time (#655). Not one that computes
    // cached steps again, and not one whose calls the coordinator cuts, over one load. Of a
    // dispatch prepared beside a node it reads in step, every step that waits for an item
    // the coordinator holds of that node is in the first window: such an item is released
    // when its own load is read, and nothing loaded after that could wait for it.
    let beside = phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .any(|st| st.inputs.values().any(|input| running.contains(input)));
    debug_assert!(
        deferred.is_empty() || beside,
        "deferred calls are of a load made whole"
    );
    let windows = if recompute || !deferred.is_empty() {
        window::split(phase, calls, window::Limit::whole())
    } else {
        let capacity = session.pool.as_ref().map_or(1, |pool| pool.capacity());
        let limit = window::Limit::of(capacity as usize);
        if beside {
            window::split_beside(phase, calls, limit, &|id| coord.holds(id))
        } else {
            window::split(phase, calls, limit)
        }
    };
    batch.open.clear();
    batch.recompute = recompute;
    batch.apart = false;
    batch.later.clear();
    batch.windowed.clear();
    for base in windows.iter().flat_map(|w| &w.bases) {
        *batch.later.entry(base.clone()).or_default() += 1;
    }
    if windows.len() > 1 {
        batch.windowed = batch.later.keys().cloned().collect();
    }
    let count = windows.len();
    batch.windows = windows.into();
    batch.provided = provided;
    batch.deferred = deferred;
    load_window(session, coord, batch);
    // What the later windows read is recorded already.
    batch.apart = beside && count > 1;
    trace_point!(
        session.started.trace,
        "phase{phase_idx}_loaded ({count} window{})",
        if count == 1 { "" } else { "s" }
    );
    Ok(Advanced::Loaded)
}

/// Hand the next window of `batch`'s dispatch to the coordinator.
fn load_window(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    batch: &mut Batch<'_>,
) {
    let Some(window) = batch.windows.pop_front() else {
        return;
    };
    for base in &window.bases {
        if let Some(left) = batch.later.get_mut(base) {
            *left -= 1;
            if *left == 0 {
                batch.later.remove(base);
            }
        }
    }
    // A key's call is kept from the load of its window until its row is the recorder's
    // (`RunResults::record_output`), not for every key of the dispatch from its start (#655).
    session.state.results.batches.extend(
        window
            .calls
            .iter()
            .flat_map(|(id, keys)| keys.iter().map(move |k| (k.clone(), id.clone()))),
    );
    let tags = load_phase(
        coord,
        LoadPhase {
            filtered_phase: &window.phase,
            calls: window.calls,
            deferred: std::mem::take(&mut batch.deferred),
            next_call: &mut session.state.next_call,
            batches: &mut session.state.results.batches,
            provided: &batch.provided,
            decide_state: &session.state.decide_state,
            dag: &session.prepared.dag,
            pb: &session.pb,
        },
    );
    if batch.windows.is_empty() {
        batch.provided = HashMap::new();
    }
    if let Some(watched) = &batch.track_nodes {
        for (tag, base) in &tags {
            if watched.contains(base) {
                for &item in coord.items_of(*tag) {
                    batch
                        .key_loads
                        .push((base.clone(), coord.item(item).step_id.display()));
                }
            }
        }
    }
    batch.loaded(tags);
}
