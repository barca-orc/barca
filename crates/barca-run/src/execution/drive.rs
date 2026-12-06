//! The run loop (#1192): steps are prepared and loaded as their inputs are done, beside the
//! steps still running, and read as they end.

use super::*;

/// Run what the coordinator holds until a node of it is over (or nothing is left). With
/// `run` false, only hand the callbacks what the workers reported during a preparation.
pub(super) async fn run_pool(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    run: bool,
) {
    let cached = cached_count(&session.state);
    let reported = std::mem::take(&mut session.state.reported);
    if !run && reported.is_empty() {
        return;
    }
    session
        .cost_model
        .seed_exact(std::mem::take(&mut session.state.cost_seeds));
    let (phase_err, phase_elapsed, phase_completed, phase_total) = dispatch_phase(DispatchPhase {
        reported,
        run,
        coord,
        pool: session.pool.as_mut().expect("workers started"),
        datadog: session.datadog.clone(),
        cost_model: &mut session.cost_model,
        decide_state: &session.state.decide_state,
        store: &mut session.store,
        publisher: &mut session.publisher,
        recorder: session.recorder.as_ref().expect("recorder started"),
        run_id: &session.started.run_id,
        store_paths: &mut session.state.store_paths,
        dag: &session.prepared.dag,
        pb: &session.pb,
        agent_mode: session.request.agent_mode,
        total_estimated: session.state.total_estimated,
        elapsed_so_far: session.state.elapsed_so_far,
        completed_steps: session.state.completed_steps + cached,
        cached_steps: cached,
        total_steps: session.state.total_steps,
        event_tx: &session.request.event_tx,
        logs_buffer: &mut session.state.logs_buffer,
        step_durations: &mut session.state.results.durations,
        cancel: &session.started.cancel,
    })
    .await;
    session.state.elapsed_so_far = phase_elapsed;
    session.state.completed_steps = phase_completed.saturating_sub(cached);
    session.state.total_steps = phase_total;
    if let Err(e) = phase_err
        && session.state.phase_error.is_none()
    {
        session.state.phase_error = Some(e);
    }
}

fn finish_queue<'p>(session: &mut RunSession<'_, '_>, queue: impl Iterator<Item = Work<'p>>) {
    // Whatever is still queued when the loop ends was never dispatched, whatever ended it (a
    // failed step, a failed recompute, cancellation, an infrastructure error). A step that had
    // been decided to run and was waiting for an input must not be reported as having run: it
    // is skipped, like a step the coordinator never started.
    for work in queue {
        if let Work::Ready(phase) = work {
            for step in phase.streams.iter().flat_map(|s| &s.steps) {
                session
                    .state
                    .skipped_bases
                    .insert(step.step_id.base_id().to_string());
            }
        }
    }
    // A cached step whose `cached` line was held back and that was not computed again after
    // all is announced now.
    for id in std::mem::take(&mut session.state.held_cached_lines) {
        if session.state.cached_node_ids.contains(&id)
            || (session
                .state
                .incremental
                .as_ref()
                .is_some_and(|i| i.unseeded_fresh(&id))
                && !session.state.results.attempts.contains_key(&id))
        {
            barca_model::run_line!(Agent, "{}", cached_step_line(&session.prepared.dag, &id));
            barca_model::lines::Lines::current().cached_step(&id);
        }
    }
}

/// Whether `down` can be loaded while `up`, which it reads, is still running: the coordinator
/// then starts each of its keys after its own key of `up`. An already loaded upstream has a
/// known domain, so declarations may differ when dimension names match
/// (`planner::reads_loaded_in_step`). A batched reader is allowed when its calls can
/// be what they would have been had it waited:
///
/// - a call of its own per key, one call for all, or groups given by name or by label: the
///   calls do not depend on which of its other keys run;
/// - `batch=N` and a `max_size`: the keys that run are cut into calls by count, so a key left
///   out (its input failed) moves every later key. The coordinator cuts those calls as the
///   keys before them become known (`Coordinator::defer_calls`), which it can only do for a
///   reader whose inputs were all loaded before it: `alone` says no node of the reader's own
///   planned phase is read by it. With one, the calls are made when the phase is loaded, from
///   every key decided to run, as they always were for such a reader;
/// - `strict=True` groups: a key that runs and is in no group fails the step, and whether it
///   runs is known only once its input is over. Grouped then, as before.
fn reads_in_step(
    dag: &Dag,
    over: &barca_engine::batch::BatchOverride,
    up: &str,
    down: &str,
    alone: bool,
) -> frontier::InStep {
    use barca_engine::batch::Grouping;
    use frontier::InStep;
    if !barca_compile::planner::reads_loaded_in_step(dag, up, down) {
        return InStep::No;
    }
    let Some(node) = dag.get_node(down) else {
        return InStep::No;
    };
    // Calls the coordinator cuts are cut over one load: such a reader is loaded whole, so it
    // does not start beside an upstream loaded in windows (`window`, #655).
    let cut = if alone { InStep::Whole } else { InStep::No };
    match barca_engine::batch::effective(node, over) {
        None | Some(Grouping::One | Grouping::All | Grouping::Size(0 | 1)) => InStep::Yes,
        Some(Grouping::Groups { strict, .. }) => (!strict).into(),
        Some(Grouping::By { max_size: None, .. }) => InStep::Yes,
        Some(Grouping::By { .. } | Grouping::Size(_)) => cut,
    }
}

pub(super) async fn drive_phases(session: &mut RunSession<'_, '_>) -> Result<(), BarcaError> {
    let prepared = session.prepared;
    let target_ids: Vec<&str> = prepared.targets.iter().map(|(_, id)| id.as_str()).collect();
    let requested = recover::requested(&prepared.exec_plan, &target_ids);
    let phases = &prepared.exec_plan.phases;
    let batch_override = &session.request.options.batch;
    // The planned phase of each node: a reader with an input in its own phase is loaded
    // with that input, not beside it.
    let mut phase_of: HashMap<&str, usize> = HashMap::new();
    let mut planned_steps: HashMap<&str, Vec<&barca_compile::planner::StreamStep>> = HashMap::new();
    for (at, phase) in phases.iter().enumerate() {
        for step in phase.streams.iter().flat_map(|s| &s.steps) {
            phase_of.entry(step.step_id.base_id()).or_insert(at);
            planned_steps
                .entry(step.step_id.base_id())
                .or_default()
                .push(step);
        }
    }
    let mut frontier = frontier::Frontier::new(&prepared.dag, phases, |up, down| {
        let alone = phase_of.get(down).is_some_and(|mine| {
            prepared
                .dag
                .upstream(down)
                .into_iter()
                .all(|other| other == down || phase_of.get(other) != Some(mine))
        });
        reads_in_step(&prepared.dag, batch_override, up, down, alone)
    });
    // One coordinator for the run: steps are loaded into it as their inputs are done, beside
    // the steps still running (#1192).
    let mut coord = barca_engine::coordinator::Coordinator::new();
    let mut batches: Vec<Batch<'_>> = Vec::new();
    let mut prepared_count = 0;
    let mut returned = false;
    // After a step failed whole in a run with one target: the planned phase the run stops at.
    // Steps of that phase and of the phases before it still start; no later one does.
    let mut stop_at: Option<usize> = None;
    let mut held: Vec<barca_engine::coordinator::Tag> = Vec::new();
    // The nodes loaded and not read: a step prepared now reads them in step, and a node that
    // ended is read after those of them it reads. Kept as nodes are loaded and read, not
    // gathered from the batches each time it is asked (#1237). A node is open in one batch
    // that runs its own steps at a time (the frontier starts it once; a sink republished or
    // the returned output is loaded after its batch's steps are read), and a batch computing
    // a lost input again (`recompute`) is left out: its nodes are not results yet.
    let mut open = OpenNodes::default();
    let stop_at_earliest = |stop_at: &mut Option<usize>, phase: usize| {
        *stop_at = Some(stop_at.map_or(phase, |p| p.min(phase)));
    };
    loop {
        if session.started.cancel.is_cancelled() {
            session
                .state
                .phase_error
                .get_or_insert_with(|| "run cancelled".to_string());
            break;
        }
        // Prepare and load everything that can start now. An infrastructure or usage error
        // starts nothing more: what is running finishes first.
        let mut stopped = false;
        while !stopped
            && session.state.transfer_error.is_none()
            && session.state.usage_error.is_none()
        {
            let mut progressed = false;
            let mut at = 0;
            open.work += batches.len() as u64;
            while at < batches.len() {
                let batch = &batches[at];
                // A batch waits for what it loaded, unless its dispatch has a window to load
                // beside the ones in flight (#655).
                if (!batch.open.is_empty() && !batch.wants_window())
                    || batch.past(stop_at)
                    || held_by_recovery(&prepared.dag, &batches, at, stop_at)
                {
                    at += 1;
                    continue;
                }
                progressed = true;
                let whole_before = session.state.whole_failure;
                let outcome = advance(
                    session,
                    &mut coord,
                    &mut batches[at],
                    &requested,
                    &mut prepared_count,
                    &open.nodes,
                )
                .await?;
                // A step that could not be expanded failed whole without running.
                if session.state.whole_failure && !whole_before && !prepared.keep_going {
                    stop_at_earliest(&mut stop_at, batches[at].planned);
                }
                match outcome {
                    Advanced::Loaded => {
                        let batch = &batches[at];
                        if !batch.recompute {
                            open.nodes.extend(batch.open.values().cloned());
                            open.nodes.extend(batch.later.keys().cloned());
                            // Its other steps are cache hits, proven fresh or blocked: over.
                            let loaded: std::collections::HashSet<&str> = batch
                                .open
                                .values()
                                .chain(batch.later.keys())
                                .map(String::as_str)
                                .collect();
                            // A dispatch loaded in windows has only some of its steps in the
                            // coordinator: what reads its nodes in step is loaded beside it
                            // once its last window is in (`Advanced::Window`), or when they
                            // are over.
                            let windowed = !batch.windowed.is_empty();
                            for node in &batch.nodes {
                                if !loaded.contains(node) {
                                    frontier.finish(node);
                                } else if !windowed {
                                    frontier.loaded(node, true);
                                }
                            }
                        }
                        at += 1;
                    }
                    // A later window of a dispatch the frontier was told of. With the last
                    // one, every step of the dispatch that is not over is in the
                    // coordinator: a reader's key finds its input there, or its result.
                    Advanced::Window => {
                        let batch = &batches[at];
                        if batch.windows.is_empty() && !batch.recompute {
                            for node in &batch.nodes {
                                frontier.loaded(node, false);
                            }
                        }
                        at += 1;
                    }
                    Advanced::Done => {
                        for node in batches.remove(at).nodes {
                            frontier.finish(node);
                        }
                    }
                    // Looked at again in this pass: it may now wait for another batch.
                    Advanced::Again => {}
                    Advanced::Stopped => {
                        stopped = true;
                        break;
                    }
                }
            }
            if stopped {
                break;
            }
            let covered = |up: &str, down: &str| {
                if barca_compile::planner::reads_in_step(&prepared.dag, up, down) {
                    return true;
                }
                // A missing aligned key takes the upstream's whole-result fallback. It
                // cannot be supplied from a producer that is still running. Dynamic reader
                // domains are not in the original plan yet, so wait for those too.
                let Some(steps) = planned_steps.get(down) else {
                    return false;
                };
                steps.iter().all(|step| {
                    step.pending_partitions.is_empty()
                        && !step.partition_keys.is_empty()
                        && step.partition_keys.iter().all(|key| {
                            let id = key.display_id(up);
                            coord.holds(&id)
                                || session.state.results.outputs.contains_key(&id)
                                || session
                                    .state
                                    .failed_keys
                                    .get(up)
                                    .is_some_and(|keys| keys.contains(&key.suffix()))
                                || session
                                    .state
                                    .blocked_keys
                                    .get(up)
                                    .is_some_and(|keys| keys.contains(&key.suffix()))
                        })
                })
            };
            for (planned, nodes) in frontier.take_startable_with(stop_at, covered) {
                progressed = true;
                let work = Work::Planned(frontier.steps(planned, &nodes));
                batches.push(Batch::new(planned, nodes, work));
            }
            // Every step is over: check the output the command returns.
            if !progressed
                && batches.is_empty()
                && !returned
                && stop_at.is_none()
                && frontier.all_started()
            {
                returned = true;
                progressed = true;
                batches.push(Batch::new(phases.len(), Vec::new(), Work::Returned));
            }
            if !progressed {
                break;
            }
        }
        if session.state.phase_error.is_some() || batches.iter().all(|b| b.open.is_empty()) {
            break;
        }
        run_pool(session, &mut coord, true).await;
        trace_point!(session.started.trace, "run_until_closed_done");
        if let Some(phase) = collect_closed(
            session,
            &mut coord,
            &mut batches,
            &mut frontier,
            &mut held,
            &mut open,
        )
        .await?
            && !prepared.keep_going
        {
            // A failed key blocks only the keys that read it: the run goes on and what reads
            // them drops those keys (`blocked`). A step that failed whole stops a run with
            // one target at its phase.
            stop_at_earliest(&mut stop_at, phase);
        }
        if session.state.phase_error.is_some() {
            break;
        }
    }
    // What following the nodes cost, beside how many were read: a few per node, whatever
    // the number loaded at once (#1237).
    trace_point!(
        session.started.trace,
        "run_loop_work {} for {} nodes read",
        open.work + coord.tag_work(),
        open.read
    );
    // A run that ended early (cancelled, a pool that failed) keeps what finished of the
    // steps that were in flight.
    let open: Vec<barca_engine::coordinator::Tag> = held
        .into_iter()
        .chain(coord.take_closed())
        .chain(coord.open_tags())
        .collect();
    session
        .state
        .results
        .batches
        .extend(formed_calls(&mut coord));
    if !open.is_empty() {
        let items: Vec<barca_engine::coordinator::ItemId> = open
            .iter()
            .flat_map(|tag| coord.items_of(*tag).iter().copied())
            .collect();
        let bases: Vec<&str> = batches
            .iter()
            .flat_map(|b| b.open.values().map(String::as_str))
            .collect();
        session.state.failure_rank = usize::MAX;
        collect_items(session, &coord, &items, &bases).await?;
    }
    drop(coord);
    finish_queue(session, batches.into_iter().flat_map(|b| b.queue));
    Ok(())
}
