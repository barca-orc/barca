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
        handed: &mut session.state.results.handed,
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
    session.state.results.watched.clear();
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

fn unavailable_key(state: &RunState, base: &str, display: &str) -> bool {
    let Some(key) = display
        .strip_prefix(base)
        .and_then(|key| key.strip_prefix('['))
        .and_then(|key| key.strip_suffix(']'))
    else {
        return false;
    };
    state
        .failed_keys
        .get(base)
        .is_some_and(|keys| keys.contains(key))
        || state
            .blocked_keys
            .get(base)
            .is_some_and(|keys| keys.contains(key))
}

fn key_ready(
    dependency: &key_prep::Dependency,
    frontier: &frontier::Frontier<'_>,
    coord: &barca_engine::coordinator::Coordinator,
    state: &RunState,
) -> bool {
    if frontier.is_finished(&dependency.node)
        || unavailable_key(state, &dependency.node, &dependency.display)
    {
        return true;
    }
    match dependency.kind {
        key_prep::Need::Whole => false,
        key_prep::Need::Held => {
            coord.holds(&dependency.display)
                || state.results.outputs.contains_key(&dependency.display)
        }
        key_prep::Need::Value => {
            coord.output_for_display(&dependency.display).is_some()
                || state.results.outputs.contains_key(&dependency.display)
        }
    }
}

/// A folded key may be skipped before the ordinary input that failed is collected. Walk
/// only its failed/skipped dependencies so early cache decisions see the original cause.
fn failed_inputs(
    state: &mut RunState,
    coord: &barca_engine::coordinator::Coordinator,
    item: barca_engine::coordinator::ItemId,
) {
    let mut pending = vec![item];
    let mut seen = std::collections::HashSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        if coord.failure(id).is_some_and(|why| {
            !why.starts_with("KeyboardInterrupt") && !why.starts_with(BLOCKED_ARTIFACT_PATH)
        }) {
            let step = &coord.item(id).step_id;
            state.failed_bases.insert(step.base_id().to_owned());
            if !step.partition.is_empty() {
                state
                    .failed_keys
                    .entry(step.base_id().to_owned())
                    .or_default()
                    .insert(step.partition.suffix());
            }
        } else if coord.was_skipped(id) {
            let item = coord.item(id);
            if !item.step_id.partition.is_empty()
                && !state
                    .blocked_keys
                    .entry(item.step_id.base_id().to_owned())
                    .or_default()
                    .insert(item.step_id.partition.suffix())
            {
                continue;
            }
            pending.extend(item.deps.iter().map(|dep| dep.upstream));
        }
    }
}

fn settled_keys(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    keyed: &mut key_prep::KeyPrep<'_>,
) {
    let items = coord.take_settled();
    fold_observations(session, coord, &items);
    for item in items {
        let step = &coord.item(item).step_id;
        if coord.output(item).is_some() {
            keyed.value(step.base_id(), &step.display());
        } else if !step.partition.is_empty() {
            if coord.failure(item).is_some_and(|why| {
                !why.starts_with("KeyboardInterrupt") && !why.starts_with(BLOCKED_ARTIFACT_PATH)
            }) {
                session.state.failed_bases.insert(step.base_id().to_owned());
                session
                    .state
                    .failed_keys
                    .entry(step.base_id().to_owned())
                    .or_default()
                    .insert(step.partition.suffix());
                keyed.value(step.base_id(), &step.display());
            } else if coord.was_skipped(item) {
                failed_inputs(&mut session.state, coord, item);
                session
                    .state
                    .blocked_keys
                    .entry(step.base_id().to_owned())
                    .or_default()
                    .insert(step.partition.suffix());
                keyed.value(step.base_id(), &step.display());
            }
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
///   keys before them become known. Key-prepared count readers register a complete domain
///   across loads; ordinary readers use `Coordinator::defer_calls` with their inputs already
///   loaded: `alone` says no node of the reader's own
///   planned phase is read by it. With one, the calls are made when the phase is loaded, from
///   every key decided to run, as they always were for such a reader;
/// - ordinary `strict=True` groups retain whole-input validation. Key-prepared groups first
///   decide ungrouped keys and hold covered keys until no ungrouped cache miss is possible.
fn reads_in_step(
    dag: &Dag,
    over: &barca_engine::batch::BatchOverride,
    up: &str,
    down: &str,
    alone: bool,
    keywise: bool,
) -> frontier::InStep {
    use barca_engine::batch::Grouping;
    use frontier::InStep;
    if !barca_compile::planner::reads_loaded_in_step(dag, up, down)
        && !(keywise && barca_compile::planner::reads_settled_key(dag, up, down))
    {
        return InStep::No;
    }
    let Some(node) = dag.get_node(down) else {
        return InStep::No;
    };
    // Ordinary count cuts cover one load: such a reader is loaded whole, so it
    // does not start beside an upstream loaded in windows (`window`, #655).
    let cut = if alone { InStep::Whole } else { InStep::No };
    match barca_engine::batch::effective(node, over) {
        None | Some(Grouping::One | Grouping::All | Grouping::Size(0 | 1)) => InStep::Yes,
        Some(Grouping::Size(_) | Grouping::By { .. }) if keywise => InStep::Yes,
        Some(Grouping::Groups { .. }) if keywise => InStep::Yes,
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
    let mut keyed = key_prep::KeyPrep::new(
        &prepared.dag,
        phases,
        batch_override,
        prepared.pool_size,
        |id| {
            session
                .state
                .incremental
                .as_ref()
                .is_none_or(|incremental| incremental.needs_full_preparation(&prepared.dag, id))
        },
    );
    let mut frontier = frontier::Frontier::new(&prepared.dag, phases, |up, down| {
        let alone = phase_of.get(down).is_some_and(|mine| {
            prepared
                .dag
                .upstream(down)
                .into_iter()
                .all(|other| other == down || phase_of.get(other) != Some(mine))
        });
        reads_in_step(
            &prepared.dag,
            batch_override,
            up,
            down,
            alone,
            keyed.contains(down),
        )
    });
    // One coordinator for the run: steps are loaded into it as their inputs are done, beside
    // the steps still running (#1192).
    let mut coord = barca_engine::coordinator::Coordinator::new();
    coord.watch_settled(keyed.values());
    let mut batches: Vec<Batch<'_>> = Vec::new();
    let mut prepared_count = 0;
    let mut returned = false;
    let mut consumed = std::collections::HashSet::new();
    let mut consumed_keys = 0usize;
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
    // Producers whose later windows are not held yet. Ordinary whole-domain readers
    // must prove coverage; the same-phase fast path assumes a complete load.
    let mut partial = std::collections::HashSet::new();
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
            settled_keys(session, &mut coord, &mut keyed);
            for node in frontier.take_finished() {
                keyed.finished(node);
            }
            let previous_keys = consumed_keys;
            for base in frontier.take_consumed() {
                if let Some(keys) = session.state.intermediate_keys.remove(base) {
                    consumed.insert(base);
                    consumed_keys += keys;
                }
            }
            // Amortize scans of the shared output map. Small releases accumulate until
            // they account for a substantial fraction of the resident keys.
            let pressure = consumed_keys > previous_keys
                && session
                    .request
                    .cfg
                    .process_memory_budget
                    .is_some_and(super::trace::process_memory_pressure);
            if pressure
                || (consumed_keys >= 64 && consumed_keys >= session.state.results.outputs.len() / 2)
            {
                let state = &mut session.state;
                let before = state.results.outputs.len();
                for (id, output) in state.results.outputs.extract_if(|id, _| {
                    id.split_once('[')
                        .is_some_and(|(base, _)| consumed.contains(base))
                        && !state.cached_node_ids.contains(id)
                }) {
                    let base = recover::base_of(&id).to_owned();
                    state.spilled_outputs.push(&base, id, output)?;
                }
                trace_point!(
                    session.started.trace,
                    "spilled {} intermediate outputs",
                    before - state.results.outputs.len()
                );
                if pressure {
                    state.spilled_outputs.flush()?;
                    if state.results.outputs.len() < state.results.outputs.capacity() / 2 {
                        state.results.outputs.shrink_to_fit();
                    }
                }
                consumed.clear();
                consumed_keys = 0;
            }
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
                settled_keys(session, &mut coord, &mut keyed);
                for (node, display) in std::mem::take(&mut batches[at].key_loads) {
                    keyed.loaded(&node, &display);
                }
                if !batches[at].recompute {
                    if let Some((base, keys)) = &batches[at].fragment {
                        if !batches[at].fragment_prepared {
                            for display in keys {
                                if unavailable_key(&session.state, base, display)
                                    || coord.output_for_display(display).is_some()
                                    || session.state.results.outputs.contains_key(display)
                                {
                                    keyed.value(base, display);
                                } else if coord.holds(display) {
                                    keyed.loaded(base, display);
                                }
                            }
                            batches[at].fragment_prepared = true;
                        }
                    } else if matches!(outcome, Advanced::Loaded | Advanced::Done) {
                        for node in &batches[at].nodes {
                            keyed.refresh(node, |dependency| {
                                key_ready(dependency, &frontier, &coord, &session.state)
                            });
                        }
                    }
                }
                if (!batches[at].recompute || matches!(outcome, Advanced::Done))
                    && !batches[at].fragment_loaded
                    && batches[at].windows.is_empty()
                    && matches!(
                        outcome,
                        Advanced::Loaded | Advanced::Window | Advanced::Done
                    )
                    && let Some((base, keys)) = &batches[at].fragment
                {
                    if batches[at].streamed_calls && batches[at].closed_groups.is_empty() {
                        for display in keys {
                            coord.omit_deferred_member(display);
                        }
                        session
                            .state
                            .results
                            .batches
                            .extend(formed_calls(&mut coord));
                    }
                    keyed.prepared(base, keys);
                    if keyed.fragment_loaded(base) {
                        frontier.loaded(base, true);
                    }
                    batches[at].fragment_loaded = true;
                }
                // A step that could not be expanded failed whole without running.
                if session.state.whole_failure && !whole_before && !prepared.keep_going {
                    stop_at_earliest(&mut stop_at, batches[at].planned);
                }
                match outcome {
                    Advanced::Domains(phase) => {
                        let batch = batches.remove(at);
                        let node = batch.nodes[0];
                        // An empty domain retains the normal no-keys report and decision path.
                        if phase
                            .streams
                            .iter()
                            .flat_map(|s| &s.steps)
                            .any(|s| s.keyed.no_keys)
                        {
                            batches.insert(
                                at,
                                Batch::new(
                                    batch.planned,
                                    batch.nodes,
                                    Work::Planned(std::borrow::Cow::Owned(phase)),
                                ),
                            );
                        } else {
                            session.state.decide_state.register_keywise_phase(&phase);
                            if let Some(incremental) = &mut session.state.incremental {
                                incremental.register_keywise_phase(&phase);
                            }
                            keyed.reserve_count_calls(
                                node,
                                &phase,
                                &mut session.state.next_call,
                                &mut coord,
                            );
                            keyed.insert(node, batch.planned, phase, &prepared.dag, |dependency| {
                                key_ready(dependency, &frontier, &coord, &session.state)
                            });
                            open.nodes.insert(node.to_owned());
                            frontier.loaded(node, false);
                        }
                    }
                    Advanced::Loaded => {
                        let batch = &batches[at];
                        if !batch.recompute && batch.fragment.is_none() {
                            open.nodes.extend(batch.open.values().cloned());
                            open.nodes.extend(batch.later.keys().cloned());
                            // Its other steps are cache hits, proven fresh or blocked: over.
                            let loaded: std::collections::HashSet<&str> = batch
                                .open
                                .values()
                                .chain(batch.later.keys())
                                .map(String::as_str)
                                .collect();
                            // Key preparation gates each reader key against actual held items,
                            // so it can start from the first window. Other readers still pass
                            // the full-domain coverage check; ordinary count cuts require a whole load.
                            let windowed = !batch.windowed.is_empty();
                            partial.extend(batch.windowed.iter().cloned());
                            for node in &batch.nodes {
                                if !loaded.contains(node) {
                                    frontier.finish(node);
                                } else {
                                    frontier.loaded(node, !windowed);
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
                        if batch.windows.is_empty() && !batch.recompute && batch.fragment.is_none()
                        {
                            for node in &batch.nodes {
                                partial.remove(*node);
                                frontier.loaded(node, false);
                            }
                        }
                        at += 1;
                    }
                    Advanced::Done => {
                        let batch = batches.remove(at);
                        if let Some((base, keys)) = batch.fragment {
                            if keyed.complete(base, keys.len()) {
                                open.nodes.remove(base);
                                frontier.finish(base);
                            }
                        } else {
                            for node in batch.nodes {
                                frontier.finish(node);
                            }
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
            settled_keys(session, &mut coord, &mut keyed);
            for node in frontier.take_finished() {
                keyed.finished(node);
            }
            let covered = |up: &str, down: &str| {
                if keyed.contains(down)
                    && barca_compile::planner::reads_settled_key(&prepared.dag, up, down)
                {
                    return true;
                }
                if !keyed.contains(up)
                    && !partial.contains(up)
                    && barca_compile::planner::reads_in_step(&prepared.dag, up, down)
                {
                    return true;
                }
                // A missing aligned key takes the upstream's whole-result fallback. It
                // cannot be supplied from a producer that is still running. Readers outside
                // indexed key preparation therefore require known domain coverage.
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
                let mut ordinary = Vec::new();
                for node in nodes {
                    if keyed.contains(node) {
                        let phase = frontier.steps(planned, &[node]).into_owned();
                        if phase
                            .streams
                            .iter()
                            .flat_map(|s| &s.steps)
                            .any(|s| !s.pending_partitions.is_empty())
                        {
                            let mut batch = Batch::new(
                                planned,
                                vec![node],
                                Work::ExpandDomains(std::borrow::Cow::Owned(phase)),
                            );
                            batch.track_nodes = Some(keyed.watched());
                            batches.push(batch);
                            continue;
                        }
                        session.state.decide_state.register_keywise_phase(&phase);
                        if let Some(incremental) = &mut session.state.incremental {
                            incremental.register_keywise_phase(&phase);
                        }
                        keyed.reserve_count_calls(
                            node,
                            &phase,
                            &mut session.state.next_call,
                            &mut coord,
                        );
                        keyed.insert(node, planned, phase, &prepared.dag, |dependency| {
                            key_ready(dependency, &frontier, &coord, &session.state)
                        });
                        open.nodes.insert(node.to_owned());
                        // Its complete domain is known, but only a subset is prepared. Other
                        // keywise readers gate themselves; whole readers retain coverage checks.
                        frontier.loaded(node, false);
                    } else {
                        ordinary.push(node);
                    }
                }
                if !ordinary.is_empty() {
                    let work = Work::Planned(frontier.steps(planned, &ordinary));
                    let mut batch = Batch::new(planned, ordinary, work);
                    batch.track_nodes = Some(keyed.watched());
                    batches.push(batch);
                }
            }
            for fragment in keyed.take_ready() {
                if let Some((group, members)) = fragment.count_members {
                    coord.append_deferred_members(group, members);
                }
                trace_point!(
                    session.started.trace,
                    "key_preparation {} keys",
                    fragment.keys.len()
                );
                progressed = true;
                let mut batch = Batch::new(
                    fragment.planned,
                    vec![fragment.base],
                    Work::Planned(std::borrow::Cow::Owned(fragment.phase)),
                );
                batch.streamed_calls = keyed.has_calls(fragment.base);
                batch.strict_validation = fragment.strict_validation;
                batch.closed_groups = fragment.closed_groups;
                batch.fragment = Some((fragment.base, fragment.keys));
                batch.track_nodes = Some(keyed.watched());
                batches.push(batch);
            }
            // Every step is over: check the output the command returns.
            if !progressed
                && batches.is_empty()
                && !returned
                && stop_at.is_none()
                && frontier.all_started()
                && keyed.is_empty()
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
        trace_point!(
            session.started.trace,
            "worker wait with {} held items",
            coord.held_items()
        );
        run_pool(session, &mut coord, true).await;
        trace_point!(session.started.trace, "run_until_closed_done");
        settled_keys(session, &mut coord, &mut keyed);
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
    // A cancelled run of a server leaves its workers on the steps another run is waiting
    // for until those end (#654); what they finish is collected below. A run on its own
    // returns from this at once.
    if session.started.cancel.is_cancelled() && session.pool.is_some() {
        run_pool(session, &mut coord, true).await;
    }
    // Keys were registered for preparation and the loop ended without handing them over,
    // with nothing that stops a run: reporting success would leave them unrun in silence
    // (#1342).
    if !keyed.is_empty()
        && stop_at.is_none()
        && session.state.phase_error.is_none()
        && session.state.step_failure.is_none()
        && !session.started.cancel.is_cancelled()
    {
        session.state.phase_error = Some(format!(
            "internal error: the keys of {} were never prepared to run; this is a bug in \
             barca, please report it",
            keyed.unprepared().join(", ")
        ));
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
