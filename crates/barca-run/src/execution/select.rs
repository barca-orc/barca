//! Selecting a phase's work: seeding fresh inputs and targets from recorded proofs, expanding
//! partition keys and deciding each key, narrowing blocked keys and recovering the inputs a
//! phase needs.

use super::*;

pub(super) enum Selected {
    Run(Phase, bool),
    Domains(Phase),
}

pub(super) async fn select_work<'p>(
    session: &mut RunSession<'_, '_>,
    work: Work<'p>,
    queue: &mut VecDeque<Work<'p>>,
    requested: &std::collections::HashSet<String>,
    phase_idx: usize,
) -> Result<Option<Selected>, BarcaError> {
    let target_ids: Vec<&str> = session
        .prepared
        .targets
        .iter()
        .map(|(_, id)| id.as_str())
        .collect();
    // The steps to dispatch next, and whether they are cached steps being computed again.
    let selected = match work {
        Work::Ready(phase) => (phase, false),
        Work::Recompute(mut ids) => {
            // One of them may have been computed again since this was queued.
            ids.retain(|id| session.state.cached_node_ids.contains(id));
            if let Some(id) = ids.iter().find(|id| {
                session
                    .state
                    .decide_state
                    .pinned
                    .get(*id)
                    .is_some_and(|pin| pin.user.is_some())
            }) {
                return Err(BarcaError::Usage(barca_decide::freshness::pin_lost(id)));
            }
            if !ids.is_empty() {
                // Recovery can reopen a previously finished reader and reuse its inputs.
                session
                    .state
                    .spilled_outputs
                    .restore(&mut session.state.results.outputs)?;
            }
            match session.state.cached_steps.phase_for(&ids) {
                Some(phase) => (phase, true),
                None => return Ok(None),
            }
        }
        Work::Returned => {
            // A fully executed local target has no file to recover and no cached keys to seed.
            // Its leaves can stay on disk while the coordinator and workers shut down.
            if session.store.is_none()
                && session.state.cached_node_ids.is_empty()
                && !session
                    .state
                    .incremental
                    .as_ref()
                    .is_some_and(|inc| requested.iter().any(|base| inc.can_seed_base(base)))
            {
                return Ok(None);
            }
            session
                .state
                .spilled_outputs
                .restore(&mut session.state.results.outputs)?;
            seed_fresh_targets(session, requested).await?;
            // A tick returns its targets to nobody (#1129): a target with a recorded result
            // is up to date, and its artifact is needed only by a step that reads it, which
            // the phase that runs that step checks. Nothing is fetched or computed again here.
            if session.request.rules.tick.is_some() {
                return Ok(None);
            }
            // With no store, this pass can only requeue cached steps. On a cold run
            // every returned artifact was just written by a worker.
            if session.store.is_none() && session.state.cached_node_ids.is_empty() {
                return Ok(None);
            }
            // The output this command hands back is read by whoever ran it: what it
            // prints is made local, and every part of it must be on disk or in the store.
            // returned_paths includes every selected partition output, including the first.
            // Only unpartitioned targets need their separate outcome checked here.
            let unpartitioned: Vec<_> = session
                .prepared
                .targets
                .iter()
                .filter(|(_, id)| {
                    session
                        .prepared
                        .dag
                        .get_node(id)
                        .is_none_or(|node| node.decl.partitions.is_empty())
                })
                .cloned()
                .collect();
            let singles: Vec<OutputRef> = final_output_of(
                &session.prepared.exec_plan,
                &target_ids,
                session.prepared.keep_going,
                &session.state.results.outputs,
            )
            .into_iter()
            .chain(
                target_outcomes(
                    &session.prepared.dag,
                    &unpartitioned,
                    &session.state.results.outputs,
                    &session.state.results.failures,
                    session.request.partition.as_ref(),
                    &session.state.cached_node_ids,
                )
                .into_iter()
                .filter_map(|(_, outcome)| outcome.final_output),
            )
            .collect();
            // A partitioned target's keys are looked at once each, where they are recorded:
            // 400,000 of them were copied three times over to be checked (#655).
            let mut returned: Vec<&str> = returned_paths(
                &session.prepared.dag,
                &session.prepared.exec_plan,
                &session.prepared.targets,
                session.prepared.keep_going,
                &session.state.results.outputs,
                session.request.partition.as_ref(),
            );
            returned.extend(singles.iter().map(|o| o.path.as_str()));
            returned.sort_unstable();
            returned.dedup();
            let mut check: Vec<&str> = session
                .state
                .cached_node_ids
                .iter()
                .filter(|id| requested.contains(recover::base_of(id)))
                .filter_map(|id| session.state.results.outputs.get(id))
                .map(|o| o.path.as_str())
                .chain(returned.iter().copied())
                .collect();
            check.sort_unstable();
            check.dedup();
            let lost = recover::lost(
                &mut session.store,
                &check,
                &returned,
                session.pb.as_ref(),
                &session.state.results.outputs,
                &session.state.cached_node_ids,
                &mut session.state.cached_steps,
            )
            .await;
            match lost {
                Ok(lost) if lost.is_empty() => {}
                Ok(lost) => {
                    queue.push_front(Work::Returned);
                    queue.push_front(Work::Recompute(
                        session.state.cached_steps.first_layer(&lost),
                    ));
                }
                Err(e) => {
                    session.state.transfer_error = Some(e);
                    return Ok(None);
                }
            }
            return Ok(None);
        }
        Work::Planned(phase) => {
            return expand_and_decide(session, phase, phase_idx, queue, false).await;
        }
        Work::ExpandDomains(phase) => {
            return expand_and_decide(session, phase, phase_idx, queue, true).await;
        }
        Work::Republish(ids) => {
            republish::republish_sinks(session, ids, queue).await?;
            return Ok(None);
        }
    };

    seed_fresh_inputs(session, &selected.0).await?;
    Ok(Some(Selected::Run(selected.0, selected.1)))
}

pub(super) async fn seed_fresh_inputs(
    session: &mut RunSession<'_, '_>,
    phase: &Phase,
) -> Result<(), BarcaError> {
    let Some(incremental) = &mut session.state.incremental else {
        return Ok(());
    };
    let dag = &session.prepared.dag;
    let mut needed = Vec::new();
    let mut whole_inputs = std::collections::HashSet::new();
    let mut domains = HashMap::new();
    for step in phase.streams.iter().flat_map(|s| &s.steps) {
        for up in step
            .inputs
            .values()
            .map(String::as_str)
            .chain(dag.partition_sources(step.step_id.base_id()))
        {
            if !incremental.can_seed_base(up) {
                continue;
            }
            if dag
                .get_node(up)
                .is_some_and(|n| n.decl.partitions.is_empty())
            {
                if whole_inputs.insert(up) {
                    needed.push((up.to_owned(), None));
                }
            } else if dag
                .get_node(step.step_id.base_id())
                .is_some_and(|n| n.resolved_collected.values().any(|id| id == up))
            {
                if whole_inputs.insert(up)
                    && let Some(all) = incremental.target_keys(dag, up)
                {
                    needed.extend(all.into_iter().map(|key| (up.to_owned(), Some(key))));
                }
            } else if let Some((dim, keys)) = incremental.filters.get(step.step_id.base_id())
                && step.partition_keys.is_empty()
            {
                needed.extend(keys.iter().map(|v| {
                    (
                        up.to_owned(),
                        Some(barca_model::PartitionKey::single(dim.clone(), v.clone())),
                    )
                }));
            } else if reads_whole(dag, incremental, step, up, &mut domains) {
                // A key `up` does not have reads its whole result, like a `collect()`
                // (#1386): every key of `up` is read, not only those this step also has.
                if whole_inputs.insert(up)
                    && let Some(Some((all, _))) = domains.get(up)
                {
                    needed.extend(all.iter().cloned().map(|key| (up.to_owned(), Some(key))));
                }
            } else {
                needed.extend(
                    step.partition_keys
                        .iter()
                        .cloned()
                        .map(|key| (up.to_owned(), Some(key))),
                );
            }
        }
    }
    incremental
        .seed(
            dag,
            session.request.cfg,
            needed,
            &mut session.state.decide_state,
            &mut session.state.results.outputs,
            &mut session.state.cached_node_ids,
            &mut session.state.cached_steps,
            session.state.pin.as_ref(),
            &mut session.store,
        )
        .await
}

/// The keys of a fresh partitioned node, with their display suffixes (`k=a`).
type Domain = (
    Vec<barca_model::PartitionKey>,
    std::collections::HashSet<String>,
);

/// Whether a key of `step` reads the whole result of the fresh partitioned node `up`: it is a
/// key `up` does not have, so there is no output of its own key to read (`dispatch::
/// provided_from` hands it every key's). Nodes declared with the same keys, or `step`'s node
/// taking its keys from `up`, are aligned key for key and are not enumerated. `domains` keeps
/// the keys of each upstream looked at, for the steps of one phase.
fn reads_whole<'d>(
    dag: &'d barca_model::dag::Dag,
    incremental: &crate::incremental::Incremental,
    step: &barca_compile::planner::StreamStep,
    up: &'d str,
    domains: &mut HashMap<&'d str, Option<Domain>>,
) -> bool {
    let base = step.step_id.base_id();
    if step.partition_keys.is_empty() || crate::incremental::key_for_key(dag, base, up) {
        return false;
    }
    let domain = domains.entry(up).or_insert_with(|| {
        incremental.target_keys(dag, up).map(|keys| {
            let suffixes = keys.iter().map(|key| key.suffix()).collect();
            (keys, suffixes)
        })
    });
    domain.as_ref().is_some_and(|(_, suffixes)| {
        step.partition_keys
            .iter()
            .any(|key| !suffixes.contains(&key.suffix()))
    })
}

pub(super) async fn seed_fresh_targets(
    session: &mut RunSession<'_, '_>,
    targets: &std::collections::HashSet<String>,
) -> Result<(), BarcaError> {
    let Some(incremental) = &mut session.state.incremental else {
        return Ok(());
    };
    let dag = &session.prepared.dag;
    let mut needed = Vec::new();
    for target in targets {
        if !incremental.can_seed_base(target) {
            continue;
        }
        if dag
            .get_node(target)
            .is_some_and(|n| n.decl.partitions.is_empty())
        {
            needed.push((target.clone(), None));
        } else if incremental.count_for(target) <= barca_store::results::LISTED_KEYS
            && let Some(keys) = incremental.target_keys(dag, target)
        {
            needed.extend(keys.into_iter().map(|key| (target.clone(), Some(key))));
        }
    }
    incremental
        .seed(
            dag,
            session.request.cfg,
            needed,
            &mut session.state.decide_state,
            &mut session.state.results.outputs,
            &mut session.state.cached_node_ids,
            &mut session.state.cached_steps,
            session.state.pin.as_ref(),
            &mut session.store,
        )
        .await
}

pub(super) async fn expand_and_decide<'p>(
    session: &mut RunSession<'_, '_>,
    planned_phase: std::borrow::Cow<'p, Phase>,
    phase_idx: usize,
    queue: &mut VecDeque<Work<'p>>,
    domains_only: bool,
) -> Result<Option<Selected>, BarcaError> {
    let phase: &Phase = &planned_phase;
    // Multi-target run after a failure: drop the steps that depend on a failed
    // step before they are decided; the rest of the phase still runs.
    let unblocked_phase;
    let unavailable = unavailable_bases(session);
    let phase = if !unavailable.is_empty() {
        let mut p = phase.clone();
        let narrowed = narrow_blocked_keys(session, &mut p);
        recover::drop_blocked(
            &mut p,
            |base| {
                (!narrowed.contains(base))
                    .then(|| blocking_failure(&session.prepared.dag, base, &unavailable))
                    .flatten()
            },
            |st, up| {
                let base = st.step_id.base_id();
                session.state.results.reports.push(StepReport {
                    id: base.to_string(),
                    kind: kind_str(session.prepared.dag.get_node(base).map(|n| n.kind())),
                    status: Some(StepStatus::Skipped.to_string()),
                    reason: Some("upstream_failed".to_string()),
                    detail: Some(format!("depends on '{}', which failed", short_name(up))),
                    ..Default::default()
                });
                session.state.skipped_bases.insert(base.to_string());
            },
        );
        unblocked_phase = p;
        &unblocked_phase
    } else {
        phase
    };

    let original_phase = phase;
    // Domain registration must see every selected key. Pruning and data-input seeding
    // belong to the later fragments, once their current folded observations settle.
    let incremental_phase;
    let omitted;
    let incremental_reports;
    let phase = if let Some(incremental) = &mut session.state.incremental
        && !domains_only
    {
        let (p, reports, cached) = incremental.prune(&session.prepared.dag, phase);
        incremental_reports = reports;
        incremental_phase = p;
        omitted = cached;
        &incremental_phase
    } else {
        omitted = 0;
        incremental_reports = Vec::new();
        phase
    };
    if !domains_only {
        seed_fresh_inputs(session, phase).await?;
    }
    // Membership artifacts remain necessary even when every member is fresh.
    // Seed only these sources, without loading a fresh fan-in's collected inputs.
    let mut membership_phase = original_phase.clone();
    for step in membership_phase
        .streams
        .iter_mut()
        .flat_map(|s| &mut s.steps)
    {
        step.inputs.clear();
    }
    seed_fresh_inputs(session, &membership_phase).await?;
    // `partitions_from` sources are read from disk during expansion.
    let sources: Vec<String> =
        dispatch::partition_sources(original_phase, &session.state.results.outputs)
            .into_iter()
            .map(|o| o.path.clone())
            .collect();
    let lost = recover::lost(
        &mut session.store,
        &sources,
        &sources,
        session.pb.as_ref(),
        &session.state.results.outputs,
        &session.state.cached_node_ids,
        &mut session.state.cached_steps,
    )
    .await;
    match lost {
        Ok(lost) if lost.is_empty() => {}
        Ok(lost) => {
            let recompute = Work::Recompute(session.state.cached_steps.first_layer(&lost));
            queue.push_front(if domains_only {
                Work::ExpandDomains(planned_phase)
            } else {
                Work::Planned(planned_phase)
            });
            queue.push_front(recompute);
            return Ok(None);
        }
        Err(e) => {
            session.state.transfer_error = Some(e);
            return Ok(None);
        }
    }

    if session.request.agent_mode {
        session.state.held_cached_lines.extend(
            incremental_reports
                .iter()
                .filter(|r| r.partitions.is_none())
                .map(|r| r.id.clone()),
        );
    }
    session.state.results.reports.extend(incremental_reports);
    let expansion = dispatch::expand_pending_partitions_filtered(
        &session.prepared.dag,
        phase,
        &session.state.results.outputs,
        session.prepared.pool_size,
        &mut session.state.source_reads,
        |base, dim, source| {
            session
                .state
                .incremental
                .as_ref()
                .and_then(|i| i.expanded_source(base, source))
                .or_else(|| {
                    dispatch::selected_source(
                        &session.state.results.outputs,
                        session
                            .state
                            .narrowing
                            .as_ref()
                            .and_then(|n| n.selection.for_node(base)),
                        dim,
                        source,
                    )
                })
        },
        |base, dims| {
            if let Some(incremental) = &session.state.incremental {
                incremental.filter(base, dims);
            }
            if let Some(selection) = session
                .state
                .narrowing
                .as_ref()
                .and_then(|n| n.selection.for_node(base))
            {
                selection.prefilter(dims);
            }
            blocked::filter_dims(&session.state.blocked_keys, base, dims);
        },
    );
    // A `partitions_from` source that cannot be read for keys fails the steps reading it.
    for (base, message) in expansion.failures {
        fail_unexpanded(session, base, message);
    }
    let mut expanded_phase = expansion.phase;
    if let (Some(narrowing), Some(expanded)) =
        (session.state.narrowing.as_mut(), expanded_phase.as_mut())
    {
        narrowing.narrow_projected(expanded, &expansion.key_counts);
    }
    if !session.prepared.user_pins.is_empty() {
        let expanded = expanded_phase.get_or_insert_with(|| phase.clone());
        let targets: Vec<&str> = session
            .prepared
            .targets
            .iter()
            .map(|(_, id)| id.as_str())
            .collect();
        barca_store::pins::prune_expanded_inputs(
            &session.prepared.dag,
            expanded,
            &targets,
            &session.prepared.user_pins,
        )?;
    }
    let phase_ref = expanded_phase.as_ref().unwrap_or(phase);
    // Only a complete static declaration authorizes pruning. An upstream omission
    // (including a temporarily empty key set) must leave published data intact.
    let static_keys = |node: &barca_model::ir::DagNode| {
        node.decl
            .partitions
            .values()
            .all(|p| matches!(p, barca_model::PartitionSpec::Static { .. }))
    };
    if let Some(incremental) = &session.state.incremental {
        for base in incremental.cached.keys() {
            if let Some(node) = session.prepared.dag.get_node(base)
                && static_keys(node)
                && node.decl.sinks.iter().any(|s| s.is_dataset())
                && incremental.membership_changed(&session.prepared.dag, base)
                && let Some(keys) = incremental.target_keys(&session.prepared.dag, base)
            {
                barca_engine::dataset_sinks::collect_membership(
                    &mut session.state.dataset_keys,
                    base,
                    &node.decl.sinks,
                    keys,
                );
            }
        }
    }
    barca_engine::dataset_sinks::collect(&mut session.state.dataset_keys, phase_ref, |base| {
        !session.prepared.dag.get_node(base).is_some_and(static_keys)
            || session
                .state
                .incremental
                .as_ref()
                .is_some_and(|i| i.cached.contains_key(base))
            || session
                .state
                .narrowing
                .as_ref()
                .is_some_and(|n| n.nodes.contains_key(base))
    });

    // Dynamic partitions (`partitions_from`) are a single placeholder step
    // in the plan-time count but expand to their real per-key count here —
    // reconcile `total_steps` so the ETA math below can't underflow and
    // the printed summary reflects what actually ran.
    if expanded_phase.is_some() || omitted > 0 {
        let expanded_count = phase_step_count(phase_ref) + omitted;
        let planned_count = phase_step_count(original_phase);
        if expanded_count > planned_count {
            session.state.total_steps += expanded_count - planned_count;
            if let Some(bar) = session.pb.as_ref() {
                bar.set_length(session.state.total_steps as u64);
            }
            // Best effort: the total is progress display, never a reason to fail the run.
            let _ = db::runs::raise_steps_total(
                &session.request.cfg.db_path,
                &session.started.run_id,
                session.state.total_steps,
            )
            .await;
        }
    }

    if phase_ref.streams.is_empty() {
        trace_point!(session.started.trace, "phase{phase_idx}_cache_check_done");
        return Ok(None);
    }
    if domains_only {
        return Ok(Some(Selected::Domains(phase_ref.clone())));
    }
    seed_fresh_inputs(session, phase_ref).await?;
    let decided = decide_phase(DecidePhase {
        dag: &session.prepared.dag,
        policy: &session.request.policy,
        cfg: session.request.cfg,
        phase_ref,
        pin: session.state.pin.as_ref(),
        decide_state: &mut session.state.decide_state,
        cost_seeds: &mut session.state.cost_seeds,
        store: &mut session.store,
        step_reports: &mut session.state.results.reports,
        all_outputs: &mut session.state.results.outputs,
        cached_node_ids: &mut session.state.cached_node_ids,
        cached_steps: &mut session.state.cached_steps,
        held_cached_lines: &mut session.state.held_cached_lines,
        pb: &session.pb,
        agent_mode: session.request.agent_mode,
    })
    .await?;
    trace_point!(
        session.started.trace,
        "phase{phase_idx}_cache_check_done (plan reasons so far {:.1}ms)",
        session.state.decide_state.plan_tally.lookup.as_secs_f64() * 1000.0
    );
    record_plan_reasons(session);
    // Cache hits removed from `decided` still contribute validated references,
    // including when another step in this phase must execute.
    if let Some(incremental) = &mut session.state.incremental {
        incremental.observe(
            &session.prepared.dag,
            phase,
            &session.state.results.outputs,
            session.state.decide_state.run_hashes(),
            &session.state.decide_state.sensor_outputs,
        );
    }
    // The cache hits of steps with sinks: each sink that holds another run hash's output is
    // republished from the cached artifact, after this phase's steps have run (#662).
    let republish: Vec<String> = phase_ref
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .filter(|st| !st.sinks.is_empty())
        .flat_map(recover::output_ids)
        .filter(|id| session.state.cached_node_ids.contains(id))
        .collect();
    // Never for an evaluation: the nodes it holds are the project's, and their sinks are
    // the project's to publish (its scratch state has no record that they were).
    if !republish.is_empty() && !session.request.options.is_evaluation() {
        queue.push_front(Work::Republish(republish));
    }
    if decided.streams.is_empty() {
        return Ok(None);
    }
    Ok(Some(Selected::Run(decided, false)))
}

/// Record `base` as a failed step that never ran: its `partitions_from` source could not be read
/// for keys (`dispatch::expand_pending_partitions`).
pub(super) fn fail_unexpanded(session: &mut RunSession<'_, '_>, base: String, message: String) {
    fail_step(session, base, message, "PartitionSourceError");
}

/// Record `base` as a failed step that never ran, with `error_type`.
pub(super) fn fail_step(
    session: &mut RunSession<'_, '_>,
    base: String,
    message: String,
    error_type: &str,
) {
    if session.request.agent_mode {
        barca_model::run_line!(Agent, "{}", failed_step_line(&base, &message));
    }
    session.state.failed_bases.insert(base.clone());
    session.state.whole_failure = true;
    session
        .state
        .note_step_failure(base.clone(), message.clone(), None);
    session
        .state
        .results
        .record_failure(base, error_type, message, 1, None, None);
}

/// Explicit task skips, like failures, cannot provide an input in a later phase.
/// Other planner skips (for example a pause) retain their existing cache semantics.
fn unavailable_bases(session: &RunSession<'_, '_>) -> std::collections::HashSet<String> {
    session
        .state
        .failed_bases
        .iter()
        .cloned()
        .chain(session.state.results.task_skips.iter().map(|skip| {
            skip.node_id
                .split('[')
                .next()
                .unwrap_or(&skip.node_id)
                .to_string()
        }))
        .collect()
}

/// What this run knows about its failures so far, for `blocked`.
pub(super) fn failures<'s>(session: &'s RunSession<'_, '_>) -> blocked::Failures<'s> {
    blocked::Failures {
        dag: &session.prepared.dag,
        failed_bases: &session.state.failed_bases,
        failed_keys: &session.state.failed_keys,
        blocked_keys: &session.state.blocked_keys,
        skipped: &session.state.skipped_bases,
    }
}

/// Drop from `phase` the keys that a failed key blocks (#764): each is reported `skipped` with
/// reason `upstream_key_failed`, and the rest of its node runs. Returns the bases narrowed this
/// way; the other bases below a failure are blocked whole (`recover::drop_blocked`).
pub(super) fn narrow_blocked_keys(
    session: &mut RunSession<'_, '_>,
    phase: &mut Phase,
) -> std::collections::HashSet<String> {
    let prepared = session.prepared;
    let in_phase: std::collections::HashSet<&str> = phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .map(|st| st.step_id.base_id())
        .collect();
    // In dependency order: a key blocked in one step blocks the same key of the step below it.
    let order: Vec<String> = prepared
        .dag
        .topo_order()
        .into_iter()
        .filter(|id| in_phase.contains(id))
        .map(str::to_string)
        .collect();
    let unavailable = unavailable_bases(session);
    let mut narrowed = std::collections::HashSet::new();
    let mut dropped = std::collections::HashSet::new();
    for base in order {
        if blocking_failure(&prepared.dag, &base, &unavailable).is_none() {
            continue;
        }
        match blocked::how(&failures(session), &base, &dropped) {
            blocked::Blocked::Whole => {
                dropped.insert(base);
            }
            blocked::Blocked::Keys(keys) => {
                let set: std::collections::HashSet<String> =
                    keys.iter().map(|k| k.key.clone()).collect();
                blocked::drop_keys(phase, &base, &set);
                // A phase is prepared more than once (expanded, then made ready): each key is
                // reported the first time.
                let recorded = session.state.blocked_keys.entry(base.clone()).or_default();
                for k in keys.iter().filter(|k| !recorded.contains(&k.key)) {
                    let report = blocked::report(&prepared.dag, &base, k);
                    session.state.results.reports.push(report);
                }
                session
                    .state
                    .blocked_keys
                    .entry(base.clone())
                    .or_default()
                    .extend(set);
                narrowed.insert(base);
            }
        }
    }
    narrowed
}

pub(super) async fn recover_phase_inputs<'p>(
    session: &mut RunSession<'_, '_>,
    mut filtered_phase: Phase,
    recompute: bool,
    queue: &mut VecDeque<Work<'p>>,
    phase_idx: usize,
    running: &std::collections::HashSet<String>,
) -> Result<Option<(Phase, HashMap<String, dispatch::ProvidedInput>)>, BarcaError> {
    // A phase that waited for a recompute may since have lost an upstream to a failure
    // (several targets keep going around one): its blocked steps do not run.
    let unavailable = unavailable_bases(session);
    if !unavailable.is_empty() {
        let narrowed = narrow_blocked_keys(session, &mut filtered_phase);
        recover::drop_blocked(
            &mut filtered_phase,
            |base| {
                (!narrowed.contains(base))
                    .then(|| blocking_failure(&session.prepared.dag, base, &unavailable))
                    .flatten()
            },
            |st, _| {
                session
                    .state
                    .skipped_bases
                    .insert(st.step_id.base_id().to_string());
                if recompute {
                    // Its artifact is still missing and it cannot be computed: it is no
                    // longer an output of this run.
                    for id in recover::output_ids(st) {
                        recover::mark_recomputed(
                            &mut session.state.results.reports,
                            &id,
                            false,
                            false,
                        );
                        session.state.cached_node_ids.remove(&id);
                        session.state.results.outputs.remove(&id);
                    }
                }
            },
        );
        if filtered_phase.streams.is_empty() {
            return Ok(None);
        }
    }

    // Make this phase's inputs available: exactly the artifacts its steps were provided.
    // Cache hits recorded by other machines are fetched (less the parquet inputs every
    // reader in the phase scans lazily, which are read in place). An input that is
    // neither on disk nor in the store has its step computed again first.
    let mut provided = dispatch::build_provided_inputs_beside(
        &filtered_phase,
        &session.state.results.outputs,
        running,
    );
    let check = recover::input_paths(&provided);
    let fetch = if let Some(s) = session.store.as_ref() {
        s.read_in_place(
            &mut provided,
            &dispatch::lazily_read_inputs(&filtered_phase),
        );
        recover::input_paths(&provided)
    } else {
        Vec::new()
    };
    let lost = recover::lost(
        &mut session.store,
        &check,
        &fetch,
        session.pb.as_ref(),
        &session.state.results.outputs,
        &session.state.cached_node_ids,
        &mut session.state.cached_steps,
    )
    .await;
    trace_point!(session.started.trace, "phase{phase_idx}_inputs_local");
    let lost = match lost {
        Ok(lost) => lost,
        Err(e) => {
            if !recompute {
                // Decided to run, but never dispatched: say so (see below the loop).
                queue.push_front(Work::Ready(filtered_phase));
            }
            session.state.transfer_error = Some(e);
            return Ok(None);
        }
    };
    if !lost.is_empty() {
        queue.push_front(if recompute {
            let steps = filtered_phase.streams.iter().flat_map(|s| &s.steps);
            Work::Recompute(steps.flat_map(recover::output_ids).collect())
        } else {
            Work::Ready(filtered_phase)
        });
        queue.push_front(Work::Recompute(
            session.state.cached_steps.first_layer(&lost),
        ));
        return Ok(None);
    }

    if recompute {
        // These are no longer served from cache: they run, and are recorded, like any
        // other step of this run. A result whose file the cache size limit deleted says so.
        let ids: Vec<String> = filtered_phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .flat_map(recover::output_ids)
            .collect();
        let paths: Vec<&str> = ids
            .iter()
            .filter_map(|id| {
                session
                    .state
                    .results
                    .outputs
                    .get(id)
                    .map(|o| o.path.as_str())
            })
            .collect();
        let evicted = db::evicted_among(&session.request.cfg.db_path, &paths).await;
        let mut lost: Vec<(String, String)> = Vec::new();
        for id in ids {
            let was_evicted = session
                .state
                .results
                .outputs
                .get(&id)
                .is_some_and(|o| evicted.contains(&o.path));
            recover::mark_recomputed(&mut session.state.results.reports, &id, false, was_evicted);
            let why = if was_evicted {
                barca_model::run_explain::ReasonCategory::Evicted
            } else {
                barca_model::run_explain::ReasonCategory::ArtifactMissing
            };
            session.state.decide_state.plan_tally.add(
                barca_model::StepId::parse(&id).base_id(),
                &[(why, None)],
                1,
            );
            session.state.cached_node_ids.remove(&id);
            if let Some(oref) = session.state.results.outputs.remove(&id) {
                lost.push((id, oref.path));
            }
        }
        for line in recover::recompute_warnings(&lost, &evicted) {
            note(&session.pb, &line);
        }
        record_plan_reasons(session);
    }
    session.state.read_paths.extend(check);

    Ok(Some((filtered_phase, provided)))
}

/// Hand the run's plan reasons to the recorder when they changed (#925), so `GET /runs/{id}`
/// and `barca history RUN_ID` say why while the run goes.
fn record_plan_reasons(session: &mut RunSession<'_, '_>) {
    if let Some(json) = session.state.decide_state.plan_tally.take_changed()
        && let Some(recorder) = &session.recorder
    {
        recorder.plan_reasons(json);
    }
}

#[cfg(test)]
mod tests {
    use super::reads_whole;
    use barca_compile::planner::{Phase, ResourceConfig, StreamStep, plan_from_dag};
    use barca_model::dag::Dag;
    use std::collections::HashMap;

    const BASE: &str = "from barca import asset, partitions\n\n\
        @asset(partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})\n\
        def base(k):\n    return 1\n\n";

    fn dag_of(reader: &str) -> Dag {
        let src = format!("{BASE}{reader}\ndef detail(**kw):\n    return 1\n");
        barca_python::link::build(&barca_python::parse::extract_nodes(&src, "p.py").unwrap())
            .unwrap()
    }

    fn phases(dag: &Dag, pool_size: usize) -> Vec<Phase> {
        let config = ResourceConfig {
            pool_size,
            concurrency_groups: HashMap::new(),
        };
        plan_from_dag(dag, &config).phases
    }

    fn steps_of<'p>(phases: &'p [Phase], base: &str) -> Vec<&'p StreamStep> {
        phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .filter(|step| step.step_id.base_id() == base)
            .collect()
    }

    /// How many keys of `base` a fresh run loads for `detail`, when it reads `base` whole.
    fn whole_keys(reader: &str, pool_size: usize) -> Option<usize> {
        let dag = dag_of(reader);
        let phases = phases(&dag, pool_size);
        // A proof for every node, as after a first run.
        let all = Phase {
            reason: phases[0].reason.clone(),
            streams: phases.iter().flat_map(|p| p.streams.clone()).collect(),
        };
        let incremental = crate::incremental::tests::incremental_for(&all);
        let mut domains = HashMap::new();
        let steps = steps_of(&phases, "p.py:detail");
        assert!(!steps.is_empty());
        let whole: Vec<bool> = steps
            .iter()
            .map(|step| reads_whole(&dag, &incremental, step, "p.py:base", &mut domains))
            .collect();
        // Every chunk of the reader's keys agrees.
        assert!(whole.iter().all(|w| *w == whole[0]), "{whole:?}");
        whole[0].then(|| domains["p.py:base"].as_ref().unwrap().0.len())
    }

    /// A reader partitioned otherwise than a fresh upstream has no key of it: each of its keys
    /// reads the whole upstream, so every key of the upstream is loaded, not the reader's own
    /// keys, which the upstream does not have (#1405: nothing of it was loaded, and the reader
    /// could not be decided).
    #[test]
    fn a_reader_with_other_dimensions_loads_every_key_of_a_fresh_upstream() {
        let wider = "@asset(inputs={\"b\": base}, partitions={\"k\": partitions([\"a\", \"b\", \"c\"]), \"day\": partitions([\"d1\", \"d2\"])})";
        let other =
            "@asset(inputs={\"b\": base}, partitions={\"day\": partitions([\"d1\", \"d2\"])})";
        let alike =
            "@asset(inputs={\"b\": base}, partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})";
        for pool in [1, 2, 3, 8] {
            assert_eq!(whole_keys(wider, pool), Some(3), "pool {pool}");
            assert_eq!(whole_keys(other, pool), Some(3), "pool {pool}");
            // Declared with the same keys: read key for key, and not enumerated.
            assert_eq!(whole_keys(alike, pool), None, "pool {pool}");
        }
    }
}
