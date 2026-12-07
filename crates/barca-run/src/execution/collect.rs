//! Reading the nodes that are over: their outputs, the attempts of their batched calls, their
//! failures and skips (`collect_items`), as each one ends (`collect_closed`).

use super::*;

/// Steps another run of the server finished while this run waited for them (#654): cache
/// hits here. The owner recorded them; this run records no row and uploads nothing. A step
/// is told when its node is read (its path is available); until then it waits in
/// `from_others`.
fn computed_by_other_runs(
    session: &mut RunSession<'_, '_>,
    completed_paths: &HashMap<String, &str>,
) {
    let (read, waiting): (Vec<String>, Vec<String>) =
        std::mem::take(&mut session.state.from_others)
            .into_iter()
            .partition(|id| completed_paths.contains_key(id));
    session.state.from_others = waiting;
    for node_id in read {
        session.state.steps_executed = session.state.steps_executed.saturating_sub(1);
        // Not executed here: no attempts of this run's.
        session.state.results.attempts.remove(&node_id);
        barca_decide::cache::computed_by_another_run(
            &mut session.state.results.reports,
            &node_id,
            completed_paths.get(&node_id).copied(),
        );
        if session.request.agent_mode {
            barca_model::run_line!(
                Agent,
                "{}",
                cached_step_line(&session.prepared.dag, &node_id)
            );
        }
        session.state.cached_node_ids.insert(node_id);
    }
}
/// Read the outputs of `items`: the items of the nodes that are over.
fn collect_outputs<'a>(
    session: &mut RunSession<'_, '_>,
    coord: &'a barca_engine::coordinator::Coordinator,
    items: &[barca_engine::coordinator::ItemId],
    source_observations: &mut HashMap<String, &'a serde_json::Value>,
) {
    fold_observations(session, coord, items);
    let mut completed_paths = HashMap::new();
    if let Some(pool) = session.pool.as_mut() {
        session
            .state
            .from_others
            .extend(pool.take_from_other_runs());
    }
    let others: std::collections::HashSet<&str> = session
        .state
        .from_others
        .iter()
        .map(String::as_str)
        .collect();
    // A step whose `cached` line is held back keeps its attempts (`finish_queue`).
    if session.state.results.watched.len() != session.state.held_cached_lines.len() {
        session.state.results.watched = session.state.held_cached_lines.iter().cloned().collect();
    }
    for &item_id in items {
        let Some(artifact) = coord.output(item_id) else {
            continue;
        };
        let item = coord.item(item_id);
        let node_id = item.step_id.display();
        let planned = session
            .state
            .decide_state
            .run_hashes()
            .contains_key(&node_id);
        let oref = session.state.results.record_output(
            &item.step_id,
            &node_id,
            artifact,
            item.attempts,
            planned,
            !others.contains(node_id.as_str()),
        );
        if let Some(observation) = &artifact.source_observation {
            source_observations.insert(node_id.clone(), observation);
        }
        if others.contains(node_id.as_str()) {
            completed_paths.insert(node_id.clone(), artifact.path.as_str());
        }
        if planned {
            session.state.results.outputs.insert(node_id, oref);
        }
    }
    computed_by_other_runs(session, &completed_paths);
}
/// Publish settled folded values for cache decisions without recording an item twice.
pub(super) fn fold_observations(
    session: &mut RunSession<'_, '_>,
    coord: &barca_engine::coordinator::Coordinator,
    items: &[barca_engine::coordinator::ItemId],
) {
    for &item_id in items {
        let Some(artifact) = coord.output(item_id) else {
            continue;
        };
        let item = coord.item(item_id);
        let Some(hash) = artifact.content_hash.as_deref() else {
            continue;
        };
        if !barca_decide::cache::folds_output(&session.prepared.dag, item.step_id.base_id()) {
            continue;
        }
        let node_id = item.step_id.display();
        let state = &mut session.state.decide_state;
        if state.run_hashes().contains_key(&node_id) {
            let revision = barca_engine::observation::revision(
                artifact.sensor_changed,
                hash,
                state.sensor_outputs.get(&node_id).map(String::as_str),
                &session.started.run_id,
                &node_id,
            );
            state.sensor_outputs.insert(node_id, revision);
        }
    }
}

/// Read the failures and skips of `items`. True when a step among them failed whole.
async fn collect_failures(
    session: &mut RunSession<'_, '_>,
    coord: &barca_engine::coordinator::Coordinator,
    items: &[barca_engine::coordinator::ItemId],
) -> bool {
    // Collect failures — parallel branch failures (group members) are
    // contained within the group and surfaced as ParallelError to the parent,
    // so they should NOT abort the entire phase.
    //
    // A Ctrl-C in a terminal reaches the workers as well as this process, and a worker
    // may report its step's KeyboardInterrupt before the cancellation is seen here. That
    // step was interrupted, not failed: it gets no `failed` line and no failed row. When
    // such a report came first, give this process's own signal a moment to arrive.
    let interrupted = |message: &str| message.starts_with("KeyboardInterrupt");
    let failed_items: Vec<(barca_engine::coordinator::ItemId, &str)> = items
        .iter()
        .filter_map(|&id| coord.failure(id).map(|message| (id, message)))
        .collect();
    if !session.started.cancel.is_cancelled() && failed_items.iter().any(|(_, m)| interrupted(m)) {
        let grace = std::time::Duration::from_millis(250);
        let _ = tokio::time::timeout(grace, session.started.cancel.cancelled()).await;
    }
    let remaining = barca_model::run_explain::WORKER_FAILURE_LIMIT
        .saturating_sub(session.state.results.worker_failures.len());
    for (id, first_error) in items
        .iter()
        .filter_map(|id| Some((id, coord.worker_failures().get(id)?)))
        .take(remaining)
    {
        let retry_error = coord
            .failure(*id)
            .map(barca_model::run_explain::bounded_worker_error);
        session
            .state
            .results
            .worker_failures
            .push(barca_model::run_explain::WorkerFailure {
                node_id: coord.item(*id).step_id.display(),
                first_error: first_error.clone(),
                retry_error,
                recovered: coord.output(*id).is_some(),
            });
    }
    session
        .state
        .results
        .worker_failures
        .sort_by(|a, b| a.node_id.cmp(&b.node_id));
    let cancelled = session.started.cancel.is_cancelled();
    let mut first_non_group_failure: Option<(String, String)> = None;
    let mut first_failure_phase = None;
    let mut whole = false;
    for (item_id, error_msg) in failed_items {
        let item = coord.item(item_id);
        if item.group.is_some() {
            // Parallel branch failure — handled by the group/parent, not a phase error.
            continue;
        }
        if cancelled && interrupted(error_msg) {
            continue;
        }
        let node_id = item.step_id.display();
        session
            .state
            .results
            .note_attempts(&item.step_id, item.attempts);
        session
            .state
            .results
            .attempts
            .insert(node_id.clone(), item.attempts);
        if error_msg.starts_with(BLOCKED_ARTIFACT_PATH) {
            // The step ran; its result could not be written because barca's artifact
            // directory is in a state barca cannot repair. Infrastructure (exit 3), not a
            // failed step: there is nothing in the step to fix.
            let why = error_msg
                .strip_prefix(BLOCKED_ARTIFACT_PATH)
                .map_or(error_msg, |m| m.trim_start_matches([':', ' ']));
            session.state.transfer_error.get_or_insert(format!(
                "the result of {node_id} could not be written: {why}"
            ));
            session
                .state
                .failed_bases
                .insert(item.step_id.base_id().to_string());
            session.state.whole_failure = true;
            whole = true;
            continue;
        }
        if session.request.agent_mode {
            barca_model::run_line!(
                Agent,
                "{}{}",
                failed_step_line(&node_id, error_msg),
                if item.attempts > 1 {
                    format!(" attempts={}", item.attempts)
                } else {
                    String::new()
                }
            );
        }
        let phase = coord.failure_phase(item_id);
        if first_non_group_failure.is_none() {
            first_non_group_failure = Some((node_id.clone(), error_msg.to_string()));
            first_failure_phase = phase;
        }
        session
            .state
            .failed_bases
            .insert(item.step_id.base_id().to_string());
        if item.step_id.partition.is_empty() {
            session.state.whole_failure = true;
            whole = true;
        } else {
            session
                .state
                .failed_keys
                .entry(item.step_id.base_id().to_string())
                .or_default()
                .insert(item.step_id.partition.suffix());
        }
        let failure = session.state.results.record_failure(
            node_id,
            "WorkerError",
            error_msg.to_string(),
            item.attempts,
            coord.failure_clock(item_id),
            phase,
        );
        // The failed step's trace goes out now, not at the end of the run.
        if let Some(datadog) = &session.datadog {
            datadog.step_failed(failure);
        }
    }

    // Steps the coordinator skipped because an input loaded with them failed.
    // They never executed, so they do not count in `steps_executed`. A skipped key is
    // reported on its own (#764); its node is skipped only when none of its keys ran.
    let ran: std::collections::HashSet<&str> = items
        .iter()
        .filter(|id| coord.output(**id).is_some())
        .map(|id| coord.item(*id).step_id.base_id())
        .collect();
    // A node is read once for each window it was loaded in (`window`): a key of it that ran
    // in any of them makes it a node that ran, whichever window is read first.
    for base in &ran {
        if session.state.ran_bases.insert(base.to_string())
            && session.state.key_skipped_bases.remove(*base)
        {
            session.state.skipped_bases.remove(*base);
        }
    }
    let mut keyed: std::collections::HashSet<String> = std::collections::HashSet::new();
    for &item_id in items.iter().filter(|id| coord.was_skipped(**id)) {
        let item = coord.item(item_id);
        if item.group.is_some() {
            continue;
        }
        if let Some((reason, elapsed)) = coord.explicit_skips().get(&item_id) {
            session
                .state
                .results
                .note_attempts(&item.step_id, item.attempts);
            session
                .state
                .results
                .task_skips
                .push(barca_model::step_result::TaskSkip {
                    node_id: item.step_id.display(),
                    reason: reason.clone(),
                    elapsed_seconds: *elapsed,
                    attempts: item.attempts,
                });
        } else {
            session.state.steps_executed = session.state.steps_executed.saturating_sub(1);
        }
        let base = item.step_id.base_id().to_string();
        if item.step_id.partition.is_empty() {
            session.state.skipped_bases.insert(base);
            continue;
        }
        let key = item.step_id.partition.suffix();
        let cause = blocked::cause(&failures(session), &base, &key);
        let report = blocked::report(&session.prepared.dag, &base, &cause);
        // Its node's report counted the key among its keys and among those that run: it was
        // decided before the input's key failed (they were loaded together, or the node
        // beside its input). A key whose input's failure was known when the node was
        // prepared is in neither count, so one found out later is taken out of both.
        if let Some(counted) = session
            .state
            .results
            .reports
            .iter_mut()
            .filter(|r| r.id == base)
            .filter_map(|r| r.partitions.as_mut())
            .filter(|p| p.will_run > 0)
            .max_by_key(|p| p.will_run_keys.contains(&key))
        {
            counted.will_run -= 1;
            counted.total = counted.total.saturating_sub(1);
            counted.will_run_keys.retain(|k| *k != key);
        }
        session.state.results.reports.push(report);
        session
            .state
            .blocked_keys
            .entry(base.clone())
            .or_default()
            .insert(key);
        keyed.insert(base);
    }
    for base in keyed {
        if !session.state.ran_bases.contains(&base)
            && !session.state.failed_bases.contains(&base)
            && session.state.skipped_bases.insert(base.clone())
        {
            session.state.key_skipped_bases.insert(base);
        }
    }

    // Remember the step failure the run reports (it does not overwrite an infrastructure
    // error).
    if let Some((node, message)) = first_non_group_failure {
        session
            .state
            .note_step_failure(node, message, first_failure_phase);
    }
    whole
}
/// Everything the run keeps of `items`, which are over: their outputs, the attempts of their
/// batched calls, their failures and skips. True when a step among them failed whole.
pub(super) async fn collect_items(
    session: &mut RunSession<'_, '_>,
    coord: &barca_engine::coordinator::Coordinator,
    items: &[barca_engine::coordinator::ItemId],
    bases: &[&str],
) -> Result<bool, BarcaError> {
    let mut source_observations = HashMap::new();
    collect_outputs(session, coord, items, &mut source_observations);
    let estimates = session
        .cost_model
        .take_finished(items.iter().map(|id| coord.item(*id).step_id.display()));
    session
        .recorder
        .as_ref()
        .expect("recorder started")
        .estimates(estimates);
    for attempt in &coord.call_attempts()[session.state.call_attempts_read..] {
        session.state.results.record_call_attempt(attempt);
        if let Some(line) = attempt.line() {
            session.state.logs_buffer.push_note(line);
        }
    }
    session.state.call_attempts_read = coord.call_attempts().len();
    record_cached_progress(session).await?;
    let whole = collect_failures(session, coord, items).await;
    if let Some(incremental) = &mut session.state.incremental {
        incremental.observe_nodes(
            &session.prepared.dag,
            bases.iter().copied(),
            &session.state.results.outputs,
            session.state.decide_state.run_hashes(),
            &session.state.decide_state.sensor_outputs,
            &source_observations,
        );
    }
    Ok(whole)
}

/// Partitioned leaves have no execution reader. Batch their output references across
/// scheduler fragments so even a sequence of single-key completions can release memory.
#[derive(Default)]
pub(super) struct LeafOutputs {
    pending: Vec<(String, String, OutputRef)>,
    scratch: Option<barca_store::run_outputs::RunOutputs>,
    bases: std::collections::HashSet<String>,
}

impl LeafOutputs {
    fn push(&mut self, base: &str, id: String, output: OutputRef) -> Result<(), BarcaError> {
        self.pending.push((base.to_owned(), id, output));
        if self.pending.len() < 64 {
            return Ok(());
        }
        let scratch = match &mut self.scratch {
            Some(scratch) => scratch,
            slot => slot.insert(barca_store::run_outputs::RunOutputs::new()?),
        };
        scratch.record(
            self.pending
                .iter()
                .map(|(base, id, output)| (base.as_str(), id.as_str(), output)),
        )?;
        for (base, _, _) in self.pending.drain(..) {
            self.bases.insert(base);
        }
        Ok(())
    }

    pub(super) fn restore(
        &mut self,
        outputs: &mut HashMap<String, OutputRef>,
    ) -> Result<(), BarcaError> {
        // Prefer the latest value if a step completed again after an earlier spill.
        for (_, id, output) in self.pending.drain(..).rev() {
            outputs.entry(id).or_insert(output);
        }
        if let Some(scratch) = self.scratch.take() {
            for base in self.bases.drain() {
                scratch.visit(&base, |id, output| {
                    outputs.entry(id.to_owned()).or_insert(output);
                    Ok(())
                })?;
            }
        }
        Ok(())
    }
}

/// Read the nodes that are over, in dependency order, and tell the frontier. Returns the
/// planned phase of the earliest batch in which a step failed whole. `open` has the nodes
/// loaded and not read yet (`drive_phases` keeps it): a node read here leaves it.
///
/// This runs once for every node that ends, so nothing in it may walk the nodes still open:
/// a run of 50,000 unpartitioned steps has that many open at once (#1237). What it does look
/// at is counted in `open.work`.
pub(super) async fn collect_closed(
    session: &mut RunSession<'_, '_>,
    coord: &mut barca_engine::coordinator::Coordinator,
    batches: &mut [Batch<'_>],
    frontier: &mut frontier::Frontier<'_>,
    held: &mut Vec<barca_engine::coordinator::Tag>,
    open: &mut OpenNodes,
) -> Result<Option<usize>, BarcaError> {
    // A worker's KeyboardInterrupt can be reported before this process sees its own signal
    // (`collect_failures`). Such a node is read when the run is cancelled or nothing else is
    // running, as it was at the end of its phase: reading it now would record a failure.
    let wait_for_cancel = !session.started.cancel.is_cancelled() && coord.has_open();
    // The calls cut since the last node was read: a key's batch is recorded with its output.
    session.state.results.batches.extend(formed_calls(coord));
    let mut closed: Vec<(usize, barca_engine::coordinator::Tag, usize, String)> =
        std::mem::take(held)
            .into_iter()
            .chain(coord.take_closed())
            .filter(|&tag| {
                let hold = wait_for_cancel
                    && coord.items_of(tag).iter().any(|&id| {
                        coord
                            .failure(id)
                            .is_some_and(|m| m.starts_with("KeyboardInterrupt"))
                    });
                if hold {
                    held.push(tag);
                }
                !hold
            })
            .filter_map(|tag| {
                let at = batches.iter().position(|b| b.open.contains_key(&tag))?;
                open.work += at as u64 + 1;
                let base = batches[at].open[&tag].clone();
                Some((frontier.order_of(&base), tag, at, base))
            })
            .collect();
    closed.sort();
    if closed.is_empty()
        && held.is_empty()
        && !coord.has_open()
        && session.state.phase_error.is_none()
    {
        // Nothing is running and nothing was read: waiting again would wait for ever.
        session.state.phase_error =
            Some("the coordinator has no step left, but the run still waits for some".into());
    }
    let mut failed_in = None;
    let dag = &session.prepared.dag;
    for (_, tag, at, base) in closed {
        // A node is read after the nodes it reads: a key skipped because its input's key
        // failed names that failure, which is recorded when the input is read. A reader
        // loaded beside its input can be over before it (its keys are a part of the input's).
        let upstream = dag.upstream(&base);
        open.work += upstream.len() as u64;
        // A node loaded in windows stays open until its last window is read; what reads it
        // in one window waits for that window's steps of it only (#655). A window loaded
        // after the one that reads another dispatch's steps reads what is recorded of them.
        let apart = batches[at].reads_recorded(tag);
        // A prepared key reads exact-key inputs whose data edges have already settled.
        // Successful/failed computations can be recorded without unrelated upstream keys.
        // A skipped item still waits for its input's failure to be read first.
        let exact_keys = batches[at].fragment.is_some()
            && coord.items_of(tag).iter().all(|&id| !coord.was_skipped(id));
        let unread = upstream.into_iter().any(|up| {
            open.nodes.contains(up)
                && !exact_keys
                && !batches[at].read_in_window(tag, up)
                && !(apart && !batches[at].nodes.contains(&up))
        });
        if unread {
            held.push(tag);
            continue;
        }
        let items = coord.items_of(tag).to_vec();
        session.state.failure_rank = batches[at].planned;
        if collect_items(session, coord, &items, &[base.as_str()]).await? {
            failed_in =
                Some(failed_in.map_or(batches[at].planned, |p: usize| p.min(batches[at].planned)));
        }
        if dag
            .get_node(&base)
            .is_some_and(|node| !node.decl.partitions.is_empty())
            && dag.downstream(&base).is_empty()
        {
            for item in &items {
                let step = &coord.item(*item).step_id;
                if step.base_id() == base && !step.partition.is_empty() {
                    let id = step.display();
                    if let Some(output) = session.state.results.outputs.remove(&id) {
                        session.state.leaf_outputs.push(&base, id, output)?;
                    }
                }
            }
        }
        open.read += 1;
        let batch = &mut batches[at];
        let (release, over) = batch.read(tag, &base);
        if !batch.recompute && batch.fragment.is_none() && over {
            open.nodes.remove(&base);
            frontier.finish(&base);
        }
        if let Some(tags) = release {
            coord.release(&tags);
        }
    }
    Ok(failed_in)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaf_results_restore_the_latest_completion_across_spill_boundaries() {
        let base = "p.py:leaf";
        let id = |key| format!("{base}[k={key}]");
        let output = |path: String| OutputRef {
            path,
            format: "json".into(),
            size_bytes: 1,
            elapsed_seconds: None,
            content_hash: Some("digest".into()),
        };
        let mut leaves = LeafOutputs::default();
        for key in 0..128 {
            leaves.push(base, id(key), output(key.to_string())).unwrap();
        }
        assert!(leaves.pending.is_empty());
        for path in ["retry1", "retry2"] {
            leaves.push(base, id(5), output(path.into())).unwrap();
        }
        let mut completed = HashMap::from([(id(7), output("latest".into()))]);
        leaves.restore(&mut completed).unwrap();
        assert_eq!(completed.len(), 128);
        assert_eq!(completed[&id(5)].path, "retry2");
        assert_eq!(completed[&id(7)].path, "latest");
        assert_eq!(completed[&id(127)].content_hash.as_deref(), Some("digest"));
        assert!(leaves.scratch.is_none());
    }
}
