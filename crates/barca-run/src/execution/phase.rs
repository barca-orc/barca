//! One phase of a run: deciding which of its steps run (cache, refresh, blocked keys) and
//! dispatching them to the worker pool.

use super::*;

pub(super) struct DecidePhase<'a> {
    pub(super) dag: &'a Dag,
    pub(super) policy: &'a CachePolicy,
    pub(super) cfg: &'a barca_model::config::ResolvedConfig,
    pub(super) phase_ref: &'a Phase,
    pub(super) pin: Option<&'a barca_store::gc::Pin>,
    pub(super) decide_state: &'a mut DecideState,
    pub(super) cost_seeds: &'a mut Vec<(String, barca_model::node_estimate::NodeEstimate)>,
    pub(super) store: &'a mut Option<StoreSync>,
    pub(super) step_reports: &'a mut Vec<StepReport>,
    pub(super) all_outputs: &'a mut HashMap<String, OutputRef>,
    pub(super) cached_node_ids: &'a mut std::collections::HashSet<String>,
    pub(super) cached_steps: &'a mut recover::CachedSteps,
    pub(super) held_cached_lines: &'a mut Vec<String>,
    pub(super) pb: &'a Option<indicatif::ProgressBar>,
    pub(super) agent_mode: bool,
}

pub(super) async fn decide_phase(ctx: DecidePhase<'_>) -> Result<Phase, BarcaError> {
    let DecidePhase {
        dag,
        policy,
        cfg,
        phase_ref,
        pin,
        decide_state,
        cost_seeds,
        store,
        step_reports,
        all_outputs,
        cached_node_ids,
        cached_steps,
        held_cached_lines,
        pb,
        agent_mode,
    } = ctx;
    decide_state.register_phase(phase_ref);
    let mut uncached_streams: Vec<barca_compile::planner::WorkerStream> = Vec::new();

    // With a server, ask its ledger about this phase's run hashes the first lookup could not
    // know (below a sensor, or dynamic partitions), before the database is opened.
    if let Some(ledger) = barca_store::ledger::attached(cfg) {
        ledger
            .prefetch(barca_decide::cache::phase_keys(
                dag,
                phase_ref,
                decide_state,
            ))
            .await?;
    }
    // Open the DB only for this phase's cache lookups and release it before any
    // step runs, so other barca processes can use the metadata DB while Python
    // executes.
    let cache = barca_decide::cache::CacheReader::for_config(cfg).await?;

    // Decide all upstream chunks before any consumer, independently of the worker split.
    let mut uncached: Vec<Vec<barca_compile::planner::StreamStep>> =
        vec![Vec::new(); phase_ref.streams.len()];
    let mut due_costs = Vec::new();
    // The steps that run because they had no cache hit: their history says why (#925).
    let mut missed = barca_decide::plan_reasons::Missed::default();
    let mut warned_cached = std::collections::HashSet::new();
    for (stream_idx, step) in in_dependency_order(dag, phase_ref) {
        let uncached_steps = &mut uncached[stream_idx];
        if step.kind == barca_model::NodeKind::Sensor {
            let id = step.step_id.display();
            if let Some((revision, output)) = cache.previous_observation(&id).await? {
                let output = barca_decide::cache::accept_cache_hit(store, &id, output);
                decide_state.sensor_outputs.insert(id.clone(), revision);
                // On a server, a run someone asked for reads the observation the scheduler
                // made since a tick that polls this sensor was last due (#1160). A refresh
                // polls, and so does a run when a tick is late, was skipped or failed.
                if matches!(policy, CachePolicy::CacheAware)
                    && step.partition_keys.is_empty()
                    && let Some(due) = decide_state.polled_due.get(step.step_id.base_id())
                    && cache
                        .last_observed_at(&id)
                        .await?
                        .and_then(|at| {
                            // To the second; newer rows carry a fraction after it.
                            let seconds = at.get(..19).unwrap_or(&at);
                            chrono::NaiveDateTime::parse_from_str(seconds, "%Y-%m-%d %H:%M:%S").ok()
                        })
                        .is_some_and(|at| at.and_utc().timestamp() >= due.timestamp())
                {
                    decide_state.read_sensors.insert(id.clone(), output.clone());
                }
                decide_state.sensor_previous.insert(id, output);
            }
        }
        let (mut step, decision) =
            decide_step(dag, policy, Some(&cache), decide_state, step).await?;
        if let Some(pin) = pin {
            // A held step can read a different version than its computed hash.
            pin.run_hashes(
                step.run_hashes
                    .keys()
                    .filter_map(|id| decide_state.run_hashes().get(id)),
            );
        }
        // With a store: where this machine packed its copies of the cached results
        // (`[cache] pack_small`), read for the rows this step was decided on.
        if let Some(s) = store.as_mut() {
            match &decision {
                Decision::Cached { oref, .. } => {
                    s.prepare_packed(cache.conn(), std::iter::once(oref.path.as_str()))
                        .await;
                }
                Decision::Partitioned { cached, .. } => {
                    s.prepare_packed(cache.conn(), cached.iter().map(|(_, o)| o.path.as_str()))
                        .await;
                }
                Decision::Run(_) => {}
            }
        }
        let decision = localize_decision(decision, &step, store);
        step_reports.push(report_for(dag, &step, &decision, false));
        let display_id = step.step_id.display();
        match &decision {
            Decision::Run(reason) => {
                let base = step.step_id.base_id();
                let steps = step.partition_keys.len().max(1) as u64;
                match barca_decide::plan_reasons::of_run_reason(base, reason) {
                    Some(why) => decide_state.plan_tally.add(base, &[why], steps),
                    None if step.partition_keys.is_empty() => missed.steps.push(display_id.clone()),
                    None => missed.keys.push((
                        base.to_string(),
                        step.partition_keys
                            .iter()
                            .map(|k| k.display_id(&step.step_id.base))
                            .collect(),
                        false,
                    )),
                }
            }
            Decision::Partitioned {
                cached,
                missing,
                refresh,
                ..
            } if !missing.is_empty() => {
                let base = step.step_id.base_id();
                match refresh
                    .as_ref()
                    .and_then(|r| barca_decide::plan_reasons::of_run_reason(base, r))
                {
                    // A refresh forces every key it names; the others are not refreshed.
                    Some(why) => decide_state
                        .plan_tally
                        .add(base, &[why], missing.len() as u64),
                    None => missed.keys.push((
                        base.to_string(),
                        missing.iter().map(|k| k.display_id(base)).collect(),
                        !cached.is_empty(),
                    )),
                }
            }
            _ => {}
        }
        match decision {
            Decision::Run(_) => {
                // What the store already holds for a sensor at this run hash: a poll whose data
                // did not change produces the same bytes, which are not uploaded again (#554).
                // Only a sensor: it runs every time and is never served from the store, so a
                // store object changed behind this machine's back is never read as its result.
                // An asset is uploaded whenever it runs (a refresh repairs the store).
                if let Some(s) = store.as_mut()
                    && step.partition_keys.is_empty()
                    && dag
                        .get_node(step.step_id.base_id())
                        .is_some_and(|n| n.kind() == barca_model::NodeKind::Sensor)
                    && let Some(run_hash) = decide_state.run_hashes().get(&display_id)
                    && let Some(known) = db::confirmed_object(&cache, &display_id, run_hash).await
                {
                    s.confirmed.insert(display_id.clone(), known);
                }
                uncached_steps.push(step)
            }
            Decision::Cached {
                oref,
                stale_root,
                held,
            } => {
                if let Some(root) = stale_root {
                    note(
                        pb,
                        &format!(
                            "[barca] warning: {}",
                            stale_warning(&display_id, &root, false)
                        ),
                    );
                }
                if agent_mode {
                    // Announce a step once, with its true outcome: when its
                    // artifact is known to be gone it may yet be computed
                    // again, so its line waits until that is settled.
                    if StoreSync::known_absent(store.as_ref(), &oref.path) {
                        held_cached_lines.push(display_id.clone());
                    } else {
                        barca_model::run_line!(Agent, "{}", cached_step_line(dag, &display_id));
                        barca_model::lines::Lines::current().cached_step(&display_id);
                    }
                }
                all_outputs.insert(display_id.clone(), oref);
                cached_node_ids.insert(display_id);
                // A `Manual` node read as it is cannot be computed again in this run: its inputs
                // are not planned.
                if !matches!(
                    held,
                    Some(
                        barca_decide::cache::Held::Manual { .. }
                            | barca_decide::cache::Held::Pinned
                            | barca_decide::cache::Held::Given
                            | barca_decide::cache::Held::Recorded
                            | barca_decide::cache::Held::Paused
                    )
                ) {
                    cached_steps.remember(step);
                }
            }
            Decision::Partitioned {
                cached,
                missing,
                stale_root,
                ..
            } => {
                if let Some(root) = stale_root
                    && warned_cached.insert(step.step_id.base_id().to_string())
                {
                    note(
                        pb,
                        &format!(
                            "[barca] warning: {}",
                            stale_warning(step.step_id.base_id(), &root, false)
                        ),
                    );
                }
                let any_cached = !cached.is_empty();
                for (pdisplay, oref) in cached {
                    all_outputs.insert(pdisplay.clone(), oref);
                    cached_node_ids.insert(pdisplay);
                }
                if !missing.is_empty() {
                    // Its run hashes, for the keys that run only; not a copy of every key.
                    due_costs.extend(
                        missing
                            .iter()
                            .map(|key| key.display_id(step.step_id.base_id())),
                    );
                    if !any_cached && missing.len() == step.run_hashes.len() {
                        step.partition_range = None;
                        step.partition_keys = missing;
                        uncached_steps.push(step);
                        continue;
                    }
                    let mut partial = step.with_keys(missing);
                    for key in &partial.partition_keys {
                        let id = key.display_id(&step.step_id.base);
                        if let Some((id, hash)) = step.run_hashes.remove_entry(&id) {
                            partial.run_hashes.insert(id, hash);
                        }
                    }
                    step.partition_keys.retain(|key| {
                        step.run_hashes
                            .contains_key(&key.display_id(&step.step_id.base))
                    });
                    uncached_steps.push(partial);
                }
                if any_cached {
                    cached_steps.remember(step);
                }
            }
        }
    }
    if !due_costs.is_empty() {
        cost_seeds.extend(db::cost_estimates_for(cache.conn(), &due_costs).await?);
    }
    barca_decide::plan_reasons::explain(&cache, dag, decide_state, missed).await;
    for (stream, uncached_steps) in phase_ref.streams.iter().zip(uncached) {
        if !uncached_steps.is_empty() {
            uncached_streams.push(barca_compile::planner::WorkerStream {
                stream_id: stream.stream_id.clone(),
                steps: uncached_steps,
            });
        }
    }

    drop(cache);

    Ok(Phase {
        reason: phase_ref.reason.clone(),
        streams: uncached_streams,
    })
}

/// Print a note above the progress bar, or to stderr when no bar is visible. A hidden bar
/// (stderr is not a terminal, as when an agent or CI drives barca) silently swallows
/// `ProgressBar::println`, which used to make warnings vanish.
pub(crate) fn note(pb: &Option<indicatif::ProgressBar>, msg: &str) {
    barca_model::lines::Lines::current().note(pb.as_ref(), msg);
}

/// The sinks `node_id`'s node declares and this run does not write (sinks off or redirected,
/// #1389): recorded as owed with the step's result. Empty in a run that writes its sinks as
/// declared, whose graph keeps no second list.
fn withheld_sinks(dag: &barca_model::dag::Dag, node_id: &str) -> Vec<String> {
    dag.get_node(barca_model::StepId::parse(node_id).base_id())
        .and_then(|node| node.decl.declared_sinks.as_deref())
        .map(|declared| declared.iter().map(|sink| sink.path.clone()).collect())
        .unwrap_or_default()
}

// A server starts new worker pools for successive polls. Deduplicate in the host,
// not in a worker, so a node warns only once during this CLI/server process.
fn sensor_warning(node_id: &str, artifact: &serde_json::Value) -> Option<String> {
    static WARNED: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::LazyLock::new(Default::default);
    if artifact
        .get("sensor_explicit_value")
        .and_then(|v| v.as_bool())
        != Some(true)
        || !WARNED.lock().unwrap().insert(node_id.to_owned())
    {
        return None;
    }
    Some(format!(
        "[barca] warning: sensor {node_id} returned (True, value): this always counts as changed; \
         return the value alone to compare it, or (True, None) for an explicit change without data"
    ))
}

pub(super) struct DispatchPhase<'a> {
    /// What the workers reported during a preparation, for the callbacks, in order.
    pub(super) reported: Vec<Reported>,
    /// Whether to run the pool after that.
    pub(super) run: bool,
    /// The run's coordinator, with everything loaded and not yet over.
    pub(super) coord: &'a mut barca_engine::coordinator::Coordinator,
    pub(super) pool: &'a mut barca_engine::io_loop::EngineLoop,
    /// The run's Datadog exporter, when that integration is on.
    pub(super) datadog: Option<std::sync::Arc<crate::telemetry::datadog::Dispatch>>,
    pub(super) cost_model: &'a mut barca_engine::cost::CostModel,
    pub(super) decide_state: &'a DecideState,
    pub(super) store: &'a mut Option<StoreSync>,
    pub(super) publisher: &'a mut super::publisher::SinkPublisher,
    pub(super) recorder: &'a StepRecorder,
    /// The steps whose row the recorder was handed (`RunResults::handed`).
    pub(super) handed: &'a mut std::collections::HashSet<String>,
    pub(super) run_id: &'a str,
    pub(super) store_paths: &'a mut HashMap<String, String>,
    pub(super) dag: &'a Dag,
    pub(super) pb: &'a Option<indicatif::ProgressBar>,
    pub(super) agent_mode: bool,
    pub(super) total_estimated: f64,
    pub(super) elapsed_so_far: f64,
    pub(super) completed_steps: usize,
    pub(super) cached_steps: usize,
    pub(super) total_steps: usize,
    pub(super) event_tx: &'a Option<UnboundedSender<barca_model::RunEvent>>,
    pub(super) logs_buffer: &'a mut barca_db::run_logs::Recorder,
    pub(super) step_durations: &'a mut HashMap<String, (f64, f64)>,
    pub(super) cancel: &'a CancellationToken,
}

/// Keys of a batched node the plan put in no call: they were given one each, which the
/// plan should have done. Say so, and record each call as the key's batch.
fn warn_unplanned_calls(
    coord: &mut barca_engine::coordinator::Coordinator,
    next_call: &mut u64,
    batches: &mut HashMap<String, String>,
    pb: &Option<indicatif::ProgressBar>,
) {
    let made = coord.take_unassigned_calls();
    if made.is_empty() {
        return;
    }
    *next_call += made.len() as u64;
    let mut per_node: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    for (call, key) in made {
        *per_node
            .entry(barca_model::StepId::parse(&key).base_id().to_string())
            .or_default() += 1;
        batches.insert(key, call);
    }
    for (node, keys) in per_node {
        note(
            pb,
            &format!(
                "[barca] warning: {keys} key{} of {node} were planned into no batched call; \
                 each runs in a call of its own",
                if keys == 1 { "" } else { "s" }
            ),
        );
    }
}

/// The calls the coordinator cut since this was last asked, as the batch of each key.
pub(super) fn formed_calls(
    coord: &mut barca_engine::coordinator::Coordinator,
) -> impl Iterator<Item = (String, String)> {
    coord
        .take_formed_calls()
        .into_iter()
        .flat_map(|(id, keys)| keys.into_iter().map(move |key| (key, id.clone())))
}

/// What [`load_phase`] needs besides the phase.
pub(super) struct LoadPhase<'a> {
    pub(super) filtered_phase: &'a Phase,
    /// The batched calls of this phase (RFC-0013), as [`plan_calls`] made them.
    pub(super) calls: Vec<(String, Vec<String>)>,
    /// The calls the coordinator cuts as the keys' inputs end (`plan_calls`).
    pub(super) deferred: Vec<barca_engine::coordinator::DeferredCalls>,
    /// The run's call counter and the batch of each key: calls made at load for keys the plan
    /// gave none are numbered from it and added to it.
    pub(super) next_call: &'a mut u64,
    pub(super) batches: &'a mut HashMap<String, String>,
    pub(super) provided: &'a HashMap<String, dispatch::ProvidedInput>,
    pub(super) decide_state: &'a DecideState,
    pub(super) dag: &'a Dag,
    pub(super) pb: &'a Option<indicatif::ProgressBar>,
}

/// Hand the steps of `filtered_phase` to the run's coordinator, beside whatever it is still
/// running (#1192). Returns the tag of each node loaded: the run is told when one is over
/// (`Coordinator::take_closed`).
pub(super) fn load_phase(
    coord: &mut barca_engine::coordinator::Coordinator,
    ctx: LoadPhase<'_>,
) -> Vec<(barca_engine::coordinator::Tag, String)> {
    let LoadPhase {
        filtered_phase,
        calls,
        deferred,
        next_call,
        batches,
        provided,
        decide_state,
        dag,
        pb,
    } = ctx;
    coord.assign_calls(calls);
    coord.defer_calls(deferred);
    coord.drop_extra_keys(
        filtered_phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|step| step.step_id.base_id())
            .filter(|base| dag.get_node(base).is_some_and(|n| n.decl.drop_extra_keys))
            .map(str::to_string)
            .collect(),
    );
    coord.sort_by(
        filtered_phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|step| step.step_id.base_id())
            .filter_map(|base| {
                let columns = &dag.get_node(base)?.decl.sort_by;
                (!columns.is_empty()).then(|| (base.to_string(), columns.clone()))
            })
            .collect(),
    );
    // A batched node's function takes a list of keys: every key of one that is loaded runs in
    // a call, the plan's or, if it gave a key none, one of its own.
    let batched: std::collections::HashSet<String> = filtered_phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .filter(|st| !st.partition_keys.is_empty())
        .map(|st| st.step_id.base_id())
        .filter(|base| dag.get_node(base).is_some_and(|n| n.decl.batch.is_some()))
        .map(str::to_string)
        .collect();
    coord.read_by_key(
        batched
            .iter()
            .filter_map(|base| {
                let node = dag.get_node(base)?;
                let params: Vec<String> = node
                    .resolved_inputs
                    .iter()
                    .filter(|(param, up)| {
                        !param.starts_with('_')
                            && barca_compile::planner::reads_settled_key(dag, up, base)
                    })
                    .map(|(param, _)| param.clone())
                    .collect();
                (!params.is_empty()).then(|| (base.clone(), params))
            })
            .collect(),
    );
    coord.require_calls(batched, *next_call);
    let loaded = coord.load_phase(filtered_phase, provided);
    // A deferred call whose keys' inputs were all over already was cut by the load.
    batches.extend(formed_calls(coord));
    warn_unplanned_calls(coord, next_call, batches, pb);
    coord.sensor_previous(&decide_state.sensor_previous);
    let expected: usize = filtered_phase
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
        .sum();
    assert_eq!(
        loaded, expected,
        "plan/coordinator step count mismatch: loaded {loaded}, expected {expected}"
    );
    coord.take_loaded()
}

/// Run the pool until a node the coordinator holds is over, or nothing is left to run.
pub(super) async fn dispatch_phase(
    ctx: DispatchPhase<'_>,
) -> (Result<(), String>, f64, usize, usize) {
    let DispatchPhase {
        reported,
        run,
        coord,
        pool,
        datadog,
        cost_model,
        decide_state,
        store,
        publisher,
        recorder,
        handed,
        run_id,
        store_paths,
        dag,
        pb,
        agent_mode,
        total_estimated,
        mut elapsed_so_far,
        mut completed_steps,
        cached_steps,
        mut total_steps,
        event_tx,
        logs_buffer,
        step_durations,
        cancel,
    } = ctx;
    // Progress callback — update bar as each step completes.
    let run_hashes = decide_state.run_hashes();
    let mut on_step_cb: barca_engine::io_loop::StepCallback<'_> = Box::new(
        |node_id: &str, artifact: &serde_json::Value, attempts: u32| {
            let handling = std::time::Instant::now();
            // The step's trace goes out now, not at the end of the run. parallel() children
            // (no run hash) have no trace of their own.
            if let Some(datadog) = &datadog
                && let Some(run_hash) = run_hashes.get(node_id)
            {
                datadog.step_finished(node_id, artifact, attempts, run_hash);
            }
            // Hand the finished step to the recorder. The worker reports a step only after
            // its artifact is in place (an atomic rename), so the row never points at a
            // missing file. Steps without a run hash are parallel() children, which are
            // never recorded. Remote rows are queued below only on confirmed upload.
            if store.is_none()
                && let Some(run_hash) = run_hashes.get(node_id)
            {
                recorder.record(
                    NewMaterialization::from_artifact(node_id, run_hash, artifact, attempts)
                        .with_observation(barca_engine::observation::from_artifact(
                            artifact,
                            decide_state.sensor_outputs.get(node_id),
                            run_id,
                            node_id,
                        ))
                        .with_components(barca_decide::changes::step_components_json(
                            dag,
                            decide_state,
                            node_id,
                        ))
                        .with_owed_sinks(withheld_sinks(dag, node_id)),
                );
                handed.insert(node_id.to_string());
            }
            if let Some(warning) = sensor_warning(node_id, artifact) {
                note(pb, &warning);
            }
            // A sink that could not be prepared failed the step (the worker reports it as the
            // step's error). A dataset sink's size warning: a partition column with too many
            // values. What the step prepared goes to the run's publisher now, and the step is
            // done: nothing waits for a sink's destination (#1006).
            if let Some(sinks) = artifact.get("sinks").and_then(|v| v.as_array()) {
                for sink in sinks {
                    if let Some(warning) = sink.get("warning").and_then(|v| v.as_str()) {
                        note(pb, &format!("[barca] warning: {warning}"));
                    }
                    if sink.get("status").and_then(|v| v.as_str()) == Some("prepared") {
                        if dag
                            .get_node(barca_model::StepId::parse(node_id).base_id())
                            .is_some_and(|n| {
                                n.invoke.runtime == barca_engine::runtime::duckdb::RUNTIME
                            })
                        {
                            publisher.submit_parquet(node_id, sink);
                        } else {
                            publisher.submit(node_id, sink);
                        }
                    }
                }
            }
            // Upload plan-step artifacts in the background while the run
            // continues. parallel() children (no run hash) are never
            // recorded, so they stay local.
            if let Some(s) = store.as_mut()
                && let Some(run_hash) = decide_state.run_hashes().get(node_id)
                && let Some(path) = artifact.get("path").and_then(|v| v.as_str())
                && let Some(at) = s.layout.store_for(path)
            {
                // False reuses an old reference; it still needs fetching if its mirror is
                // gone. Every materialized result supersedes any pending cache fetch.
                if artifact.get("sensor_changed").and_then(|v| v.as_bool()) != Some(false) {
                    s.produced(path);
                }
                let row = NewMaterialization::from_artifact(node_id, run_hash, artifact, attempts)
                    .with_observation(barca_engine::observation::from_artifact(
                        artifact,
                        decide_state.sensor_outputs.get(node_id),
                        run_id,
                        node_id,
                    ))
                    .with_components(barca_decide::changes::step_components_json(
                        dag,
                        decide_state,
                        node_id,
                    ))
                    .with_owed_sinks(withheld_sinks(dag, node_id));
                let snapshot = artifact
                    .get("upload_snapshot")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let source = snapshot.as_deref().unwrap_or(path);
                let cleanup = snapshot.clone();
                // Either way below the recorder has the row.
                handed.insert(node_id.to_string());
                let digest = artifact.get("content_hash").and_then(|v| v.as_str());
                if let Some(digest) = digest
                    && s.holds_already(node_id, &at, digest)
                {
                    // A sensor poll that returned what the store already holds at this location,
                    // as this machine recorded on a confirmed upload: record the step now, upload
                    // nothing (#554).
                    recorder.after_upload(row, at.clone())(Some(digest.to_string()));
                    if let Some(path) = &snapshot {
                        std::fs::remove_file(path).ok();
                    }
                    // Identical bytes still carry a new observation when explicitly changed.
                    if artifact.get("sensor_changed").and_then(|v| v.as_bool()) != Some(true) {
                        s.unchanged_observations += 1;
                    }
                    store_paths.insert(node_id.to_string(), at);
                } else {
                    // The step is computed: its row is recorded now, behind a pending upload,
                    // and the store's receipt clears that (#1006). A run that is killed has
                    // not lost the step; the next command uploads it from this machine.
                    // An earlier run's pending upload of this location is behind it now.
                    s.supersede_earlier(&at);
                    let confirmed = recorder.computed(
                        row,
                        barca_db::pending_uploads::PendingUpload {
                            store_path: at.clone(),
                            node_id: node_id.to_string(),
                            run_hash: Some(run_hash.clone()),
                            run_id: Some(run_id.to_string()),
                            local_path: path.to_string(),
                            error: Some(barca_db::pending_uploads::IN_FLIGHT.to_string()),
                        },
                    );
                    if let Some(at) = s.client.upload_confirmed(
                        node_id,
                        path,
                        source,
                        Box::new(move |receipt| {
                            confirmed(receipt.sha256.clone());
                            if let Some(path) = cleanup {
                                std::fs::remove_file(path).ok();
                            }
                        }),
                    ) {
                        store_paths.insert(node_id.to_string(), at);
                    }
                }
            }
            let elapsed_s = artifact.get("elapsed_seconds").and_then(|v| v.as_f64());
            if let Some(e) = elapsed_s {
                elapsed_so_far += e;
            }
            completed_steps += 1;
            // parallel() children complete as extra steps the plan didn't count: grow the
            // total so the counters and the ETA never run past it.
            let grown = reconcile_total(total_steps, completed_steps);
            if grown != total_steps {
                total_steps = grown;
                if let Some(bar) = pb.as_ref() {
                    bar.set_length(total_steps as u64);
                }
            }
            if let Some(bar) = pb.as_ref() {
                bar.set_position(completed_steps as u64);
                let remaining = if total_estimated > 0.0 {
                    (total_estimated - elapsed_so_far).max(0.0)
                } else if completed_steps > cached_steps {
                    // Cache hits advance progress but contribute no execution time.
                    let avg = elapsed_so_far / (completed_steps - cached_steps) as f64;
                    avg * total_steps.saturating_sub(completed_steps) as f64
                } else {
                    0.0
                };
                let short_name = node_id.rsplit(':').next().unwrap_or(node_id);
                if remaining > 0.5 {
                    bar.set_prefix(format!("{}left", fmt_eta(remaining)));
                } else {
                    bar.set_prefix("   done ");
                }
                bar.set_message(format!("{short_name} done"));
            } else if agent_mode {
                barca_model::run_line!(
                    Agent,
                    "[barca] step:{} completed {:.1}s ({}/{}){}{}",
                    node_id,
                    elapsed_s.unwrap_or(0.0),
                    completed_steps,
                    total_steps,
                    env_suffix(dag, node_id),
                    if attempts > 1 {
                        format!(" attempts={attempts}")
                    } else {
                        String::new()
                    }
                );
            }
            recorder.note_busy(handling);
        },
    );

    // Event sink — buffer log lines for DB persistence, and forward every
    // event live to the caller's channel (the HTTP server) if present.
    let event_tx_phase = event_tx.clone();
    let logs_sink = logs_buffer;
    let mut on_event_cb: barca_engine::io_loop::EventCallback<'_> =
        Box::new(move |ev: barca_model::RunEvent| {
            if let barca_model::RunEvent::Log {
                ref node_id,
                ref line,
                stream,
                ref ts,
            } = ev
            {
                // Under `BARCA_LOG=json`, stdout becomes a JSON line; stderr was already written
                // to the worker's own stderr as it is.
                if stream == barca_model::LogStream::Stdout {
                    barca_model::jsonlog::step_output(node_id, line);
                }
                logs_sink.push(barca_db::run_logs::RecordedLine {
                    node_id: node_id.clone(),
                    line: line.clone(),
                    stream,
                    ts: ts.clone(),
                });
            }
            if let barca_model::RunEvent::StepFinished {
                ref node_id,
                elapsed_seconds: Some(elapsed),
                import_seconds,
                ..
            } = ev
            {
                let id = barca_model::StepId::parse(node_id);
                if !id.partition.contains_key("_branch") {
                    let duration = step_durations.entry(id.base_id().to_string()).or_default();
                    duration.0 += elapsed;
                    duration.1 += import_seconds.unwrap_or(0.0);
                }
            }
            if let Some(ref tx) = event_tx_phase {
                let _ = tx.send(ev);
            }
        });

    for report in reported {
        match report {
            Reported::Step(id, artifact, attempts) => on_step_cb(&id, &artifact, attempts),
            Reported::Event(event) => on_event_cb(event),
        }
    }
    if !run {
        drop(on_step_cb);
        drop(on_event_cb);
        return (Ok(()), elapsed_so_far, completed_steps, total_steps);
    }
    // Drive what is loaded against the persistent pool, until a node is over. The cost model
    // both sizes the batch pulls and absorbs the timings coming back.
    // A cancelled run has one thing left to do with its pool: finish the steps another run
    // of the server is waiting for (#654).
    let phase_err = if cancel.is_cancelled() {
        pool.run_wanted(coord, cost_model, Some(on_step_cb), Some(on_event_cb))
            .await;
        Err("run cancelled".to_string())
    } else {
        pool.run_until_closed(
            coord,
            cost_model,
            Some(on_step_cb),
            Some(on_event_cb),
            cancel,
        )
        .await
    };
    (phase_err, elapsed_so_far, completed_steps, total_steps)
}
