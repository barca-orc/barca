//! After the steps ran: the stale `Manual` nodes the run read, recording the run
//! (`finalize::finalize_run`), and what the run protects from the cache size limit.

use super::*;

/// What a run protects from the cache size limit: everything it produced, read or returns (as
/// recorded paths), its run hashes, and the `Manual` nodes of its DAG.
///
/// The paths and run hashes are taken from the session, which is over, and listed only if
/// the check finds `.barca/` over its limit (`gc::OwnResults`): they were copied here for
/// every run, a second copy of each at the run's peak (#655). What the command returns is
/// among what it produced or read from cache, so it is in the outputs.
pub(super) fn cache_check_inputs(
    session: &mut RunSession<'_, '_>,
    output_paths: Option<Vec<String>>,
) -> barca_store::gc::Own {
    let store_paths = std::mem::take(&mut session.state.store_paths);
    let read_paths = std::mem::take(&mut session.state.read_paths);
    let run_hashes = std::mem::take(&mut session.state.decide_state).into_run_hashes();
    barca_store::gc::Own {
        nodes: session
            .state
            .incremental
            .as_ref()
            .map(|i| i.cached.keys().cloned().collect())
            .unwrap_or_default(),
        recorded: Default::default(),
        run_hashes: Default::default(),
        results: output_paths.map(|paths| {
            barca_store::gc::OwnResults::new(move || barca_store::gc::OwnListed {
                recorded: read_paths
                    .iter()
                    .cloned()
                    .chain(paths.iter().cloned())
                    .chain(store_paths.values().cloned())
                    .collect(),
                run_hashes: run_hashes.values().cloned().collect(),
            })
        }),
        manual: session
            .prepared
            .dag
            .graph
            .node_weights()
            .filter(|n| n.decl.freshness == barca_model::model::Freshness::Manual)
            .map(|n| n.id.clone())
            .collect(),
        wrote_nothing: session.state.steps_executed == 0 && session.store.is_none(),
    }
}
/// After the steps ran: say which `Manual` nodes this run read as they are although they are
/// stale, now that the sensors it polled are known (not under a tick, which reads them
/// silently). The step report of each gets the stale wording too.
pub(super) async fn note_stale_pins(session: &mut RunSession<'_, '_>) -> Result<(), BarcaError> {
    let request = session.request;
    if session.prepared.pinned.is_empty() || request.rules.tick.is_some() {
        return Ok(());
    }
    let cache = barca_decide::cache::CacheReader::for_config(request.cfg).await?;
    let dag = &session.prepared.dag;
    let state = &session.state.decide_state;
    let mut found: Vec<(&str, bool)> = Vec::new();
    for id in dag.topo_order() {
        let Some(pin) = session.prepared.pinned.get(id) else {
            continue;
        };
        if pin.user.is_some() || session.prepared.paused.contains(id) {
            continue;
        }
        let stale = barca_decide::freshness::is_stale(
            &cache,
            dag,
            id,
            &pin.run_hash,
            state.run_hashes(),
            &state.sensor_outputs,
        )
        .await;
        found.push((id, stale));
    }
    drop(cache);
    for (id, stale) in found {
        if stale {
            note(
                &session.pb,
                &barca_decide::freshness::stale_note(dag, id, request.file_args),
            );
        }
        if let Some(report) = session
            .state
            .results
            .reports
            .iter_mut()
            .find(|r| r.id == id)
        {
            report.detail = Some(
                barca_decide::cache::Held::Manual { stale }
                    .detail()
                    .to_string(),
            );
        }
    }
    Ok(())
}

pub(super) async fn record_and_publish(
    session: &mut RunSession<'_, '_>,
    returned: Option<&std::collections::HashSet<String>>,
) -> Result<f64, BarcaError> {
    let cached = cached_count(&session.state);
    let elapsed = finalize_run(
        FinalizeRun {
            results: &mut session.state.results,
            spilled_outputs: &mut session.state.spilled_outputs,
            read_paths: &session.state.read_paths,
            returned,
            pool: session.pool.take().expect("workers started"),
            recorder: session.recorder.take().expect("recorder started"),
            pb: &session.pb,
            agent_mode: session.request.agent_mode,
            incremental: session.state.incremental.as_ref(),
            resolved_from: session.state.resolved_from,
            proven_cached: session
                .state
                .incremental
                .as_ref()
                .map_or(0, |i| i.unseeded_cached()),
            steps_executed: session.state.steps_executed,
            completed_steps: session.state.completed_steps + cached,
            total_steps: session.state.total_steps,
            cancel: &session.started.cancel,
            phase_error: &session.state.phase_error,
            step_failure: &session.state.step_failure,
            store: &mut session.store,
            store_paths: &mut session.state.store_paths,
            transfer_error: &mut session.state.transfer_error,
            uploads: &mut session.state.uploads,
            metadata_seconds: &mut session.state.metadata_seconds,
            timings: &mut session.state.timings,
            timed_to: session.state.timed_to,
            cached_node_ids: &session.state.cached_node_ids,
            t0: session.started.trace.start,
            cost_model: &session.cost_model,
            run_id: &session.started.run_id,
            command_label: session.request.command_label,
            file_args: session.request.file_args,
            target_label: &session.prepared.target_label,
            decide_state: &session.state.decide_state,
            db_path: &session.request.cfg.db_path,
            logs_buffer: &mut session.state.logs_buffer,
            telemetry: &session.started.telemetry,
            dag: &session.prepared.dag,
            run_started: session.started.run_started,
            skipped_bases: &session.state.skipped_bases,
            job_name: &session.prepared.job_name,
            targets: &session.prepared.targets,
            repaired_mismatches: &mut session.state.repaired_mismatches,
            python: session.request.python,
            cfg: session.request.cfg,
            interrupt: &session.request.interrupt,
            trigger: &session.request.options.trigger,
            server_owned: session.request.options.host.server_owned(),
            host: session.request.options.host.as_ref(),
        },
        |point| trace_point!(session.started.trace, "{point}"),
    )
    .await?;

    Ok(elapsed)
}
