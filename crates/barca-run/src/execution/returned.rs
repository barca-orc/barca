//! What a run returns: its step reports, each target's outcome and the first step failure.

use super::*;

pub(super) async fn return_outputs(
    session: &mut RunSession<'_, '_>,
    elapsed: f64,
) -> Result<Executed, BarcaError> {
    let (mut step_reports, mut outcomes, final_output, mut partitions, mut key_summary) =
        finalize_outputs(
            &session.prepared.dag,
            &session.prepared.targets,
            &session.prepared.exec_plan,
            session.prepared.keep_going,
            session.request.partition.as_ref(),
            &session.state.results.outputs,
            &session.state.spilled_outputs,
            &session.state.results.failures,
            std::mem::take(&mut session.state.results.reports),
            &session.state.failed_bases,
            &session.state.skipped_bases,
            &session.state.cached_node_ids,
            &mut session.store,
            &session.started.cancel,
            // With a server, its ledger holds the record (#576).
            session
                .request
                .cfg
                .ledger
                .is_none()
                .then_some(session.request.cfg.db_path.as_str()),
            session.request.rules.tick.is_none(),
        )
        .await?;

    if let Some(incremental) = &session.state.incremental {
        let ids: Vec<&str> = session
            .prepared
            .targets
            .iter()
            .map(|(_, id)| id.as_str())
            .collect();
        if let Some(node) = returned_node(
            &session.prepared.exec_plan,
            &ids,
            session.prepared.keep_going,
        ) && let Some(summary) = incremental.summary(
            &node,
            partitions.as_deref(),
            key_summary.as_ref(),
            &session.state.cached_node_ids,
        ) {
            key_summary = Some(summary);
            partitions.get_or_insert_with(Vec::new);
        }
        for ((_, id), (_, outcome)) in session.prepared.targets.iter().zip(outcomes.iter_mut()) {
            if let Some(summary) = incremental.summary(
                id,
                outcome.partitions.as_deref(),
                outcome.key_summary.as_ref(),
                &session.state.cached_node_ids,
            ) {
                if outcome.error.as_deref() == Some("did not run") {
                    outcome.status = StepStatus::Success.to_string();
                    outcome.error = None;
                }
                outcome.key_summary = Some(summary);
                outcome.partitions.get_or_insert_with(Vec::new);
            }
        }
    }

    session.state.results.annotate_reports(&mut step_reports);
    for report in &mut step_reports {
        if report.reason.as_deref() == Some("upstream_failed")
            && blocking_failure(
                &session.prepared.dag,
                &report.id,
                &session.state.failed_bases,
            )
            .is_none()
        {
            report.reason = Some("upstream_skipped".into());
            report.detail = Some("a task it depends on skipped".into());
        }
    }
    for skip in &session.state.results.task_skips {
        if let Some(report) = step_reports.iter_mut().find(|r| r.id == skip.node_id) {
            report.status = Some("skipped".into());
            report.skip_reason = Some(skip.reason.clone());
            report.reason = Some("task_skipped".into());
            report.detail = Some(skip.reason.clone());
            report.attempts = Some(skip.attempts);
            report.elapsed_seconds = Some(skip.elapsed_seconds);
        }
    }
    for ((_, id), (_, outcome)) in session.prepared.targets.iter().zip(outcomes.iter_mut()) {
        if session.state.skipped_bases.contains(id)
            && !session.state.failed_bases.contains(id)
            && blocking_failure(&session.prepared.dag, id, &session.state.failed_bases).is_none()
        {
            outcome.status = "skipped".into();
            outcome.error = None;
            outcome.failed_node = None;
        }
    }

    // Only a step that ran can record changed bytes: a run that executed none (every step
    // cached) is not looked up.
    let mut changed = if session.state.steps_executed > 0 {
        db::changed_bytes_in_run(&session.request.cfg.db_path, &session.started.run_id).await?
    } else {
        Vec::new()
    };
    // With a server, the run is posted to its ledger now that its uploads are confirmed. A
    // step the ledger already held with other bytes gets the same warning.
    if let Some(ledger) = barca_store::ledger::attached(session.request.cfg) {
        for node in ledger
            .record_run(
                session.request.cfg,
                &session.started.run_id,
                &session.prepared.dag,
            )
            .await
        {
            if !changed.contains(&node) {
                changed.push(node);
            }
        }
    }
    // Only an asset promises the same bytes for the same code and inputs. A sensor returns a
    // new value under the same run hash whenever the data it watches changes, a task runs
    // every time, and a `Manual` asset is refreshed by hand to pick up new data (#548): none
    // of them is a nondeterministic function.
    changed.retain(|node| {
        let base = barca_model::StepId::parse(node).base_id().to_string();
        session
            .prepared
            .dag
            .get_node(&base)
            .is_none_or(barca_decide::cache::checks_bytes)
    });
    for node in changed.iter().chain(&session.state.repaired_mismatches) {
        barca_model::run_line!(
            Always,
            "{}",
            barca_store::ledger::bytes_changed_warning(node)
        );
        let base = barca_model::StepId::parse(node).base_id().to_string();
        if let Some(report) = step_reports.iter_mut().find(|report| report.id == base) {
            report.bytes_changed = Some(true);
        }
    }

    // Under a tick, a target blocked on a never-computed `Manual` node is a skipped step.
    step_reports.extend(blocked_steps(
        &session.prepared.dag,
        &session.prepared.blocked,
        &session.prepared.paused,
    ));
    // Under --partition, a fan-in over a narrowed node (and what is below it) is not run.
    if let Some(n) = &session.state.narrowing {
        step_reports.extend(n.skipped_reports(&session.prepared.dag, false));
    }
    let mut timings = std::mem::take(&mut session.state.timings);
    for step in step_reports.iter().filter(|s| s.kind == "sensor") {
        if let Some(seconds) = step.elapsed_seconds {
            timings.sensor_seconds += seconds;
            timings.sensors += 1;
        }
    }
    Ok(Executed {
        result: GetResult {
            run_id: std::mem::take(&mut session.started.run_id),
            elapsed_seconds: elapsed,
            steps_executed: session.state.steps_executed,
            phases: session.prepared.exec_plan.phases.len(),
            final_output,
            steps: step_reports,
            warnings: session.prepared.plan_warnings.clone(),
            partitions,
            key_summary,
            cache: None,
            uploads: session.state.uploads.take(),
            sinks: session.state.sinks.take(),
            sinks_mode: session.request.cfg.sinks.report(),
            timings: Some(timings),
            metadata_seconds: session.state.metadata_seconds,
            partition_selection: session.state.narrowing.as_ref().map(|n| n.report()),
        },
        targets: outcomes
            .into_iter()
            .chain(session.prepared.blocked.iter().cloned())
            .collect(),
        step_failure: session.state.step_failure.take().map(|(node, message)| {
            barca_model::FailedStep {
                phase: session.state.step_failure_phase,
                artifact_dir: Some(format!(
                    "{}/{}",
                    session.request.cfg.artifact_root.trim_end_matches('/'),
                    barca_model::artifact_asset_dir(&node)
                )),
                node,
                message,
                run: None,
            }
        }),
    })
}
