//! Opening a run: its row in the metadata database, the cost and ETA history, the progress
//! bar, the workers, and the state the run starts with.

use super::*;

/// Average step times by node id, for the ETA.
type AvgTimes = HashMap<String, f64>;

async fn open_state(
    request: &ExecuteRequest<'_>,
    prepared: &Prepared,
    started: &mut RunStart,
) -> Result<(barca_engine::cost::CostModel, AvgTimes, AvgTimes), BarcaError> {
    let cfg = request.cfg;
    let run_id = &started.run_id;
    let command_label = request.command_label;
    let file_args = request.file_args;
    let target_label = &prepared.target_label;
    let exec_plan = &prepared.exec_plan;
    barca_model::layout::ensure_env_dirs(&cfg.env)?;
    let db_path = cfg.db_path.clone();

    // One visit to the database: initialize it, record the run, and read the cost estimates
    // and the average step times the progress bar's ETA is made of.
    let (node_ids, base_ids) = eta_ids(exec_plan);
    let definitions = barca_decide::changes::definition_rows(
        &prepared.dag,
        exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .map(|st| st.step_id.base_id()),
    );
    let db::StartedRun {
        cost_estimates,
        avg_elapsed,
        partitioned_avg_elapsed,
    } = db::start_run(
        &db_path,
        db::NewRun {
            run_id,
            command: command_label,
            files: &db::encode_files(file_args),
            target: target_label.as_deref(),
            steps_total: Some(exec_plan.total_steps),
            job: Some(&prepared.job_name),
            trigger: &request.options.trigger,
            // The run's steps are traced with the integration `execution::workers` starts for
            // the same `BARCA_TELEMETRY`.
            // An evaluation starts none (`RunStart::begin`).
            traced: !request.options.is_evaluation() && crate::telemetry::is_on("datadog"),
            sinks: request.cfg.sinks.as_setting(),
            scope: Some(&request.scope()),
        },
        &node_ids,
        &base_ids,
        &definitions,
    )
    .await?;
    if let Some(tx) = &request.event_tx {
        let _ = tx.send(barca_model::RunEvent::RunStarted {
            run_id: run_id.clone(),
        });
    }
    trace_point!(
        started.trace,
        "db_run_started ({} unpartitioned, {} partitioned base ids)",
        node_ids.len(),
        base_ids.len()
    );

    if let CachePolicy::RefreshAll { since } | CachePolicy::RefreshSelective { since, .. } =
        &request.policy
    {
        let scope = {
            let cache = barca_decide::cache::CacheReader::for_config(cfg).await?;
            barca_decide::cache::refresh_scope(
                &prepared.dag,
                &request.policy,
                exec_plan,
                &cache,
                &prepared.pinned,
                &prepared.user_pins,
                request.partition.as_ref(),
            )
            .await?
        };
        if let Some(ledger) = barca_store::ledger::attached(cfg) {
            super::workers::forget_refreshed(&db_path, &scope).await?;
            ledger
                .invalidate_refresh(&barca_store::ledger::RefreshRequest {
                    graph_digest: prepared.dag.ledger_digest(),
                    run_id: run_id.to_string(),
                    // Now, not `since` (when the command started): this command has sent
                    // its waiting posts since, and a server of 0.63.9 or earlier invalidates
                    // only what it recorded before this time, so their results stayed valid
                    // there (#1381). A later server does not read it. Every step of the
                    // scope is computed again here whatever the ledger held.
                    accepted_at: barca_model::time::now_secs_f64(),
                    nodes: scope.clone(),
                })
                .await?;
            ledger
                .prefetch(barca_decide::cache::cone_keys(
                    &prepared.dag,
                    &exec_plan.phases,
                ))
                .await?;
        }
        db::materializations::invalidate_refresh_scope(&db_path, run_id, *since, &scope).await?;
        started.refresh_scope = scope;
    }

    // Measured-cost model: seed from persisted estimates so batch sizing is
    // pre-warmed — the cold-start probe is paid once ever per stable node,
    // not once per run.
    let mut cost_model = barca_engine::cost::CostModel::new();
    cost_model.seed(cost_estimates);

    Ok((cost_model, avg_elapsed, partitioned_avg_elapsed))
}

/// The ids whose average step time the ETA needs: the unpartitioned nodes (exact lookup), and
/// the base ids of partitioned ones (a `LIKE` lookup).
fn eta_ids(exec_plan: &ExecutionPlan) -> (Vec<String>, Vec<String>) {
    let steps = || {
        exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
    };
    let unpartitioned = steps()
        .filter(|st| st.partition_keys.is_empty())
        .map(|st| st.step_id.display())
        .collect();
    let partitioned = steps()
        .filter(|st| !st.partition_keys.is_empty())
        .map(|st| st.step_id.base_id().to_string())
        .collect();
    (unpartitioned, partitioned)
}
fn prepare_progress(
    exec_plan: &ExecutionPlan,
    avg_times: &AvgTimes,
    partitioned_avg_times: &AvgTimes,
    agent_mode: bool,
) -> (Option<indicatif::ProgressBar>, f64) {
    // Progress bar setup. `total_steps` starts as the plan-time estimate and
    // grows as dynamic (`partitions_from`) phases expand at dispatch time —
    // see the `phase_step_count` reconciliation below.
    let total_steps = exec_plan.total_steps;
    let (unpartitioned_node_ids, _) = eta_ids(exec_plan);
    let total_estimated: f64 = unpartitioned_node_ids
        .iter()
        .filter_map(|nid| avg_times.get(nid))
        .sum::<f64>()
        + exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .filter(|st| !st.partition_keys.is_empty())
            .filter_map(|st| {
                let base = st.step_id.base_id().to_string();
                partitioned_avg_times
                    .get(&base)
                    .map(|avg| avg * st.partition_keys.len() as f64)
            })
            .sum::<f64>();

    // Create indicatif progress bar for human mode, plain text for agent mode.
    let pb = if !agent_mode && total_steps > 0 {
        use indicatif::{ProgressBar, ProgressStyle};
        let bar = ProgressBar::new(total_steps as u64);
        bar.set_style(
            ProgressStyle::with_template(
                "[barca] {prefix} {bar:20.cyan/dim} {pos}/{len} | {wide_msg}",
            )
            .unwrap()
            .progress_chars("█▓░"),
        );
        if total_estimated > 0.0 {
            bar.set_prefix(format!("{}left", fmt_eta(total_estimated)));
        } else {
            bar.set_prefix("        ");
        }
        bar.set_message("");
        // Every stderr line from here on (the store check, a fetch, a warning) is written above
        // the bar, not into it.
        barca_model::term::above_progress_bar(&bar);
        Some(bar)
    } else {
        None
    };

    (pb, total_estimated)
}
pub(super) async fn open_run<'a, 'r>(
    request: &'a ExecuteRequest<'r>,
    prepared: &'a Prepared,
    mut started: RunStart,
) -> Result<RunSession<'a, 'r>, BarcaError> {
    if let Some(wait) = barca_model::test_hooks::before_start_workers() {
        tokio::time::sleep(wait).await;
    }
    if !request.options.host.server_owned() {
        let heartbeat = barca_store::backup::deferred::has_pending(request.cfg).then(|| {
            barca_model::errln!(
                "[barca] retrying deferred metadata backups before starting this run's steps"
            );
            super::progress::Heartbeat::start(|secs| {
                format!("[barca] still retrying deferred metadata backups ({secs}s)")
            })
        });
        let resumed = barca_store::backup::deferred::resume(
            request.python,
            request.cfg,
            barca_model::process::Until::cancelled(&started.cancel),
        )
        .await;
        drop(heartbeat);
        match resumed {
            Ok(report) => {
                for why in report.failed {
                    barca_model::errln!(
                        "[barca] warning: deferred metadata backup remains pending: {why}"
                    );
                }
                for taken in report.completed {
                    if let Some(Err(why)) = taken.upload {
                        barca_model::errln!(
                            "[barca] warning: deferred metadata backup remains pending: {why}"
                        );
                    }
                }
            }
            Err(error) => barca_model::errln!(
                "[barca] warning: deferred metadata backup remains pending: {error}"
            ),
        }
    }
    // Retry snapshots cover completed earlier runs. Record this run only afterwards:
    // a no-op may skip its final backup, so its running row must not enter that snapshot.
    let (cost_model, avg_times, partitioned_avg_times) =
        open_state(request, prepared, &mut started).await?;
    let (pb, total_estimated) = prepare_progress(
        &prepared.exec_plan,
        &avg_times,
        &partitioned_avg_times,
        request.agent_mode,
    );
    let (store, pool, datadog, recorder) =
        match start_workers(request, prepared, &mut started, &pb).await {
            Ok(workers) => workers,
            Err(error) => {
                if let Some(bar) = &pb {
                    bar.finish_and_clear();
                }
                let status = if matches!(error, BarcaError::Cancelled) {
                    "cancelled"
                } else {
                    "failed"
                };
                let line = match barca_engine::interrupt::cancel_reason() {
                    Some(reason) if matches!(error, BarcaError::Cancelled) => {
                        format!("[barca] run cancelled: {reason}")
                    }
                    _ => format!("[barca] {error}"),
                };
                db::insert_logs(
                    &request.cfg.db_path,
                    &started.run_id,
                    &[barca_db::run_logs::RecordedLine::barca(line)],
                )
                .await?;
                db::finish_run(
                    &request.cfg.db_path,
                    &started.run_id,
                    status,
                    0,
                    0,
                    started.trace.start.elapsed().as_secs_f64(),
                )
                .await?;
                return Err(error);
            }
        };
    let mut state = RunState {
        total_steps: prepared.exec_plan.total_steps,
        total_estimated,
        narrowing: prepared.narrowing.clone(),
        ..Default::default()
    };
    // Lines are spooled as they arrive, so `barca logs -f` can read a run still in progress.
    state.logs_buffer.spool_to(barca_db::run_logs::spool_path(
        &request.cfg.db_path,
        &started.run_id,
    ));
    state.results.keep_evidence = !started.telemetry.is_empty();
    state.results.withholds_sinks = prepared
        .dag
        .graph
        .node_weights()
        .filter(|node| node.decl.declared_sinks.is_some())
        .map(|node| node.id.clone())
        .collect();
    state.incremental = crate::incremental::Incremental::open(
        &prepared.dag,
        &prepared.exec_plan,
        request.cfg,
        &request.policy,
        request.partition.is_some(),
        // What a pin or a pause holds. A `Manual` node holds itself by its declaration,
        // which its proof's signature covers.
        prepared
            .pinned
            .iter()
            .filter(|(id, pin)| {
                pin.user.is_some()
                    || prepared
                        .dag
                        .get_node(id)
                        .is_some_and(|n| n.decl.freshness != barca_model::model::Freshness::Manual)
            })
            .map(|(id, _)| id.clone())
            .collect(),
    )
    .await?;
    state.resolved_from = match &state.incremental {
        Some(incremental) => Some(incremental.generation()),
        None if request.cfg.ledger.is_none() => {
            crate::incremental::opened_at(request.cfg).await.ok()
        }
        None => None,
    };
    state.decide_state.pinned = prepared.pinned.clone();
    state
        .decide_state
        .use_pin_snapshot(prepared.user_pins.clone());
    state.decide_state.tick = request.rules.tick.clone();
    if let Some(polling) = &request.options.polling
        && request.rules.tick.is_none()
    {
        state.decide_state.polled_due = barca_decide::schedule::last_due(&prepared.dag, polling);
    }
    Ok(RunSession {
        publisher: publisher::SinkPublisher::new(
            request.python,
            request.cfg.storage_options_json.as_deref(),
            request.cfg.sinks.as_setting(),
            started.sink_staging.clone(),
        ),
        request,
        prepared,
        started,
        state,
        cost_model,
        pb,
        store,
        pool: Some(pool),
        datadog,
        recorder: Some(recorder),
    })
}
