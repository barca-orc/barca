//! The end of a run: the outputs it returns, the ledger and history it records, stopping the
//! workers, draining the store transfer, the final backup and repairing targets whose copies
//! disagree.

use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn finalize_outputs(
    dag: &Dag,
    targets: &[(String, String)],
    exec_plan: &ExecutionPlan,
    keep_going: bool,
    selection: Option<&barca_compile::selection::PartitionSelection>,
    all_outputs: &HashMap<String, dispatch::OutputRef>,
    spilled: &super::spilled_outputs::SpilledOutputs,
    all_failures: &[dispatch::StepFailure],
    step_reports: Vec<StepReport>,
    failed_bases: &std::collections::HashSet<String>,
    skipped_bases: &std::collections::HashSet<String>,
    cached: &std::collections::HashSet<String>,
    store: &mut Option<StoreSync>,
    cancel: &CancellationToken,
    adopt_digests_in: Option<&str>,
    returned_to_a_caller: bool,
) -> Result<
    (
        Vec<StepReport>,
        Vec<(String, TargetOutcome)>,
        Option<OutputRef>,
        Option<Vec<(String, OutputRef)>>,
        Option<barca_store::results::KeySummary>,
    ),
    BarcaError,
> {
    let target_ids: Vec<&str> = targets.iter().map(|(_, id)| id.as_str()).collect();
    // Steps reported as `ran` before dispatch that failed, or were skipped because something
    // upstream failed, say so.
    let mut step_reports = merge_partition_reports(step_reports);
    for report in &mut step_reports {
        if !matches!(
            report.status.as_deref().and_then(StepStatus::parse),
            Some(StepStatus::Ran | StepStatus::Partial)
        ) {
            continue;
        }
        let base = report.id.split('[').next().unwrap_or(&report.id);
        if failed_bases.contains(base) {
            report.status = Some(StepStatus::Failed.to_string());
        } else if skipped_bases.contains(base) {
            report.status = Some(StepStatus::Skipped.to_string());
            report.reason = Some("upstream_failed".to_string());
            report.detail = Some("a step it depends on failed".to_string());
        }
    }

    // Later phases may never have been decided after a single-target failure. Keep
    // their blocked nodes in the detailed result too, once per base node (as with
    // merged partition reports), so the human count covers the whole planned cone.
    let mut reported: std::collections::HashSet<String> =
        step_reports.iter().map(|s| s.id.clone()).collect();
    for step in exec_plan
        .phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
    {
        let base = step.step_id.base_id();
        if !reported.contains(base)
            && let Some(up) = blocking_failure(dag, base, failed_bases)
        {
            reported.insert(base.to_string());
            step_reports.push(StepReport {
                id: base.to_string(),
                kind: kind_str(dag.get_node(base).map(|n| n.kind())),
                status: Some(StepStatus::Skipped.to_string()),
                reason: Some("upstream_failed".to_string()),
                detail: Some(format!("depends on '{}', which failed", short_name(up))),
                ..Default::default()
            });
        }
    }

    // Many keys: `final_output` lists the computed ones and counts the rest (#623). The
    // summary is made from the outputs as they are, not from a list of every key (#655).
    let reader = super::spilled_outputs::ReportOutputs {
        resident: all_outputs,
        spilled,
    };
    let outcomes = barca_compile::targets::target_outcomes_from(
        dag,
        targets,
        &reader,
        all_failures,
        selection,
        cached,
    )?;

    let returned_node = returned_node(exec_plan, &target_ids, keep_going);
    let returned = match returned_node.as_deref() {
        Some(node) => {
            barca_compile::selection::returned_keys_from(dag, node, &reader, selection, cached)?
        }
        None => None,
    };
    let (final_output, partitions, key_summary) = match returned {
        Some(keys) => (keys.first, Some(keys.keys), keys.summary),
        None => (
            final_output_of(exec_plan, &target_ids, keep_going, all_outputs),
            None,
            None,
        ),
    };

    // The outputs this command returns were made readable here when the last phase finished
    // (`Work::Returned`). A run that stopped at a failed step did not get that far and may still
    // return an earlier output, so make sure of it. Then stop the transfer helper.
    if let Some(mut s) = store.take() {
        // Every key the command returns, listed in its output or not.
        let fetched = if returned_to_a_caller {
            let paths = final_output
                .iter()
                .chain(outcomes.iter().flat_map(|(_, o)| o.final_output.iter()))
                .map(|o| o.path.as_str())
                .chain(returned_paths(
                    dag,
                    exec_plan,
                    targets,
                    keep_going,
                    all_outputs,
                    selection,
                ));
            s.ensure_local(paths, None).await
        } else {
            // A tick has no caller to fetch returned outputs for (#1129).
            Ok(())
        };
        if fetched.is_err() && cancel.is_cancelled() {
            // Ctrl-C while the returned output was being fetched. The run itself is over:
            // its record is written (and, with a store, backed up), and it stays as it is.
            // Only the command is cancelled.
            s.client.abort().await;
            return Err(BarcaError::Cancelled);
        }
        if s.left_earlier {
            // An earlier run's uploads this failed run did not wait for (`drain_store`):
            // `shutdown` would wait for them.
            s.client.abort().await;
        } else {
            s.client.shutdown().await;
        }
        if let Err(e) = fetched {
            return Err(BarcaError::Other(e));
        }
        crate::mismatch::mark(dag, &mut step_reports, &s.mismatched);
        // A fetched store copy that is not the recorded one was used: record its digest, so
        // the finding is this run's only (#576).
        if let Some(db_path) = adopt_digests_in {
            db::adopt_store_digests(db_path, &s.adopted).await;
        }
    }

    Ok((
        step_reports,
        outcomes,
        final_output,
        partitions,
        key_summary,
    ))
}

/// The node a single-target run (or a run with no target) returns.
pub(super) fn returned_node(
    exec_plan: &ExecutionPlan,
    target_ids: &[&str],
    several_targets: bool,
) -> Option<String> {
    match target_ids {
        [one] => Some(one.to_string()),
        _ if several_targets => None,
        _ => Some(
            barca_compile::planner::returned_step(exec_plan)?
                .step_id
                .base_id()
                .to_string(),
        ),
    }
}

/// The recorded path of every key of the partitioned nodes the command returns: its targets
/// and, for a run with one target or none, the node it returns. Each path once, sorted. They
/// are borrowed from `all_outputs`: a target of 400,000 keys is not copied to be checked
/// (#655). Unpartitioned outputs are not here ([`final_output_of`], `target_outcomes`).
pub(super) fn returned_paths<'a>(
    dag: &Dag,
    exec_plan: &ExecutionPlan,
    targets: &[(String, String)],
    several_targets: bool,
    all_outputs: &'a HashMap<String, OutputRef>,
    selection: Option<&'a barca_compile::selection::PartitionSelection>,
) -> Vec<&'a str> {
    let target_ids: Vec<&str> = targets.iter().map(|(_, id)| id.as_str()).collect();
    let mut nodes: Vec<String> = target_ids.iter().map(|id| id.to_string()).collect();
    nodes.extend(returned_node(exec_plan, &target_ids, several_targets));
    nodes.sort_unstable();
    nodes.dedup();
    let mut paths: Vec<&str> = Vec::new();
    for node in &nodes {
        if let Some(keys) =
            barca_compile::selection::partition_refs(dag, node, all_outputs, selection)
        {
            paths.extend(keys.map(|(_, _, oref)| oref.path.as_str()));
        }
    }
    paths.sort_unstable();
    paths.dedup();
    paths
}

pub(super) struct FinalizeRun<'a> {
    pub(super) results: &'a mut RunResults,
    pub(super) spilled_outputs: &'a mut super::spilled_outputs::SpilledOutputs,
    pub(super) incremental: Option<&'a crate::incremental::Incremental>,
    /// The generation the run opened at, when it records its resolutions.
    pub(super) resolved_from: Option<i64>,
    pub(super) proven_cached: usize,
    /// What the run read ([`crate::persist::RunLedger::touched`]): the artifacts handed to
    /// its steps as inputs, and every output of the nodes it returns (`returned`, their base
    /// ids; `None` under a tick, which returns its targets to nobody).
    pub(super) read_paths: &'a std::collections::HashSet<String>,
    pub(super) returned: Option<&'a std::collections::HashSet<String>>,
    pub(super) pool: barca_engine::io_loop::EngineLoop,
    pub(super) recorder: StepRecorder,
    pub(super) pb: &'a Option<indicatif::ProgressBar>,
    pub(super) agent_mode: bool,
    pub(super) steps_executed: usize,
    pub(super) completed_steps: usize,
    pub(super) total_steps: usize,
    pub(super) cancel: &'a CancellationToken,
    pub(super) phase_error: &'a Option<String>,
    pub(super) step_failure: &'a Option<(String, String)>,
    pub(super) store: &'a mut Option<StoreSync>,
    pub(super) store_paths: &'a mut HashMap<String, String>,
    pub(super) transfer_error: &'a mut Option<String>,
    pub(super) uploads: &'a mut Option<barca_store::results::UploadsReport>,
    pub(super) metadata_seconds: &'a mut Option<f64>,
    /// The run's spans after its steps (#1160), and when the steps' span ended.
    pub(super) timings: &'a mut barca_store::results::RunTimings,
    pub(super) timed_to: f64,
    pub(super) cached_node_ids: &'a std::collections::HashSet<String>,
    pub(super) t0: Instant,
    pub(super) cost_model: &'a barca_engine::cost::CostModel,
    pub(super) run_id: &'a str,
    pub(super) command_label: &'a str,
    pub(super) file_args: &'a [String],
    pub(super) target_label: &'a Option<String>,
    pub(super) decide_state: &'a DecideState,
    pub(super) db_path: &'a str,
    pub(super) logs_buffer: &'a mut barca_db::run_logs::Recorder,
    pub(super) telemetry: &'a [(String, Box<dyn crate::telemetry::Integration>)],
    pub(super) dag: &'a Dag,
    pub(super) run_started: std::time::SystemTime,
    pub(super) skipped_bases: &'a std::collections::HashSet<String>,
    pub(super) job_name: &'a str,
    /// The command's targets, (name, node id): what a `get` repairs in the store.
    pub(super) targets: &'a [(String, String)],
    pub(super) repaired_mismatches: &'a mut Vec<String>,
    pub(super) python: &'a std::path::Path,
    pub(super) cfg: &'a barca_model::config::ResolvedConfig,
    pub(super) interrupt: &'a barca_engine::interrupt::Interrupt,
    pub(super) trigger: &'a barca_model::trigger::Trigger,
    pub(super) server_owned: bool,
    /// The run's host: told when the run's rows are written (#654).
    pub(super) host: &'a dyn barca_engine::run_host::RunHost,
}

pub(super) async fn finalize_run(
    ctx: FinalizeRun<'_>,
    trace: impl Fn(&str),
) -> Result<f64, BarcaError> {
    let FinalizeRun {
        spilled_outputs,
        results,
        incremental,
        resolved_from,
        proven_cached,
        read_paths,
        returned,
        pool,
        recorder,
        pb,
        agent_mode,
        steps_executed,
        completed_steps,
        total_steps,
        cancel,
        phase_error,
        step_failure,
        store,
        store_paths,
        transfer_error,
        uploads,
        metadata_seconds,
        timings,
        timed_to,
        cached_node_ids,
        t0,
        cost_model,
        run_id,
        command_label,
        file_args,
        target_label,
        decide_state,
        db_path,
        logs_buffer,
        telemetry,
        dag,
        run_started,
        skipped_bases,
        job_name,
        targets,
        repaired_mismatches,
        python,
        cfg,
        interrupt,
        trigger,
        server_owned,
        host,
    } = ctx;
    macro_rules! trace_point {
        ($($arg:tt)*) => { trace(&format!($($arg)*)); };
    }
    let (batch_lines, divided_lines) = batch_summary(results, logs_buffer);
    stop_workers(
        StopProgress {
            batch_lines: &batch_lines,
            divided_lines: &divided_lines,
            pool,
            pb,
            agent_mode,
            steps_executed,
            completed_steps,
            total_steps,
            // The run's wall time so far, not the sum of its steps' times (they overlap).
            wall_seconds: t0.elapsed().as_secs_f64(),
            cancel,
            phase_error,
            step_failure,
        },
        &trace,
    )
    .await;
    if store.is_some() || !telemetry.is_empty() || !results.task_skips.is_empty() {
        spilled_outputs.restore(&mut results.outputs)?;
    }
    repair_cached_targets(
        store,
        cancel,
        db_path,
        targets,
        cached_node_ids,
        &results.outputs,
        repaired_mismatches,
    )
    .await;
    checkpoint_before_long_drain(cancel, store.as_ref(), &recorder);
    let mut pending = Vec::new();
    let mut upload_error = None;
    let mut earlier = EarlierOutcome::default();
    let store_location = store
        .as_ref()
        .map(|s| barca_store::transfer::diagnostic_uri(s.layout.store_root()));
    let mut was_cancelled = drain_store(
        DrainStore {
            store,
            timeout_secs: cfg.transfer_timeout_secs,
            cancel,
            all_outputs: &mut results.outputs,
            store_paths,
            pending: &mut pending,
            upload_error: &mut upload_error,
            earlier: &mut earlier,
            logs: &mut *logs_buffer,
            run_id,
            failed: phase_error.is_some() || step_failure.is_some(),
        },
        &trace,
    )
    .await;
    let drained = t0.elapsed().as_secs_f64();
    timings.publish_seconds = drained - timed_to;
    // Stop the step recorder before persistence: the ledger below writes whatever it had not
    // written yet, and the backup checkpoints the WAL, which requires no other open handle
    // on the file. It stops before the pending uploads below are written, so a row it was
    // still writing cannot put an upload that failed back to "not confirmed yet".
    // Recording ends with the ledger and the logs below (`persist_run_done`).
    let recording_heartbeat = super::progress::Heartbeat::start(move |secs| {
        format!(
            "[barca] still recording this run's results in the metadata DB ({secs}s): {steps_executed} steps"
        )
    });
    let StoppedRecorder {
        recording,
        recorder_error,
        unwritten,
        estimates,
        checkpoint,
        replaced,
    } = stop_recorder(
        recorder,
        db_path,
        &mut pending,
        &earlier.not_uploaded,
        decide_state,
        run_id,
        &trace,
    )
    .await?;
    // What became of the earlier runs' results, now that every receipt is written: one that
    // another run computed again meanwhile was not recorded as uploaded.
    earlier.uploaded.retain(|at| !replaced.contains(at));
    if earlier.say_uploaded {
        // One that failed here was given back when it failed, and another run may have taken
        // it since: only the ones no run has uploaded or holds are still not uploaded.
        let left: std::collections::HashSet<String> =
            barca_db::pending_uploads::retryable(db_path, Some(run_id))
                .await?
                .into_iter()
                .map(|p| p.store_path)
                .collect();
        let failed = earlier
            .not_uploaded
            .iter()
            .take(earlier.failed)
            .filter(|(at, _)| left.contains(at))
            .count();
        // Nothing to say of a run whose every failed upload another run took over.
        if failed > 0 || earlier.failed == 0 || !earlier.uploaded.is_empty() {
            logs_buffer.push_note(super::workers::said_of_earlier(
                earlier.uploaded.len(),
                failed,
                earlier.first_error.as_deref().filter(|_| failed > 0),
            ));
        }
    }
    let replaced_nodes: Vec<barca_db::pending_uploads::PendingUpload> = replaced
        .iter()
        .map(|at| barca_db::pending_uploads::PendingUpload {
            store_path: at.clone(),
            node_id: earlier.nodes.get(at).cloned().unwrap_or_default(),
            run_hash: None,
            run_id: None,
            local_path: String::new(),
            error: None,
        })
        .collect();
    if let Some(line) = super::workers::said_of_replaced(replaced_nodes.iter()) {
        logs_buffer.push_note(line);
    }
    // With a server: the runs those results held back are posted to its ledger now that
    // their objects are in the store (#507).
    if !earlier.uploaded.is_empty()
        && let Some(ledger) = barca_store::ledger::attached(cfg)
    {
        ledger.post_uploaded(cfg, &earlier.uploaded).await;
    }
    // A transfer that failed: the next run checks the store again (#593).
    if store_location.is_some() && (upload_error.is_some() || transfer_error.is_some()) {
        barca_store::gc::forget_store_check(cfg);
    }

    let steps_cached = cached_node_ids.len() + proven_cached;
    let elapsed = t0.elapsed().as_secs_f64();

    // Each sink a step wrote holds its run hash (`barca_db::sink_publications`).
    results.note_written_sinks(dag, decide_state.run_hashes());
    // What the run read gets its `last_read_at` with the ledger. A result read within the
    // last hour keeps its stamp (`cache::READ_STAMP_REFRESH`). The paths are borrowed: a run
    // that returns 400,000 keys made three copies of them for this (#655).
    let recent = &decide_state.recently_read;
    let spilled_paths = spilled_outputs.ledger_paths(results, returned, recent)?;
    let mut touched: Vec<&str> = read_paths
        .iter()
        .map(String::as_str)
        .chain(
            results
                .outputs
                .iter()
                .filter(|(id, _)| returned.is_some_and(|r| r.contains(recover::base_of(id))))
                .map(|(_, o)| o.path.as_str()),
        )
        .filter(|path| !recent.contains(*path))
        .collect();
    touched.extend(spilled_paths.iter().map(String::as_str));
    touched.sort_unstable();
    touched.dedup();
    let touched = &touched[..];
    // Build the immutable terminal projection only after uploads and recorder shutdown.
    let evidence = RunEvidence::new(results, dag, decide_state, cached_node_ids, cost_model)
        .with_unwritten_estimates(estimates);
    let mut ledger = results.ledger(
        LedgerContext {
            run_id,
            status: run_status(
                was_cancelled,
                phase_error.is_some() || step_failure.is_some() || transfer_error.is_some(),
                results,
                cached_node_ids,
            ),
            command: command_label,
            files: file_args,
            target: target_label.as_deref(),
            job: job_name,
            steps_total: total_steps,
            steps_executed,
            steps_cached,
            elapsed,
            cached_node_ids,
            decisions: decide_state,
            store_paths,
            touched,
            unwritten: &unwritten,
        },
        &evidence,
    );
    // Which stored result each of its steps resolved to (#1387): two values on the run's row
    // and, when no earlier run resolved alike, one row beside it. A run that cannot say is
    // recorded without them, and says so when asked.
    if matches!(ledger.status, "success" | "skipped")
        && let Some(from) = resolved_from
    {
        ledger.resolution = crate::resolutions::record(
            cfg,
            dag,
            from,
            incremental,
            decide_state.run_hashes(),
            cached_node_ids,
        )
        .await
        .unwrap_or_else(|error| {
            logs_buffer.push_note(format!(
                "[barca] warning: what this run's cached keys resolved to was not recorded: {error}"
            ));
            None
        });
    }
    // Why the run was cancelled, when whoever cancelled it said (`barca serve` stopping
    // before its drain finished): a line in the run's logs and `barca.reason` on its span.
    let cancel_reason = was_cancelled
        .then(barca_engine::interrupt::cancel_reason)
        .flatten();
    if let Some(reason) = &cancel_reason {
        logs_buffer.push_note(format!("[barca] run cancelled: {reason}"));
    }
    record_terminal(TerminalRecord {
        db_path,
        run_id,
        ledger: &ledger,
        logs_buffer,
        recording,
        batched: !batch_lines.is_empty(),
        metadata_seconds,
        shown: pb.is_some() || agent_mode,
        recorder_error,
    })
    .await?;
    // Every step the run executed has its row: the steps its workers reported that the
    // recorder had not written are given to the runs waiting on them now (#654). When the
    // write above failed they are not, and those runs execute them.
    host.steps_recorded(run_id);
    drop(recording_heartbeat);
    trace_point!("persist_run_done");

    if !telemetry.is_empty() {
        export_telemetry(ExportTelemetry {
            telemetry,
            ledger: &ledger,
            dag,
            run_started,
            clocks: &results.clocks,
            skipped_bases,
            file_args,
            cfg,
            incremental,
            cancel_reason,
            trigger,
            decide_state,
            targets,
            db_path,
        })
        .await;
        trace_point!("telemetry_exported");
    }

    // With a store: back the history up, here and in the store (RFC-0009). Only the local
    // copy failing, or Ctrl-C, can change the command's outcome; a failed upload is a warning
    // (#390), and the next backup sends the copy.
    let recorded = t0.elapsed().as_secs_f64();
    timings.record_seconds = recorded - drained;
    // A run that recorded no new result takes no backup (#554): nothing failed, nothing was
    // uploaded (no new artifact, no repair, no pending retry), every step it ran was a sensor
    // whose observation stayed unchanged, and every earlier run is in a backup the store
    // confirmed. Its run row reaches the store with the next backup.
    let nothing_new = cfg.backup_uri.is_some()
        && !was_cancelled
        && results.failures.is_empty()
        && step_failure.is_none()
        && phase_error.is_none()
        && transfer_error.is_none()
        && store.as_ref().is_some_and(|s| {
            s.client.uploads_queued() == 0 && s.unchanged_observations == steps_executed
        })
        && barca_store::backup::covered(cfg, run_id).await;
    if nothing_new {
        barca_store::backup::mark_covered(cfg, run_id);
        trace_point!("backup_skipped (no new result)");
    }
    // The checkpoint under way when the run stopped recording. A command of its own waits for
    // it below and then sends what changed since. A server's run does not: its backups are
    // the server's, on the server's interval.
    let deferred = cfg.defer_backup
        && !server_owned
        && !was_cancelled
        && results.failures.is_empty()
        && step_failure.is_none()
        && phase_error.is_none()
        && transfer_error.is_none()
        && upload_error.is_none()
        && pending.is_empty()
        && !interrupt.cancel.is_cancelled();
    let checkpoint = match checkpoint {
        Some(checkpoint)
            if cfg.backup_uri.is_some() && !nothing_new && !server_owned && !deferred =>
        {
            Some(checkpoint)
        }
        Some(checkpoint) => {
            checkpoint.stop().await;
            None
        }
        None => None,
    };
    let publish_error = if cfg.backup_uri.is_some()
        && !nothing_new
        && deferred
        && !interrupt.cancel.is_cancelled()
    {
        barca_store::backup::deferred::enqueue(cfg, run_id).await?;
        if interrupt.cancel.is_cancelled() {
            was_cancelled = true;
            crate::persist::cancel_recorded_run(db_path, &ledger).await?;
        }
        barca_model::errln!(
            "[barca] metadata backup deferred; the next local pipeline command retries it before its steps (steps and artifact publication finished)"
        );
        trace_point!("backup_deferred");
        None
    } else if cfg.backup_uri.is_some() && !nothing_new {
        backup_or_warn(
            FinalBackup {
                python,
                cfg,
                request: if server_owned {
                    barca_store::backup::Request::Routine
                } else {
                    barca_store::backup::Request::Final
                },
                checkpoint,
                run_id,
                ledger: &mut ledger,
                interrupt,
                cancelled: &mut was_cancelled,
            },
            &trace,
        )
        .await?
    } else {
        None
    };
    if store_location.is_some() || publish_error.is_some() {
        *uploads = uploads_left(
            db_path,
            run_id,
            &pending,
            store_location.as_deref(),
            upload_error,
            publish_error,
            was_cancelled,
        )
        .await?;
    }

    timings.backup_seconds = t0.elapsed().as_secs_f64() - recorded;
    // Propagate cancellation/worker error after persisting partial results.
    if was_cancelled {
        return Err(BarcaError::Cancelled);
    }
    if let Some(error) = phase_error {
        // Only the pool itself (e.g. no worker could be spawned) sets `phase_error`; user step
        // failures are in `step_failure`. Infra, not user code: exit 3.
        return Err(BarcaError::Other(format!("Worker failed: {error}")));
    }
    if let Some(error) = transfer_error.take() {
        return Err(BarcaError::Other(error));
    }

    Ok(elapsed)
}

/// The lines that end a run with batched calls, noted in its logs: one for each batched node,
/// and one for each node whose calls were divided. `stop_workers` prints them.
fn batch_summary(
    results: &mut RunResults,
    logs_buffer: &mut barca_db::run_logs::Recorder,
) -> (Vec<String>, Vec<String>) {
    results.settle_divided();
    let batch_lines: Vec<String> = results
        .batch_execution
        .iter()
        .map(|(node, calls)| batch_line(node, calls))
        .collect();
    // A node whose calls were divided says so at the end, whatever the output mode (#1192).
    let divided_lines: Vec<String> = results
        .batch_execution
        .iter()
        .filter_map(|(node, calls)| Some(divided_line(node, calls.divided.as_ref()?)))
        .collect();
    for line in batch_lines.iter().chain(&divided_lines) {
        logs_buffer.push_note(line.clone());
    }
    (batch_lines, divided_lines)
}

/// A `get` of a target that is cached here but missing from the store, or different there,
/// repairs the store from this machine's copy without a step running (RFC-0009). The
/// uploads are drained, and kept pending on failure, with the run's own (`drain_store`).
///
/// A run inside the store check window that started no helper (it transferred nothing)
/// does not ask the store either (#593).
async fn repair_cached_targets(
    store: &mut Option<StoreSync>,
    cancel: &CancellationToken,
    db_path: &str,
    targets: &[(String, String)],
    cached_node_ids: &std::collections::HashSet<String>,
    outputs: &HashMap<String, OutputRef>,
    repaired_mismatches: &mut Vec<String>,
) {
    if !cancel.is_cancelled()
        && let Some(s) = store.as_mut()
        && s.client.started()
    {
        // What is already pending was retried before the run; it is not repaired twice.
        let pending: std::collections::HashSet<String> = barca_db::pending_uploads::list(db_path)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.store_path)
            .collect();
        repair_targets(
            s,
            targets,
            cached_node_ids,
            outputs,
            &pending,
            repaired_mismatches,
        )
        .await;
    }
}

/// The steps are done. When many uploads are still unconfirmed the run is about to wait
/// for the store, and the recorder is still running: a checkpoint taken now, beside that
/// wait, leaves the backup at the end only the pages that change after it (#1192).
fn checkpoint_before_long_drain(
    cancel: &CancellationToken,
    store: Option<&StoreSync>,
    recorder: &StepRecorder,
) {
    if !cancel.is_cancelled()
        && let Some(s) = store
    {
        let at = s.client.upload_progress_reader().read();
        if at.queued.saturating_sub(at.answered) >= EARLY_CHECKPOINT_UPLOADS
            || at.queued_bytes.saturating_sub(at.bytes) >= EARLY_CHECKPOINT_BYTES
        {
            recorder.checkpoint_now();
        }
    }
}

/// Recorder shutdown evidence for terminal persistence and the continuing checkpoint.
struct StoppedRecorder {
    recording: f64,
    recorder_error: Option<BarcaError>,
    unwritten: Vec<barca_db::db::materializations::NewMaterialization>,
    estimates: Vec<(String, barca_model::node_estimate::NodeEstimate)>,
    checkpoint: Option<crate::persist::InFlight>,
    /// The store locations of the earlier runs' uploads this run made that another run had
    /// replaced ([`barca_db::pending_uploads::REPLACED`]): not uploaded results.
    replaced: std::collections::HashSet<String>,
}

/// Stop the step recorder, then settle the uploads the store confirmed and record the ones
/// still `pending` (and the earlier runs' ones in `earlier_not_uploaded`). Returns the time
/// the recorder spent recording, its error if it had one,
/// the rows it had not written, and the checkpoint that continues beside terminal recording.
async fn stop_recorder(
    recorder: StepRecorder,
    db_path: &str,
    pending: &mut [barca_db::pending_uploads::PendingUpload],
    earlier_not_uploaded: &[(String, barca_db::pending_uploads::Settled)],
    decide_state: &DecideState,
    run_id: &str,
    trace: &impl Fn(&str),
) -> Result<StoppedRecorder, BarcaError> {
    let recording = recorder.busy_seconds();
    let receipts = recorder.receipt_log();
    let (unwritten, stopped) = recorder.finish_keeping_checkpoint().await;
    let (checkpoint, recorder_error) = match stopped {
        Ok(checkpoint) => (Some(checkpoint), None),
        Err(e) => (None, Some(e)),
    };
    trace("recorder_stopped");
    // A row the recorder did not write at its store location is behind its pending upload
    // all the same.
    barca_db::pending_uploads::record(db_path, &unwritten.owed).await?;
    // Every upload the store confirmed is settled, whether or not the recorder got to it
    // (#1006): what stays pending is what failed, was abandoned, or was never confirmed.
    // The recorder has written most of them as they came.
    let mut replaced: std::collections::HashSet<String> =
        barca_db::pending_uploads::settle(db_path, &receipts.unwritten())
            .await?
            .into_iter()
            .collect();
    replaced.extend(receipts.replaced());
    // An earlier run's result this run took and the store did not confirm (#1323) stays
    // pending, with why: it is no longer in flight by this run.
    barca_db::pending_uploads::settle(db_path, earlier_not_uploaded).await?;
    // Before the rows: a result recorded with a store location whose upload failed is always
    // known to be pending. (A crash in between leaves a pending upload with no row, which the
    // next command uploads harmlessly.)
    for p in pending.iter_mut() {
        p.run_hash = decide_state.run_hashes().get(&p.node_id).cloned();
        p.run_id = Some(run_id.to_string());
    }
    barca_db::pending_uploads::record(db_path, pending).await?;
    // In id order, as the end of the run always wrote them: a run that ends before the
    // recorder's first write records the same rows in the same order from run to run. (A
    // step computed twice keeps the order of its two rows.)
    let mut rows = unwritten.rows;
    rows.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    Ok(StoppedRecorder {
        recording,
        recorder_error,
        unwritten: rows,
        estimates: unwritten.estimates,
        checkpoint,
        replaced,
    })
}

/// The status a run is recorded with. `failed`: the pool, a step or a transfer failed.
fn run_status(
    was_cancelled: bool,
    failed: bool,
    results: &RunResults,
    cached_node_ids: &std::collections::HashSet<String>,
) -> &'static str {
    if was_cancelled {
        "cancelled"
    } else if failed {
        "failed"
    } else if !results.task_skips.is_empty()
        && results
            .outputs
            .keys()
            .all(|id| cached_node_ids.contains(id))
    {
        "skipped"
    } else {
        "success"
    }
}

/// What `record_terminal` writes: the run's captured output and its ledger.
struct TerminalRecord<'a, 'run> {
    db_path: &'a str,
    run_id: &'a str,
    ledger: &'a RunLedger<'run>,
    logs_buffer: &'a mut barca_db::run_logs::Recorder,
    /// The time the step recorder spent recording, and its error if it had one.
    recording: f64,
    recorder_error: Option<BarcaError>,
    /// The run made batched calls: the time recording took is said and reported.
    batched: bool,
    metadata_seconds: &'a mut Option<f64>,
    /// The run prints its lines (a progress bar or `--agent`).
    shown: bool,
}

/// Write the run's logs, then its terminal ledger, then the lines noted since.
async fn record_terminal(ctx: TerminalRecord<'_, '_>) -> Result<(), BarcaError> {
    let TerminalRecord {
        db_path,
        run_id,
        ledger,
        logs_buffer,
        recording,
        recorder_error,
        batched,
        metadata_seconds,
        shown,
    } = ctx;
    // The captured output goes in before the terminal status: a reader that sees the run
    // finished finds its logs (#1164). Until then readers use the spool.
    db::insert_logs(db_path, run_id, logs_buffer.lines()).await?;
    let logged = logs_buffer.lines().len();
    let writing_ledger = std::time::Instant::now();
    persist_run(db_path, ledger).await?;
    if batched {
        let seconds = recording + writing_ledger.elapsed().as_secs_f64();
        *metadata_seconds = Some(seconds);
        let line = format!("[barca] metadata {seconds:.1}s recording this run's results");
        logs_buffer.push_note(line.clone());
        if shown {
            barca_model::run_line!(Always, "{line}");
        }
    }
    if let Some(error) = recorder_error {
        barca_model::run_line!(
            Always,
            "[barca] {error}; terminal results have been recorded"
        );
    }
    // Rust owns persistence: logs land in the DB regardless of how the run was triggered (CLI
    // or server). What was noted since the terminal status (the time recording it took) is
    // added now. The spool, which readers of a run in progress used, goes once the lines are in.
    let spool = logs_buffer.close_spool();
    db::append_logs(db_path, run_id, logs_buffer.lines(), logged).await?;
    if let Some(spool) = spool {
        let _ = std::fs::remove_file(spool);
    }
    Ok(())
}

/// What `export_telemetry` reports of the recorded run.
struct ExportTelemetry<'a, 'run> {
    telemetry: &'a [(String, Box<dyn crate::telemetry::Integration>)],
    ledger: &'a RunLedger<'run>,
    dag: &'a Dag,
    run_started: std::time::SystemTime,
    clocks: &'a HashMap<String, (f64, f64)>,
    skipped_bases: &'a std::collections::HashSet<String>,
    file_args: &'a [String],
    cfg: &'a barca_model::config::ResolvedConfig,
    incremental: Option<&'a crate::incremental::Incremental>,
    cancel_reason: Option<String>,
    trigger: &'a barca_model::trigger::Trigger,
    decide_state: &'a DecideState,
    targets: &'a [(String, String)],
    db_path: &'a str,
}

/// Hand the recorded run to the telemetry integrations.
async fn export_telemetry(ctx: ExportTelemetry<'_, '_>) {
    let ExportTelemetry {
        telemetry,
        ledger,
        dag,
        run_started,
        clocks,
        skipped_bases,
        file_args,
        cfg,
        incremental,
        cancel_reason,
        trigger,
        decide_state,
        targets,
        db_path,
    } = ctx;
    let mut report = telemetry_report(
        ledger,
        dag,
        crate::persist::TelemetryRun {
            started: run_started,
            clocks,
            skipped: skipped_bases,
            files: file_args,
            env: Some(&cfg.env),
        },
    );
    if let Some(incremental) = incremental {
        incremental.telemetry(dag, &mut report);
    }
    if report.reason.is_none() {
        report.reason = cancel_reason;
    }
    report.trigger = trigger.clone();
    // A tick reports as its scheduled node's job; its span names every target it ran.
    if decide_state.tick.is_some() {
        let mut names: Vec<String> = targets
            .iter()
            .map(|(_, id)| crate::telemetry::short_name(id).to_string())
            .collect();
        names.sort();
        names.dedup();
        report.targets = names;
    }
    let history = crate::telemetry::JobHistory::new(db_path);
    crate::telemetry::export(telemetry, &report, &history).await;
}

/// The backup at the end of a run (`final_backup`), with its failures turned into warnings:
/// `Ok(Some(why))` when the backup was not uploaded or failed, which the run reports in
/// `uploads.error`. Only a cancelled backup or an unusable database is an error of the run.
async fn backup_or_warn(
    ctx: FinalBackup<'_, '_>,
    trace: &impl Fn(&str),
) -> Result<Option<String>, BarcaError> {
    let cfg = ctx.cfg;
    match final_backup(ctx, trace).await {
        Ok(None) => Ok(None),
        Ok(Some(why)) => {
            barca_model::run_line!(
                Always,
                "[barca] warning: the metadata backup was not uploaded: {why}; the run is \
                 recorded on this machine, a copy is in {}, and the next backup uploads it",
                cfg.local_backup_dir().display()
            );
            Ok(Some(why))
        }
        Err(
            e @ (BarcaError::Cancelled | BarcaError::Db(_) | BarcaError::MetadataUnusable { .. }),
        ) => Err(e),
        Err(e) => {
            let e = e.to_string();
            let e = e.lines().next().unwrap_or_default().to_string();
            barca_model::run_line!(
                Always,
                "[barca] warning: the metadata backup failed: {e}; the run is recorded on \
                 this machine and the next backup tries again"
            );
            Ok(Some(format!("metadata backup failed: {e}")))
        }
    }
}

/// The line of a run whose steps are done and that turns to its uploads: how many it made,
/// `from_earlier` of them taken from earlier runs, and how many the store has not answered
/// for, with their bytes (`unanswered`). When the store has answered for all of them the
/// run waits for nothing, and the line says so instead of a wait for 0: `all confirmed`, or
/// how many of the answers were failures (`failed`).
fn uploads_line(
    queued: usize,
    location: &str,
    timeout_secs: u64,
    from_earlier: usize,
    unanswered: (u64, u64),
    failed: u64,
) -> String {
    let from_earlier = match from_earlier {
        0 => String::new(),
        n => format!(", {n} of them from an earlier run"),
    };
    let wait = match unanswered {
        (0, _) if failed == 0 => "all confirmed".to_string(),
        (0, _) => format!("all answered, {failed} failed"),
        (waiting, bytes) => format!(
            "waiting for confirmation of {waiting} ({})",
            barca_store::text::human(bytes)
        ),
    };
    format!(
        "[barca] uploading {queued} artifacts to {location} (timeout {timeout_secs}s per attempt){from_earlier}; {wait}"
    )
}

/// Warn about the results this run did not upload (`pending`), and report what is left to
/// upload with the first error, for the run JSON's `uploads`.
async fn uploads_left(
    db_path: &str,
    run_id: &str,
    pending: &[barca_db::pending_uploads::PendingUpload],
    store_location: Option<&str>,
    upload_error: Option<String>,
    publish_error: Option<String>,
    was_cancelled: bool,
) -> Result<Option<barca_store::results::UploadsReport>, BarcaError> {
    // Not the uploads another run on this machine is still making.
    let left = barca_db::pending_uploads::retryable(db_path, Some(run_id)).await?;
    if !pending.is_empty() {
        let mut nodes: Vec<&str> = pending.iter().map(|p| p.node_id.as_str()).collect();
        nodes.sort_unstable();
        let shown = nodes
            .iter()
            .take(10)
            .copied()
            .collect::<Vec<_>>()
            .join(", ");
        let more = match nodes.len().saturating_sub(10) {
            0 => String::new(),
            n => format!(" and {n} more"),
        };
        barca_model::run_line!(
            Always,
            "[barca] warning: {} result{} not uploaded to {} ({shown}{more}): {}; {}, the \
             results are kept on this machine (`unsynced`, local only) and the next command \
             that uses the store uploads them",
            pending.len(),
            if pending.len() == 1 { "" } else { "s" },
            store_location.unwrap_or_default(),
            upload_error.as_deref().unwrap_or(if was_cancelled {
                CANCELLED_UPLOAD
            } else {
                "upload failed"
            }),
            if was_cancelled {
                "those steps finished"
            } else {
                "every step succeeded"
            },
        );
    }
    let error = match (upload_error, publish_error) {
        (Some(u), Some(p)) => Some(format!("{u}; {p}")),
        (u, p) => u.or(p),
    };
    Ok(barca_db::pending_uploads::report(&left, error))
}

/// Unconfirmed uploads at the end of the steps from which the wait for them is long enough
/// to take a metadata checkpoint beside it: a second or more at the rates measured (#1192).
const EARLY_CHECKPOINT_UPLOADS: u64 = 1000;
/// The same, by their bytes.
const EARLY_CHECKPOINT_BYTES: u64 = 256 * 1024 * 1024;

/// What to do when the artifact store cannot be reached before a run: the second line of the
/// error, so it is the envelope's `remediation` instead of the generic infra one.
pub(super) const STORE_PREFLIGHT_FIX: &str =
    concat!("Nothing ran. ", barca_store::store_sync::store_check_fix!());

pub(super) struct StopProgress<'a> {
    pub(super) batch_lines: &'a [String],
    /// The divided calls of each node (#1192), printed in every mode.
    pub(super) divided_lines: &'a [String],
    pub(super) pool: barca_engine::io_loop::EngineLoop,
    pub(super) pb: &'a Option<indicatif::ProgressBar>,
    pub(super) agent_mode: bool,
    pub(super) steps_executed: usize,
    pub(super) completed_steps: usize,
    pub(super) total_steps: usize,
    pub(super) wall_seconds: f64,
    pub(super) cancel: &'a CancellationToken,
    pub(super) phase_error: &'a Option<String>,
    pub(super) step_failure: &'a Option<(String, String)>,
}

pub(super) async fn stop_workers(ctx: StopProgress<'_>, trace: &impl Fn(&str)) {
    let StopProgress {
        batch_lines,
        divided_lines,
        mut pool,
        pb,
        agent_mode,
        steps_executed,
        completed_steps,
        total_steps,
        wall_seconds,
        cancel,
        phase_error,
        step_failure,
    } = ctx;
    macro_rules! trace_point { ($($arg:tt)*) => { trace(&format!($($arg)*)); }; }
    // All phases done (or aborted/cancelled) — release the worker pool before
    // persisting.
    let repeated_warnings = pool.take_repeated_warnings();
    pool.shutdown().await;
    trace_point!("pool_shutdown");

    // Finish progress bar. The end-of-run line is the same with and without --agent.
    if let Some(bar) = pb.as_ref() {
        bar.finish_and_clear();
    }
    // Library warnings the workers printed once and then suppressed (every mode).
    // The ten most repeated get a line each, so the summary cannot become the noise it removes.
    const SUMMARY_LINES: usize = 10;
    for (text, n) in repeated_warnings.iter().take(SUMMARY_LINES) {
        barca_model::run_line!(Always, "[barca] {n} more: {text}");
    }
    if repeated_warnings.len() > SUMMARY_LINES {
        let rest = &repeated_warnings[SUMMARY_LINES..];
        barca_model::run_line!(
            Always,
            "[barca] {} more: {} other repeated warnings",
            rest.iter().map(|(_, n)| n).sum::<u64>(),
            rest.len()
        );
    }
    let progress = (pb.is_some() || agent_mode) && steps_executed > 0;
    if progress {
        for line in batch_lines {
            barca_model::run_line!(Always, "{line}");
        }
    }
    for line in divided_lines {
        barca_model::run_line!(Always, "{line}");
    }
    if progress {
        let outcome = if cancel.is_cancelled() {
            RunOutcome::Cancelled
        } else if phase_error.is_some() || step_failure.is_some() {
            RunOutcome::Failed
        } else {
            RunOutcome::Done
        };
        barca_model::run_line!(
            Always,
            "{}",
            end_of_run_line(completed_steps, total_steps, wall_seconds, outcome)
        );
    }
}

/// Why a finished step's upload is pending after its run was cancelled (#1002).
pub(super) const CANCELLED_UPLOAD: &str = "the run was cancelled before the upload was confirmed";

pub(super) struct DrainStore<'a> {
    pub(super) timeout_secs: u64,
    pub(super) store: &'a mut Option<StoreSync>,
    pub(super) cancel: &'a CancellationToken,
    pub(super) all_outputs: &'a mut HashMap<String, OutputRef>,
    pub(super) store_paths: &'a mut HashMap<String, String>,
    /// Uploads that failed, or were abandoned by a cancel: kept pending, their steps recorded
    /// (#390, #1002).
    pub(super) pending: &'a mut Vec<barca_db::pending_uploads::PendingUpload>,
    /// The first upload failure's message, for the run's warning and `uploads.error`.
    pub(super) upload_error: &'a mut Option<String>,
    /// What became of the earlier runs' pending results this run took (#1323): the ones the
    /// store did not confirm, to settle with why, and the locations of the ones it did.
    pub(super) earlier: &'a mut EarlierOutcome,
    /// The run's logs: what the end of the run waits for is noted there when it waits for
    /// earlier runs' results, so `barca logs` of a run still `running` says why.
    pub(super) logs: &'a mut barca_db::run_logs::Recorder,
    pub(super) run_id: &'a str,
    /// A step of the run failed: the run waits for its own uploads and not for the earlier
    /// runs' results, which stay pending for the next command (#1323).
    pub(super) failed: bool,
}

/// See [`DrainStore::earlier`].
#[derive(Default)]
pub(super) struct EarlierOutcome {
    pub(super) not_uploaded: Vec<(String, barca_db::pending_uploads::Settled)>,
    pub(super) uploaded: std::collections::HashSet<String>,
    /// Store location -> node, of every one the run took.
    pub(super) nodes: HashMap<String, String>,
    /// The run waited for them and says what became of them (`said_of_earlier`), once the
    /// recorder has written the receipts: how many failed again, and the first error.
    pub(super) say_uploaded: bool,
    pub(super) failed: usize,
    pub(super) first_error: Option<String>,
}

/// Why an earlier run's result is still pending after a run that failed (#1323).
const FAILED_RUN_UPLOAD: &str = "the run failed and did not wait for the upload to be confirmed";

/// Warn that `left` earlier runs' results this run took are still pending for `why`.
fn warn_earlier_left(
    earlier: &EarlierOutcome,
    left: usize,
    location: &str,
    why: &str,
    logs: &mut barca_db::run_logs::Recorder,
) {
    if left == 0 {
        return;
    }
    let line = format!(
        "[barca] warning: {left} pending result{} from an earlier run still not uploaded to {location} ({} uploaded): {why}; {} kept on this machine and the next command that uses the store uploads {}",
        if left == 1 { "" } else { "s" },
        earlier.uploaded.len(),
        if left == 1 { "it is" } else { "they are" },
        if left == 1 { "it" } else { "them" },
    );
    barca_model::run_line!(Always, "{line}");
    logs.push_note(line);
}

pub(super) async fn drain_store(ctx: DrainStore<'_>, trace: &impl Fn(&str)) -> bool {
    let DrainStore {
        timeout_secs,
        store,
        cancel,
        all_outputs,
        store_paths,
        pending,
        upload_error,
        earlier,
        logs,
        run_id,
        failed,
    } = ctx;
    macro_rules! trace_point { ($($arg:tt)*) => { trace(&format!($($arg)*)); }; }
    let mut was_cancelled = cancel.is_cancelled();
    // The earlier runs' pending results this run took to upload beside its steps (#1323):
    // they are collected here with the run's own, and the lines below say how many they are.
    let took: HashMap<String, barca_store::store_sync::EarlierUpload> = store
        .as_ref()
        .map(|s| {
            s.earlier_owed()
                .map(|(at, e)| (at.clone(), e.clone()))
                .collect()
        })
        .unwrap_or_default();
    let superseded: HashMap<String, u64> = store
        .as_ref()
        .map(|s| {
            s.earlier
                .iter()
                .filter(|(_, e)| e.is_superseded())
                .map(|(at, e)| (at.clone(), e.bytes))
                .collect()
        })
        .unwrap_or_default();
    earlier.nodes = took
        .iter()
        .map(|(at, e)| (at.clone(), e.node_id.clone()))
        .collect();
    let released = |why: &str| barca_db::pending_uploads::Settled::Released {
        run: run_id.to_string(),
        error: why.to_string(),
    };
    // A run whose step failed reports that now: it waits for its own uploads, and leaves the
    // earlier runs' results that have no answer yet pending, as a cancelled run does.
    let mut left_by_failure = std::collections::HashSet::new();
    if failed
        && !was_cancelled
        && !took.is_empty()
        && let Some(s) = store.as_mut()
    {
        left_by_failure.extend(s.client.leave_unanswered(|key| took.contains_key(key)));
        s.left_earlier = !left_by_failure.is_empty();
    }

    // Artifact store, before anything is recorded: wait for every upload. A row points at an
    // object confirmed in the store, or at one this machine still has to upload (a
    // `pending_uploads` row, written before the row). The transfer client stays up to fetch
    // the final outputs below.
    //
    // Ctrl-C during the wait cancels the run like one during a step: the uploads still in
    // flight are abandoned and kept pending, their steps recorded.
    let drained = match store.as_mut() {
        Some(s) if !was_cancelled => {
            let queued = s.client.pending_uploads();
            let t_drain = Instant::now();
            let location = barca_store::transfer::diagnostic_uri(s.layout.store_root());
            // What is left when the steps are done: most uploads were confirmed while the run
            // went on (#1192), and the line says how many were not.
            let uploads = s.client.upload_progress_reader();
            let _heartbeat = (queued > 0).then(|| {
                let at = uploads.read();
                // The count and the size are of the same uploads: the ones with no answer.
                let line = uploads_line(
                    queued,
                    &location,
                    timeout_secs,
                    took.len() - left_by_failure.len(),
                    at.unanswered(),
                    at.failed,
                );
                barca_model::run_line!(Always, "{line}");
                if !took.is_empty() {
                    logs.push_note(line);
                }
                let location = location.clone();
                super::progress::Heartbeat::start(move |secs| {
                    let at = uploads.read();
                    format!(
                        "[barca] still waiting for artifact uploads to {location} ({secs}s): {} of {} confirmed ({} of {})",
                        at.answered,
                        at.queued,
                        barca_store::text::human(at.bytes),
                        barca_store::text::human(at.queued_bytes)
                    )
                })
            });
            let drain = s.client.drain();
            tokio::pin!(drain);
            let report = tokio::select! {
                biased;
                _ = cancel.cancelled() => None,
                report = &mut drain => Some(report),
            };
            trace_point!("store_sync_drained ({queued} uploads)");
            was_cancelled = report.is_none();
            report.map(|report| (report, t_drain))
        }
        _ => None,
    };
    if was_cancelled {
        if let Some(s) = store.take() {
            let layout = s.client.layout().clone();
            let location = barca_store::transfer::diagnostic_uri(layout.store_root());
            let (mut unconfirmed, hashes) = s.client.abort().await;
            // An earlier run's result the store had not confirmed stays pending, and is not
            // this run's step: the next command that opens the store takes it again.
            unconfirmed.retain(|key| {
                if took.contains_key(key) {
                    earlier
                        .not_uploaded
                        .push((key.clone(), released(CANCELLED_UPLOAD)));
                }
                !took.contains_key(key) && !superseded.contains_key(key)
            });
            // The ones a failed run had already left (cancelled while it waited for its own).
            for key in &left_by_failure {
                earlier
                    .not_uploaded
                    .push((key.clone(), released(CANCELLED_UPLOAD)));
            }
            earlier.uploaded = took
                .keys()
                .filter(|at| !earlier.not_uploaded.iter().any(|(left, _)| left == *at))
                .cloned()
                .collect();
            let left = earlier.not_uploaded.len();
            warn_earlier_left(earlier, left, &location, CANCELLED_UPLOAD, logs);
            for (node, sha256) in hashes {
                if let Some(oref) = all_outputs.get_mut(&node) {
                    oref.content_hash.get_or_insert(sha256);
                }
            }
            // A step that finished is computed, whoever stopped the run (a Ctrl-C, a server's
            // drain deadline before a requeue): its complete artifact is on this machine. Its
            // upload was abandoned, not failed, and is kept pending like a failed one (#390,
            // #1002): the row is recorded with the worker's digest, and the next command that
            // opens the store uploads the reusable local artifact path beside its own work, so
            // nothing is computed twice. The run's upload snapshots are not needed for that.
            for node in unconfirmed {
                let Some(oref) = all_outputs.get(&node) else {
                    store_paths.remove(&node);
                    continue;
                };
                let at = store_paths
                    .get(&node)
                    .cloned()
                    .or_else(|| layout.store_for(&oref.path));
                match at {
                    // An executed step's location is in `store_paths`; a cached target's repair
                    // upload (`repair_targets`) has none there, and keeps none.
                    Some(at) if std::path::Path::new(&oref.path).is_file() => {
                        pending.push(barca_db::pending_uploads::PendingUpload {
                            store_path: at,
                            node_id: node,
                            run_hash: None,
                            run_id: None,
                            local_path: oref.path.clone(),
                            error: Some(CANCELLED_UPLOAD.to_string()),
                        });
                    }
                    _ => {
                        all_outputs.remove(&node);
                        store_paths.remove(&node);
                    }
                }
            }
        }
    } else if let Some((mut report, t_drain)) = drained {
        // The earlier runs' results first: what the store confirmed was recorded as it
        // arrived (`StepRecorder::retried`); one that failed again stays pending with its
        // new error. They are not this run's artifacts, and are not counted as such below.
        if !took.is_empty() || !superseded.is_empty() {
            let mut first_error = None;
            let mut dropped_failures = Vec::new();
            report.failures.retain(|f| {
                if superseded.contains_key(&f.key) {
                    dropped_failures.push(f.key.clone());
                }
                if took.contains_key(&f.key) {
                    first_error.get_or_insert_with(|| f.message.clone());
                    // Given back when it failed (`StepRecorder::retry_failed`); again here
                    // in case that was not written. Only if still this run's: another run
                    // may have taken it since, and uploaded it.
                    earlier
                        .not_uploaded
                        .push((f.key.clone(), released(&super::workers::failed_upload(f))));
                }
                !took.contains_key(&f.key) && !superseded.contains_key(&f.key)
            });
            earlier.failed = earlier.not_uploaded.len();
            earlier.first_error = first_error;
            for key in &left_by_failure {
                earlier
                    .not_uploaded
                    .push((key.clone(), released(FAILED_RUN_UPLOAD)));
            }
            for (at, e) in &took {
                if !earlier.not_uploaded.iter().any(|(left, _)| left == at) {
                    earlier.uploaded.insert(at.clone());
                    report.transferred = report.transferred.saturating_sub(1);
                    report.bytes = report.bytes.saturating_sub(e.bytes);
                }
            }
            // An upload this run's own followed (`supersede_earlier`): whatever it answered,
            // the run's own upload of that location settles the result.
            let failed_superseded: std::collections::HashSet<&str> =
                dropped_failures.iter().map(String::as_str).collect();
            for (at, bytes) in &superseded {
                report.hashes.remove(at);
                if !failed_superseded.contains(at.as_str()) {
                    report.transferred = report.transferred.saturating_sub(1);
                    report.bytes = report.bytes.saturating_sub(*bytes);
                }
            }
            report.hashes.retain(|key, _| !took.contains_key(key));
            // Said when the recorder has written the receipts (`finalize_run`): one another
            // run computed again meanwhile is not an uploaded result.
            earlier.say_uploaded = took.len() > left_by_failure.len();
            if let Some(s) = store.as_ref() {
                let location = barca_store::transfer::diagnostic_uri(s.layout.store_root());
                warn_earlier_left(
                    earlier,
                    left_by_failure.len(),
                    &location,
                    FAILED_RUN_UPLOAD,
                    logs,
                );
            }
        }
        // The hash of the bytes that reached the store is recorded with the row, so any
        // machine can check its copy of the artifact against it.
        for (node, sha256) in &report.hashes {
            if let Some(oref) = all_outputs.get_mut(node) {
                oref.content_hash.get_or_insert_with(|| sha256.clone());
            }
        }
        if report.transferred > 0 {
            barca_model::run_line!(
                Always,
                "[barca] uploaded {} artifact{} ({}); waited {:.1}s at end of run",
                report.transferred,
                if report.transferred == 1 { "" } else { "s" },
                barca_store::text::human(report.bytes),
                t_drain.elapsed().as_secs_f64()
            );
        }
        // Every step that reached here succeeded; a failed upload does not undo that (#390).
        // The row is recorded with its store location like any other, and the upload is kept
        // pending: the next command that opens the store uploads it beside its own work.
        if !report.failures.is_empty() {
            let messages: Vec<&str> = report.failures.iter().map(|f| f.message.as_str()).collect();
            let remedy = transfer_remedy(&messages, "");
            for f in &report.failures {
                let error = format!(
                    "upload to {} failed ({} attempt{}): {}",
                    barca_store::transfer::diagnostic_uri(&f.store),
                    f.attempts,
                    if f.attempts == 1 { "" } else { "s" },
                    f.message
                );
                if upload_error.is_none() {
                    *upload_error = Some(match remedy.as_str() {
                        "" => error.clone(),
                        remedy => format!("{error} {remedy}"),
                    });
                }
                let Some(oref) = all_outputs.get(&f.key) else {
                    continue;
                };
                pending.push(barca_db::pending_uploads::PendingUpload {
                    store_path: f.store.clone(),
                    node_id: f.key.clone(),
                    run_hash: None,
                    run_id: None,
                    local_path: oref.path.clone(),
                    error: Some(error),
                });
            }
        }
    }

    was_cancelled
}

/// The backup at the end of a run. `Ok(Some(why))` when only its upload failed. Ctrl-C during it
/// cancels the command (the run is recorded as cancelled); a cancelled run's wrap-up backup
/// gets [`barca_engine::interrupt::WRAP_UP_LIMIT`], and a second Ctrl-C ends it at once.
pub(super) struct FinalBackup<'a, 'run> {
    pub(super) python: &'a std::path::Path,
    pub(super) cfg: &'a barca_model::config::ResolvedConfig,
    pub(super) request: barca_store::backup::Request,
    /// The run's checkpoint still under way, which the backup waits for: its copy is then
    /// in the store, and this backup sends the pages that changed since.
    pub(super) checkpoint: Option<crate::persist::InFlight>,
    pub(super) run_id: &'a str,
    pub(super) ledger: &'a mut RunLedger<'run>,
    pub(super) interrupt: &'a barca_engine::interrupt::Interrupt,
    pub(super) cancelled: &'a mut bool,
}

pub(super) async fn final_backup(
    ctx: FinalBackup<'_, '_>,
    trace: &impl Fn(&str),
) -> Result<Option<String>, BarcaError> {
    let FinalBackup {
        python,
        cfg,
        request,
        checkpoint,
        run_id,
        ledger,
        interrupt,
        cancelled,
    } = ctx;
    macro_rules! trace_point { ($($arg:tt)*) => { trace(&format!($($arg)*)); }; }
    let started = Instant::now();
    let until = if *cancelled {
        barca_model::process::Until {
            cancel: Some(&interrupt.abandon),
            deadline: Some(Instant::now() + barca_engine::interrupt::WRAP_UP_LIMIT),
        }
    } else {
        barca_model::process::Until::cancelled(&interrupt.cancel)
    };
    let wrap_up = *cancelled;
    // Whether `until` fired: the backup (its copy, or the upload of a copy already taken) was
    // stopped, which is not a store failure.
    let stopped = || {
        if wrap_up {
            interrupt.abandon.is_cancelled()
                || started.elapsed() >= barca_engine::interrupt::WRAP_UP_LIMIT
        } else {
            interrupt.cancel.is_cancelled()
        }
    };
    let heartbeat = {
        let size = std::fs::metadata(&cfg.db_path).map_or(0, |m| m.len());
        let to = cfg
            .backup_uri
            .as_deref()
            .map(barca_store::transfer::diagnostic_uri)
            .unwrap_or_default();
        super::progress::Heartbeat::start(move |secs| {
            format!(
                "[barca] still backing up the metadata DB ({}) to {to} ({secs}s)",
                barca_store::text::human(size)
            )
        })
    };
    // A checkpoint under way holds the database's backup admission and is uploading a copy
    // taken moments ago. Stopping it threw away what it had sent, and this backup then sent
    // those pages again, or the whole database when no earlier copy was close enough (#1272).
    // It ends by itself: confirmed, failed, out of its own time, or stopped by the
    // interrupt that also stops this backup (its token is a child of the run's).
    if let Some(checkpoint) = checkpoint {
        if checkpoint.under_way() {
            trace_point!("backup_waits_for_checkpoint");
        }
        if *cancelled {
            checkpoint.stop().await;
        } else {
            checkpoint.wait().await;
        }
    }
    let taken =
        barca_store::backup::take_requested(python, cfg, Some(run_id), request, until).await;
    drop(heartbeat);
    let taken = match taken {
        Ok(taken) if !(matches!(taken.upload, Some(Err(_))) && stopped()) => taken,
        Ok(_) | Err(BarcaError::Cancelled) => {
            if !wrap_up {
                // The run's work is done and recorded; the command was stopped during its
                // backup, so it is cancelled.
                ledger.status = "cancelled";
                cancel_recorded_run(&cfg.db_path, ledger).await?;
                *cancelled = true;
                barca_model::run_line!(
                    Always,
                    "[barca] the metadata backup was stopped; the run is recorded on this \
                     machine and the next backup takes it"
                );
            } else {
                barca_model::run_line!(
                    Always,
                    "[barca] the metadata backup did not finish ({}); the run is recorded on \
                     this machine and the next backup takes it",
                    if interrupt.abandon.is_cancelled() {
                        "stopped by a second interrupt".to_string()
                    } else {
                        format!(
                            "not within {}s",
                            barca_engine::interrupt::WRAP_UP_LIMIT.as_secs()
                        )
                    }
                );
            }
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    trace_point!("backup_done (written={})", taken.name.is_some());
    match taken.upload {
        Some(Ok(at)) if taken.name.is_some() => {
            barca_model::run_line!(
                Always,
                "[barca] backed up the metadata DB ({}{}) to {at} in {:.2}s",
                barca_store::text::human(taken.size_bytes),
                match &taken.sent {
                    Some(sent) if sent.base.is_some() => format!(
                        "; sent {} of changed pages",
                        barca_store::text::human(sent.bytes)
                    ),
                    _ => String::new(),
                },
                started.elapsed().as_secs_f64()
            );
            Ok(None)
        }
        Some(Err(why)) if wrap_up => {
            barca_model::run_line!(
                Always,
                "[barca] the metadata backup was not uploaded ({why}); the next backup uploads it"
            );
            Ok(None)
        }
        Some(Err(why)) => Ok(Some(why)),
        _ => Ok(None),
    }
}

/// For each target served from cache with a copy on this machine: ask the store for its
/// object, and upload this machine's copy when the store has none (`local_only`) or a
/// different one (`mismatch`, recorded in `repaired` for the changed-bytes warning). A local
/// copy that is not the one recorded is left to the fetch, which replaces it with the store's
/// (#247). A target with no copy here is fetched when its output is returned (`store_only`).
/// Only unpartitioned targets are checked.
pub(super) async fn repair_targets(
    s: &mut StoreSync,
    targets: &[(String, String)],
    cached: &std::collections::HashSet<String>,
    outputs: &HashMap<String, OutputRef>,
    pending: &std::collections::HashSet<String>,
    repaired: &mut Vec<String>,
) {
    // Every target that can be checked, then one round of questions to the store (#554).
    let mut checks: Vec<(&String, &OutputRef, String, u64, String)> = Vec::new();
    for (_, id) in targets {
        if !cached.contains(id) {
            continue;
        }
        let Some(oref) = outputs.get(id) else {
            continue;
        };
        let local = std::path::Path::new(&oref.path);
        let Ok(meta) = std::fs::metadata(local) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Some(store) = s.layout.store_for(&oref.path) else {
            continue;
        };
        if pending.contains(&store) || checks.iter().any(|c| c.2 == store) {
            continue;
        }
        let Ok(local_sha) = barca_model::hash::file_sha256(local) else {
            continue;
        };
        if oref.content_hash.as_deref().is_some_and(|h| h != local_sha) {
            continue;
        }
        checks.push((id, oref, store, meta.len(), local_sha));
    }
    if checks.is_empty() {
        return;
    }
    let stores: Vec<String> = checks.iter().map(|c| c.2.clone()).collect();
    let answers = s.client.stat_all(&stores).await;
    for ((id, oref, store, len, local_sha), answer) in checks.into_iter().zip(answers) {
        let differs = match answer {
            Ok(None) => false,
            Ok(Some((size, sha))) => {
                if size == len && sha.as_deref().is_none_or(|h| h == local_sha) {
                    continue;
                }
                true
            }
            // The store cannot say: leave it. `barca status` reports what it finds.
            Err(_) => continue,
        };
        barca_model::run_line!(
            Always,
            "[barca] {id}: {}; uploading this machine's copy to {}",
            if differs {
                "the artifact store holds different bytes"
            } else {
                "not in the artifact store"
            },
            barca_store::transfer::diagnostic_uri(&store)
        );
        s.client.upload(id, &oref.path);
        if differs {
            repaired.push(id.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::uploads_line;

    /// #1323: a run whose uploads were all answered while its steps ran printed
    /// `waiting for confirmation of 0 (0 B)`.
    #[test]
    fn the_uploads_line_names_a_wait_only_when_something_is_unanswered() {
        assert_eq!(
            uploads_line(3, "s3://b/a", 600, 2, (1, 2500), 1),
            "[barca] uploading 3 artifacts to s3://b/a (timeout 600s per attempt), 2 of them from an earlier run; waiting for confirmation of 1 (2.5 KB)"
        );
        assert_eq!(
            uploads_line(1, "s3://b/a", 600, 0, (0, 0), 0),
            "[barca] uploading 1 artifacts to s3://b/a (timeout 600s per attempt); all confirmed"
        );
        // Every upload answered and every answer a failure is not `all confirmed`.
        assert_eq!(
            uploads_line(3, "s3://b/a", 600, 3, (0, 0), 3),
            "[barca] uploading 3 artifacts to s3://b/a (timeout 600s per attempt), 3 of them from an earlier run; all answered, 3 failed"
        );
    }
}
