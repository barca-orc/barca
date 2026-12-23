//! Starting the engine loop and its runtimes, the transfer helper and the step recorder for
//! a run, and the uploads an earlier run left pending.

use super::*;

/// The runtimes a run has, by the name a step's `invoke.runtime` gives: what
/// [`start_workers`] registers under the loop. A plan that names any other is refused when
/// the run is prepared ([`refuse_other_runtimes`]), before anything of the run exists.
pub(super) const RUNTIMES: [&str; 1] = [barca_engine::runtime::python::RUNTIME];

/// Refuse a plan with a step of a runtime the run will not have: a usage error (exit 2),
/// since running the same graph again cannot succeed with this barca.
pub fn refuse_other_runtimes(exec_plan: &ExecutionPlan) -> Result<(), BarcaError> {
    barca_engine::runtime::refuse_unregistered(
        &RUNTIMES,
        exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .map(|step| (step.step_id.display(), &*step.invoke)),
    )
    .map_err(BarcaError::Usage)
}

pub(super) async fn start_workers(
    request: &ExecuteRequest<'_>,
    prepared: &Prepared,
    started: &mut RunStart,
    pb: &Option<indicatif::ProgressBar>,
) -> Result<
    (
        Option<StoreSync>,
        barca_engine::io_loop::EngineLoop,
        Option<std::sync::Arc<crate::telemetry::datadog::Dispatch>>,
        StepRecorder,
    ),
    BarcaError,
> {
    let cfg = request.cfg;
    let python = request.python;
    let cancel = &started.cancel;
    let pool_size = prepared.pool_size;
    let run_id = &started.run_id;
    let telemetry = &started.telemetry;
    let job_name = &prepared.job_name;
    let db_path = &cfg.db_path;
    // Separate artifact store: workers still read and write only the local
    // artifact dir; the transfer helper uploads finished artifacts in the
    // background and fetches cache hits recorded by other machines.
    //
    // A store checked in the last five minutes is not checked again (#593): the client starts
    // its helper at the first transfer, and a run that transfers nothing starts none. Results
    // an earlier command could not upload end that: they are retried first, as below.
    if started.store_checked
        && !barca_db::pending_uploads::retryable(db_path, Some(run_id))
            .await?
            .is_empty()
    {
        started.store_checked = false;
        started.transfer_start = Some(TransferClient::launch(python, cfg, run_id)?);
    }
    let store: Option<StoreSync> = if started.store_checked {
        trace_point!(
            started.trace,
            "store_check_skipped (checked within {}s)",
            barca_store::gc::STORE_CHECK_WINDOW.as_secs()
        );
        Some(
            StoreSync::new(
                TransferClient::deferred(python, cfg, run_id)?,
                cancel.clone(),
            )
            .check_before_fetching(std::time::Duration::from_secs(
                cfg.transfer_timeout_secs.min(10),
            )),
        )
    } else if let Some(start) = started.transfer_start.take() {
        let mut client = start.connect().await?;
        let limit = std::time::Duration::from_secs(cfg.transfer_timeout_secs.min(10));
        let location = barca_store::transfer::diagnostic_uri(&cfg.artifact_root);
        barca_model::run_line!(
            Always,
            "[barca] checking artifact store {location} (timeout {}s)",
            limit.as_secs()
        );
        let checked = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(BarcaError::Cancelled),
            checked = tokio::time::timeout(limit, client.preflight()) => match checked {
                Ok(Ok(())) => Ok(()),
                Ok(Err(why)) => Err(BarcaError::Other(format!(
                    "artifact store preflight at {location} failed: {why}\n{STORE_PREFLIGHT_FIX}"
                ))),
                Err(_) => Err(BarcaError::Other(format!(
                    "artifact store preflight at {location} timed out after {}s\n{STORE_PREFLIGHT_FIX}",
                    limit.as_secs()
                ))),
            },
        };
        if let Err(error) = checked {
            client.abort().await;
            barca_store::gc::forget_store_check(cfg);
            return Err(error);
        }
        barca_store::gc::remember_store_check(cfg);
        // Results an earlier command computed here and could not upload go first (#390), and
        // with a server, the runs they held back are posted to its ledger (#507).
        match retry_pending_uploads(&mut client, db_path, cancel, &location, None, Some(run_id))
            .await
        {
            Ok(settled) => {
                if let Some(ledger) = barca_store::ledger::attached(cfg) {
                    ledger.post_uploaded(cfg, &settled).await;
                }
            }
            Err(error) => {
                client.abort().await;
                return Err(error);
            }
        }
        Some(StoreSync::new(client, cancel.clone()))
    } else {
        None
    };
    // Where this machine keeps the local copies `barca gc` packed (`[cache] pack_small`): a
    // cache hit recorded in the store is read from its pack when it is there.
    let store = match store {
        Some(s) => {
            let packed = barca_store::mirror_packs::Index::new(s.layout.local_root());
            Some(s.with_packed(packed))
        }
        None => None,
    };
    trace_point!(
        started.trace,
        "store_sync_started (enabled={})",
        store.is_some()
    );
    // Store location of every output uploaded this run, by node id.
    // Set when an artifact cannot be fetched or uploaded: the run fails.
    let worker_artifact_root = match &store {
        Some(s) => s.layout.local_root().to_string_lossy().into_owned(),
        None => cfg.artifact_root.clone(),
    };

    let datadog = telemetry
        .iter()
        .any(|(name, _)| name == "datadog")
        .then(|| {
            std::sync::Arc::new(crate::telemetry::datadog::Dispatch::new(
                &prepared.dag,
                job_name,
                run_id,
            ))
        });
    // One loop for the whole run, and under it the run's runtimes ([`RUNTIMES`]). The Python
    // pool is persistent too: shared across phases so workers keep their interpreter (and
    // imported user modules) warm between phases.
    let io_config = barca_engine::io_loop::IoConfig {
        pool_size,
        sensor_pool: prepared.sensor_pool,
        capacity: prepared.capacity,
        memory_budget: cfg.memory_budget.map(|(bytes, _)| bytes),
        host: request.options.host.clone(),
        run_id: run_id.clone(),
        datadog: datadog.as_ref().map(|d| d.trace()),
    };
    let python_config = barca_engine::runtime::python::PythonConfig {
        python: python.to_path_buf(),
        run_id: run_id.clone(),
        artifact_root: worker_artifact_root,
        storage_options_json: cfg.storage_options_json.clone(),
        agent_mode: request.agent_mode,
        upload_snapshot_prefix: started
            .upload_snapshots
            .as_ref()
            .map(|s| s.prefix.to_string_lossy().into_owned()),
        sink_staging: Some(started.sink_staging.to_string_lossy().into_owned()),
        process_memory_budget: cfg.process_memory_budget,
        sink_staging_budget: cfg
            .sink_staging_max_size
            .resolve(&cfg.project_root.join(".barca")),
    };
    let mut runtimes = barca_engine::runtime::Runtimes::new(pool_size);
    runtimes
        .add(barca_engine::runtime::python::RUNTIME, |events| {
            barca_engine::runtime::python::PythonPool::start(python_config, events)
        })
        .map_err(BarcaError::Other)?;
    debug_assert!(runtimes.names().eq(RUNTIMES));
    let mut pool =
        barca_engine::io_loop::EngineLoop::start(io_config, runtimes).map_err(BarcaError::Other)?;
    // Finished steps are written to the local metadata DB while the run goes on (#214), and,
    // with a store, backed up on the minute checkpoint (RFC-0009).
    let backups = cfg.backup_uri.is_some().then(|| BackupCheckpoints {
        python: python.to_path_buf(),
        cfg: cfg.clone(),
        cancel: cancel.clone(),
    });
    let recorder = StepRecorder::start_with_backups(
        db_path.clone(),
        run_id.clone(),
        backups,
        crate::persist::Handoff::of(&request.options.host),
    );
    {
        // A step that runs for a while must not look hung: report it periodically.
        let bar = pb.clone();
        let lines = barca_model::lines::Lines::current();
        pool.on_running(Box::new(move |running| match &bar {
            Some(bar) if !bar.is_hidden() => {
                if let Some((id, secs)) = running.first() {
                    bar.set_message(format!("{} running {}s", short_name(id), *secs as u64));
                }
            }
            _ => {
                for (id, secs) in running {
                    lines.print(
                        barca_model::lines::LineWhen::Always,
                        format_args!("[barca] still running ({}s): {id}", *secs as u64),
                    );
                }
            }
        }));
    }
    trace_point!(started.trace, "pool_started");

    Ok((store, pool, datadog, recorder))
}

/// Upload what earlier commands on this machine left pending (#390), before this command's own
/// work, and wait for it. One that fails again stays pending with its new error; the run goes
/// on either way, and reports what is still pending when it ends. A pending result whose local
/// file is gone has nothing left to upload and is dropped, and taken out of its run's held
/// ledger post. Returns the store locations of the pending results uploaded or dropped.
pub(super) async fn retry_pending_uploads(
    client: &mut TransferClient,
    db_path: &str,
    cancel: &CancellationToken,
    location: &str,
    only: Option<&std::collections::HashSet<&str>>,
    this_run: Option<&str>,
) -> Result<std::collections::HashSet<String>, BarcaError> {
    use barca_db::pending_uploads::Settled;
    // Not what a run alive on this machine is still uploading itself (#1006).
    let mut pending = barca_db::pending_uploads::retryable(db_path, this_run).await?;
    if let Some(only) = only {
        pending.retain(|p| only.contains(p.store_path.as_str()));
    }
    if pending.is_empty() {
        return Ok(Default::default());
    }
    let mut settled = Vec::new();
    let mut queued: Vec<&str> = Vec::new();
    for p in &pending {
        let here = std::path::Path::new(&p.local_path).is_file();
        // The store moved (another `[remote] uri`): this object no longer belongs anywhere.
        let same_store = client.layout().store_for(&p.local_path).as_deref() == Some(&p.store_path);
        if !here || !same_store {
            barca_model::run_line!(
                Always,
                "[barca] warning: dropped the pending upload of {}: {}",
                p.node_id,
                if !here {
                    format!("its local file {} is gone", p.local_path)
                } else {
                    format!(
                        "it belongs to another store ({})",
                        barca_store::transfer::diagnostic_uri(&p.store_path)
                    )
                }
            );
            settled.push((p.store_path.clone(), Settled::Dropped));
            continue;
        }
        if client.upload(&p.store_path, &p.local_path).is_some() {
            queued.push(&p.store_path);
        }
    }
    if !queued.is_empty() {
        barca_model::run_line!(
            Always,
            "[barca] uploading {} pending result{} to {location} from an earlier run",
            queued.len(),
            if queued.len() == 1 { "" } else { "s" }
        );
        let report = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(BarcaError::Cancelled),
            report = client.drain() => report,
        };
        let failed = report.failures.len();
        for store_path in &queued {
            if !report.failures.iter().any(|f| f.key == *store_path) {
                let sha256 = report.hashes.get(*store_path).cloned();
                settled.push((store_path.to_string(), Settled::Uploaded(sha256)));
            }
        }
        let mut first_error = None;
        for f in report.failures {
            let error = format!(
                "upload to {} failed ({} attempt{}): {}",
                barca_store::transfer::diagnostic_uri(&f.store),
                f.attempts,
                if f.attempts == 1 { "" } else { "s" },
                f.message
            );
            first_error.get_or_insert_with(|| f.message.clone());
            settled.push((f.key, Settled::Failed(error)));
        }
        let uploaded = queued.len() - failed;
        match first_error {
            None => barca_model::run_line!(
                Always,
                "[barca] uploaded {uploaded} pending result{}",
                if uploaded == 1 { "" } else { "s" }
            ),
            Some(why) => barca_model::run_line!(
                Always,
                "[barca] {failed} pending result{} still not uploaded ({uploaded} uploaded): {why}",
                if failed == 1 { "" } else { "s" }
            ),
        }
    }
    barca_db::pending_uploads::settle(db_path, &settled).await?;
    let dropped: std::collections::HashSet<String> = settled
        .iter()
        .filter(|(_, s)| matches!(s, Settled::Dropped))
        .map(|(at, _)| at.clone())
        .collect();
    barca_store::ledger::posts::forget_steps(db_path, &dropped).await?;
    Ok(settled
        .into_iter()
        .filter(|(_, s)| !matches!(s, Settled::Failed(_)))
        .map(|(at, _)| at)
        .collect())
}

/// Upload this host's pending results (#390) among `store_paths` (artifact-store locations) now,
/// before something needs them in the store: `barca get -o url` signs only objects the store
/// holds. Starts the transfer helper only when one of them is pending; one that fails again
/// stays pending with its new error, and the caller finds it still missing from the store.
pub(crate) async fn upload_pending(
    python: &std::path::Path,
    cfg: &barca_model::config::ResolvedConfig,
    store_paths: &[String],
    cancel: &CancellationToken,
) -> Result<(), BarcaError> {
    if !cfg.remote_artifacts() {
        return Ok(());
    }
    let wanted: std::collections::HashSet<&str> = store_paths.iter().map(String::as_str).collect();
    let pending = barca_db::pending_uploads::list(&cfg.db_path).await?;
    if !pending
        .iter()
        .any(|p| wanted.contains(p.store_path.as_str()))
    {
        return Ok(());
    }
    let mut client = TransferClient::launch(python, cfg, &db::generate_run_id())?
        .connect()
        .await?;
    let location = barca_store::transfer::diagnostic_uri(&cfg.artifact_root);
    let retried = retry_pending_uploads(
        &mut client,
        &cfg.db_path,
        cancel,
        &location,
        Some(&wanted),
        None,
    )
    .await;
    match retried {
        Ok(settled) => {
            client.shutdown().await;
            if let Some(ledger) = barca_store::ledger::attached(cfg) {
                ledger.post_uploaded(cfg, &settled).await;
            }
            Ok(())
        }
        Err(error) => {
            client.abort().await;
            Err(error)
        }
    }
}

#[cfg(test)]
mod runtime_tests {
    use super::*;
    use barca_model::dag::DagParts;

    /// `a -> b`, written by hand with no frontend: each node does `invoke`.
    fn plan_of(invoke: [serde_json::Value; 2]) -> ExecutionPlan {
        let node = |id: &str, input: Option<&str>, invoke: &serde_json::Value| {
            let inputs: HashMap<&str, &str> = input.map(|up| ("x", up)).into_iter().collect();
            serde_json::json!({
                "id": id,
                "decl": {
                    "kind": "asset", "explicit_name": null, "description": null, "tags": {},
                    "freshness": {"type": "Always"}, "max_failures": null,
                    "schedule_timeout": null, "schedule_batch": null, "partitions": {},
                    "inherited_partitions": [], "batch": null, "sinks": [],
                    "artifact_serializer": null, "env": [], "timeout_seconds": 300,
                    "retries": 1, "retry_backoff_seconds": 0.0, "weight": 1,
                    "deterministic": true, "cutoff": false,
                },
                "resolved_inputs": inputs, "resolved_collected": {},
                "fingerprint": {"definition_hash": id, "components": []},
                "invoke": invoke,
                "findings": {"unused_inputs": [], "env_reads": []},
            })
        };
        let parts: DagParts = serde_json::from_value(serde_json::json!({
            "nodes": [node("a", None, &invoke[0]), node("b", Some("a"), &invoke[1])],
            "edges": [{"from": 0, "to": 1, "kind": "direct"}],
            "groups": [], "cannot_run": {},
        }))
        .expect("a graph as plain data");
        let dag = Dag::from_parts(parts).expect("a graph");
        barca_compile::planner::plan_for_nodes(
            &dag,
            &["a", "b"],
            &ResourceConfig {
                pool_size: 2,
                concurrency_groups: HashMap::new(),
            },
            None,
        )
    }

    /// #1205, stage 3: a plan is checked against the runtimes the run will register before
    /// anything of the run exists. A step of another runtime is a usage error (exit 2) that
    /// names the step and the runtime; a plan of Python steps passes.
    #[test]
    fn a_plan_with_a_step_of_a_runtime_the_run_does_not_have_is_a_usage_error() {
        let python = |name: &str| {
            serde_json::to_value(barca_model::python_content::function("p.py", name)).unwrap()
        };
        let sql = serde_json::json!({"runtime": "duckdb", "content": {"sql": "select 1"}});

        assert_eq!(RUNTIMES, ["python"]);
        refuse_other_runtimes(&plan_of([python("a"), python("b")])).expect("python runs");

        let refused = refuse_other_runtimes(&plan_of([python("a"), sql.clone()])).unwrap_err();
        assert!(matches!(refused, BarcaError::Usage(_)), "{refused:?}");
        assert_eq!(
            refused.to_string(),
            "b is a step of the runtime 'duckdb', which this barca does not have \
             (runtimes: python)"
        );
        let both = refuse_other_runtimes(&plan_of([sql.clone(), sql])).unwrap_err();
        assert_eq!(
            both.to_string(),
            "a is a step of the runtime 'duckdb', which this barca does not have \
             (runtimes: python) (1 more step too)"
        );
    }
}
