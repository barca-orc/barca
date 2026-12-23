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
    // With a server, its ledger decides this run's cache hits, and it reports a result only
    // once its object is in the store and its run is posted. The nodes this run plans:
    let ledger = barca_store::ledger::attached(cfg);
    let mut planned: std::collections::HashSet<String> = std::collections::HashSet::new();
    if ledger.is_some() {
        planned.extend(
            prepared
                .exec_plan
                .phases
                .iter()
                .flat_map(|p| &p.streams)
                .flat_map(|s| &s.steps)
                .map(|step| step.step_id.base_id().to_string()),
        );
    }
    let refreshed = Refreshed(&started.refresh_scope);
    if let Some(ledger) = ledger {
        // Their pending results that another run alive here holds are that run's to upload:
        // this one waits for them instead of computing them again (#1323).
        if await_held_uploads(cfg, ledger, cancel, &planned, &refreshed).await? {
            // The run that held them may have posted the runs they held back itself, after
            // this run asked the ledger: what it answered "not computed" is asked again.
            ledger.forget_misses();
            ledger
                .prefetch(barca_decide::cache::cone_keys(
                    &prepared.dag,
                    &prepared.exec_plan.phases,
                ))
                .await?;
        }
    }
    // A store checked in the last five minutes is not checked again (#593): the client starts
    // its helper at the first transfer, and a run that transfers nothing starts none. Results
    // an earlier command could not upload end that: the run takes them, as below.
    if started.store_checked
        && !barca_db::pending_uploads::retryable(db_path, Some(run_id))
            .await?
            .is_empty()
    {
        started.store_checked = false;
        started.transfer_start = Some(TransferClient::launch(python, cfg, run_id)?);
    }
    let mut earlier = Vec::new();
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
        // Results an earlier command computed here and could not upload (#390) are this
        // run's to upload now, beside its steps and not ahead of them (#1323): they are
        // queued when the recorder is up, below.
        // With a server, its ledger decides this run's cache hits, and it reports a result
        // only once its object is in the store: a pending result of a node this run plans
        // would be computed again. Those are uploaded before the steps are decided, and the
        // runs they held back are posted (#507). So are the pending results of the nodes a
        // `get -o url` returns, which it signs: that command takes no other, and the rest
        // stay for the next command (`returned_uploads_only`).
        let mut first_nodes = planned;
        if cfg.returned_uploads_only {
            first_nodes.extend(returned_nodes(prepared));
        }
        let is_first = |p: &barca_db::pending_uploads::PendingUpload| {
            first_nodes.contains(recover::base_of(&p.node_id))
        };
        let only_first = cfg.returned_uploads_only;
        let taken = match take_pending_uploads(cfg, client.layout(), run_id, |p| {
            !only_first || is_first(p)
        })
        .await
        {
            Ok(taken) => taken,
            Err(error) => {
                client.abort().await;
                return Err(error);
            }
        };
        let (first, beside): (Vec<_>, Vec<_>) = taken.into_iter().partition(is_first);
        if !first.is_empty() {
            match upload_and_wait(&mut client, db_path, cancel, &location, run_id, first).await {
                Ok(uploaded) => {
                    if let Some(ledger) = ledger {
                        ledger.post_uploaded(cfg, &uploaded).await;
                    }
                }
                Err(error) => {
                    client.abort().await;
                    return Err(error);
                }
            }
        }
        earlier = beside;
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
    let mut store = store;
    if let Some(s) = store.as_mut() {
        queue_earlier_uploads(s, &recorder, run_id, earlier);
        trace_point!(
            started.trace,
            "earlier_uploads_queued ({})",
            s.earlier.len()
        );
    }

    Ok((store, pool, datadog, recorder))
}

/// The step ids whose earlier results this run's `--refresh` supersedes (`refresh_scope`).
struct Refreshed<'a>(&'a [String]);

impl Refreshed<'_> {
    fn has(&self, p: &barca_db::pending_uploads::PendingUpload) -> bool {
        self.0
            .iter()
            .any(|id| *id == p.node_id || id == recover::base_of(&p.node_id))
    }
}

/// Take the pending results this run refreshes (`scope`) out of their runs' held ledger
/// posts, before the server is told of the refresh. The refresh revokes the earlier results
/// of those nodes on the server; a held post that arrived after it would record the earlier
/// copy as a result computed since, and the copy this run computes, at the same store
/// location, would then be the one the ledger does not hold. The uploads stay pending: the
/// object is uploaded as before, by this run or the one that holds it.
pub(super) async fn forget_refreshed(db_path: &str, scope: &[String]) -> Result<(), BarcaError> {
    let refreshed = Refreshed(scope);
    let paths: std::collections::HashSet<String> = barca_db::pending_uploads::list(db_path)
        .await?
        .into_iter()
        .filter(|p| refreshed.has(p))
        .map(|p| p.store_path)
        .collect();
    barca_store::ledger::posts::forget_steps(db_path, &paths).await
}

/// How often [`await_held_uploads`] looks at what the holding run has uploaded.
const HELD_POLL: std::time::Duration = std::time::Duration::from_millis(200);

/// Wait for the pending results of the nodes this run plans (`planned`) that another run
/// alive on this machine holds ([`barca_db::pending_uploads::held`]): that run uploads them
/// beside its steps, and no other run may (#1323). With a server, a result is a cache hit
/// only once its object is in the store and the run that computed it is posted, so without
/// the wait this run found no hit and computed the results again, beside the upload of the
/// earlier copy to the same store location.
///
/// It waits for those results and no others: the ones a held post of this machine carries
/// (uploading them is what gets the post sent), and the ones this run refreshes (it computes
/// them again whatever the ledger says, and must not upload beside the earlier copy). A step
/// the holding run computed itself is not waited for: its run is posted when it ends.
///
/// The wait ends when the holding run has settled them: uploaded (their held runs are then
/// posted here, before this run's steps are decided), or released, when that run was
/// cancelled, failed or died, and this run takes them as any other pending result
/// ([`take_pending_uploads`]). It gives up, with a warning, when the holding run has
/// confirmed nothing for `transfer_timeout`, the limit of one upload attempt: the run then
/// goes on as it did before, and computes again what the ledger does not have. Returns
/// whether it waited.
async fn await_held_uploads(
    cfg: &barca_model::config::ResolvedConfig,
    ledger: &barca_store::ledger::Ledger,
    cancel: &CancellationToken,
    planned: &std::collections::HashSet<String>,
    refreshed: &Refreshed<'_>,
) -> Result<bool, BarcaError> {
    use barca_db::pending_uploads::{PendingUpload, held};
    let db_path = &cfg.db_path;
    let all = held(db_path).await?;
    if all.is_empty() {
        return Ok(false);
    }
    let posted: std::collections::HashSet<String> =
        barca_store::ledger::posts::unsynced(db_path, ledger.url())
            .await?
            .into_iter()
            .flat_map(|post| post.steps)
            .filter_map(|step| step.path)
            .collect();
    let awaited: Vec<(PendingUpload, String)> = all
        .iter()
        .filter(|(p, _)| planned.contains(recover::base_of(&p.node_id)))
        .filter(|(p, _)| posted.contains(&p.store_path) || refreshed.has(p))
        .cloned()
        .collect();
    if awaited.is_empty() {
        return Ok(false);
    }
    let wanted: std::collections::HashSet<&str> =
        awaited.iter().map(|(p, _)| p.store_path.as_str()).collect();
    let location = barca_store::transfer::diagnostic_uri(&cfg.artifact_root);
    // What is still held of them, and by which runs.
    let describe = |left: &[(PendingUpload, String)]| {
        let mut runs: Vec<&str> = left.iter().map(|(_, run)| run.as_str()).collect();
        runs.sort_unstable();
        runs.dedup();
        format!(
            "{} pending result{} this run plans, held by run {} on this machine",
            left.len(),
            if left.len() == 1 { "" } else { "s" },
            runs.join(", ")
        )
    };
    barca_model::run_line!(
        Always,
        "[barca] waiting for pending uploads to {location}: {}",
        describe(&awaited)
    );
    let left = std::sync::Arc::new(std::sync::Mutex::new(describe(&awaited)));
    let said = left.clone();
    let waiting_at = location.clone();
    let _heartbeat = super::progress::Heartbeat::start(move |secs| {
        format!(
            "[barca] still waiting for pending uploads to {waiting_at} ({secs}s): {}",
            said.lock().unwrap()
        )
    });
    let limit = std::time::Duration::from_secs(cfg.transfer_timeout_secs);
    let mut progressed = std::time::Instant::now();
    // Anything the holding runs settle is progress, not only what this run waits for: its
    // results may be behind others in that run's queue.
    let mut held_before = all.len();
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(BarcaError::Cancelled),
            _ = tokio::time::sleep(HELD_POLL) => {}
        }
        let all = held(db_path).await?;
        let still: Vec<(PendingUpload, String)> = all
            .iter()
            .filter(|(p, _)| wanted.contains(p.store_path.as_str()))
            .cloned()
            .collect();
        if still.is_empty() {
            break;
        }
        if all.len() != held_before {
            held_before = all.len();
            progressed = std::time::Instant::now();
            *left.lock().unwrap() = describe(&still);
        }
        if progressed.elapsed() >= limit {
            barca_model::run_line!(
                Always,
                "[barca] warning: no longer waiting for {}: nothing was confirmed for {}s (transfer_timeout); what the server does not have is computed again",
                describe(&still),
                limit.as_secs()
            );
            return Ok(true);
        }
    }
    drop(_heartbeat);
    // The ones that run uploaded: the runs they held back are posted now, and are hits for
    // this run. The ones it released are still pending, and this run takes them.
    let pending: std::collections::HashSet<String> = barca_db::pending_uploads::list(db_path)
        .await?
        .into_iter()
        .map(|p| p.store_path)
        .collect();
    let uploaded: Vec<PendingUpload> = awaited
        .into_iter()
        .map(|(p, _)| p)
        .filter(|p| !pending.contains(&p.store_path))
        .collect();
    let uploaded: std::collections::HashSet<String> =
        uploaded.into_iter().map(|p| p.store_path).collect();
    ledger.post_uploaded(cfg, &uploaded).await;
    Ok(true)
}

/// Why a pending result has nothing to upload any more, if so: its local file is gone, or
/// the store moved (another `[remote] uri`) and the object no longer belongs anywhere.
fn nothing_to_upload(
    layout: &barca_store::transfer::ArtifactLayout,
    p: &barca_db::pending_uploads::PendingUpload,
) -> Option<String> {
    if !std::path::Path::new(&p.local_path).is_file() {
        return Some(format!("its local file {} is gone", p.local_path));
    }
    (layout.store_for(&p.local_path).as_deref() != Some(&p.store_path)).then(|| {
        format!(
            "it belongs to another store ({})",
            barca_store::transfer::diagnostic_uri(&p.store_path)
        )
    })
}

/// Drop the pending uploads among `pending` that have nothing left to upload
/// ([`nothing_to_upload`]), with a warning each, and take them out of their runs' held ledger
/// posts. Returns the ones to upload and the store locations of the ones dropped.
async fn drop_gone(
    layout: &barca_store::transfer::ArtifactLayout,
    db_path: &str,
    pending: Vec<barca_db::pending_uploads::PendingUpload>,
) -> Result<
    (
        Vec<barca_db::pending_uploads::PendingUpload>,
        std::collections::HashSet<String>,
    ),
    BarcaError,
> {
    use barca_db::pending_uploads::Settled;
    let mut kept = Vec::new();
    let mut dropped = std::collections::HashSet::new();
    for p in pending {
        match nothing_to_upload(layout, &p) {
            Some(why) => {
                barca_model::run_line!(
                    Always,
                    "[barca] warning: dropped the pending upload of {}: {why}",
                    p.node_id
                );
                dropped.insert(p.store_path);
            }
            None => kept.push(p),
        }
    }
    let settled: Vec<(String, Settled)> = dropped
        .iter()
        .map(|at| (at.clone(), Settled::Dropped))
        .collect();
    barca_db::pending_uploads::settle(db_path, &settled).await?;
    barca_store::ledger::posts::forget_steps(db_path, &dropped).await?;
    Ok((kept, dropped))
}

/// The nodes whose results the command returns: its targets and, for a run with one target
/// or none, the node it returns.
fn returned_nodes(prepared: &Prepared) -> Vec<String> {
    let target_ids: Vec<&str> = prepared.targets.iter().map(|(_, id)| id.as_str()).collect();
    let mut nodes: Vec<String> = target_ids.iter().map(|id| id.to_string()).collect();
    nodes.extend(super::finalize::returned_node(
        &prepared.exec_plan,
        &target_ids,
        prepared.keep_going,
    ));
    nodes
}

/// Make the results earlier commands on this machine left pending (#390) that `take` accepts
/// this run's to upload ([`barca_db::pending_uploads::claim`]): no other run uploads the
/// same pending result while this run is alive. One whose local file is gone
/// has nothing left to upload and is dropped, and taken out of its run's held ledger post,
/// which is then posted (#507). Returns the ones to upload ([`queue_earlier_uploads`]).
async fn take_pending_uploads(
    cfg: &barca_model::config::ResolvedConfig,
    layout: &barca_store::transfer::ArtifactLayout,
    run_id: &str,
    take: impl Fn(&barca_db::pending_uploads::PendingUpload) -> bool,
) -> Result<Vec<barca_db::pending_uploads::PendingUpload>, BarcaError> {
    let taken = barca_db::pending_uploads::claim(&cfg.db_path, run_id, take).await?;
    if taken.is_empty() {
        return Ok(taken);
    }
    let (kept, dropped) = drop_gone(layout, &cfg.db_path, taken).await?;
    if let Some(ledger) = barca_store::ledger::attached(cfg) {
        ledger.post_uploaded(cfg, &dropped).await;
    }
    Ok(kept)
}

/// Queue the uploads this run took from earlier runs ([`take_pending_uploads`]), beside its
/// steps (#1323): no step waits for them. Before this, a run uploaded them and waited for
/// every one before it started a worker, and a slow store held a server's runs for as long.
///
/// The transfer helper sends them without standing in front of the run's own transfers
/// (`earlier` of `TransferRequest::Put`). Each confirmation is recorded as it arrives, like
/// one of the run's own; the end of the run waits for the rest with its own uploads
/// (`drain_store`), and says how many they are.
fn queue_earlier_uploads(
    store: &mut StoreSync,
    recorder: &StepRecorder,
    run_id: &str,
    earlier: Vec<barca_db::pending_uploads::PendingUpload>,
) {
    let mut bytes = 0;
    for p in earlier {
        let superseded = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let size = std::fs::metadata(&p.local_path).map_or(0, |m| m.len());
        let confirmed = recorder.retried(p.clone(), run_id.to_string());
        let behind = superseded.clone();
        let queued = store.client.upload_earlier(
            &p.store_path,
            &p.local_path,
            Box::new(move |receipt| {
                if !behind.load(std::sync::atomic::Ordering::Relaxed) {
                    confirmed(receipt.sha256.clone());
                }
            }),
        );
        if queued.is_some() {
            bytes += size;
            store.earlier.insert(
                p.store_path,
                barca_store::store_sync::EarlierUpload {
                    node_id: p.node_id,
                    bytes: size,
                    superseded,
                },
            );
        }
    }
    let queued = store.earlier.len();
    if queued > 0 {
        barca_model::run_line!(
            Always,
            "[barca] uploading {queued} pending result{} to {} from an earlier run ({}), beside this run's steps",
            if queued == 1 { "" } else { "s" },
            barca_store::transfer::diagnostic_uri(store.layout.store_root()),
            barca_store::text::human(bytes)
        );
    }
}

/// Upload `pending` now and wait for them: for a command that needs those objects in the
/// store before it goes on ([`upload_pending`], and a run whose server's ledger decides its
/// cache hits). The wait is for these objects and no others, each attempt within
/// `transfer_timeout`, and says what it is waiting for. One that fails again stays pending
/// with its new error. `pending` are `run`'s ([`barca_db::pending_uploads::claim`]): one
/// another run computed again meanwhile is not recorded as uploaded, and stays pending.
/// Returns the store locations of the ones uploaded.
async fn upload_and_wait(
    client: &mut TransferClient,
    db_path: &str,
    cancel: &CancellationToken,
    location: &str,
    run: &str,
    pending: Vec<barca_db::pending_uploads::PendingUpload>,
) -> Result<std::collections::HashSet<String>, BarcaError> {
    use barca_db::pending_uploads::Settled;
    let mut done = std::collections::HashSet::new();
    let mut settled = Vec::new();
    let queued: Vec<&str> = pending
        .iter()
        .filter(|p| client.upload(&p.store_path, &p.local_path).is_some())
        .map(|p| p.store_path.as_str())
        .collect();
    if !queued.is_empty() {
        barca_model::run_line!(
            Always,
            "[barca] uploading {} pending result{} to {location} from an earlier run",
            queued.len(),
            if queued.len() == 1 { "" } else { "s" }
        );
        // The command waits for these objects and no others; it says so while it does.
        let uploads = client.upload_progress_reader();
        let waiting_at = location.to_string();
        let _heartbeat = super::progress::Heartbeat::start(move |secs| {
            let at = uploads.read();
            format!(
                "[barca] still waiting for pending uploads to {waiting_at} ({secs}s): {} of {} confirmed ({} of {})",
                at.answered,
                at.queued,
                barca_store::text::human(at.bytes),
                barca_store::text::human(at.queued_bytes)
            )
        });
        let report = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                // Cancelled while it waited: they are no longer this run's, and the next
                // command takes them.
                let released: Vec<(String, Settled)> = queued
                    .iter()
                    .map(|at| {
                        (
                            at.to_string(),
                            Settled::Released {
                                run: run.to_string(),
                                error: super::finalize::CANCELLED_UPLOAD.to_string(),
                            },
                        )
                    })
                    .collect();
                barca_db::pending_uploads::settle(db_path, &released).await?;
                return Err(BarcaError::Cancelled);
            }
            report = client.drain() => report,
        };
        let failed = report.failures.len();
        for p in &pending {
            let at = p.store_path.as_str();
            if queued.contains(&at) && !report.failures.iter().any(|f| f.key == at) {
                done.insert(at.to_string());
                settled.push((
                    at.to_string(),
                    Settled::Retried {
                        run: run.to_string(),
                        upload: Box::new(p.clone()),
                        sha256: report.hashes.get(at).cloned(),
                    },
                ));
            }
        }
        let mut first_error = None;
        for f in report.failures {
            let error = failed_upload(&f);
            first_error.get_or_insert_with(|| f.message.clone());
            settled.push((f.key, Settled::Failed(error)));
        }
        let replaced = barca_db::pending_uploads::settle(db_path, &settled).await?;
        settled.clear();
        for at in &replaced {
            done.remove(at);
        }
        said_of_earlier(
            queued.len() - failed - replaced.len(),
            failed,
            first_error.as_deref(),
        );
        said_of_replaced(pending.iter().filter(|p| replaced.contains(&p.store_path)));
    }
    barca_db::pending_uploads::settle(db_path, &settled).await?;
    Ok(done)
}

/// The error a failed upload is kept pending with.
pub(super) fn failed_upload(f: &barca_store::transfer::TransferFailure) -> String {
    format!(
        "upload to {} failed ({} attempt{}): {}",
        barca_store::transfer::diagnostic_uri(&f.store),
        f.attempts,
        if f.attempts == 1 { "" } else { "s" },
        f.message
    )
}

/// Say what became of the earlier runs' pending results a command uploaded: `uploaded` of
/// them are in the store, `failed` are still pending, the first for `why`. Returns the line.
pub(super) fn said_of_earlier(uploaded: usize, failed: usize, why: Option<&str>) -> String {
    let line = match why {
        None => format!(
            "[barca] uploaded {uploaded} pending result{}",
            if uploaded == 1 { "" } else { "s" }
        ),
        Some(why) => format!(
            "[barca] {failed} pending result{} still not uploaded ({uploaded} uploaded): {why}",
            if failed == 1 { "" } else { "s" }
        ),
    };
    barca_model::run_line!(Always, "{line}");
    line
}

/// Say that `replaced` (earlier runs' pending results this command uploaded) were computed
/// again by another run meanwhile, so they are not recorded as uploaded
/// ([`barca_db::pending_uploads::REPLACED`]). Returns the line, when there is one.
pub(super) fn said_of_replaced<'a>(
    replaced: impl Iterator<Item = &'a barca_db::pending_uploads::PendingUpload>,
) -> Option<String> {
    let mut nodes: Vec<&str> = replaced.map(|p| p.node_id.as_str()).collect();
    if nodes.is_empty() {
        return None;
    }
    nodes.sort_unstable();
    let n = nodes.len();
    let line = format!(
        "[barca] warning: {n} pending result{} ({}) {} computed again by another run while this one uploaded the earlier copy: the store may hold the earlier copy; {} kept pending and the next command that uses the store uploads the current file{}",
        if n == 1 { "" } else { "s" },
        nodes.join(", "),
        if n == 1 { "was" } else { "were" },
        if n == 1 { "it is" } else { "they are" },
        if n == 1 { "" } else { "s" },
    );
    barca_model::run_line!(Always, "{line}");
    Some(line)
}

/// Upload this host's pending results (#390) among `store_paths` (artifact-store locations) now,
/// before something needs them in the store: `barca get -o url` signs only objects the store
/// holds. It waits for those objects and no others (#1323), each attempt within
/// `transfer_timeout`, and says what it is waiting for. Starts the transfer helper only when
/// one of them is pending; one that fails again stays pending with its new error, and the
/// caller finds it still missing from the store.
///
/// One a run alive on this machine holds is that run's: the command fails, naming the run,
/// since the object is not in the store until that run has uploaded it. The rows are taken
/// under an id of this command's own ([`barca_db::pending_uploads::claim`]) so that one
/// another run computes again meanwhile is not recorded as uploaded; no run is alive under
/// that id, so a run that starts meanwhile may take and upload the same result too.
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
    // Not what a run alive on this machine is still uploading itself (#1006, #1323).
    let held = barca_db::pending_uploads::held(&cfg.db_path).await?;
    let mut held = held
        .iter()
        .filter(|(p, _)| wanted.contains(p.store_path.as_str()));
    if let Some((p, run)) = held.next() {
        let more = match held.count() {
            0 => String::new(),
            n => format!(" ({n} more of the results asked for too)"),
        };
        return Err(BarcaError::Other(format!(
            "the result of {} is not in the store yet: run {run}, still running on this \
             machine, has its upload{more}\nRetry when that run has ended (`barca history` \
             lists it): it uploads the result beside its steps and records what the store \
             answered when it ends, and what it did not upload the next command does.",
            p.node_id
        )));
    }
    let id = db::generate_run_id();
    let pending = barca_db::pending_uploads::claim(&cfg.db_path, &id, |p| {
        wanted.contains(p.store_path.as_str())
    })
    .await?;
    if pending.is_empty() {
        return Ok(());
    }
    let mut client = TransferClient::launch(python, cfg, &id)?.connect().await?;
    let location = barca_store::transfer::diagnostic_uri(&cfg.artifact_root);
    let retried = async {
        let (pending, mut done) = drop_gone(client.layout(), &cfg.db_path, pending).await?;
        done.extend(
            upload_and_wait(&mut client, &cfg.db_path, cancel, &location, &id, pending).await?,
        );
        Ok::<_, BarcaError>(done)
    }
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
