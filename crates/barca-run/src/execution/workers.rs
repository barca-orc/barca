//! Starting the engine loop and its runtimes, the transfer helper and the step recorder for
//! a run, and the uploads an earlier run left pending.

use super::*;

/// The runtimes a run has, by the name a step's `invoke.runtime` gives: what
/// [`start_workers`] registers under the loop. A plan that names any other is refused when
/// the run is prepared ([`refuse_other_runtimes`]), before anything of the run exists.
pub(super) const RUNTIMES: [&str; 2] = [
    barca_engine::runtime::python::RUNTIME,
    barca_engine::runtime::duckdb::RUNTIME,
];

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
    let mut first = First {
        ledger,
        planned,
        returned: Default::default(),
        refreshed: Refreshed(&started.refresh_scope),
        only: cfg.returned_uploads_only,
        posted: Default::default(),
    };
    if cfg.returned_uploads_only {
        first.returned.extend(returned_nodes(prepared));
    }
    // A store checked in the last five minutes is not checked again (#593): the client starts
    // its helper at the first transfer, and a run that transfers nothing starts none. Results
    // an earlier command could not upload end that: the run takes them, as below, or waits
    // for the ones it needs that another run has taken.
    if started.store_checked {
        first.read_posts(cfg).await?;
        // One read: a result is one this run could take, or one another run holds.
        let now = barca_db::pending_uploads::takeable_or_held(db_path, run_id, |p| first.takes(p))
            .await?;
        if !now.taken.is_empty() || now.held.iter().any(|(p, _)| first.waits_for(p)) {
            started.store_checked = false;
            started.transfer_start = Some(TransferClient::launch(python, cfg, run_id)?);
        }
    }
    // What is settled and may let a held post go, and whether the run waited for another.
    let mut settled: std::collections::HashSet<String> = Default::default();
    let mut waited = false;
    let mut awaited_returns = Vec::new();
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
        // queued when the recorder is up, below. The ones it must have in the store before
        // its steps are decided ([`First`]) are uploaded, or waited for, here.
        let taken = TakePending {
            cfg,
            run_id,
            cancel,
            location: &location,
            #[cfg(test)]
            at: None,
        }
        .run(&mut client, &mut first)
        .await;
        earlier = match taken {
            Ok(taken) => {
                settled = taken.settled;
                waited = taken.waited;
                awaited_returns = taken.returned;
                taken.beside
            }
            Err(error) => {
                client.abort().await;
                return Err(error);
            }
        };
        Some(StoreSync::new(client, cancel.clone()))
    } else {
        None
    };
    if let Some(ledger) = first.ledger {
        // The runs the pending results held back are posted now, before this run's steps
        // are decided: by this run or by the one that uploaded them, whichever gets there
        // first. A post with a result still pending stays held. That includes a post whose
        // results another run uploaded since this run asked the ledger and has not sent yet:
        // it was held when this run sent the others (`Ledger::prepare`).
        settled.extend(started.pending_at_lookup.iter().cloned());
        ledger.post_uploaded(cfg, &settled).await;
        if waited || !started.pending_at_lookup.is_empty() {
            // Another run may have uploaded a result that was pending when this run asked
            // the ledger, and posted its run since: what the ledger answered "not computed"
            // is asked again, now that every result this run needs is in the store, this
            // run's to upload, or given up on.
            ledger.forget_misses();
            ledger
                .prefetch(barca_decide::cache::cone_keys(
                    &prepared.dag,
                    &prepared.exec_plan.phases,
                ))
                .await?;
        }
        answer_awaited_returns(db_path, ledger, &awaited_returns).await?;
    }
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
        memory_default: cfg.memory_default.map_or(0, |(bytes, _)| bytes),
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
        sinks: cfg.sinks.as_setting(),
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
    runtimes
        .add(barca_engine::runtime::duckdb::RUNTIME, |events| {
            Ok(barca_engine::runtime::duckdb::Pool::new(
                events,
                cfg.local_artifact_dir.clone().into(),
                started.sink_staging.clone(),
                started.upload_snapshots.as_ref().map(|s| s.prefix.clone()),
            ))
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
        // The uploads a command on this machine waits for go next, the steps this run
        // computes among them (#1364).
        tokio::spawn(upload_awaited_first(
            db_path.clone(),
            run_id.clone(),
            s.client.upload_first(),
        ));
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

/// The pending results a run must have in the store before its steps are decided: the rest
/// it uploads beside them (#1323).
///
/// With a server, its ledger decides the run's cache hits, and reports a result only once
/// its object is in the store and the run that computed it is posted. A held post is sent
/// when none of its results is pending. So such a run needs, before its steps, every pending
/// result of each held post that carries a result of a node it plans: with one of them
/// still pending the post stays held and the planned node is computed again, which a run
/// that uploaded everything first never did. It also uploads the pending results of the
/// nodes it plans first, so that a step it computes again does not upload beside the earlier
/// copy. A `get -o url` needs the pending results of the nodes it returns, which it signs.
struct First<'a> {
    ledger: Option<&'a barca_store::ledger::Ledger>,
    /// The base ids of the nodes the run plans, with a server.
    planned: std::collections::HashSet<String>,
    /// The nodes a `get -o url` returns.
    returned: std::collections::HashSet<String>,
    refreshed: Refreshed<'a>,
    /// A `get -o url` takes these and no other pending result (`returned_uploads_only`).
    only: bool,
    /// The store locations of the results of this machine's held posts that carry a result
    /// of a planned node, as last read ([`Self::read_posts`]).
    posted: std::collections::HashSet<String>,
}

impl First<'_> {
    /// Read this machine's held posts again. Returns whether they name a store location the
    /// last read did not: a run that ended meanwhile left a post.
    async fn read_posts(
        &mut self,
        cfg: &barca_model::config::ResolvedConfig,
    ) -> Result<bool, BarcaError> {
        let Some(ledger) = self.ledger else {
            return Ok(false);
        };
        let mut grew = false;
        for post in barca_store::ledger::posts::unsynced(&cfg.db_path, ledger.url()).await? {
            let carries = post.steps.iter().any(|step| {
                step.status == "success"
                    && step.path.is_some()
                    && self.planned.contains(recover::base_of(&step.node_id))
            });
            if carries {
                for at in post.steps.into_iter().filter_map(|step| step.path) {
                    grew |= self.posted.insert(at);
                }
            }
        }
        Ok(grew)
    }

    /// Whether `p` is uploaded before the run's steps are decided.
    fn has(&self, p: &barca_db::pending_uploads::PendingUpload) -> bool {
        let node = recover::base_of(&p.node_id);
        self.posted.contains(&p.store_path)
            || self.planned.contains(node)
            || self.returned.contains(node)
    }

    /// Whether the run takes `p` at all.
    fn takes(&self, p: &barca_db::pending_uploads::PendingUpload) -> bool {
        !self.only || self.has(p)
    }

    /// Whether the run waits for `p`, which another run alive on this machine holds: a
    /// result of a held post it needs sent, or one it refreshes (it computes that again
    /// whatever the ledger says, and must not upload beside the earlier copy). A step the
    /// holding run computed itself is in no held post and is not waited for: its run is
    /// posted when it ends, so the wait would get no hit.
    ///
    /// A `get -o url` waits for the results it returns, with a server or without: it signs
    /// only an object the store holds, and the run that holds the upload is making it.
    fn waits_for(&self, p: &barca_db::pending_uploads::PendingUpload) -> bool {
        self.returned.contains(recover::base_of(&p.node_id))
            || self.ledger.is_some()
                && (self.posted.contains(&p.store_path)
                    || (self.planned.contains(recover::base_of(&p.node_id))
                        && self.refreshed.has(p)))
    }
}

/// Taking this machine's pending results for a run ([`TakePending::run`]).
struct TakePending<'a> {
    cfg: &'a barca_model::config::ResolvedConfig,
    run_id: &'a str,
    cancel: &'a CancellationToken,
    location: &'a str,
    /// Called at the named points of [`TakePending::run`], so a test can change the database
    /// between two of its steps.
    #[cfg(test)]
    at: Option<&'a runtime_tests::At>,
}

/// What [`TakePending::run`] did.
struct Taken {
    /// The pending results to upload beside the run's steps.
    beside: Vec<barca_db::pending_uploads::PendingUpload>,
    /// The store locations settled before the steps: uploaded or dropped by this run, or
    /// waited for.
    settled: std::collections::HashSet<String>,
    /// The run waited for another run's uploads.
    waited: bool,
    /// The pending results of the nodes a `get -o url` returns that it waited for.
    returned: Vec<barca_db::pending_uploads::PendingUpload>,
}

impl TakePending<'_> {
    #[cfg(test)]
    async fn stop_at(&self, point: &'static str) {
        if let Some(at) = self.at {
            at(point).await;
        }
    }

    /// Make the results earlier commands on this machine left pending (#390) this run's to
    /// upload ([`barca_db::pending_uploads::claim_or_held`]), upload the ones it needs before
    /// its steps ([`First`]) and wait for them, and return the others, to upload beside the
    /// steps ([`queue_earlier_uploads`]). One whose local file is gone has nothing left to
    /// upload and is dropped, and taken out of its run's held ledger post (#507).
    ///
    /// A needed result another run alive on this machine holds is that run's to upload:
    /// this one waits for it ([`wait_for_held`]) instead of computing it again. What to
    /// wait for is decided from the claim itself, not before it: one transaction puts every
    /// pending result of this machine in exactly one of three sets, this run's, another
    /// live run's, or one this run does not take. So a needed result is uploaded here or
    /// waited for, whatever other commands start at the same moment. When the wait ends the
    /// claim is made again, and takes what the holding run gave back (its upload failed,
    /// or it was cancelled or killed); that repeats until nothing needed is held by another
    /// run. The caller then sends the held posts and asks the ledger again.
    ///
    /// While it waits the run holds nothing it is not uploading: until nothing it needs is
    /// held by another run it takes only the results it uploads first, and the others, which
    /// it uploads beside its steps, once, after the last wait. A run that took those before
    /// it waited kept them idle for the whole wait, and two commands that each held, as such
    /// a result, one the other needed waited for each other until `transfer_timeout`, then
    /// both computed. When the read of the held posts after that last claim shows that the
    /// run must decide again, it gives those results back before it does
    /// ([`barca_db::pending_uploads::give_back`]).
    async fn run(
        &self,
        client: &mut TransferClient,
        first: &mut First<'_>,
    ) -> Result<Taken, BarcaError> {
        use barca_db::pending_uploads::PendingUpload;
        let cfg = self.cfg;
        let db_path = &cfg.db_path;
        first.read_posts(cfg).await?;
        // The store locations this run has uploaded, queued or kept for beside its steps:
        // each is tried once in a command.
        let mut tried: std::collections::HashSet<String> = Default::default();
        let mut beside: Vec<PendingUpload> = Vec::new();
        // What is settled and may let a held post go: uploaded or dropped here, or waited for.
        let mut settled: std::collections::HashSet<String> = Default::default();
        let mut waited = false;
        let mut returned: Vec<PendingUpload> = Vec::new();
        // The wait ended without the results (`wait_for_held`): the run does not wait again.
        let mut gave_up = false;
        // What the waits of this command have seen: one limit for all of them.
        let mut seen = HeldWait::default();
        loop {
            // Only what the run uploads before its steps. The answer still says, from the
            // same transaction, which results another live run holds, whatever they are.
            let claimed = barca_db::pending_uploads::claim_or_held(db_path, self.run_id, |p| {
                !tried.contains(&p.store_path) && first.has(p)
            })
            .await?;
            // A run that ended between the read of the posts and the claim left a post the
            // claim did not know: with it, claim again. What was taken stays this run's.
            if first.read_posts(cfg).await? {
                continue;
            }
            let (now, dropped) = drop_gone(client.layout(), db_path, claimed.taken).await?;
            settled.extend(dropped);
            tried.extend(now.iter().map(|p| p.store_path.clone()));
            if !now.is_empty() {
                settled.extend(
                    upload_and_wait(
                        client,
                        db_path,
                        self.cancel,
                        self.location,
                        self.run_id,
                        now,
                    )
                    .await?,
                );
            }
            let waiting: Vec<(PendingUpload, String)> = claimed
                .held
                .into_iter()
                .filter(|(p, _)| first.waits_for(p))
                .collect();
            if !waiting.is_empty() && !gave_up {
                waited = true;
                settled.extend(waiting.iter().map(|(p, _)| p.store_path.clone()));
                for (p, _) in &waiting {
                    let of_returned = first.returned.contains(recover::base_of(&p.node_id));
                    if of_returned && !returned.iter().any(|r| r.store_path == p.store_path) {
                        returned.push(p.clone());
                    }
                }
                #[cfg(test)]
                self.stop_at("waiting").await;
                let ledger = first.ledger.is_some();
                if wait_for_held(cfg, self.cancel, &waiting, ledger, &mut seen).await? {
                    continue;
                }
                gave_up = true;
            }
            // Nothing the run needs is held by another run, or it no longer waits: the rest
            // of what it takes, to upload beside its steps. A `get -o url` takes none.
            if !first.only {
                let rest = barca_db::pending_uploads::claim_or_held(db_path, self.run_id, |p| {
                    !tried.contains(&p.store_path) && !first.has(p)
                })
                .await?;
                #[cfg(test)]
                self.stop_at("claimed-beside").await;
                // A post left since the claim above may name one of these, or one another
                // run holds: decide again with it. The ones just taken are given back first
                // (#1364), and the claims that follow take them again, before the steps or
                // beside them: a wait that followed while this run kept them found it
                // holding results it was not uploading, and another command that needed one
                // of those waited for this run in turn.
                if first.read_posts(cfg).await? {
                    barca_db::pending_uploads::give_back(db_path, self.run_id, &rest.taken).await?;
                    continue;
                }
                let (later, dropped) = drop_gone(client.layout(), db_path, rest.taken).await?;
                settled.extend(dropped);
                tried.extend(later.iter().map(|p| p.store_path.clone()));
                beside.extend(later);
            }
            break;
        }
        Ok(Taken {
            beside,
            settled,
            waited,
            returned,
        })
    }
}

/// With a server, make this machine's record the answer for the results `awaited` a
/// `get -o url` returns and has waited for ([`TakePending::run`]), where the ledger has none
/// (#1364). A step is recorded here when it is computed and posted to the server when its
/// run ends, so while the run that computed it goes on the ledger does not have it: the
/// command waited for that run's upload, got no hit, computed the step again and uploaded a
/// second copy to the same store location. Only a result whose upload is no longer pending
/// counts (the store confirmed it); one the wait gave up on is computed again, as before.
async fn answer_awaited_returns(
    db_path: &str,
    ledger: &barca_store::ledger::Ledger,
    awaited: &[barca_db::pending_uploads::PendingUpload],
) -> Result<(), BarcaError> {
    if awaited.is_empty() {
        return Ok(());
    }
    let pending: std::collections::HashSet<String> = barca_db::pending_uploads::list(db_path)
        .await?
        .into_iter()
        .map(|p| p.store_path)
        .collect();
    let cache = barca_db::db::CacheReader::open(db_path).await?;
    for p in awaited {
        let Some(run_hash) = p.run_hash.as_deref() else {
            continue;
        };
        if pending.contains(&p.store_path) {
            continue;
        }
        let recorded = cache
            .lookup_output(&p.node_id, run_hash)
            .await
            .map_err(|e| BarcaError::Db(e.to_string()))?;
        if let Some(output) = recorded.filter(|output| output.path == p.store_path) {
            ledger.computed_here(&p.node_id, run_hash, output);
        }
    }
    Ok(())
}

/// How often [`wait_for_held`] looks at what the holding run has uploaded.
const HELD_POLL: std::time::Duration = std::time::Duration::from_millis(200);

/// What one look of [`wait_for_held`] found: the awaited results a live run still holds, and
/// everything each of the runs that hold them holds.
#[derive(Default)]
struct HeldLook {
    /// The awaited results still held, each with the run that holds it.
    awaited: std::collections::HashMap<String, String>,
    /// By holding run, the store locations it holds: its queue, the awaited ones included.
    theirs: std::collections::HashMap<String, std::collections::HashSet<String>>,
}

impl HeldLook {
    fn of(
        all: &[(barca_db::pending_uploads::PendingUpload, String)],
        wanted: &std::collections::HashSet<&str>,
    ) -> Self {
        let mut look = Self::default();
        for (p, run) in all {
            if wanted.contains(p.store_path.as_str()) {
                look.awaited.insert(p.store_path.clone(), run.clone());
                look.theirs.entry(run.clone()).or_default();
            }
        }
        for (p, run) in all {
            if let Some(held) = look.theirs.get_mut(run) {
                held.insert(p.store_path.clone());
            }
        }
        look
    }

    /// Whether this look shows progress towards the awaited results since `before`: one of
    /// them is no longer held, or a run that held some of them then and holds some now has
    /// settled a result it held (the awaited ones may be behind it in that run's queue).
    ///
    /// Nothing else is: a result a run that holds none of them settled or took, a result a
    /// holding run added (a step it computed), or another run now holding the awaited ones
    /// (#1364). Each of those restarted the limit, so a machine on which other runs came and
    /// went kept a command waiting for a run that uploaded nothing. A new holder is not
    /// progress, but restarts the limit once for each result ([`HeldWait::restarts`]).
    fn is_progress_since(&self, before: &Self) -> bool {
        before
            .awaited
            .keys()
            .any(|at| !self.awaited.contains_key(at))
            || self.theirs.iter().any(|(run, held)| {
                before
                    .theirs
                    .get(run)
                    .is_some_and(|had| had.iter().any(|at| !held.contains(at)))
            })
    }
}

/// What the waits of one command ([`wait_for_held`]) have seen, so that they share one limit:
/// a wait that ends because nothing awaited is held is followed by another when a third run
/// claimed a result before this one did.
#[derive(Default)]
struct HeldWait {
    /// The look before this one, of this wait or of the one before it.
    before: Option<HeldLook>,
    /// The run each awaited result was last seen held by.
    holder: std::collections::HashMap<String, String>,
    /// The awaited results whose change of holder has restarted the limit.
    taken_over: std::collections::HashSet<String>,
    /// How long there had been nothing that restarts the limit when the last wait ended.
    idle: std::time::Duration,
}

impl HeldWait {
    /// Whether the look `now` restarts the limit of the wait: it shows progress
    /// ([`HeldLook::is_progress_since`]), an awaited result is seen held for the first time,
    /// or one is held by another run than at the last look and that has not restarted the
    /// limit before (#1371).
    ///
    /// The run that takes a result over starts its upload from nothing, and the upload has
    /// `transfer_timeout` to itself: with what was left of the first holder's limit the
    /// command gave up and computed the result while that upload was in flight. Once for
    /// each result, so that runs taking results over from each other cannot keep a command
    /// waiting without end (#1364): from the second change on, only progress restarts it.
    fn restarts(&mut self, now: HeldLook) -> bool {
        let mut restarts = self
            .before
            .as_ref()
            .is_some_and(|before| now.is_progress_since(before));
        for (at, run) in &now.awaited {
            match self.holder.insert(at.clone(), run.clone()) {
                None => restarts = true,
                Some(had) if had != *run => restarts |= self.taken_over.insert(at.clone()),
                Some(_) => {}
            }
        }
        self.before = Some(now);
        restarts
    }
}

/// Wait for the pending results `waiting`, each with the run alive on this machine that
/// holds it ([`barca_db::pending_uploads::held`]), until none of them is held by a live run
/// other than this one: uploaded (the row is gone), or given back (the upload failed, or the
/// run was cancelled, failed or died), which the caller's next claim takes.
///
/// The holding run is told which ones are awaited
/// ([`barca_db::pending_uploads::ask_first`]), again when another run takes one over, and
/// uploads those next ([`upload_awaited_first`], #1364): the wait lasts as long as their own
/// uploads and the ones that run had started, not its whole backlog. The lines say how many
/// results that run still holds. It gives up, with a warning, when nothing restarted
/// the limit ([`HeldWait::restarts`]: progress towards them, or the first time another run
/// takes one over) for `transfer_timeout`, the limit of one upload attempt: the run then goes
/// on, and with a server (`ledger`) computes again what the ledger does not have. Returns
/// false then. `seen` is the command's, for all its waits: the limit goes on from one wait to
/// the next, less the time between them.
async fn wait_for_held(
    cfg: &barca_model::config::ResolvedConfig,
    cancel: &CancellationToken,
    waiting: &[(barca_db::pending_uploads::PendingUpload, String)],
    ledger: bool,
    seen: &mut HeldWait,
) -> Result<bool, BarcaError> {
    use barca_db::pending_uploads::{PendingUpload, held};
    let db_path = &cfg.db_path;
    let wanted: std::collections::HashSet<&str> =
        waiting.iter().map(|(p, _)| p.store_path.as_str()).collect();
    let location = barca_store::transfer::diagnostic_uri(&cfg.artifact_root);
    // What is still held of them, by which runs, and how much those runs hold in all.
    let describe = |left: &[&(PendingUpload, String)], all: &[(PendingUpload, String)]| {
        let mut runs: Vec<&str> = left.iter().map(|(_, run)| run.as_str()).collect();
        runs.sort_unstable();
        runs.dedup();
        let theirs = all
            .iter()
            .filter(|(_, run)| runs.contains(&run.as_str()))
            .count();
        format!(
            "{} pending result{} this run needs, held by run {} on this machine, which has {theirs} left to upload",
            left.len(),
            if left.len() == 1 { "" } else { "s" },
            runs.join(", "),
        )
    };
    let still_of = |all: &[(PendingUpload, String)]| -> usize {
        all.iter()
            .filter(|(p, _)| wanted.contains(p.store_path.as_str()))
            .count()
    };
    let all = held(db_path).await?;
    if still_of(&all) == 0 {
        return Ok(true);
    }
    let first_line = {
        let still: Vec<_> = all
            .iter()
            .filter(|(p, _)| wanted.contains(p.store_path.as_str()))
            .collect();
        describe(&still, &all)
    };
    barca_model::run_line!(
        Always,
        "[barca] waiting for pending uploads to {location}: {first_line}"
    );
    let left = std::sync::Arc::new(std::sync::Mutex::new(first_line));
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
    // The run each awaited result was held by when this wait asked for it first.
    let mut asked: std::collections::HashMap<String, String> = Default::default();
    ask_first(db_path, &all, &wanted, &mut asked).await;
    if !seen.restarts(HeldLook::of(&all, &wanted)) {
        // A later wait of the command that nothing restarts: the limit goes on.
        progressed = progressed.checked_sub(seen.idle).unwrap_or(progressed);
    }
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(BarcaError::Cancelled),
            _ = tokio::time::sleep(HELD_POLL) => {}
        }
        let all = held(db_path).await?;
        let still: Vec<_> = all
            .iter()
            .filter(|(p, _)| wanted.contains(p.store_path.as_str()))
            .collect();
        if still.is_empty() {
            // Uploaded, or given back: the next claim says which, and a wait that follows
            // (another run claimed them first) goes on with what is left of the limit.
            seen.idle = progressed.elapsed();
            return Ok(true);
        }
        // The line names the run that holds them now (another run took them over when the
        // first holder died) and what it has left.
        *left.lock().unwrap() = describe(&still, &all);
        ask_first(db_path, &all, &wanted, &mut asked).await;
        if seen.restarts(HeldLook::of(&all, &wanted)) {
            progressed = std::time::Instant::now();
        }
        if progressed.elapsed() >= limit {
            barca_model::run_line!(
                Always,
                "[barca] warning: no longer waiting for {}: nothing was confirmed for {}s (transfer_timeout); {}",
                describe(&still, &all),
                limit.as_secs(),
                if ledger {
                    "what the server does not have is computed again"
                } else {
                    "the command goes on without them"
                }
            );
            return Ok(false);
        }
    }
}

/// Tell the runs that hold the awaited results `wanted` (among `all`, what live runs hold) to
/// upload them next ([`barca_db::pending_uploads::ask_first`]): each once for the run that
/// holds it, kept in `asked`, so again when another run has it (it took the result over, or
/// computed it again). A mark that cannot be written is tried at the next look: the wait
/// goes on without it, for as long as the holder's queue.
async fn ask_first(
    db_path: &str,
    all: &[(barca_db::pending_uploads::PendingUpload, String)],
    wanted: &std::collections::HashSet<&str>,
    asked: &mut std::collections::HashMap<String, String>,
) {
    let fresh: Vec<(&str, &str)> = all
        .iter()
        .filter(|(p, run)| {
            wanted.contains(p.store_path.as_str()) && asked.get(&p.store_path) != Some(run)
        })
        .map(|(p, run)| (p.store_path.as_str(), run.as_str()))
        .collect();
    if fresh.is_empty() {
        return;
    }
    let at: Vec<&str> = fresh.iter().map(|(at, _)| *at).collect();
    if barca_db::pending_uploads::ask_first(db_path, &at)
        .await
        .is_ok()
    {
        asked.extend(
            fresh
                .into_iter()
                .map(|(at, run)| (at.to_string(), run.to_string())),
        );
    }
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

/// Queue the uploads this run took from earlier runs ([`TakePending::run`]), beside its
/// steps (#1323): no step waits for them. Before this, a run uploaded them and waited for
/// every one before it started a worker, and a slow store held a server's runs for as long.
///
/// The transfer helper sends them without standing in front of the run's own transfers
/// (`earlier` of `TransferRequest::Put`). Each confirmation is recorded as it arrives, like
/// one of the run's own; the end of the run waits for the rest with its own uploads
/// (`drain_store`), and says how many they are.
///
/// They are sent in the order queued, except the ones a command on this machine waits for,
/// which go next, as the run's own do ([`upload_awaited_first`], #1364).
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
        // One that fails again is given back when it fails, with its error: until the row
        // says so it reads as in flight by this run, and a command that waits for it would
        // wait until this run ended.
        let given_back = recorder.retry_failed(p.store_path.clone());
        let (failed_behind, failed_at) = (superseded.clone(), p.store_path.clone());
        let queued = store.client.upload_earlier(
            &p.store_path,
            &p.local_path,
            Box::new(move |receipt| {
                if !behind.load(std::sync::atomic::Ordering::Relaxed) {
                    confirmed(receipt.sha256.clone());
                }
            }),
            Box::new(move |message, attempts| {
                if !failed_behind.load(std::sync::atomic::Ordering::Relaxed) {
                    given_back(upload_failed(&failed_at, attempts, message));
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

/// How often a run with uploads the store has not answered looks for the ones a command
/// waits for ([`upload_awaited_first`]).
const AWAITED_POLL: std::time::Duration = std::time::Duration::from_millis(500);

/// While `run` has uploads its helper has not answered, the steps it computed and the
/// results earlier runs left pending ([`queue_earlier_uploads`]), have the ones a command on
/// this machine waits for ([`wait_for_held`] marks them,
/// [`barca_db::pending_uploads::ask_first`]) uploaded next.
///
/// The helper sends uploads in the order they were queued, so a command that needed the
/// last ones waited for the whole queue: 12 s for three results behind 320 others an earlier
/// run had left, against a store that took 2 s an upload, and 10 s for a `get -o url` of a
/// step the run had computed behind 320 of its own, where their own uploads take 2 s
/// (#1364). The run looks every [`AWAITED_POLL`] and names to its helper the ones awaited
/// then ([`UploadFirst::ask`]); the helper moves each once and leaves one it has started.
///
/// A run with nothing to upload reads nothing: the task waits until an upload is queued
/// ([`UploadFirst::unanswered`]), and looks only while one has no answer. It ends with the
/// run's transfer client.
///
/// [`UploadFirst::ask`]: barca_store::transfer::UploadFirst::ask
/// [`UploadFirst::unanswered`]: barca_store::transfer::UploadFirst::unanswered
async fn upload_awaited_first(
    db_path: String,
    run: String,
    first: barca_store::transfer::UploadFirst,
) {
    while first.unanswered().await {
        // A read that fails (the database is busy) is made again at the next look.
        let awaited = barca_db::pending_uploads::asked_first(&db_path, &run)
            .await
            .unwrap_or_default();
        if !first.ask(&awaited) {
            return;
        }
        tokio::time::sleep(AWAITED_POLL).await;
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
    upload_failed(&f.store, f.attempts, &f.message)
}

/// [`failed_upload`], of an upload to `store` that failed with `message` after `attempts`.
fn upload_failed(store: &str, attempts: u32, message: &str) -> String {
    format!(
        "upload to {} failed ({attempts} attempt{}): {message}",
        barca_store::transfer::diagnostic_uri(store),
        if attempts == 1 { "" } else { "s" },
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
/// One a run alive on this machine holds is that run's: the command's run waited for it
/// before its steps ([`First::waits_for`]), and one still held here (that wait gave up, or a
/// run took it since) fails the command, naming the run, since the object is not in the
/// store until that run has uploaded it. The rows are taken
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

    /// What a test does at a point of [`TakePending::run`].
    pub(super) type At = dyn Fn(&'static str) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync;

    type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

    /// A server no test here asks anything: only its URL is used, to read the held posts.
    struct Server;

    const SERVER: &str = "http://server.test";

    impl barca_store::ledger::LedgerTransport for Server {
        fn url(&self) -> &str {
            SERVER
        }
        fn health(
            &self,
        ) -> BoxFuture<
            '_,
            Result<barca_store::ledger::ServerHealth, barca_store::ledger::LedgerError>,
        > {
            panic!("not used")
        }
        fn lookup<'a>(
            &'a self,
            _: &'a barca_store::ledger::LookupRequest,
        ) -> BoxFuture<
            'a,
            Result<barca_store::ledger::LookupResponse, barca_store::ledger::LedgerError>,
        > {
            panic!("not used")
        }
        fn refresh<'a>(
            &'a self,
            _: &'a barca_store::ledger::RefreshRequest,
        ) -> BoxFuture<
            'a,
            Result<barca_store::ledger::RefreshAccepted, barca_store::ledger::LedgerError>,
        > {
            panic!("not used")
        }
        fn post_run<'a>(
            &'a self,
            _: &'a barca_store::ledger::LedgerPost,
        ) -> BoxFuture<
            'a,
            Result<barca_store::ledger::PostAccepted, barca_store::ledger::LedgerError>,
        > {
            panic!("not used")
        }
    }

    /// A server that has computed nothing: every pair asked is a miss.
    struct Empty;

    impl barca_store::ledger::LedgerTransport for Empty {
        fn url(&self) -> &str {
            SERVER
        }
        fn health(
            &self,
        ) -> BoxFuture<
            '_,
            Result<barca_store::ledger::ServerHealth, barca_store::ledger::LedgerError>,
        > {
            panic!("not used")
        }
        fn lookup<'a>(
            &'a self,
            _: &'a barca_store::ledger::LookupRequest,
        ) -> BoxFuture<
            'a,
            Result<barca_store::ledger::LookupResponse, barca_store::ledger::LedgerError>,
        > {
            Box::pin(async { Ok(Default::default()) })
        }
        fn refresh<'a>(
            &'a self,
            _: &'a barca_store::ledger::RefreshRequest,
        ) -> BoxFuture<
            'a,
            Result<barca_store::ledger::RefreshAccepted, barca_store::ledger::LedgerError>,
        > {
            panic!("not used")
        }
        fn post_run<'a>(
            &'a self,
            _: &'a barca_store::ledger::LedgerPost,
        ) -> BoxFuture<
            'a,
            Result<barca_store::ledger::PostAccepted, barca_store::ledger::LedgerError>,
        > {
            panic!("not used")
        }
    }

    /// #1364: with a server, a `get -o url` that waited for a live run's upload of the
    /// result it returns has this machine's record of it as its hit. The server has no
    /// record until that run ends, so the command computed the result again and uploaded a
    /// second copy. A result whose upload is still pending (the wait gave up), one this
    /// machine recorded elsewhere, and a pair the ledger was not asked about stay as the
    /// ledger answered.
    #[tokio::test]
    async fn an_awaited_result_a_live_run_uploaded_is_a_hit_before_its_run_is_posted() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = project(dir.path()).await;
        let db_path = &cfg.db_path;
        let layout = barca_store::transfer::ArtifactLayout::new(
            std::path::PathBuf::from(&cfg.local_artifact_dir),
            &cfg.artifact_root,
        );
        let in_flight = |node: &str| barca_db::pending_uploads::PendingUpload {
            error: Some(barca_db::pending_uploads::IN_FLIGHT.to_string()),
            ..pending(&layout, node, "h")
        };
        let (done, left, moved, unasked) = (
            in_flight("p.py:done"),
            in_flight("p.py:left"),
            in_flight("p.py:moved"),
            in_flight("p.py:unasked"),
        );
        {
            let (_db, conn) = barca_db::db::open_conn(db_path).await.unwrap();
            for (p, at) in [
                (&done, done.store_path.as_str()),
                (&left, left.store_path.as_str()),
                (&moved, "elsewhere/h.json"),
                (&unasked, unasked.store_path.as_str()),
            ] {
                conn.execute(
                    "INSERT INTO materializations (node_id, run_hash, run_id, status, \
                     artifact_path, artifact_format, artifact_size_bytes) \
                     VALUES (?1, 'h', 'h', 'success', ?2, 'json', 1)",
                    libsql::params![p.node_id.as_str(), at],
                )
                .await
                .unwrap();
            }
        }
        // Only the upload of `left` is still pending.
        barca_db::pending_uploads::record(db_path, std::slice::from_ref(&left))
            .await
            .unwrap();
        let ledger = barca_store::ledger::Ledger::new(Empty);
        let key = |p: &barca_db::pending_uploads::PendingUpload| (p.node_id.clone(), "h".into());
        ledger
            .prefetch(vec![key(&done), key(&left), key(&moved)])
            .await
            .unwrap();
        let cache = |ledger: &barca_store::ledger::Ledger| {
            let mut cfg = cfg.clone();
            cfg.ledger = Some(ledger.clone().attach());
            async move {
                barca_store::ledger::CacheReader::for_config(&cfg)
                    .await
                    .unwrap()
            }
        };
        let awaited = [done.clone(), left.clone(), moved.clone(), unasked.clone()];
        answer_awaited_returns(db_path, &ledger, &awaited)
            .await
            .unwrap();
        let reader = cache(&ledger).await;
        let hit = barca_store::ledger::lookup_cached(&reader, &done.node_id, "h")
            .await
            .expect("the result the live run uploaded");
        assert_eq!(hit.path, done.store_path);
        for miss in [&left, &moved, &unasked] {
            assert!(
                barca_store::ledger::lookup_cached(&reader, &miss.node_id, "h")
                    .await
                    .is_none(),
                "{}",
                miss.node_id
            );
        }
    }

    /// A project with a database, a store and a server, and nothing running.
    async fn project(dir: &std::path::Path) -> barca_model::config::ResolvedConfig {
        let mut cfg =
            barca_model::config::resolve_with(None, dir, barca_model::config::Vars::NONE).unwrap();
        cfg.db_path = dir.join("metadata.db").display().to_string();
        cfg.local_artifact_dir = dir.join("artifacts").display().to_string();
        cfg.artifact_root = dir.join("store/default/artifacts").display().to_string();
        cfg.remote_off = false;
        cfg.ledger = Some(barca_store::ledger::Ledger::new(Server).attach());
        barca_db::db::init_db(&cfg.db_path).await.unwrap();
        cfg
    }

    /// A run of this process, `running`: alive, so what it has in flight is held.
    async fn alive(db_path: &str, run: &str) {
        let (_db, conn) = barca_db::db::open_conn(db_path).await.unwrap();
        conn.execute(
            "INSERT INTO runs (run_id, command, files, status, pid, host) \
             VALUES (?1, 'get', '[]', 'running', ?2, ?3)",
            libsql::params![
                run,
                std::process::id() as i64,
                barca_model::process::local_host()
            ],
        )
        .await
        .unwrap();
    }

    /// The pending upload of `node`'s result, with its local file, as `run` left it when
    /// the store refused it.
    fn pending(
        layout: &barca_store::transfer::ArtifactLayout,
        node: &str,
        run: &str,
    ) -> barca_db::pending_uploads::PendingUpload {
        let name = node.rsplit(':').next().unwrap();
        let local = layout.local_root().join(name).join("aa").join("h.json");
        std::fs::create_dir_all(local.parent().unwrap()).unwrap();
        std::fs::write(&local, "1").unwrap();
        let local_path = local.display().to_string();
        barca_db::pending_uploads::PendingUpload {
            store_path: layout.store_for(&local_path).unwrap(),
            node_id: node.to_string(),
            run_hash: Some("h".to_string()),
            run_id: Some(run.to_string()),
            local_path,
            error: Some("denied".to_string()),
        }
    }

    /// The post of `run`, held on this machine for the uploads of `steps`.
    async fn held_post(
        db_path: &str,
        run: &str,
        steps: &[&barca_db::pending_uploads::PendingUpload],
    ) {
        let steps: Vec<serde_json::Value> = steps
            .iter()
            .map(|p| {
                serde_json::json!({
                    "node_id": p.node_id,
                    "run_hash": "h",
                    "status": "success",
                    "path": p.store_path,
                })
            })
            .collect();
        let body = serde_json::json!({
            "run": {
                "run_id": run,
                "command": "get",
                "status": "success",
                "started_at": "2026-12-24T00:00:00Z",
            },
            "steps": steps,
        });
        let (_db, conn) = barca_db::db::open_conn(db_path).await.unwrap();
        // The table as `barca_store::ledger::posts` creates it with a run's first post.
        conn.execute(
            "CREATE TABLE IF NOT EXISTS ledger_posts (
                client_run_id TEXT PRIMARY KEY,
                server TEXT NOT NULL,
                body TEXT NOT NULL,
                state TEXT NOT NULL,
                server_run_id TEXT,
                error TEXT,
                attempts INTEGER DEFAULT 0,
                created_at TEXT DEFAULT (datetime('now')),
                updated_at TEXT DEFAULT (datetime('now'))
            )",
            (),
        )
        .await
        .unwrap();
        barca_db::db::ledger_posts::upsert(
            &conn,
            run,
            SERVER,
            &body.to_string(),
            barca_store::ledger::posts::UNSYNCED,
            "",
            "not uploaded",
        )
        .await
        .unwrap();
    }

    /// #1364: a command that waits for another run holds no result it is not uploading,
    /// also when a run ends between its claim of the results it uploads beside its steps
    /// and its read of the held posts after it.
    ///
    /// Run `a` plans `p.py:a` and finds one pending result, of `p.py:other`, which it takes
    /// to upload beside its steps. Before it reads the held posts again, run `c` ends with
    /// the uploads of `p.py:a` and `p.py:n` refused, so its post is held, and run `h` takes
    /// those two. `a` now needs both and waits for `h`. It kept `p.py:other` in flight
    /// meanwhile: a second command that needed that one waited for `a`, and when `a` in
    /// turn waited for it (it held, the same way, a result of the post `a` needs) both
    /// waited until `transfer_timeout` and both computed.
    #[tokio::test]
    async fn a_command_that_waits_gives_back_what_it_took_to_upload_beside_its_steps() {
        use barca_db::pending_uploads as uploads;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let cfg = project(&root).await;
        let db_path = cfg.db_path.clone();
        let mut client =
            TransferClient::deferred(std::path::Path::new("python3"), &cfg, "a").unwrap();
        let layout = client.layout().clone();
        let other = pending(&layout, "p.py:other", "e");
        let (of_a, of_n) = (
            pending(&layout, "p.py:a", "c"),
            pending(&layout, "p.py:n", "c"),
        );
        uploads::record(&db_path, std::slice::from_ref(&other))
            .await
            .unwrap();
        alive(&db_path, "a").await;
        alive(&db_path, "h").await;

        // What `a` holds while it waits, by node.
        let held_while_waiting = std::sync::Arc::new(std::sync::Mutex::new(None::<Vec<String>>));
        let seen = held_while_waiting.clone();
        let ended = std::sync::atomic::AtomicBool::new(false);
        let (db, c_rows) = (db_path.clone(), [of_a.clone(), of_n.clone()]);
        let at = move |point: &'static str| -> std::pin::Pin<
            Box<dyn std::future::Future<Output = ()> + Send>,
        > {
            // Run `c` ends once: the claim is made again after the wait.
            let first_time = point == "claimed-beside"
                && !ended.swap(true, std::sync::atomic::Ordering::SeqCst);
            let (db, c_rows, seen) = (db.clone(), c_rows.clone(), seen.clone());
            Box::pin(async move {
                match point {
                    // Run `c` ends, and `h` takes what it left.
                    "claimed-beside" if first_time => {
                        uploads::record(&db, &c_rows).await.unwrap();
                        held_post(&db, "c", &[&c_rows[0], &c_rows[1]]).await;
                        let taken = uploads::claim(&db, "h", |_| true).await.unwrap();
                        assert_eq!(taken.len(), 2, "{taken:?}");
                    }
                    "waiting" => {
                        let mine: Vec<String> = uploads::held(&db)
                            .await
                            .unwrap()
                            .into_iter()
                            .filter(|(_, run)| run == "a")
                            .map(|(p, _)| p.node_id)
                            .collect();
                        *seen.lock().unwrap() = Some(mine);
                        // `h` uploads the two: the wait ends at its first look.
                        let done: Vec<(String, uploads::Settled)> = c_rows
                            .iter()
                            .map(|p| (p.store_path.clone(), uploads::Settled::Dropped))
                            .collect();
                        uploads::settle(&db, &done).await.unwrap();
                    }
                    _ => {}
                }
            })
        };
        let cancel = CancellationToken::new();
        let mut first = First {
            ledger: barca_store::ledger::attached(&cfg),
            planned: ["p.py:a".to_string()].into(),
            returned: Default::default(),
            refreshed: Refreshed(&[]),
            only: false,
            posted: Default::default(),
        };
        let taken = TakePending {
            cfg: &cfg,
            run_id: "a",
            cancel: &cancel,
            location: "store",
            at: Some(&at),
        }
        .run(&mut client, &mut first)
        .await
        .unwrap();

        assert_eq!(
            held_while_waiting.lock().unwrap().clone(),
            Some(Vec::new()),
            "what run a held while it waited for run h"
        );
        // It waited, and took the other result again after the wait, as it was.
        assert!(taken.waited);
        assert_eq!(taken.beside, vec![other.clone()]);
        assert!(
            taken.settled.contains(&of_a.store_path) && taken.settled.contains(&of_n.store_path)
        );
        let held: Vec<(String, String)> = uploads::held(&db_path)
            .await
            .unwrap()
            .into_iter()
            .map(|(p, run)| (p.node_id, run))
            .collect();
        assert_eq!(held, vec![("p.py:other".to_string(), "a".to_string())]);
        client.abort().await;
    }

    /// A result in flight by `run`: a step it computed, or an upload it took.
    fn in_flight(at: &str, run: &str) -> barca_db::pending_uploads::PendingUpload {
        barca_db::pending_uploads::PendingUpload {
            store_path: at.to_string(),
            node_id: format!("p.py:{at}"),
            run_hash: Some("h".to_string()),
            run_id: Some(run.to_string()),
            local_path: format!("/local/{at}"),
            error: Some(barca_db::pending_uploads::IN_FLIGHT.to_string()),
        }
    }

    /// #1364: what restarts the limit of a wait for results another run holds.
    #[test]
    fn only_progress_towards_the_awaited_results_restarts_the_limit_of_the_wait() {
        let wanted: std::collections::HashSet<&str> = ["w1", "w2"].into();
        let look = |held: &[(&str, &str)]| {
            let all: Vec<_> = held
                .iter()
                .map(|(at, run)| (in_flight(at, run), run.to_string()))
                .collect();
            HeldLook::of(&all, &wanted)
        };
        // Run `h` holds the two awaited results behind two others; run `u` holds its own.
        let start = [
            ("q1", "h"),
            ("q2", "h"),
            ("w1", "h"),
            ("w2", "h"),
            ("x1", "u"),
            ("x2", "u"),
        ];
        let progress = |now: &[(&str, &str)]| look(now).is_progress_since(&look(&start));
        assert!(!progress(&start));
        // An awaited result is settled, or the holder settles one ahead of them.
        assert!(progress(&[
            ("q1", "h"),
            ("q2", "h"),
            ("w2", "h"),
            ("x1", "u"),
            ("x2", "u")
        ]));
        assert!(progress(&[
            ("q2", "h"),
            ("w1", "h"),
            ("w2", "h"),
            ("x1", "u"),
            ("x2", "u")
        ]));
        // The holder settles one and records another: the number it holds is the same.
        assert!(progress(&[
            ("q2", "h"),
            ("q3", "h"),
            ("w1", "h"),
            ("w2", "h"),
            ("x1", "u"),
            ("x2", "u")
        ]));
        // Not progress: a run that holds none of them settles or adds a result,
        assert!(!progress(&[
            ("q1", "h"),
            ("q2", "h"),
            ("w1", "h"),
            ("w2", "h"),
            ("x1", "u")
        ]));
        assert!(!progress(&[
            ("q1", "h"),
            ("q2", "h"),
            ("w1", "h"),
            ("w2", "h"),
            ("x1", "u"),
            ("x2", "u"),
            ("x3", "u")
        ]));
        assert!(!progress(&[
            ("q1", "h"),
            ("q2", "h"),
            ("w1", "h"),
            ("w2", "h")
        ]));
        // the holder computes a step,
        assert!(!progress(&[
            ("q1", "h"),
            ("q2", "h"),
            ("q3", "h"),
            ("w1", "h"),
            ("w2", "h"),
            ("x1", "u"),
            ("x2", "u")
        ]));
        // or another run holds them now (`h` died and `t` took all it held; `u` took them):
        // that restarts the limit once, by another rule (`HeldWait::restarts`, below).
        assert!(!progress(&[
            ("q1", "t"),
            ("q2", "t"),
            ("w1", "t"),
            ("w2", "t"),
            ("x1", "u"),
            ("x2", "u")
        ]));
        assert!(!progress(&[
            ("w1", "u"),
            ("w2", "u"),
            ("x1", "u"),
            ("x2", "u")
        ]));
    }

    /// #1371: a run that takes an awaited result over restarts the limit of the wait, once
    /// for each result. Nothing here reads a clock: the limit restarts exactly when
    /// `HeldWait::restarts` says so.
    #[test]
    fn a_change_of_holder_restarts_the_limit_of_the_wait_once_for_each_result() {
        let wanted: std::collections::HashSet<&str> = ["w1", "w2"].into();
        let look = |held: &[(&str, &str)]| {
            let all: Vec<_> = held
                .iter()
                .map(|(at, run)| (in_flight(at, run), run.to_string()))
                .collect();
            HeldLook::of(&all, &wanted)
        };
        let mut seen = HeldWait::default();
        // The first look starts the limit; the same again does not restart it.
        let by_h = [("w1", "h"), ("w2", "h"), ("x1", "u")];
        assert!(seen.restarts(look(&by_h)));
        assert!(!seen.restarts(look(&by_h)));
        // `h` died and `t` took both: once, however many results changed hands.
        let by_t = [("w1", "t"), ("w2", "t"), ("x1", "u")];
        assert!(seen.restarts(look(&by_t)));
        assert!(!seen.restarts(look(&by_t)));
        // Runs that take them over from each other after that do not restart it: `t` died
        // and `v` took both, then `h2`, then `t` again.
        for run in ["v", "h2", "t", "v"] {
            assert!(
                !seen.restarts(look(&[("w1", run), ("w2", run), ("x1", "u")])),
                "the holder changed to {run}"
            );
        }
        // Nor does a run that holds none of them, whatever it settles or takes.
        assert!(!seen.restarts(look(&[("w1", "v"), ("w2", "v")])));
        assert!(!seen.restarts(look(&[("w1", "v"), ("w2", "v"), ("x7", "z")])));
        // Progress still does: the holder settles one of them.
        assert!(seen.restarts(look(&[("w2", "v")])));
        assert!(!seen.restarts(look(&[("w2", "v")])));

        // Each result has its own one restart: `w1` changes hands, then `w2`, then both again.
        let mut seen = HeldWait::default();
        assert!(seen.restarts(look(&[("w1", "h"), ("w2", "h")])));
        assert!(seen.restarts(look(&[("w1", "t"), ("w2", "h")])));
        assert!(seen.restarts(look(&[("w1", "t"), ("w2", "t")])));
        assert!(!seen.restarts(look(&[("w1", "v"), ("w2", "v")])));

        // Between two waits of one command (the first ended when `h` died and nothing was
        // held, and `t` claimed the result before this command did): the same rule, so the
        // second such run finds the limit where the first left it.
        let wanted: std::collections::HashSet<&str> = ["w1"].into();
        let look = |run: &str| HeldLook::of(&[(in_flight("w1", run), run.to_string())], &wanted);
        let mut seen = HeldWait::default();
        assert!(seen.restarts(look("h")));
        assert!(seen.restarts(look("t")));
        assert!(!seen.restarts(look("v")));
    }

    /// #1371: the limit is the command's, not one wait's. Run `h` holds the awaited result
    /// and settles nothing; a wait that follows another, with the result held by a run that
    /// already had its restart, has only what the first left of `transfer_timeout`.
    #[tokio::test]
    async fn a_later_wait_of_the_command_goes_on_with_what_is_left_of_the_limit() {
        use barca_db::pending_uploads as uploads;
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = project(dir.path()).await;
        cfg.transfer_timeout_secs = 3600;
        let db_path = cfg.db_path.clone();
        alive(&db_path, "h").await;
        let awaited = in_flight("w", "h");
        uploads::record(&db_path, std::slice::from_ref(&awaited))
            .await
            .unwrap();
        let waiting = [(awaited, "h".to_string())];
        let cancel = CancellationToken::new();
        // The earlier waits saw `h` hold it after another run, and nothing for the whole
        // limit when the last of them ended.
        let wanted: std::collections::HashSet<&str> = ["w"].into();
        let mut seen = HeldWait::default();
        for run in ["t", "h"] {
            seen.restarts(HeldLook::of(
                &[(in_flight("w", run), run.to_string())],
                &wanted,
            ));
        }
        seen.idle = std::time::Duration::from_secs(3600);
        // An hour's limit, and the wait gives up at its first look.
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            wait_for_held(&cfg, &cancel, &waiting, true, &mut seen),
        )
        .await;
        assert!(!waited.expect("the limit started again").unwrap());
    }

    /// #1364: run `h` holds the awaited result and uploads nothing, while run `u` records
    /// and settles results of its own. The wait gives up after `transfer_timeout`; each
    /// change in the number of results held on the machine restarted the limit, so it went
    /// on for as long as `u` did.
    #[tokio::test]
    async fn the_wait_gives_up_on_a_run_that_settles_nothing_while_another_run_uploads() {
        use barca_db::pending_uploads as uploads;
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = project(dir.path()).await;
        cfg.transfer_timeout_secs = 1;
        let db_path = cfg.db_path.clone();
        alive(&db_path, "h").await;
        alive(&db_path, "u").await;
        let awaited = in_flight("w", "h");
        uploads::record(&db_path, std::slice::from_ref(&awaited))
            .await
            .unwrap();
        let db = db_path.clone();
        let other_run = tokio::spawn(async move {
            // For longer than the test waits.
            for n in 0..40 {
                let at = format!("x{n}");
                uploads::record(&db, &[in_flight(&at, "u")]).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                if n % 2 == 1 {
                    let done = [(at, uploads::Settled::Uploaded(None))];
                    uploads::settle(&db, &done).await.unwrap();
                }
            }
        });
        let waiting = [(awaited, "h".to_string())];
        let cancel = CancellationToken::new();
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(6),
            wait_for_held(&cfg, &cancel, &waiting, true, &mut HeldWait::default()),
        )
        .await;
        other_run.abort();
        assert!(
            !waited
                .expect("the wait went on while another run's uploads came and went")
                .unwrap()
        );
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

        assert_eq!(RUNTIMES, ["python", "duckdb"]);
        refuse_other_runtimes(&plan_of([python("a"), python("b")])).expect("python runs");

        refuse_other_runtimes(&plan_of([python("a"), sql])).expect("DuckDB runs");
        let unknown = serde_json::json!({"runtime":"unsupported","content":{}});
        let refused = refuse_other_runtimes(&plan_of([python("a"), unknown.clone()])).unwrap_err();
        assert!(matches!(refused, BarcaError::Usage(_)), "{refused:?}");
        assert_eq!(
            refused.to_string(),
            "b is a step of the runtime 'unsupported', which this barca does not have \
             (runtimes: python, duckdb)"
        );
        let both = refuse_other_runtimes(&plan_of([unknown.clone(), unknown])).unwrap_err();
        assert_eq!(
            both.to_string(),
            "a is a step of the runtime 'unsupported', which this barca does not have \
             (runtimes: python, duckdb) (1 more step too)"
        );
    }
}
