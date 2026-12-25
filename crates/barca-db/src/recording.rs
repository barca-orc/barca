//! Durable result history: which rows a run's end, a verified ledger post and the in-run
//! recorder write, in whose transaction, and when a row is not written again. The statements
//! are `crate::db`'s ([`db::materializations`], [`db::runs`]); nothing here spells SQL that
//! writes. Recording successful history is distinct from selecting the current observation:
//! these operations do not establish concurrent publication ordering or stable input-byte
//! lifetime.

use crate::db;
use crate::db::materializations::{FailedStepInsert, NewMaterialization, StepInsert};
use barca_model::BarcaError;
use barca_model::ledger_post::{LedgerPost, PostAccepted};
use barca_model::step_status::StepStatus;
use std::collections::{HashMap, HashSet};

/// Everything one run wants written to the metadata DB at its end, held in memory until then.
pub struct RunLedger<'a> {
    pub run_id: &'a str,
    pub status: &'a str,
    pub command: &'a str,
    pub files: String,
    pub target: Option<&'a str>,
    /// Canonical resolved job ids (`RunReport.job`), recorded with the outcome.
    pub job: &'a str,
    pub steps_total: usize,
    pub steps_executed: usize,
    pub steps_cached: usize,
    pub elapsed: f64,
    pub all_outputs: &'a HashMap<String, barca_model::step_result::OutputRef>,
    /// The rows of finished steps that the run's recorder was handed and had not written
    /// when it stopped: written first, as it would have written them.
    pub unwritten: &'a [NewMaterialization],
    /// The executed steps (keys of `all_outputs`) whose row the recorder was never handed:
    /// each is written from the maps below, which hold their facts and need hold no other
    /// step's. A step that is in neither is in the database already: the run does not keep
    /// what it would take to write it again (#655).
    pub unrecorded: &'a HashSet<String>,
    /// The batched call (RFC-0013) of each key that ran in one: `batch_id` on its row.
    pub batches: &'a HashMap<String, String>,
    pub all_failures: &'a [barca_model::step_result::StepFailure],
    pub all_sinks: &'a HashMap<String, String>,
    /// The run hash each sink of a step now holds: the steps that ran and wrote their sinks,
    /// and the cache hits republished or found current (`crate::sink_publications`).
    pub sink_publications: &'a [crate::sink_publications::Publication],
    pub all_attempts: &'a HashMap<String, u32>,
    /// Per-node worker self-timing: (cpu_seconds, max_rss_bytes).
    pub all_timings: &'a HashMap<String, (Option<f64>, Option<u64>)>,
    /// Rows of each executed step's tabular result, when its worker counted them.
    pub all_rows: &'a HashMap<String, u64>,
    /// Seconds each executed step spent writing its sinks (#1004).
    pub all_sink_seconds: &'a HashMap<String, f64>,
    pub cached_node_ids: &'a std::collections::HashSet<String>,
    pub run_hashes: &'a HashMap<String, String>,
    /// Executed step -> its run hash's components as JSON (`barca_service::changes`).
    pub components: &'a HashMap<String, String>,
    /// Sensor step -> content hash of the output it returned in this run. Other steps
    /// record the hash on their `OutputRef`, when the artifact went through a store.
    pub output_hashes: &'a HashMap<String, String>,
    /// Artifact-store location of each uploaded output, recorded instead of
    /// its local path so cache hits resolve on every machine.
    pub store_paths: &'a HashMap<String, String>,
    /// Run-end snapshot of the measured-cost EWMA, seeding the next run.
    pub cost_snapshot: &'a [(String, barca_model::node_estimate::NodeEstimate)],
    /// Recorded artifact paths the run read (its inputs, and the outputs it returns): their
    /// `last_read_at` is set first, on the ledger's connection, so the run's backup carries it
    /// (RFC-0012). It was a connection of its own (#560). Borrowed where the run holds them:
    /// a run that returns 400,000 keys makes no copy of their paths for this (#655).
    pub touched: &'a [&'a str],
    /// Why the run executed what it did (`barca_model::run_explain::PlanReasons` as JSON, #925),
    /// `None` when it executed nothing.
    pub plan_reasons: Option<String>,
    /// What the run's steps resolved to (`crate::db::resolutions`, #1387): of a successful
    /// run only.
    pub resolution: Option<db::resolutions::Resolution<'a>>,
    pub task_skips: &'a [barca_model::step_result::TaskSkip],
    pub worker_failures: &'a [barca_model::run_explain::WorkerFailure],
}

/// Whether `run_id` already recorded `node_id` under `run_hash` with `status`: an earlier
/// attempt of a requeued run may have recorded a different hash or a failure that this
/// attempt successfully retries. One seek of the node's rows for each step asked about; the
/// rows of the whole run were read into memory to answer it, 800,000 of them after a run of
/// 400,000 keys (#655).
struct Recorded(db::Prepared);

impl Recorded {
    async fn prepare(conn: &libsql::Connection) -> Result<Self, libsql::Error> {
        let sql = format!(
            "SELECT 1 FROM materializations {} WHERE node_id = ?1 \
             AND COALESCE(run_hash, '') = ?2 AND run_id = ?3 AND status = ?4 LIMIT 1",
            db::BY_NODE_RUN
        );
        db::prepare(conn, &sql).await.map(Self)
    }

    async fn holds(
        &mut self,
        run_id: &str,
        node_id: &str,
        run_hash: &str,
        status: &str,
    ) -> Result<bool, libsql::Error> {
        let mut rows = self.0.query([node_id, run_hash, run_id, status]).await?;
        Ok(rows.next().await?.is_some())
    }
}

pub async fn write_terminal_ledger(
    conn: &libsql::Connection,
    l: &RunLedger<'_>,
) -> Result<(), BarcaError> {
    db::runs::insert_run_if_absent(conn, l.run_id, l.command, &l.files, l.target, l.steps_total)
        .await
        .map_err(|e| BarcaError::Db(format!("failed to create terminal run: {e}")))?;
    db::runs::set_worker_failures(conn, l.run_id, l.worker_failures).await?;
    let failed = |e| BarcaError::Db(format!("failed to record terminal step: {e}"));
    // What the [`StepRecorder`] was handed and did not get to.
    let mut insert = None;
    for row in l.unwritten {
        let insert = match &mut insert {
            Some(insert) => insert,
            None => insert.insert(StepInsert::prepare(conn).await.map_err(failed)?),
        };
        insert.run(row, l.run_id).await.map_err(failed)?;
    }
    // The steps it was never handed, and those with sinks: a row written when its step
    // finished has its sinks prepared, and they were published after that (#1006). In id
    // order, so the rows are the same from run to run.
    let mut ids: Vec<&String> = l
        .unrecorded
        .iter()
        .chain(l.all_sinks.keys().filter(|id| !l.unrecorded.contains(*id)))
        .collect();
    ids.sort_unstable();
    let mut recorded = None;
    for node_id in ids {
        if l.cached_node_ids.contains(node_id) {
            continue;
        }
        let Some(run_h) = l.run_hashes.get(node_id) else {
            continue;
        };
        let recorded = match &mut recorded {
            Some(recorded) => recorded,
            None => recorded.insert(Recorded::prepare(conn).await.map_err(failed)?),
        };
        if recorded
            .holds(l.run_id, node_id, run_h, "success")
            .await
            .map_err(failed)?
        {
            // The row was written when the step finished, with its sinks prepared: it gets
            // what became of them.
            if let Some(sinks) = l.all_sinks.get(node_id) {
                db::materializations::set_published_sinks(
                    conn,
                    l.run_id,
                    node_id,
                    run_h,
                    sinks,
                    l.all_sink_seconds.get(node_id).copied(),
                )
                .await
                .map_err(|e| BarcaError::Db(format!("failed to record published sinks: {e}")))?;
            }
            continue;
        }
        let Some(oref) = l.all_outputs.get(node_id) else {
            continue;
        };
        let base = barca_model::StepId::parse(node_id).base_id().to_string();
        let (cpu, rss) = l.all_timings.get(node_id).copied().unwrap_or((None, None));
        let mut row =
            NewMaterialization::from_artifact(node_id, run_h, &serde_json::Value::Null, 1);
        row.path = l.store_paths.get(node_id).unwrap_or(&oref.path).clone();
        row.format = oref.format.clone();
        row.size_bytes = oref.size_bytes;
        row.elapsed_seconds = oref.elapsed_seconds;
        row.attempts = l
            .all_attempts
            .get(node_id)
            .or_else(|| l.all_attempts.get(&base))
            .copied()
            .unwrap_or(1);
        row.sinks_json = l.all_sinks.get(node_id).cloned();
        row.cpu_seconds = cpu;
        row.max_rss_bytes = rss;
        row.rows = l.all_rows.get(node_id).copied();
        row.sink_seconds = l.all_sink_seconds.get(node_id).copied();
        row.output_hash = oref.content_hash.clone();
        row.observation_hash = l.output_hashes.get(node_id).cloned();
        row.components = l.components.get(node_id).cloned();
        row.batch = l.batches.get(node_id).cloned();
        let insert = match &mut insert {
            Some(insert) => insert,
            None => insert.insert(StepInsert::prepare(conn).await.map_err(failed)?),
        };
        insert.run(&row, l.run_id).await.map_err(failed)?;
    }
    drop(insert);

    // Persist permanently-failed steps as `status='failed'` rows (artifact
    // columns NULL). Failed rows are never served as cache hits.
    let mut insert_failed = None;
    for failure in l.all_failures {
        let node_id = &failure.node_id;
        let run_h = l.run_hashes.get(node_id).cloned().unwrap_or_default();
        let failed = |e| BarcaError::Db(format!("failed to record failed step: {e}"));
        let recorded = match &mut recorded {
            Some(recorded) => recorded,
            None => recorded.insert(Recorded::prepare(conn).await.map_err(failed)?),
        };
        if recorded
            .holds(l.run_id, node_id, &run_h, "failed")
            .await
            .map_err(failed)?
        {
            continue;
        }
        let insert = match &mut insert_failed {
            Some(insert) => insert,
            None => insert_failed.insert(FailedStepInsert::prepare(conn).await.map_err(failed)?),
        };
        let batch = l.batches.get(node_id).cloned().unwrap_or_default();
        insert
            .run(failure, run_h, l.run_id, batch)
            .await
            .map_err(failed)?;
    }
    drop(insert_failed);
    drop(recorded);
    for skipped in l.task_skips {
        db::materializations::insert_task_skip(conn, l.run_id, skipped)
            .await
            .map_err(|e| BarcaError::Db(format!("failed to record task skip: {e}")))?;
    }
    crate::sink_publications::write_in(conn, l.run_id, l.sink_publications).await?;
    let updated = db::runs::finish_run_in(
        conn,
        l.run_id,
        l.status,
        l.steps_executed,
        l.steps_cached,
        l.elapsed,
        l.job,
    )
    .await
    .map_err(|e| BarcaError::Db(format!("failed to finish run: {e}")))?;
    if updated != 1 {
        return Err(BarcaError::Db(
            "terminal run row was not written".to_string(),
        ));
    }
    if let Some(plan) = &l.plan_reasons {
        db::runs::set_plan_reasons(conn, l.run_id, plan)
            .await
            .map_err(|e| BarcaError::Db(format!("failed to record plan reasons: {e}")))?;
    }
    if let Some(resolution) = l
        .resolution
        .as_ref()
        .filter(|_| matches!(l.status, "success" | "skipped"))
    {
        db::resolutions::record_in(conn, l.run_id, resolution)
            .await
            .map_err(|e| BarcaError::Db(format!("failed to record resolutions: {e}")))?;
    }
    Ok(())
}

/// Why a post was not recorded although its objects were verified (`409`): what the server
/// holds says the request is not the one it claims to be. Nothing of the request is recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PostRefused {
    /// The last request of a run sent in parts, and the server does not hold every request
    /// before it ([`barca_model::ledger_post::REASON_PARTS_MISSING`]).
    PartsMissing(String),
    /// A step the request names contradicts what the run already recorded for it, or the run
    /// is recorded and the request names a step that is not one of its steps.
    Conflict(String),
}

impl PostRefused {
    pub fn message(&self) -> &str {
        match self {
            PostRefused::PartsMissing(message) | PostRefused::Conflict(message) => message,
        }
    }
}

/// A post of a run that is already recorded as `run_id` is that run when the run holds every
/// step the request names: its own row for the step, or a result of the step's run hash that
/// another run recorded first (the request added no row for it then). A request naming any
/// other step would be answered `201` and record nothing (#1357): it is refused.
async fn answer_recorded(
    conn: &libsql::Connection,
    run_id: String,
    post: &LedgerPost,
) -> Result<Result<PostAccepted, PostRefused>, libsql::Error> {
    let mut steps = db::materializations::PostedSteps::prepare(conn).await?;
    for step in &post.steps {
        if steps.posted_step(&run_id, &step.node_id).await?.is_some()
            || steps
                .held_hashes(&step.node_id, &step.run_hash)
                .await?
                .is_some()
        {
            continue;
        }
        return Ok(Err(PostRefused::Conflict(format!(
            "run {} is already recorded here (run {run_id}) and {} is not one of its steps; \
             nothing of this request was recorded\n\
             A run is recorded by its last request, and takes no step after it: post the \
             step as part of another run.",
            post.run.run_id.trim(),
            step.node_id
        ))));
    }
    Ok(Ok(PostAccepted {
        run_id,
        bytes_changed: Vec::new(),
    }))
}

/// The answer to `post` when its run is already recorded, before any object is verified:
/// `None` for a run that is not. One seek of `idx_runs_client`.
pub async fn recorded_post(
    db_path: &str,
    post: &LedgerPost,
) -> Result<Option<Result<PostAccepted, PostRefused>>, BarcaError> {
    let failed = |e: libsql::Error| BarcaError::Db(format!("failed to read posted runs: {e}"));
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    let Some(run_id) = db::runs::posted_run_id(&conn, post.run.run_id.trim())
        .await
        .map_err(failed)?
    else {
        return Ok(None);
    };
    answer_recorded(&conn, run_id, post)
        .await
        .map(Some)
        .map_err(failed)
}

/// Record a verified post in one transaction: the run (unless the post is `partial`: one part
/// of a run sent in several requests, whose last part records it), then each step the ledger
/// does not already hold. Every part of a run records under the same run id
/// ([`LedgerPost::server_run_id`]), a step this run already has the same row for is left
/// alone, and a post of a run that is already recorded adds nothing, so any request can be
/// sent again. A step whose run hash the ledger holds with the same digest adds nothing; with
/// a different digest the ledger keeps its row, unless a refresh invalidated the row or the
/// refresh of this run named the step ([`accept_refresh`]): the step's row is then recorded
/// and is the one the ledger answers with. Both cases report the changed digest in
/// `bytes_changed`. Every object is taken as checked against the store's own digest
/// ([`record_checked_post`] says which were not).
///
/// Refused, with nothing of the request recorded ([`PostRefused`], #1357): the last request
/// of a run in numbered parts when an earlier one is not held; a step the run already
/// recorded with another run hash, status or digest; and a request of a recorded run naming a
/// step that is not the run's.
pub async fn record_post(
    db_path: &str,
    post: &LedgerPost,
) -> Result<Result<PostAccepted, PostRefused>, BarcaError> {
    record_checked_post(db_path, post, &HashSet::new()).await
}

/// [`record_post`] of a post whose steps `by_size` (step ids) were checked against the store
/// by size alone: the store gave no digest of their objects, as every object store does
/// (`python/barca/_state.py` `stat`), so the server does not know that the object is the
/// bytes the post describes.
///
/// That changes one case. A step this run's refresh named, held with another digest (a result
/// recorded between the refresh and this post), is replaced when the object was checked by
/// digest: the store holds this post's bytes. Checked by size, it is not known which of the
/// two runs wrote the object last (the other one may have, after this run did: both pass a
/// size check when their results are as long), so neither row stays valid: the held row is
/// invalidated, this run's is recorded invalidated, and the next machine that needs the step
/// computes it and overwrites the object. Up to 0.63.9 the held row was kept, and it was the
/// right one when the other run wrote last.
pub async fn record_checked_post(
    db_path: &str,
    post: &LedgerPost,
    by_size: &HashSet<String>,
) -> Result<Result<PostAccepted, PostRefused>, BarcaError> {
    let failed = |e: libsql::Error| BarcaError::Db(format!("failed to record a ledger post: {e}"));
    let run_id = post.server_run_id();
    let client_run_id = post.run.run_id.trim();
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    // A refusal rolls the transaction back: it leaves the body as an error and is read here.
    let mut refused = None;
    let recorded = db::with_tx(&conn, "BEGIN IMMEDIATE", "ledger post", async {
        let refuse = |refused: &mut Option<PostRefused>, why: PostRefused| {
            *refused = Some(why);
            Err::<(String, Vec<String>), _>(BarcaError::Other("ledger post refused".into()))
        };
        // Decided inside the transaction: of two requests that finish the same run at once,
        // the second finds the first one's run row and adds nothing. The caller looked the
        // client's run id up before it verified the objects ([`recorded_post`]); this is a
        // seek of the id every request of the run records under.
        if db::runs::run_exists(&conn, &run_id).await.map_err(failed)? {
            // A release without `ledger_parts` (0.63.7 and earlier) that recorded the run
            // left its rows: the run is recorded, so they say nothing any more.
            db::ledger_parts::finish(&conn, &run_id)
                .await
                .map_err(failed)?;
            return match answer_recorded(&conn, run_id.clone(), post)
                .await
                .map_err(failed)?
            {
                Ok(accepted) => Ok((accepted.run_id, Vec::new())),
                Err(why) => refuse(&mut refused, why),
            };
        }
        if post.partial {
            db::ledger_parts::record(&conn, &run_id, post.part.unwrap_or(0), post.steps.len())
                .await
                .map_err(failed)?;
        } else {
            if let Some(last) = post.part.filter(|n| *n > 1) {
                // Read from the rows held, never counted over `1..last`: the number is the
                // client's, and this runs inside the transaction (#1357).
                let missing = db::ledger_parts::missing_before(&conn, &run_id, last)
                    .await
                    .map_err(failed)?;
                if missing.count > 0 {
                    return refuse(
                        &mut refused,
                        PostRefused::PartsMissing(format!(
                            "this is request {last} of the {last} run {client_run_id} is sent \
                             in, and this server does not hold {} of it; nothing of this \
                             request was recorded and there is no run\n\
                             Send the run again from its first request.",
                            missing.describe()
                        )),
                    );
                }
            }
            db::runs::insert_posted_run(&conn, &run_id, &post.run)
                .await
                .map_err(failed)?;
            db::ledger_parts::finish_recorded(&conn, &run_id)
                .await
                .map_err(failed)?;
        }
        let mut bytes_changed = Vec::new();
        // Rows this request took out of what the ledger answers with.
        let mut superseded = 0;
        let mut steps = db::materializations::PostedSteps::prepare(&conn)
            .await
            .map_err(failed)?;
        for step in &post.steps {
            // A part that is sent again (its answer was lost, or a later part failed) adds
            // nothing: this run already has the step's row. A second row that says something
            // else of the step (another run hash, outcome or digest) is not a repeat, and
            // the first would shadow it: the request is refused.
            if let Some(row) = steps
                .posted_step(&run_id, &step.node_id)
                .await
                .map_err(failed)?
            {
                let digest = step.digest.as_deref().filter(|d| !d.is_empty());
                if row.run_hash == step.run_hash
                    && row.status == step.status
                    && (row.status != "success" || row.digest.as_deref() == digest)
                {
                    continue;
                }
                return refuse(
                    &mut refused,
                    PostRefused::Conflict(format!(
                        "{}: run {client_run_id} already recorded this step as {} (run hash \
                         {}), and this request says {} (run hash {}){}; nothing of this \
                         request was recorded\n\
                         A run records one outcome a step. Post the other outcome as part of \
                         another run.",
                        step.node_id,
                        row.status,
                        short(&row.run_hash),
                        step.status,
                        short(&step.run_hash),
                        if row.digest.as_deref() == digest {
                            ""
                        } else {
                            " with another digest"
                        },
                    )),
                );
            }
            if StepStatus::Success.is(Some(&step.status)) {
                let held = steps
                    .held_hashes(&step.node_id, &step.run_hash)
                    .await
                    .map_err(failed)?;
                if let Some(previous) = held.as_ref().filter(|h| h.invalidated) {
                    // Refresh revokes reuse, not the diagnostic evidence that an ordinary
                    // asset produced different bytes for the same computation identity.
                    if previous.output.is_some() && previous.output != step.digest {
                        bytes_changed.push(step.node_id.clone());
                    }
                    steps.insert(&run_id, step).await.map_err(failed)?;
                    continue;
                }
                match held.as_ref().map(|h| h.output.as_deref()) {
                    // Held, with the same bytes: nothing to add.
                    Some(Some(digest)) if Some(digest) == step.digest.as_deref() => {
                        if step.observation_hash.is_none()
                            || held
                                .as_ref()
                                .is_some_and(|h| h.observation == step.observation_hash)
                        {
                            continue;
                        }
                    }
                    // Held with other bytes, and this run's refresh named the step: the row
                    // reached the ledger after the refresh was accepted (a post that was
                    // waiting on some machine, another machine's run), and the refresh has
                    // put its copy in the store since.
                    Some(Some(_))
                        if steps
                            .refresh_names(client_run_id, &step.node_id)
                            .await
                            .map_err(failed)? =>
                    {
                        bytes_changed.push(step.node_id.clone());
                        if by_size.contains(&step.node_id) {
                            // The store gave no digest: the object may be the other run's,
                            // written after this run's. Neither row may answer, so this
                            // run's is recorded (a repeat of the request finds it) and
                            // invalidated with the held one.
                            steps.insert(&run_id, step).await.map_err(failed)?;
                            superseded += steps
                                .supersede_held(client_run_id, &step.node_id, &step.run_hash)
                                .await
                                .map_err(failed)?;
                            continue;
                        }
                        // This post was verified against the store's digest: the ledger
                        // answers with the copy the store holds (#1381).
                        superseded += steps
                            .supersede_held(client_run_id, &step.node_id, &step.run_hash)
                            .await
                            .map_err(failed)?;
                    }
                    // Held with other bytes: the ledger's row stays the truth.
                    Some(Some(_)) => {
                        bytes_changed.push(step.node_id.clone());
                        continue;
                    }
                    // Held without a digest (recorded before digests were), or not held.
                    Some(None) | None => {}
                }
            }
            steps.insert(&run_id, step).await.map_err(failed)?;
        }
        drop(steps);
        if superseded > 0 {
            db::freshness_proofs::invalidate(&conn)
                .await
                .map_err(failed)?;
        }
        if !post.partial {
            // The run is recorded: a request of it sent again adds nothing, so its refresh
            // has nothing left to replace.
            db::ledger_refreshes::finish(&conn, client_run_id)
                .await
                .map_err(failed)?;
            // The ids of refreshes whose runs were never recorded, once they are old: a
            // seek for each such refresh (`ledger_refreshes::prune`).
            db::ledger_refreshes::prune(&conn).await.map_err(failed)?;
        }
        Ok::<_, BarcaError>((run_id, bytes_changed))
    })
    .await;
    let (run_id, bytes_changed) = match (recorded, refused) {
        (_, Some(why)) => return Ok(Err(why)),
        (recorded, None) => recorded?,
    };
    Ok(Ok(PostAccepted {
        run_id,
        bytes_changed,
    }))
}

/// Accept the refresh of the client run `client_run_id` on a server, before that machine
/// computes anything (`POST /ledger/refresh`): in one transaction, every success the ledger
/// holds for `nodes` is invalidated, and the ids are kept ([`db::ledger_refreshes`]) until the
/// run is posted.
///
/// "Holds" means when the request is recorded, whatever time the rows or the request carry:
/// the refreshing machine is about to compute these steps again and overwrite the store's
/// objects, so a row that is here now does not describe the object the store will hold. That
/// includes a result another machine posted after the refresh command started; if the
/// refreshing run then dies before it computes a step, the next machine that needs the step
/// computes it. A request sent again before the run is recorded invalidates again. Up to 0.63.9
/// the rows were compared with the time the refresh command started, by the client's clock,
/// and a result recorded here after that (the command's own waiting post, sent just before
/// the refresh) stayed valid with a digest the store no longer had (#1381).
///
/// A result that reaches the ledger after this and before the run's post is replaced by that
/// post ([`record_post`]). A request of a run that is already recorded changes nothing: it is
/// a copy of one sent before the run, delivered late, and the rows held now are the run's
/// own or later ones.
pub async fn accept_refresh(
    db_path: &str,
    client_run_id: &str,
    nodes: &[String],
) -> Result<(), BarcaError> {
    if nodes.is_empty() {
        return Ok(());
    }
    let failed =
        |e: libsql::Error| BarcaError::Db(format!("failed to invalidate refresh scope: {e}"));
    let client_run_id = client_run_id.trim();
    let own = barca_model::ledger_post::server_run_id(client_run_id);
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    db::with_tx(&conn, "BEGIN IMMEDIATE", "ledger refresh", async {
        if db::runs::posted_run_id(&conn, client_run_id)
            .await
            .map_err(failed)?
            .is_some()
        {
            return Ok(());
        }
        db::ledger_refreshes::prune(&conn).await.map_err(failed)?;
        // In id order: the rows of `materializations` and `ledger_refreshes` are then
        // reached in the order their indexes hold them. 400,000 ids in another order took
        // five times as long.
        let mut nodes: Vec<&String> = nodes.iter().collect();
        nodes.sort_unstable();
        let mut changed = 0;
        for chunk in nodes.chunks(4096) {
            let ids = serde_json::to_string(chunk).expect("step identities are JSON");
            changed += db::materializations::invalidate_held(&conn, client_run_id, &ids, &own)
                .await
                .map_err(failed)?;
            db::ledger_refreshes::record(&conn, client_run_id, &ids)
                .await
                .map_err(failed)?;
        }
        if changed > 0 {
            db::freshness_proofs::invalidate(&conn)
                .await
                .map_err(failed)?;
        }
        Ok::<_, BarcaError>(())
    })
    .await
}

/// Drop the step ids of the refreshes whose runs were never recorded here and that are 30
/// days old (`ledger_refreshes`): a server does this when it starts, so one that gets no
/// refresh request and no post for a long time does not keep them. How many ids were dropped.
pub async fn prune_refreshes(db_path: &str) -> Result<u64, BarcaError> {
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    db::ledger_refreshes::prune(&conn)
        .await
        .map_err(|e| BarcaError::Db(format!("failed to drop old refresh scopes: {e}")))
}

/// The first 12 characters of a run hash, for a message.
fn short(hash: &str) -> &str {
    hash.get(..12).unwrap_or(hash)
}
