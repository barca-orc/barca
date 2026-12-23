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
    Ok(())
}

/// Record a verified post in one transaction: the run (unless the post is `partial`: one part
/// of a run sent in several requests, whose last part records it), then each step the ledger
/// does not already hold. Every part of a run records under the same run id
/// ([`LedgerPost::server_run_id`]), a step this run already has a row for is left alone, and a
/// post of a run that is already recorded adds nothing, so any request can be sent again. A step whose run hash the ledger holds with the same digest adds nothing; with
/// a different digest the ledger keeps its row unless refresh invalidated it. Both cases
/// report the changed digest in `bytes_changed`.
pub async fn record_post(db_path: &str, post: &LedgerPost) -> Result<PostAccepted, BarcaError> {
    let failed = |e: libsql::Error| BarcaError::Db(format!("failed to record a ledger post: {e}"));
    let run_id = post.server_run_id();
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;
    let recorded = db::with_tx(&conn, "BEGIN IMMEDIATE", "ledger post", async {
        // Decided inside the transaction: of two requests that finish the same run at once,
        // the second finds the first one's run row and adds nothing.
        if let Some(run_id) = db::runs::posted_run_id(&conn, post.run.run_id.trim())
            .await
            .map_err(failed)?
        {
            return Ok::<_, BarcaError>((run_id, Vec::new()));
        }
        if !post.partial {
            db::runs::insert_posted_run(&conn, &run_id, &post.run)
                .await
                .map_err(failed)?;
        }
        let mut bytes_changed = Vec::new();
        for step in &post.steps {
            // A part that is sent again (its answer was lost, or a later part failed) adds
            // nothing: this run already has the step's row.
            if db::materializations::posted_step_recorded(&conn, &run_id, &step.node_id)
                .await
                .map_err(failed)?
            {
                continue;
            }
            if StepStatus::Success.is(Some(&step.status)) {
                let held = db::materializations::held_hashes(&conn, &step.node_id, &step.run_hash)
                    .await
                    .map_err(failed)?;
                if let Some(previous) = held.as_ref().filter(|h| h.invalidated) {
                    // Refresh revokes reuse, not the diagnostic evidence that an ordinary
                    // asset produced different bytes for the same computation identity.
                    if previous.output.is_some() && previous.output != step.digest {
                        bytes_changed.push(step.node_id.clone());
                    }
                    db::materializations::insert_posted_step(&conn, &run_id, step)
                        .await
                        .map_err(failed)?;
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
                    // Held with other bytes: the ledger's row stays the truth.
                    Some(Some(_)) => {
                        bytes_changed.push(step.node_id.clone());
                        continue;
                    }
                    // Held without a digest (recorded before digests were), or not held.
                    Some(None) | None => {}
                }
            }
            db::materializations::insert_posted_step(&conn, &run_id, step)
                .await
                .map_err(failed)?;
        }
        Ok::<_, BarcaError>((run_id, bytes_changed))
    })
    .await?;
    let (run_id, bytes_changed) = recorded;
    Ok(PostAccepted {
        run_id,
        bytes_changed,
    })
}
