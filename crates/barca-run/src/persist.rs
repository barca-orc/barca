//! Recording a run: the run row, each step's row as it finishes, the final write, and the minute
//! backup of the metadata DB (RFC-0009). Also the telemetry report a finished run hands to the
//! configured integration.

use barca_db::db::materializations::{NewMaterialization, StepInsert};
use barca_db::db::runs::advance_steps_executed;
pub(crate) use barca_db::recording;
pub(crate) use recording::RunLedger;
use recording::write_terminal_ledger;

use barca_compile::dispatch;
use barca_db::db;
use barca_model::BarcaError;
use barca_model::dag::Dag;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio_util::sync::CancellationToken;

/// Record as `cancelled` a run that was already recorded with its outcome, because Ctrl-C
/// arrived while its history was being backed up. The steps it recorded stay: they finished.
pub(crate) async fn cancel_recorded_run(
    db_path: &str,
    l: &RunLedger<'_>,
) -> Result<(), BarcaError> {
    db::finish_run(
        db_path,
        l.run_id,
        "cancelled",
        l.steps_executed,
        l.steps_cached,
        l.elapsed,
    )
    .await
}

/// How often, at most, the recorder writes finished steps to the metadata DB. A finished step
/// is recorded within about this long of finishing; a run shorter than this records everything
/// in the one end-of-run write, exactly as before, so short runs pay nothing.
const RECORD_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

/// Writes finished steps to the local metadata DB while a run is still going (#214), so
/// `barca status` in another process sees them and a killed run keeps them.
///
/// The run loop only sends rows down a channel; a background task batches whatever has
/// arrived and writes it with a short-lived connection, at most once per [`RECORD_INTERVAL`].
/// The loop therefore never waits on the database (another barca process may be holding it),
/// and a phase of thousands of quick steps costs a few writes, not thousands.
///
/// It is an optimisation of *when* rows land, never the only writer: the end-of-run
/// [`persist_run`] writes every row of the run that is not already there (rows carry the run
/// id). Failed batches are retained and retried at the existing interval. Rows still pending
/// at [`StepRecorder::finish`] are made good at the end.
///
/// With a store, the recorder also backs the database up on a minute checkpoint
/// ([`barca_store::backup::take`]) when it has recorded something since the last one.
const CHECKPOINT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
/// How long a checkpoint's local copy may take. The recorder waits for it (the copy reads the
/// database, and a write beside it would start the copy again), so no row is written meanwhile.
const CHECKPOINT_COPY_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);
/// How long the upload of a checkpoint's copy may take. It runs beside the recorder's writes
/// and the next checkpoint waits for it. One limit of 10 s for the copy and the upload
/// together stopped every checkpoint of a database too large to upload in that time, each
/// leaving a copy the store did not have, so the backup at the end of the run sent the whole
/// database (#1192).
const CHECKPOINT_UPLOAD_BUDGET: std::time::Duration = std::time::Duration::from_secs(600);

/// How many checkpoints in a row may fail before the run says so, once (RFC-0009 section 4.5).
const CHECKPOINT_FAILURES_REPORTED: u32 = 3;

/// What the recorder needs to back the database up on the minute checkpoint.
pub(crate) struct BackupCheckpoints {
    pub(crate) python: std::path::PathBuf,
    pub(crate) cfg: barca_model::config::ResolvedConfig,
    pub(crate) cancel: CancellationToken,
}

/// What the recorder is told as a run goes on.
pub(crate) enum Note {
    /// A finished step whose row is complete as it is.
    Step(NewMaterialization),
    /// A step that is computed and whose upload to the store was just queued (#1006): its row
    /// is written now, at its store location, after the pending upload that says the object
    /// is not known to be there yet.
    Owed(NewMaterialization, barca_db::pending_uploads::PendingUpload),
    /// The store confirmed the object at this location, with the digest of the bytes it
    /// received: the pending upload is cleared and a missing output hash filled.
    Confirmed(String, Option<String>),
}

/// The store locations the store confirmed in this run, with each receipt's digest, in the
/// order the store confirmed them: the order the recorder is told of them.
type Receipts = Arc<std::sync::Mutex<Vec<(String, Option<String>)>>>;

/// The receipts of a run and how many of them, from the first, the recorder has written
/// ([`StepRecorder::receipt_log`]).
#[derive(Clone, Default)]
pub(crate) struct ReceiptLog {
    receipts: Receipts,
    /// The recorder wrote the first this many. It stops counting at the first batch it could
    /// not write, so what it counts is always a prefix.
    written: Arc<AtomicU64>,
}

impl ReceiptLog {
    /// Every upload the store confirmed that the recorder has not written, as the
    /// pending-upload outcomes to settle when the run ends. Read it after
    /// [`StepRecorder::finish`]: until then the recorder may still be writing some of them.
    pub(crate) fn unwritten(&self) -> Vec<(String, barca_db::pending_uploads::Settled)> {
        let written = self.written.load(Ordering::Relaxed) as usize;
        self.receipts
            .lock()
            .expect("receipts lock")
            .iter()
            .skip(written)
            .map(|(store, hash)| {
                (
                    store.clone(),
                    barca_db::pending_uploads::Settled::Uploaded(hash.clone()),
                )
            })
            .collect()
    }
}

pub(crate) struct StepRecorder {
    tx: tokio::sync::mpsc::UnboundedSender<Note>,
    /// Every receipt of the run, and how many the recorder wrote: [`Self::receipt_log`].
    receipts: ReceiptLog,
    /// The run's plan reasons as JSON (#925), written with the next batch.
    plan: tokio::sync::watch::Sender<Option<String>>,
    stop: CancellationToken,
    /// Asks for a checkpoint now ([`Self::checkpoint_now`]).
    early: Arc<tokio::sync::Notify>,
    /// Dropped to tell a recorder thread that has not built its runtime yet to end now.
    wake: Option<std::sync::mpsc::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    /// Nanoseconds spent handling finished steps and writing their rows.
    busy: Arc<AtomicU64>,
}

fn add_busy(busy: &AtomicU64, since: std::time::Instant) {
    busy.fetch_add(since.elapsed().as_nanos() as u64, Ordering::Relaxed);
}

/// Run the recorder's task on a thread of its own, with a runtime of its own (#1192). Its
/// writes and its minute backups are synchronous SQLite work (libsql runs it inside the poll),
/// and `get` and `run` drive the whole run on one thread: on that thread each write stopped
/// every worker's next step from starting for as long as it took, which grew with the database
/// (seconds per write on a database of gigabytes), and a minute backup for longer still.
///
/// The task does nothing before `idle` has passed (its first write or checkpoint), so the
/// thread builds the runtime only then, and a run that ends sooner (`wake` dropped) never
/// builds one: a short `get` does not pay for a second runtime's memory. The runtime has a
/// time driver, and an I/O driver only for `io` (the backup helper is a child process).
fn off_the_run_thread(
    idle: std::time::Duration,
    wake: std::sync::mpsc::Receiver<()>,
    io: bool,
    task: impl std::future::Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let (done, finished) = tokio::sync::oneshot::channel::<()>();
    let spawned = std::thread::Builder::new()
        .name("barca-recorder".into())
        .spawn(move || {
            // Only a timeout means the task has work to do; the sender dropped means it stops.
            if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) = wake.recv_timeout(idle) {
                let mut builder = tokio::runtime::Builder::new_current_thread();
                builder.enable_time();
                if io {
                    builder.enable_io();
                }
                let runtime = builder.build().expect("the recorder's runtime");
                runtime.block_on(task);
            }
            let _ = done.send(());
        });
    match spawned {
        // What the run awaits: the thread's end. A panic there (no `done`) is the recorder
        // stopping unexpectedly, as a panic of the task itself was.
        Ok(_) => tokio::spawn(async move {
            if finished.await.is_err() {
                panic!("the progress recorder's thread ended before its task");
            }
        }),
        // No thread, no recorder: the rows are written at the end of the run (`persist_run`),
        // and `finish` says the recorder stopped.
        Err(e) => tokio::spawn(async move {
            panic!("cannot start the progress recorder's thread: {e}");
        }),
    }
}

/// Count a checkpoint that did not reach the store, and say so once after
/// [`CHECKPOINT_FAILURES_REPORTED`] in a row.
fn checkpoint_outcome(failed: Option<String>, failures: &mut u32, warned: &mut bool) {
    match failed {
        None => *failures = 0,
        Some(why) => {
            *failures += 1;
            if *failures >= CHECKPOINT_FAILURES_REPORTED && !std::mem::replace(warned, true) {
                barca_model::errln!(
                    "[barca] warning: the metadata backup failed {failures} checkpoints in a row ({why}); the run goes on, its results are recorded on this machine, and the next checkpoint tries again"
                );
            }
        }
    }
}

impl StepRecorder {
    #[cfg(test)]
    pub(crate) fn start(db_path: String, run_id: String) -> Self {
        Self::start_with_backups(db_path, run_id, None)
    }

    pub(crate) fn start_with_backups(
        db_path: String,
        run_id: String,
        backups: Option<BackupCheckpoints>,
    ) -> Self {
        Self::start_with_intervals(
            db_path,
            run_id,
            backups,
            RECORD_INTERVAL,
            CHECKPOINT_INTERVAL,
        )
    }

    // Private timing injection exercises real backups without a public test knob.
    fn start_with_intervals(
        db_path: String,
        run_id: String,
        backups: Option<BackupCheckpoints>,
        record_interval: std::time::Duration,
        checkpoint_interval: std::time::Duration,
    ) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Note>();
        let (plan, mut plan_rx) = tokio::sync::watch::channel::<Option<String>>(None);
        let checkpoint_interval = backups
            .as_ref()
            .and_then(|b| b.cfg.backup_interval.0)
            .map_or(checkpoint_interval, |interval| {
                interval.min(checkpoint_interval)
            });
        let stop = backups
            .as_ref()
            .map_or_else(CancellationToken::new, |p| p.cancel.child_token());
        let stopped = stop.clone();
        let busy = Arc::new(AtomicU64::new(0));
        let writes = busy.clone();
        let receipts = ReceiptLog::default();
        let receipts_written = receipts.written.clone();
        let early = Arc::new(tokio::sync::Notify::new());
        let early_asked = early.clone();
        let backups = backups.map(Arc::new);
        // Timed from the start, not from when the thread first polls the task.
        let started = tokio::time::Instant::now();
        let (wake, idle) = std::sync::mpsc::channel::<()>();
        let task = off_the_run_thread(
            record_interval.min(checkpoint_interval),
            idle,
            backups.is_some(),
            async move {
                let mut next_write = started + record_interval;
                let mut pending = Vec::new();
                let mut plan_pending: Option<String> = None;
                let mut generation = 0u64;
                let mut backed_up = 0u64;
                let mut receipts_in_order = true;
                // Consecutive checkpoints that did not reach the store, and whether that was said.
                let mut failures = 0u32;
                let mut warned = false;
                let mut checkpoint =
                    tokio::time::interval_at(started + checkpoint_interval, checkpoint_interval);
                checkpoint.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                // The upload of the last checkpoint's copy, and the generation it holds.
                let mut uploading: Option<(
                    u64,
                    tokio::task::JoinHandle<Result<barca_store::backup::Taken, BarcaError>>,
                )> = None;
                loop {
                    // Which backup is due, when one is.
                    let request;
                    tokio::select! {
                        biased;
                        _ = stopped.cancelled() => break,
                        _ = tokio::time::sleep_until(next_write), if !pending.is_empty() || plan_pending.is_some() => {
                            while let Ok(note) = rx.try_recv() { pending.push(note); }
                            // A successful no-op replay never marks unchanged state dirty.
                            let writing = std::time::Instant::now();
                            let recorded = record_notes(
                                &db_path, &run_id, &pending, plan_pending.as_deref(),
                                barca_model::process::Until::cancelled(&stopped),
                            ).await;
                            add_busy(&writes, writing);
                            if let Ok((inserted, receipts)) = recorded {
                                generation += inserted;
                                // Counted while every batch before was written, so the count
                                // is of the first receipts and the end settles the rest.
                                let confirmed = pending
                                    .iter()
                                    .filter(|n| matches!(n, Note::Confirmed(..)))
                                    .count() as u64;
                                if receipts && receipts_in_order {
                                    receipts_written.fetch_add(confirmed, Ordering::Relaxed);
                                } else if confirmed > 0 {
                                    receipts_in_order = false;
                                }
                                pending.clear();
                                plan_pending = None;
                            }
                            next_write = tokio::time::Instant::now() + record_interval;
                            continue;
                        }
                        done = async { (&mut uploading.as_mut().expect("an upload").1).await }, if uploading.is_some() => {
                            let (snapshot_generation, _) = uploading.take().expect("an upload");
                            let failed = match done {
                                Ok(Ok(taken)) => {
                                    backed_up = snapshot_generation;
                                    match taken.upload {
                                        Some(Err(why)) => Some(why),
                                        _ => None,
                                    }
                                }
                                Ok(Err(_)) if stopped.is_cancelled() => None,
                                Ok(Err(error)) => Some(error.to_string()),
                                Err(join) => Some(format!("the upload task stopped: {join}")),
                            };
                            checkpoint_outcome(failed, &mut failures, &mut warned);
                            continue;
                        }
                        _ = checkpoint.tick(), if backups.is_some() && uploading.is_none() => {
                            request = barca_store::backup::Request::Routine;
                        }
                        _ = early_asked.notified(), if backups.is_some() && uploading.is_none() => {
                            request = barca_store::backup::Request::Early;
                        }
                        row = rx.recv() => {
                            match row {
                                Some(row) => pending.push(row),
                                None => break,
                            }
                            continue;
                        }
                        Ok(()) = plan_rx.changed() => {
                            plan_pending = plan_rx.borrow_and_update().clone();
                            continue;
                        }
                    }
                    // Only when something was recorded since, or the last copy has not reached
                    // the store yet.
                    if generation == backed_up && failures == 0 {
                        continue;
                    }
                    let snapshot_generation = generation;
                    let b = backups.clone().expect("backups enabled");
                    let copied = barca_store::backup::copy_requested(
                        &b.cfg,
                        Some(&run_id),
                        request,
                        barca_model::process::Until {
                            cancel: Some(&stopped),
                            deadline: Some(std::time::Instant::now() + CHECKPOINT_COPY_BUDGET),
                        },
                    )
                    .await;
                    let failed = match copied {
                        Ok(barca_store::backup::Copy::Done(taken)) if taken.skipped => continue,
                        Ok(barca_store::backup::Copy::Done(_)) => {
                            backed_up = snapshot_generation;
                            None
                        }
                        // The upload goes on beside the writes: its outcome is read above.
                        Ok(barca_store::backup::Copy::Unsent(copy)) => {
                            let stopped = stopped.clone();
                            uploading = Some((
                                snapshot_generation,
                                tokio::spawn(async move {
                                    copy.upload(
                                        &b.python,
                                        &b.cfg,
                                        barca_model::process::Until {
                                            cancel: Some(&stopped),
                                            deadline: Some(
                                                std::time::Instant::now()
                                                    + CHECKPOINT_UPLOAD_BUDGET,
                                            ),
                                        },
                                    )
                                    .await
                                }),
                            ));
                            continue;
                        }
                        Err(_) if stopped.is_cancelled() => None,
                        Err(error) => Some(error.to_string()),
                    };
                    checkpoint_outcome(failed, &mut failures, &mut warned);
                }
                // The run is ending: the upload is told to stop (its `Until`), and is waited
                // for, so its helper is gone and its staged pages are removed before the
                // final backup takes the database's admission.
                if let Some((_, upload)) = uploading {
                    stopped.cancel();
                    let _ = upload.await;
                }
            },
        );
        Self {
            tx,
            wake: Some(wake),
            receipts,
            plan,
            stop,
            early,
            task: Some(task),
            busy,
        }
    }

    /// Ask for a checkpoint now, without waiting for the next minute's
    /// ([`barca_store::backup::Request::Early`]): the steps are done and the run waits for
    /// its uploads. Nothing happens without a store, when nothing was recorded since the
    /// last checkpoint, or while one is uploading.
    pub(crate) fn checkpoint_now(&self) {
        self.early.notify_one();
    }

    /// Record the run's plan reasons (#925) with the next batch, within [`RECORD_INTERVAL`].
    /// Never blocks; a newer value replaces one not written yet.
    pub(crate) fn plan_reasons(&self, json: String) {
        self.plan.send_replace(Some(json));
    }

    /// Count coordinator time spent on a finished step since `since`.
    pub(crate) fn note_busy(&self, since: std::time::Instant) {
        add_busy(&self.busy, since);
    }

    /// The time counted by [`Self::note_busy`] and the row writes so far.
    pub(crate) fn busy_seconds(&self) -> f64 {
        std::time::Duration::from_nanos(self.busy.load(Ordering::Relaxed)).as_secs_f64()
    }

    /// Queue a finished step. Never blocks.
    pub(crate) fn record(&self, row: NewMaterialization) {
        self.tx.send(Note::Step(row)).ok();
    }

    /// Record a computed step whose upload to `pending.store_path` was just queued (#1006):
    /// its row is written at the store location with the producer's digest, behind a pending
    /// upload, so a run that is killed has not lost the step. Returns the receipt handler,
    /// which only the transfer owner calls, after the store confirmed the bytes: it clears the
    /// pending upload and fills an output hash the producer did not give. Never blocks.
    pub(crate) fn computed(
        &self,
        mut row: NewMaterialization,
        pending: barca_db::pending_uploads::PendingUpload,
    ) -> impl FnOnce(Option<String>) + Send + 'static {
        let store = pending.store_path.clone();
        row.path = store.clone();
        self.tx.send(Note::Owed(row, pending)).ok();
        let tx = self.tx.clone();
        let receipts = self.receipts.receipts.clone();
        move |hash| {
            receipts
                .lock()
                .expect("receipts lock")
                .push((store.clone(), hash.clone()));
            tx.send(Note::Confirmed(store, hash)).ok();
        }
    }

    /// The run's receipts, to settle the ones the recorder did not write when the run ends
    /// ([`ReceiptLog::unwritten`]). Every receipt was written again then, one commit each:
    /// 21 s at the end of a run of 40,000 small artifacts (#1192).
    pub(crate) fn receipt_log(&self) -> ReceiptLog {
        self.receipts.clone()
    }

    /// Record a step at its store location with nothing to upload: the store already holds
    /// these bytes (an unchanged sensor poll, #554). The returned handler takes the digest.
    pub(crate) fn after_upload(
        &self,
        mut row: NewMaterialization,
        store: String,
    ) -> impl FnOnce(Option<String>) + Send + 'static {
        let tx = self.tx.clone();
        move |hash| {
            row.path = store;
            // Match terminal persistence: a sensor already has its worker content hash.
            // Transfer hashes fill ordinary outputs, never replace that sensor identity.
            if row.output_hash.is_none() {
                row.output_hash = hash;
            }
            tx.send(Note::Step(row)).ok();
        }
    }

    /// Stop the background task and wait for it, so no connection is left open. Rows it had
    /// not written yet are left to [`persist_run`].
    pub(crate) async fn finish(mut self) -> Result<(), BarcaError> {
        self.stop.cancel();
        self.wake.take();
        self.task
            .take()
            .expect("recorder task owned")
            .await
            .map_err(|e| BarcaError::Other(format!("progress recorder stopped unexpectedly: {e}")))
    }
}

impl Drop for StepRecorder {
    fn drop(&mut self) {
        // Cancellation lets an in-flight backup helper clean its staged copy.
        self.stop.cancel();
    }
}

/// Append `rows` for a run that is still in progress, and advance its `steps_executed` so
/// `barca history` shows how far it has got.
#[cfg(test)]
async fn record_steps(
    db_path: &str,
    run_id: &str,
    rows: &[NewMaterialization],
) -> Result<u64, BarcaError> {
    record_steps_with_until(
        db_path,
        run_id,
        rows,
        None,
        barca_model::process::Until::done(),
    )
    .await
}

/// Write what the recorder was told, in the order that keeps a row at a store location
/// behind its pending upload: the pending uploads, the rows, then the receipts. A receipt
/// that cannot be written is left to the end of the run ([`ReceiptLog::unwritten`]): the
/// second value says whether they were written.
async fn record_notes(
    db_path: &str,
    run_id: &str,
    notes: &[Note],
    plan: Option<&str>,
    until: barca_model::process::Until<'_>,
) -> Result<(u64, bool), BarcaError> {
    let mut owed = Vec::new();
    let mut rows = Vec::new();
    let mut confirmed = Vec::new();
    for note in notes {
        match note {
            Note::Step(row) => rows.push(row.clone()),
            Note::Owed(row, pending) => {
                owed.push(pending.clone());
                rows.push(row.clone());
            }
            Note::Confirmed(store, hash) => confirmed.push((
                store.clone(),
                barca_db::pending_uploads::Settled::Uploaded(hash.clone()),
            )),
        }
    }
    barca_db::pending_uploads::record(db_path, &owed).await?;
    let written = record_steps_with_until(db_path, run_id, &rows, plan, until).await?;
    let settled = barca_db::pending_uploads::settle(db_path, &confirmed)
        .await
        .is_ok();
    Ok((written, settled))
}

async fn record_steps_with_until(
    db_path: &str,
    run_id: &str,
    rows: &[NewMaterialization],
    plan: Option<&str>,
    until: barca_model::process::Until<'_>,
) -> Result<u64, BarcaError> {
    let _g = until.admit(db::db_guard()).await?;
    let (_db, conn) = db::open_conn_with_until(db_path, until).await?;
    until.check()?;
    // Once admitted, finish the transaction even if cancellation arrives during it.
    db::with_tx(&conn, "BEGIN", "progress batch", async {
        let failed = |e| BarcaError::Db(format!("failed to record progress step: {e}"));
        let mut written = 0u64;
        let mut insert = StepInsert::prepare(&conn).await.map_err(failed)?;
        for row in rows {
            written += insert.run(row, run_id).await.map_err(failed)?;
        }
        drop(insert);
        let updated = advance_steps_executed(&conn, run_id, written)
            .await
            .map_err(|e| BarcaError::Db(format!("failed to update progress count: {e}")))?;
        if written > 0 && updated != 1 {
            return Err(BarcaError::Db(
                "cannot record new progress for a missing or finished run".to_string(),
            ));
        }
        if let Some(plan) = plan {
            db::runs::set_plan_reasons(&conn, run_id, plan)
                .await
                .map_err(|e| BarcaError::Db(format!("failed to record plan reasons: {e}")))?;
        }
        Ok(written)
    })
    .await
}

/// The exception a step failure carries, as (type, message, traceback): see
/// [`db::split_exception`]. The type is what groups errors in a telemetry backend.
pub(crate) fn exception_of(error: &dispatch::StepError) -> (String, String, Option<String>) {
    db::split_exception(&error.error_type, &error.message, &error.traceback)
}

/// Group resolved ids consistently in APM. The run ledger retains the
/// original target spelling for CLI/history compatibility.
pub(crate) fn canonical_job(target_ids: &[&str]) -> String {
    let mut ids = target_ids.to_vec();
    ids.sort();
    ids.dedup();
    if ids.is_empty() {
        "all".to_string()
    } else {
        ids.join(",")
    }
}

/// What the engine knows about a run besides its ledger, for [`telemetry_report`].
pub(crate) struct TelemetryRun<'a> {
    /// When the run started.
    pub started: std::time::SystemTime,
    /// Per step: when its worker finished it (Unix seconds) and how long it took.
    pub clocks: &'a HashMap<String, (f64, f64)>,
    /// Nodes that were planned but did not run (an upstream failed, or the run stopped).
    pub skipped: &'a std::collections::HashSet<String>,
    /// The pipeline files the command was given.
    pub files: &'a [String],
    /// The barca environment the run used (`--env`, `BARCA_ENV`, ...), when known.
    pub env: Option<&'a str>,
}

/// The run as telemetry integrations see it: every step that ran, was served from cache,
/// failed, or was skipped. A step that ran is placed by the worker's own clock; a cached step
/// is a zero-length mark at the start of the run. A failed step spans from its first attempt
/// to its permanent failure, retries included; one whose failure was not timed (an upload that
/// failed after the step ran) is placed by the worker's clock, or as a zero-length mark at the
/// end of the run, where a skipped step is marked too.
pub(crate) fn telemetry_report(
    l: &RunLedger<'_>,
    dag: &Dag,
    run: TelemetryRun<'_>,
) -> crate::telemetry::RunReport {
    use crate::telemetry::{NodeContext, RunReport, StepOutcome, StepReport};
    use std::sync::Arc;

    let TelemetryRun {
        started,
        clocks,
        skipped,
        files,
        env,
    } = run;
    let job = l.job;
    let ns = |seconds: f64| (seconds.max(0.0) * 1e9) as u64;
    let start_unix_ns = barca_model::time::unix_nanos(started) as u64;
    let duration_ns = ns(l.elapsed);
    let contexts: HashMap<String, Arc<NodeContext>> = crate::telemetry::node_contexts(dag)
        .into_iter()
        .map(|(id, ctx)| (id, Arc::new(ctx)))
        .collect();
    let context = |base: &str| {
        contexts
            .get(base)
            .cloned()
            .unwrap_or_else(|| Arc::new(NodeContext::unknown(base)))
    };
    // Attempts are counted per step, not per partition key, so they are only attributed to
    // an unpartitioned step.
    let attempts = |node_id: &str| {
        let id = barca_model::StepId::parse(node_id);
        (id.display() == id.base_id()).then(|| {
            l.all_attempts
                .get(&id.display())
                .or_else(|| l.all_attempts.get(id.base_id()))
                .copied()
                .unwrap_or(1)
        })
    };

    let upstream = |base: &str| {
        let mut ids: Vec<String> = dag.upstream(base).into_iter().map(str::to_string).collect();
        ids.sort();
        ids.dedup();
        ids
    };
    let step = |node_id: &str, outcome, start, duration| {
        let id = barca_model::StepId::parse(node_id);
        StepReport {
            node_id: node_id.to_string(),
            node: context(id.base_id()),
            partition: (!id.partition.is_empty()).then(|| id.partition.suffix()),
            outcome,
            start_unix_ns: start,
            duration_ns: duration,
            attempts: None,
            run_hash: l.run_hashes.get(node_id).cloned(),
            upstream: upstream(id.base_id()),
            size_bytes: None,
            digest: None,
            cpu_seconds: None,
            max_rss_bytes: None,
            sink_seconds: None,
            error_type: None,
            error_message: None,
            error_traceback: None,
        }
    };

    let mut steps: Vec<StepReport> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (node_id, oref) in l.all_outputs {
        let cached = l.cached_node_ids.contains(node_id);
        let sink_seconds = if cached {
            None
        } else {
            l.all_sink_seconds.get(node_id).copied()
        };
        // The span ends after the step's sinks (#1004): `wall` is taken before they are written.
        let sinks = sink_seconds.unwrap_or(0.0).max(0.0);
        let (step_start, step_duration) = match clocks.get(node_id) {
            _ if cached => (start_unix_ns, 0),
            Some((finished, wall)) => (ns(finished - wall), ns(*wall + sinks)),
            None => (start_unix_ns, ns(oref.elapsed_seconds.unwrap_or(0.0))),
        };
        let (cpu_seconds, max_rss_bytes) =
            l.all_timings.get(node_id).copied().unwrap_or((None, None));
        let outcome = if cached {
            StepOutcome::Cached
        } else {
            StepOutcome::Ran
        };
        steps.push(StepReport {
            attempts: if cached { None } else { attempts(node_id) },
            size_bytes: Some(oref.size_bytes),
            digest: if cached {
                None
            } else {
                oref.content_hash.clone()
            },
            cpu_seconds,
            max_rss_bytes,
            sink_seconds,
            ..step(node_id, outcome, step_start, step_duration)
        });
        seen.insert(barca_model::StepId::parse(node_id).base_id().to_string());
    }
    for failure in l.all_failures {
        let (error_type, error_message, error_traceback) = exception_of(&failure.error);
        let (step_start, step_duration) = match (
            failure.error.started_unix_ns,
            failure.error.elapsed_seconds,
            clocks.get(&failure.node_id),
        ) {
            (Some(started), Some(wall), _) => (started, ns(wall)),
            (_, _, Some((finished, wall))) => (ns(finished - wall), ns(*wall)),
            _ => (start_unix_ns + duration_ns, 0),
        };
        steps.push(StepReport {
            attempts: Some(failure.error.attempts),
            error_type: Some(error_type),
            error_message: Some(error_message),
            error_traceback,
            ..step(
                &failure.node_id,
                StepOutcome::Failed,
                step_start,
                step_duration,
            )
        });
        seen.insert(
            barca_model::StepId::parse(&failure.node_id)
                .base_id()
                .to_string(),
        );
    }
    // A node that did not run at all; one with some keys done is reported by those keys.
    let mut not_run: Vec<&String> = skipped.iter().filter(|b| !seen.contains(*b)).collect();
    not_run.sort();
    for base in not_run {
        steps.push(step(
            base,
            StepOutcome::Skipped,
            start_unix_ns + duration_ns,
            0,
        ));
    }
    steps.sort_by(|a, b| (a.start_unix_ns, &a.node_id).cmp(&(b.start_unix_ns, &b.node_id)));

    let mut targets: Vec<String> = if job == "all" {
        Vec::new()
    } else {
        job.split(',').map(|id| context(id).name.clone()).collect()
    };
    targets.sort();
    targets.dedup();

    RunReport {
        run_id: l.run_id.to_string(),
        command: l.command.to_string(),
        target: l.target.map(str::to_string),
        job: job.to_string(),
        env: env.map(str::to_string),
        targets,
        files: files.to_vec(),
        status: l.status.to_string(),
        reason: None,
        in_flight_run: None,
        start_unix_ns,
        duration_ns,
        steps_total: l.steps_total,
        steps_executed: l.steps_executed,
        steps_cached: l.steps_cached,
        steps,
        trigger: Default::default(),
    }
}

/// Write a run's ledger with a short-lived connection. Idempotent, so it is safe after the
/// [`StepRecorder`] has written some of the steps: the run row is INSERT OR
/// IGNORE + terminal UPDATE. Duplicate outcomes under the same run hash are skipped; a
/// successful retry after requeue is appended even when the stopped attempt failed.
pub(crate) async fn persist_run(db_path: &str, l: &RunLedger<'_>) -> Result<(), BarcaError> {
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await?;

    let result = db::with_tx(&conn, "BEGIN", "terminal ledger", async {
        // Read stamps, the ledger and the cost estimates: one commit. The stamps and the
        // estimates are best effort, as they would be on their own.
        db::touch_read_in(&conn, l.touched).await;
        write_terminal_ledger(&conn, l).await?;
        upsert_cost_estimates(&conn, l.cost_snapshot).await;
        Ok(())
    })
    .await;
    if let Err(error) = result {
        // The reads happened, whatever became of the ledger.
        db::touch_read_on(&conn, l.touched).await;
        return Err(error);
    }
    // Only a committed outcome replaces the process-liveness witness.
    barca_db::run_owner::release(db_path, l.run_id);
    Ok(())
}

/// Persist the measured-cost EWMA so the next run starts pre-warmed and skips the cold-start
/// probe entirely. Best effort: a statement that fails is skipped, and SQLite rolls back only
/// that statement, not the ledger's transaction it runs in. One prepared statement for every
/// key (#460), and no commit of its own: a commit is a sync of the log, about a millisecond
/// of every run that executed something.
async fn upsert_cost_estimates(
    conn: &libsql::Connection,
    snapshot: &[(String, barca_model::node_estimate::NodeEstimate)],
) {
    if snapshot.is_empty() {
        return;
    }
    let Ok(mut upsert) = db::cost_estimates::UpsertEstimate::prepare(conn).await else {
        return;
    };
    for (node_id, est) in snapshot {
        let base = barca_model::StepId::parse(node_id).base_id().to_string();
        upsert.run(node_id, &base, est).await.ok();
    }
}

#[cfg(test)]
mod persist_tests {
    use super::*;
    use barca_compile::dispatch::OutputRef;
    use std::collections::HashSet;
    use std::time::Instant;

    /// A run that executed `a`, `part[k=1]` and `part[k=2]`, found `cached` in the cache, and
    /// saw `bad` fail.
    struct Fixture {
        outputs: HashMap<String, OutputRef>,
        failures: Vec<dispatch::StepFailure>,
        cached: HashSet<String>,
        run_hashes: HashMap<String, String>,
        empty: HashMap<String, String>,
        attempts: HashMap<String, u32>,
        timings: HashMap<String, (Option<f64>, Option<u64>)>,
        rows: HashMap<String, u64>,
        sink_seconds: HashMap<String, f64>,
    }

    const EXECUTED: [&str; 3] = ["f.py:a", "f.py:part[k=1]", "f.py:part[k=2]"];

    fn no_clocks() -> HashMap<String, (f64, f64)> {
        HashMap::new()
    }

    /// A `get` of everything in `f.py`, started at `started`.
    fn at(
        started: std::time::SystemTime,
        clocks: &HashMap<String, (f64, f64)>,
    ) -> TelemetryRun<'_> {
        static NONE: std::sync::LazyLock<HashSet<String>> = std::sync::LazyLock::new(HashSet::new);
        static FILES: std::sync::LazyLock<Vec<String>> =
            std::sync::LazyLock::new(|| vec!["f.py".to_string()]);
        TelemetryRun {
            started,
            clocks,
            skipped: &NONE,
            files: &FILES,
            env: None,
        }
    }

    fn oref(node: &str) -> OutputRef {
        OutputRef {
            path: format!(".barca/artifacts/{node}/h.json"),
            format: "json".to_string(),
            size_bytes: 2,
            elapsed_seconds: Some(0.5),
            content_hash: None,
        }
    }

    impl Fixture {
        fn new() -> Self {
            let mut outputs = HashMap::new();
            let mut run_hashes = HashMap::new();
            for node in EXECUTED.iter().chain(&["f.py:cached", "f.py:bad"]) {
                run_hashes.insert(node.to_string(), format!("hash-{node}"));
                if *node != "f.py:bad" {
                    outputs.insert(node.to_string(), oref(node));
                }
            }
            Self {
                outputs,
                failures: vec![dispatch::StepFailure {
                    node_id: "f.py:bad".to_string(),
                    error: dispatch::StepError {
                        error_type: "WorkerError".to_string(),
                        message: "boom".to_string(),
                        traceback: String::new(),
                        phase: None,
                        attempts: 1,
                        started_unix_ns: None,
                        elapsed_seconds: None,
                    },
                }],
                cached: HashSet::from(["f.py:cached".to_string()]),
                run_hashes,
                empty: HashMap::new(),
                attempts: HashMap::new(),
                timings: HashMap::new(),
                rows: HashMap::new(),
                sink_seconds: HashMap::new(),
            }
        }

        fn ledger<'a>(&'a self, run_id: &'a str) -> RunLedger<'a> {
            RunLedger {
                run_id,
                status: "failed",
                command: "get",
                files: db::encode_files(&["f.py".to_string()]),
                target: None,
                job: "f.py:a",
                steps_total: 5,
                steps_executed: 4,
                steps_cached: 1,
                elapsed: 1.5,
                all_outputs: &self.outputs,
                batches: &self.empty,
                all_failures: &self.failures,
                all_sinks: &self.empty,
                sink_publications: &[],
                all_attempts: &self.attempts,
                all_timings: &self.timings,
                all_rows: &self.rows,
                all_sink_seconds: &self.sink_seconds,
                cached_node_ids: &self.cached,
                touched: &[],
                plan_reasons: None,
                task_skips: &[],
                worker_failures: &[],
                run_hashes: &self.run_hashes,
                components: &self.empty,
                output_hashes: &self.empty,
                store_paths: &self.empty,
                cost_snapshot: &[],
            }
        }

        /// The row the recorder would write for `node` when it finishes.
        fn row(&self, node: &str) -> NewMaterialization {
            let artifact = serde_json::json!({
                "path": self.outputs[node].path, "format": "json", "size_bytes": 2,
                "elapsed_seconds": 0.5,
            });
            NewMaterialization::from_artifact(node, &self.run_hashes[node], &artifact, 1)
        }
    }

    async fn fresh_db(dir: &tempfile::TempDir, name: &str) -> String {
        let db_path = dir.path().join(name).to_string_lossy().to_string();
        db::init_db(&db_path).await.unwrap();
        db_path
    }

    /// Every materialization row as `(run_id, node_id, status)`, sorted.
    async fn rows(db_path: &str) -> Vec<(String, String, String)> {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await.unwrap();
        let mut found = conn
            .query(
                "SELECT COALESCE(run_id, ''), node_id, status FROM materializations",
                (),
            )
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Some(row) = found.next().await.unwrap() {
            out.push((
                row.get::<String>(0).unwrap(),
                row.get::<String>(1).unwrap(),
                row.get::<String>(2).unwrap(),
            ));
        }
        out.sort();
        out
    }

    /// What one complete write of the fixture's run looks like: each executed step once, the
    /// failure once, and nothing for the cache hit.
    fn complete(run_id: &str) -> Vec<(String, String, String)> {
        let mut want: Vec<_> = EXECUTED
            .iter()
            .map(|n| (run_id.to_string(), n.to_string(), "success".to_string()))
            .collect();
        want.push((
            run_id.to_string(),
            "f.py:bad".to_string(),
            "failed".to_string(),
        ));
        want.sort();
        want
    }

    async fn run_record(db_path: &str, run_id: &str) -> db::RunRecord {
        db::get_recent_runs(db_path, 100)
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.run_id == run_id)
            .expect("run row")
    }

    async fn owner_marker(db_path: &str, run_id: &str) -> Option<std::path::PathBuf> {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await.unwrap();
        let mut rows = conn
            .query("SELECT owner FROM runs WHERE run_id = ?1", [run_id])
            .await
            .unwrap();
        let owner = rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap();
        barca_db::run_owner::token_of(&owner).map(|token| {
            std::path::Path::new(db_path)
                .parent()
                .unwrap()
                .join("run-owners")
                .join(format!("{token}.fifo"))
        })
    }

    #[tokio::test]
    async fn cancellation_status_write_errors_retain_the_owner_and_previous_status() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        db::create_run(&db_path, "earlier", "get", "[]", None, Some(1))
            .await
            .unwrap();
        db::finish_run(&db_path, "earlier", "cancelled", 0, 0, 0.1)
            .await
            .unwrap();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(1))
            .await
            .unwrap();
        let marker = owner_marker(&db_path, "r1").await;
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute("CREATE UNIQUE INDEX status_fault ON runs(status)", ())
                .await
                .unwrap();
        }
        assert!(
            db::finish_run(&db_path, "r1", "cancelled", 0, 0, 0.1)
                .await
                .is_err()
        );
        assert_eq!(run_record(&db_path, "r1").await.status, "running");
        if let Some(marker) = &marker {
            assert!(marker.exists());
        }
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute("DROP INDEX status_fault", ()).await.unwrap();
        }
        db::finish_run(&db_path, "r1", "cancelled", 0, 0, 0.1)
            .await
            .unwrap();
        assert_eq!(run_record(&db_path, "r1").await.status, "cancelled");
        if let Some(marker) = &marker {
            assert!(!marker.exists());
        }
        assert!(
            db::finish_run(&db_path, "missing", "cancelled", 0, 0, 0.1)
                .await
                .is_err()
        );
    }

    /// A run requeued and resumed on new code keeps its run id (#794): a step the earlier
    /// attempt finished under its old run hash is recorded again under the new one, at the
    /// recorder and at the end of the run, and the run's artifact is the new attempt's.
    #[tokio::test]
    async fn a_resumed_attempt_records_steps_under_their_new_run_hash() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let old = Fixture::new();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        // The attempt the restart stopped.
        assert_eq!(
            record_steps(
                &db_path,
                "r1",
                &[old.row("f.py:a"), old.row("f.py:part[k=1]")]
            )
            .await
            .unwrap(),
            2
        );
        // The resumed attempt, planned under new definitions.
        let mut new = Fixture::new();
        for (node, hash) in new.run_hashes.iter_mut() {
            *hash = format!("new-{node}");
        }
        for (node, out) in new.outputs.iter_mut() {
            out.path = format!(".barca/artifacts/{node}/new.json");
        }
        assert_eq!(
            record_steps(&db_path, "r1", &[new.row("f.py:a")])
                .await
                .unwrap(),
            1,
            "a step re-executed under a new run hash is recorded"
        );
        assert_eq!(
            record_steps(&db_path, "r1", &[new.row("f.py:a")])
                .await
                .unwrap(),
            0,
            "the same run hash is still recorded once"
        );
        persist_run(&db_path, &new.ledger("r1")).await.unwrap();

        let mut got = Vec::new();
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            let mut found = conn
                .query(
                    "SELECT node_id, run_hash FROM materializations WHERE run_id = 'r1' \
                     AND status = 'success' ORDER BY node_id, id",
                    (),
                )
                .await
                .unwrap();
            while let Some(row) = found.next().await.unwrap() {
                got.push((row.get::<String>(0).unwrap(), row.get::<String>(1).unwrap()));
            }
        }
        let pair = |n: &str, h: &str| (n.to_string(), h.to_string());
        assert_eq!(
            got,
            [
                pair("f.py:a", "hash-f.py:a"),
                pair("f.py:a", "new-f.py:a"),
                pair("f.py:part[k=1]", "hash-f.py:part[k=1]"),
                pair("f.py:part[k=1]", "new-f.py:part[k=1]"),
                pair("f.py:part[k=2]", "new-f.py:part[k=2]"),
            ]
        );
        assert_eq!(
            db::run_artifact(&db_path, "r1", "f.py:part[k=1]")
                .await
                .unwrap()
                .map(|(path, _)| path),
            Some(".barca/artifacts/f.py:part[k=1]/new.json".to_string())
        );
    }

    #[tokio::test]
    async fn a_failed_success_row_cannot_finalize_a_partial_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        db::create_run(&db_path, "earlier", "get", "[]", None, Some(1))
            .await
            .unwrap();
        record_steps(&db_path, "earlier", &[fx.row("f.py:a")])
            .await
            .unwrap();
        db::finish_run(&db_path, "earlier", "success", 1, 0, 0.1)
            .await
            .unwrap();
        let marker = owner_marker(&db_path, "r1").await;
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute(
                "CREATE UNIQUE INDEX unique_node_fault ON materializations(node_id)",
                (),
            )
            .await
            .unwrap();
        }
        assert!(persist_run(&db_path, &fx.ledger("r1")).await.is_err());
        if let Some(marker) = &marker {
            assert!(marker.exists());
        }
        assert_eq!(
            rows(&db_path).await,
            [(
                "earlier".to_string(),
                "f.py:a".to_string(),
                "success".to_string()
            )]
        );
        let mid = run_record(&db_path, "r1").await;
        assert_eq!(
            (mid.status.as_str(), mid.steps_executed, mid.finished_at),
            ("running", 0, None)
        );
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute("DROP INDEX unique_node_fault", ())
                .await
                .unwrap();
        }
        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        assert_eq!(rows(&db_path).await.len(), complete("r1").len() + 1);
        assert_eq!(run_record(&db_path, "r1").await.status, "failed");
        if let Some(marker) = &marker {
            assert!(!marker.exists());
        }
    }

    #[tokio::test]
    async fn a_failed_failure_row_rolls_back_new_success_rows_and_terminal_status() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        persist_run(&db_path, &fx.ledger("earlier")).await.unwrap();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        // Already acknowledged progress survives terminal rollback.
        record_steps(&db_path, "r1", &[fx.row("f.py:a")])
            .await
            .unwrap();
        let before = rows(&db_path).await;
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute("CREATE UNIQUE INDEX unique_failure_fault ON materializations(status) WHERE status = 'failed'", ()).await.unwrap();
        }
        assert!(persist_run(&db_path, &fx.ledger("r1")).await.is_err());
        assert_eq!(rows(&db_path).await, before);
        let mid = run_record(&db_path, "r1").await;
        assert_eq!(
            (mid.status.as_str(), mid.steps_executed, mid.finished_at),
            ("running", 1, None)
        );
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute("DROP INDEX unique_failure_fault", ())
                .await
                .unwrap();
        }
        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        assert_eq!(rows(&db_path).await.len(), 2 * complete("r1").len());
    }

    #[tokio::test]
    async fn upload_receipts_preserve_worker_hashes_and_fill_ordinary_outputs() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let recorder = StepRecorder {
            tx,
            receipts: ReceiptLog::default(),
            plan: tokio::sync::watch::channel(None).0,
            stop: CancellationToken::new(),
            early: Arc::default(),
            wake: None,
            task: Some(tokio::spawn(async {})),
            busy: Arc::new(AtomicU64::new(0)),
        };
        let fx = Fixture::new();
        let mut sensor = fx.row("f.py:a");
        sensor.output_hash = Some("worker-sensor-hash".to_string());
        recorder.after_upload(sensor, "s3://store/sensor".to_string())(Some(
            "later-local-file-hash".to_string(),
        ));
        let Note::Step(saved) = rx.recv().await.unwrap() else {
            panic!("a step with nothing to upload is recorded as it is");
        };
        assert_eq!(saved.path, "s3://store/sensor");
        assert_eq!(saved.output_hash.as_deref(), Some("worker-sensor-hash"));

        recorder.after_upload(fx.row("f.py:a"), "s3://store/asset".to_string())(Some(
            "confirmed-asset-hash".to_string(),
        ));
        let Note::Step(saved) = rx.recv().await.unwrap() else {
            panic!("a step with nothing to upload is recorded as it is");
        };
        assert_eq!(saved.path, "s3://store/asset");
        assert_eq!(saved.output_hash.as_deref(), Some("confirmed-asset-hash"));
        recorder.finish().await.unwrap();
    }

    /// #1006: a step is recorded when it is computed, at its store location and behind a
    /// pending upload; the store's receipt clears the pending upload and fills a digest the
    /// producer did not give. A run killed in between has the row and owes the upload.
    #[tokio::test]
    async fn a_computed_step_is_recorded_before_its_upload_is_confirmed() {
        let fx = Fixture::new();
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        let store = "s3://store/a.json".to_string();
        let run_hash = fx.run_hashes["f.py:a"].clone();
        let owed = barca_db::pending_uploads::PendingUpload {
            store_path: store.clone(),
            node_id: "f.py:a".to_string(),
            run_hash: Some(run_hash.clone()),
            run_id: Some("r1".to_string()),
            local_path: "/local/a.json".to_string(),
            error: Some(barca_db::pending_uploads::IN_FLIGHT.to_string()),
        };
        let mut row = fx.row("f.py:a");
        row.path = store.clone();
        row.output_hash = None;
        let until = barca_model::process::Until::done;
        record_notes(&db_path, "r1", &[Note::Owed(row, owed)], None, until())
            .await
            .unwrap();
        // Computed: the row is there, and the upload is owed.
        assert_eq!(rows(&db_path).await.len(), 1);
        let pending = barca_db::pending_uploads::list(&db_path).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].store_path, store);
        // Confirmed: nothing is owed, and the receipt's digest is the row's.
        let receipt = Note::Confirmed(store.clone(), Some("received".to_string()));
        record_notes(&db_path, "r1", &[receipt], None, until())
            .await
            .unwrap();
        assert!(
            barca_db::pending_uploads::list(&db_path)
                .await
                .unwrap()
                .is_empty()
        );
        let cache = db::CacheReader::open(&db_path).await.unwrap();
        assert_eq!(
            db::confirmed_object(&cache, "f.py:a", &run_hash).await,
            Some((store, "received".to_string()))
        );
    }

    /// A configuration whose store is a directory in `dir`, and the real `barca._state`
    /// helper from this checkout. `outage` makes every backup upload fail while it exists, and
    /// `slow` makes it wait.
    fn backup_test_config(
        dir: &tempfile::TempDir,
    ) -> (barca_model::config::ResolvedConfig, std::path::PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../python")
            .canonicalize()
            .unwrap();
        let root = dir.path();
        let runner = root.join("state_runner.py");
        std::fs::write(
            &runner,
            format!(
                r#"
import signal, sys, time
from pathlib import Path
sys.path.insert(0, {source:?})
from barca import _state, _lifeline
root = Path({root:?})
original = _state.backup
def backup(*args):
    with (root / 'attempts').open('a') as f:
        f.write(str(time.monotonic()) + '\n')
    if (root / 'outage').exists():
        raise OSError('test store unavailable')
    while (root / 'slow').exists():
        time.sleep(0.01)
    return original(*args)
_state.backup = backup
sys.argv = sys.argv[2:]
signal.signal(signal.SIGTERM, _state._stop)
_lifeline.watch()
sys.exit(_state.main())
"#,
                source = source.to_string_lossy(),
                root = root.to_string_lossy(),
            ),
        )
        .unwrap();
        let python = root.join("python");
        std::fs::write(
            &python,
            format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", runner.display()),
        )
        .unwrap();
        std::fs::set_permissions(&python, std::fs::Permissions::from_mode(0o755)).unwrap();
        // Run the new script once before a test uses it: macOS assesses a newly written
        // executable on its first exec, which made the first backup start about 150ms late.
        // Without arguments it prints its usage and exits.
        barca_proc::helper_proc::output_std(&mut std::process::Command::new(&python)).unwrap();
        let mut cfg =
            barca_model::config::resolve_with(None, root, barca_model::config::Vars::NONE).unwrap();
        cfg.db_path = root.join("meta/metadata.db").to_string_lossy().into_owned();
        cfg.backup_uri = Some(root.join("store").to_string_lossy().into_owned());
        cfg.backup_interval =
            barca_model::config::BackupInterval(Some(std::time::Duration::from_millis(250)));
        std::fs::create_dir_all(root.join("meta")).unwrap();
        std::fs::create_dir_all(root.join("store")).unwrap();
        (cfg, python)
    }

    fn backups_in(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| barca_store::backup::is_backup_name(n))
            .collect();
        names.sort();
        names
    }

    /// A checkpoint that admission skips (the interval since the last attempt has not passed)
    /// leaves the progress it found dirty: once admission is due, a later checkpoint backs the
    /// same rows up without a new one arriving.
    ///
    /// No wall-clock race: the interval is an hour, so every checkpoint is refused until the
    /// test makes admission due by back-dating the attempt stamp the cadence gate reads.
    #[tokio::test]
    async fn skipped_checkpoints_keep_progress_dirty_until_admission_is_due() {
        let dir = tempfile::tempdir().unwrap();
        let (mut cfg, python) = backup_test_config(&dir);
        cfg.backup_interval =
            barca_model::config::BackupInterval(Some(std::time::Duration::from_secs(3600)));
        db::init_db(&cfg.db_path).await.unwrap();
        db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(1))
            .await
            .unwrap();
        barca_store::backup::take(
            &python,
            &cfg,
            Some("r1"),
            barca_model::process::Until::done(),
        )
        .await
        .unwrap();
        let local = cfg.local_backup_dir();
        assert_eq!(backups_in(&local).len(), 1);
        // Every admission attempt opens (and creates) the lock file before it checks the
        // cadence, and a checkpoint attempts admission only with unbacked progress. Its
        // reappearance proves a checkpoint saw the new row and was refused.
        let lock = local.join(".admission.lock");
        std::fs::remove_file(&lock).unwrap();
        let recorder = StepRecorder::start_with_intervals(
            cfg.db_path.clone(),
            "r1".into(),
            Some(BackupCheckpoints {
                python,
                cfg: cfg.clone(),
                cancel: CancellationToken::new(),
            }),
            std::time::Duration::from_millis(10),
            std::time::Duration::from_millis(20),
        );
        recorder.record(Fixture::new().row("f.py:a"));
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while !lock.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("no checkpoint attempted admission for the recorded row");
        assert_eq!(
            backups_in(&local).len(),
            1,
            "a refused checkpoint took a copy"
        );
        // Make admission due: the last attempt was an interval ago. Replaced atomically,
        // as admission writes it, so a checkpoint never reads half a stamp.
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .saturating_sub(std::time::Duration::from_secs(3600))
            .as_nanos();
        std::fs::write(local.join(".last-attempt.test"), stamp.to_string()).unwrap();
        std::fs::rename(
            local.join(".last-attempt.test"),
            local.join(".last-attempt"),
        )
        .unwrap();
        // No further rows arrive after the skipped checkpoints. The original row must
        // still cause a backup, rather than having been marked covered.
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while backups_in(&local).len() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("skipped checkpoint incorrectly cleared dirty progress");
        recorder.finish().await.unwrap();
    }

    /// The minute checkpoint backs the database up when the run recorded something since the
    /// last one, and only then; a store outage is retried at the next tick (not in a busy
    /// loop) and the copy reaches the store once it is back.
    #[tokio::test]
    async fn the_checkpoint_backs_up_new_progress_and_retries_an_outage() {
        let dir = tempfile::tempdir().unwrap();
        let (cfg, python) = backup_test_config(&dir);
        db::init_db(&cfg.db_path).await.unwrap();
        db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(2))
            .await
            .unwrap();
        std::fs::write(dir.path().join("outage"), b"").unwrap();
        let interval = std::time::Duration::from_millis(250);
        let started = std::time::Instant::now();
        let recorder = StepRecorder::start_with_intervals(
            cfg.db_path.clone(),
            "r1".into(),
            Some(BackupCheckpoints {
                python,
                cfg: cfg.clone(),
                cancel: CancellationToken::new(),
            }),
            std::time::Duration::from_millis(20),
            interval,
        );
        recorder.record(Fixture::new().row("f.py:a"));
        // Whole lines only: the helper may be writing one.
        let attempts = || {
            let text = std::fs::read_to_string(dir.path().join("attempts")).unwrap_or_default();
            text.split_inclusive('\n')
                .filter(|l| l.ends_with('\n'))
                .count()
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while attempts() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a failed backup was not retried without a new row");
        // Retries come at most once a tick. Counted, not timed apart: a tick that finds the
        // previous take still running is skipped, so a retry can start soon after a slow
        // first take (the database copy), and the helper's start time varies under load.
        // A busy retry would run as fast as the helper starts, several times a tick.
        tokio::time::sleep(4 * interval).await;
        // The first tick is one interval in, and an attempt is written after it starts.
        let ticks = started.elapsed().as_secs_f64() / interval.as_secs_f64();
        let tried = attempts();
        assert!(
            tried as f64 <= ticks,
            "failure must not cause busy retries: {tried} attempts in {ticks:.1} ticks"
        );
        // The copy was taken here even though the store refused it.
        let local = cfg.local_backup_dir();
        assert_eq!(backups_in(&local).len(), 1);
        assert!(backups_in(&dir.path().join("store")).is_empty());
        std::fs::remove_file(dir.path().join("outage")).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while backups_in(&dir.path().join("store")).is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the copy never reached the store");
        // Nothing new recorded: later ticks take nothing.
        let settled = std::fs::read_to_string(dir.path().join("attempts")).unwrap();
        tokio::time::sleep(2 * interval).await;
        recorder.finish().await.unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("attempts")).unwrap(),
            settled
        );
        assert_eq!(backups_in(&local), backups_in(&dir.path().join("store")));
        assert_eq!(run_record(&cfg.db_path, "r1").await.steps_executed, 1);
    }

    /// #1192: the upload of a checkpoint's copy goes on beside the recorder's writes. The
    /// recorder used to wait for it, 10 s at most, with every finished step unwritten
    /// meanwhile and the upload of a large database stopped at each checkpoint. The end of
    /// the run stops an upload still under way, and its copy stays for the next backup.
    #[tokio::test]
    async fn rows_are_written_while_a_checkpoint_uploads_and_the_end_stops_the_upload() {
        let dir = tempfile::tempdir().unwrap();
        let (cfg, python) = backup_test_config(&dir);
        db::init_db(&cfg.db_path).await.unwrap();
        db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(2))
            .await
            .unwrap();
        std::fs::write(dir.path().join("slow"), b"").unwrap();
        let recorder = StepRecorder::start_with_intervals(
            cfg.db_path.clone(),
            "r1".into(),
            Some(BackupCheckpoints {
                python,
                cfg: cfg.clone(),
                cancel: CancellationToken::new(),
            }),
            std::time::Duration::from_millis(20),
            std::time::Duration::from_millis(100),
        );
        recorder.record(Fixture::new().row("f.py:a"));
        let wait = |what: &'static str| {
            let dir = dir.path().to_path_buf();
            let db_path = cfg.db_path.clone();
            async move {
                tokio::time::timeout(std::time::Duration::from_secs(20), async {
                    loop {
                        let done = match what {
                            "upload" => dir.join("attempts").exists(),
                            _ => run_record(&db_path, "r1").await.steps_executed == 2,
                        };
                        if done {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for the {what}"));
            }
        };
        wait("upload").await;
        // The upload is under way and stays so: the next step is written beside it.
        recorder.record(Fixture::new().row("f.py:part[k=1]"));
        wait("second row").await;
        assert!(dir.path().join("slow").exists());
        assert!(backups_in(&dir.path().join("store")).is_empty());
        let stopping = std::time::Instant::now();
        recorder.finish().await.unwrap();
        assert!(
            stopping.elapsed() < std::time::Duration::from_secs(10),
            "the end of the run waited {:?} for a checkpoint's upload",
            stopping.elapsed()
        );
        // Stopped, not finished: the copy is here, and the next backup sends it.
        let local = cfg.local_backup_dir();
        assert_eq!(backups_in(&local).len(), 1);
        assert!(backups_in(&dir.path().join("store")).is_empty());
        std::fs::remove_file(dir.path().join("slow")).unwrap();
        let taken = barca_store::backup::take(
            &dir.path().join("python"),
            &cfg,
            Some("r1"),
            barca_model::process::Until::done(),
        )
        .await
        .unwrap();
        assert!(matches!(taken.upload, Some(Ok(_))), "{taken:?}");
        assert!(!backups_in(&dir.path().join("store")).is_empty());
    }

    /// #1192: when a run's steps are done and it waits for its uploads, it asks for a
    /// checkpoint at once, which does not wait for the minute's tick; with nothing recorded
    /// since, asking again takes nothing.
    #[tokio::test]
    async fn a_checkpoint_asked_for_at_the_end_of_the_steps_does_not_wait_for_the_tick() {
        let dir = tempfile::tempdir().unwrap();
        let (cfg, python) = backup_test_config(&dir);
        db::init_db(&cfg.db_path).await.unwrap();
        db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(1))
            .await
            .unwrap();
        let recorder = StepRecorder::start_with_intervals(
            cfg.db_path.clone(),
            "r1".into(),
            Some(BackupCheckpoints {
                python,
                cfg: cfg.clone(),
                cancel: CancellationToken::new(),
            }),
            std::time::Duration::from_millis(20),
            std::time::Duration::from_secs(3600),
        );
        recorder.record(Fixture::new().row("f.py:a"));
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while run_record(&cfg.db_path, "r1").await.steps_executed != 1 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the row was not written");
        recorder.checkpoint_now();
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while backups_in(&dir.path().join("store")).is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the checkpoint asked for was not taken");
        let attempts = std::fs::read_to_string(dir.path().join("attempts")).unwrap();
        recorder.checkpoint_now();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        recorder.finish().await.unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("attempts")).unwrap(),
            attempts
        );
        assert_eq!(backups_in(&cfg.local_backup_dir()).len(), 1);
    }

    /// #1192: the end of a run settles only the receipts the recorder did not write. It
    /// wrote every receipt of the run again, one commit each.
    #[tokio::test]
    async fn the_end_of_a_run_settles_only_the_receipts_the_recorder_did_not_write() {
        let fx = Fixture::new();
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        let owed = |store: &str| barca_db::pending_uploads::PendingUpload {
            store_path: store.to_string(),
            node_id: "f.py:a".to_string(),
            run_hash: Some(fx.run_hashes["f.py:a"].clone()),
            run_id: Some("r1".to_string()),
            local_path: "/local/a.json".to_string(),
            error: Some(barca_db::pending_uploads::IN_FLIGHT.to_string()),
        };
        let recorder = StepRecorder::start_with_intervals(
            db_path.clone(),
            "r1".into(),
            None,
            std::time::Duration::from_millis(20),
            std::time::Duration::from_secs(3600),
        );
        let log = recorder.receipt_log();
        let first = recorder.computed(fx.row("f.py:a"), owed("s3://store/1.json"));
        let second = recorder.computed(fx.row("f.py:part[k=1]"), owed("s3://store/2.json"));
        first(Some("one".to_string()));
        // Written by the recorder: the pending upload is gone, and the end has nothing of it.
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let pending = barca_db::pending_uploads::list(&db_path).await.unwrap();
                if pending.len() == 1 && pending[0].store_path == "s3://store/2.json" {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the recorder did not write the first receipt");
        // Give the recorder's count the moment after its commit.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(log.unwritten().is_empty());
        // Confirmed as the run ends: the recorder is stopped before it writes this one.
        recorder.stop.cancel();
        second(None);
        recorder.finish().await.unwrap();
        let left = log.unwritten();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].0, "s3://store/2.json");
        barca_db::pending_uploads::settle(&db_path, &left)
            .await
            .unwrap();
        assert!(
            barca_db::pending_uploads::list(&db_path)
                .await
                .unwrap()
                .is_empty()
        );
    }

    async fn count(db_path: &str, sql: &str) -> i64 {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await.unwrap();
        let mut rows = conn.query(sql, ()).await.unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }

    /// Statements prepared by recording `keys` partitions of `part` through the recorder, the
    /// terminal ledger (`keys` more outputs and `keys` failures, with a cost snapshot per key),
    /// and the read stamps of every recorded path.
    async fn prepares_to_record(keys: usize) -> (u64, u64, u64) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let mut fx = Fixture::new();
        let mut recorded = Vec::new();
        for k in 0..keys {
            for (step, node) in [
                ("p", format!("f.py:p[k={k}]")),
                ("q", format!("f.py:q[k={k}]")),
            ] {
                fx.run_hashes
                    .insert(node.clone(), format!("hash-{step}{k}"));
                fx.outputs.insert(node.clone(), oref(&node));
            }
            let failed = format!("f.py:r[k={k}]");
            fx.run_hashes.insert(failed.clone(), format!("hash-r{k}"));
            let mut failure = fx.failures[0].clone();
            failure.node_id = failed;
            fx.failures.push(failure);
            recorded.push(fx.row(&format!("f.py:p[k={k}]")));
        }
        let estimate = barca_model::node_estimate::NodeEstimate {
            estimate_seconds: 0.1,
            cpu_seconds: 0.1,
            max_rss_bytes: 1,
            samples: 1,
            ..Default::default()
        };
        let snapshot: Vec<_> = (0..keys)
            .map(|k| (format!("f.py:q[k={k}]"), estimate))
            .collect();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(3 * keys + 5))
            .await
            .unwrap();

        let before = db::prepares();
        assert_eq!(
            record_steps(&db_path, "r1", &recorded).await.unwrap(),
            keys as u64
        );
        let recorder = db::prepares() - before;

        let before = db::prepares();
        let mut ledger = fx.ledger("r1");
        ledger.cost_snapshot = &snapshot;
        persist_run(&db_path, &ledger).await.unwrap();
        let terminal = db::prepares() - before;

        let paths: Vec<String> = fx.outputs.values().map(|o| o.path.clone()).collect();
        let before = db::prepares();
        db::touch_read(&db_path, &paths).await;
        let touched = db::prepares() - before;

        // Every row landed: the cached node has none, `bad` and each `r` key a failed one.
        let success = count(
            &db_path,
            "SELECT COUNT(*) FROM materializations WHERE status = 'success'",
        )
        .await;
        assert_eq!(success, (EXECUTED.len() + 2 * keys) as i64);
        let failed = count(
            &db_path,
            "SELECT COUNT(*) FROM materializations WHERE status = 'failed'",
        )
        .await;
        assert_eq!(failed, (1 + keys) as i64);
        let estimates = count(&db_path, "SELECT COUNT(*) FROM cost_estimates").await;
        assert_eq!(estimates, keys as i64);
        let read = count(
            &db_path,
            "SELECT COUNT(*) FROM materializations WHERE last_read_at IS NOT NULL",
        )
        .await;
        assert_eq!(read, success);
        (recorder, terminal, touched)
    }

    /// Turso parses the SQL of every `execute` again; at 20k keys that was most of the run's
    /// metadata time (#460). Each row-writing statement is prepared once per write, however
    /// many rows it writes: a regression to per-row `execute` (or per-row prepare) changes
    /// these counts without a wall-clock threshold.
    #[tokio::test]
    async fn recording_a_run_prepares_each_statement_once_whatever_the_key_count() {
        // Recorder: the success insert. Ledger: success insert, failure insert and the cost
        // upsert. Read stamps: the update.
        assert_eq!(prepares_to_record(2).await, (1, 3, 1));
        assert_eq!(prepares_to_record(300).await, (1, 3, 1));
    }

    #[tokio::test]
    async fn progress_batch_replay_keeps_one_row_and_one_count_per_node() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(2))
            .await
            .unwrap();
        let batch = [fx.row("f.py:a"), fx.row("f.py:a"), fx.row("f.py:part[k=1]")];
        record_steps(&db_path, "r1", &batch).await.unwrap();
        record_steps(&db_path, "r1", &batch).await.unwrap();
        assert_eq!(rows(&db_path).await.len(), 2);
        assert_eq!(run_record(&db_path, "r1").await.steps_executed, 2);
    }

    #[tokio::test]
    async fn a_failed_insert_rolls_back_the_entire_progress_batch() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(2))
            .await
            .unwrap();
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute(
                "CREATE UNIQUE INDEX unique_progress_path ON materializations(artifact_path)",
                (),
            )
            .await
            .unwrap();
        }
        let first = fx.row("f.py:a");
        let mut second = fx.row("f.py:part[k=1]");
        second.path = first.path.clone();
        let batch = [first, second];
        assert!(record_steps(&db_path, "r1", &batch).await.is_err());
        assert!(rows(&db_path).await.is_empty());
        assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute("DROP INDEX unique_progress_path", ())
                .await
                .unwrap();
        }
        record_steps(&db_path, "r1", &batch).await.unwrap();
        assert_eq!(rows(&db_path).await.len(), 2);
        assert_eq!(run_record(&db_path, "r1").await.steps_executed, 2);
    }

    #[tokio::test]
    async fn a_failed_counter_update_rolls_back_progress_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        for id in ["r1", "other"] {
            db::create_run(&db_path, id, "get", "[]", None, Some(2))
                .await
                .unwrap();
        }
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute(
                "UPDATE runs SET steps_executed = 1 WHERE run_id = 'other'",
                (),
            )
            .await
            .unwrap();
            conn.execute(
                "CREATE UNIQUE INDEX unique_progress_count ON runs(steps_executed)",
                (),
            )
            .await
            .unwrap();
        }
        let batch = [fx.row("f.py:a")];
        let error = record_steps(&db_path, "r1", &batch).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("failed to update progress count")
        );
        assert!(rows(&db_path).await.is_empty());
        assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute("DROP INDEX unique_progress_count", ())
                .await
                .unwrap();
        }
        assert_eq!(record_steps(&db_path, "r1", &batch).await.unwrap(), 1);
        assert_eq!(run_record(&db_path, "other").await.steps_executed, 1);
    }

    #[tokio::test]
    async fn new_progress_requires_a_running_run() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        assert!(
            record_steps(&db_path, "absent", &[fx.row("f.py:a")])
                .await
                .is_err()
        );
        assert!(rows(&db_path).await.is_empty());
        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        let before = rows(&db_path).await;
        let mut late = fx.row("f.py:a");
        late.node_id = "f.py:late".to_string();
        assert!(record_steps(&db_path, "r1", &[late]).await.is_err());
        assert_eq!(rows(&db_path).await, before);
        assert_eq!(run_record(&db_path, "r1").await.status, "failed");
    }

    #[tokio::test]
    async fn failed_progress_is_retried_without_another_worker_result() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(2))
            .await
            .unwrap();
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            // Any new row fails while this constraint is present.
            conn.execute(
                "CREATE UNIQUE INDEX blocked_progress ON materializations((1))",
                (),
            )
            .await
            .unwrap();
            StepInsert::prepare(&conn)
                .await
                .unwrap()
                .run(&fx.row("f.py:part[k=1]"), "blocker")
                .await
                .unwrap();
        }
        let recorder = StepRecorder::start(db_path.clone(), "r1".to_string());
        recorder.record(fx.row("f.py:a"));
        tokio::time::sleep(RECORD_INTERVAL * 3).await;
        assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
        {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            conn.execute("DROP INDEX blocked_progress", ())
                .await
                .unwrap();
        }
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        while run_record(&db_path, "r1").await.steps_executed != 1 {
            assert!(
                Instant::now() < deadline,
                "failed batch was discarded instead of retried"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        recorder.finish().await.unwrap();
        assert_eq!(rows(&db_path).await.len(), 2); // unrelated blocker remains intact
    }

    #[tokio::test]
    async fn terminal_retry_records_success_after_failure_and_remains_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let mut fx = Fixture::new();
        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        fx.failures.clear();
        fx.outputs.insert("f.py:bad".to_string(), oref("f.py:bad"));
        let mut ledger = fx.ledger("r1");
        ledger.status = "success";
        persist_run(&db_path, &ledger).await.unwrap();
        persist_run(&db_path, &ledger).await.unwrap();
        let recorded = rows(&db_path).await;
        let outcomes: Vec<_> = recorded
            .iter()
            .filter(|(_, node, _)| node == "f.py:bad")
            .map(|(_, _, status)| status.as_str())
            .collect();
        assert_eq!(outcomes, ["failed", "success"]);
        assert_eq!(recorded.len(), complete("r1").len() + 1);
        assert_eq!(run_record(&db_path, "r1").await.status, "success");
    }

    /// The recorder writes on a thread of its own (#1192). Here the run's thread (the one of a
    /// `#[tokio::test]`, like the one of `get`) never yields while the row is due, as when it is
    /// busy dispatching: the row is written all the same. On the run's thread the write waited
    /// for it, and, the other way round, every write held the dispatch of steps.
    #[tokio::test]
    async fn the_recorder_writes_while_the_run_thread_is_busy() {
        let fx = Fixture::new();
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        let recorder = StepRecorder::start_with_intervals(
            db_path.clone(),
            "r1".into(),
            None,
            std::time::Duration::from_millis(10),
            std::time::Duration::from_secs(3600),
        );
        recorder.record(fx.row("f.py:a"));
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        let written = loop {
            // Read from another thread: this one must not yield.
            let path = db_path.clone();
            let written = std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(rows(&path))
                    .len()
            })
            .join()
            .unwrap();
            if written == 1 || Instant::now() > deadline {
                break written;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        assert_eq!(written, 1, "the row waited for the run's thread");
        recorder.finish().await.unwrap();
    }

    /// A run that ends before the recorder's first write (a short `get`) does not wait for
    /// it: the thread ends without building its runtime, and the rows are left to
    /// `persist_run` as before.
    #[tokio::test]
    async fn a_recorder_finished_before_its_first_write_ends_at_once() {
        let fx = Fixture::new();
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        let recorder = StepRecorder::start_with_intervals(
            db_path.clone(),
            "r1".into(),
            None,
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
        );
        recorder.record(fx.row("f.py:a"));
        let finishing = Instant::now();
        recorder.finish().await.unwrap();
        assert!(finishing.elapsed() < std::time::Duration::from_secs(10));
        assert!(rows(&db_path).await.is_empty());
    }

    #[tokio::test]
    async fn an_aborted_recorder_leaves_the_terminal_ledger_whole() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let recorder = StepRecorder::start(db_path.clone(), "r1".into());
        recorder.task.as_ref().unwrap().abort();
        assert!(recorder.finish().await.is_err());
        // Mid-run failure must not remove the complete terminal writer's fallback.
        let fx = Fixture::new();
        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        assert_eq!(rows(&db_path).await, complete("r1"));
        assert_eq!(run_record(&db_path, "r1").await.status, "failed");
    }

    #[tokio::test]
    async fn recorder_stop_cancels_batch_admission_and_leaves_terminal_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        let held = db::db_guard().await;
        let recorder = StepRecorder::start(db_path.clone(), "r1".into());
        recorder.record(fx.row("f.py:a"));
        // Run the real batch timer with the mutex held, so admission is pending.
        tokio::time::sleep(RECORD_INTERVAL * 2).await;
        tokio::time::timeout(std::time::Duration::from_secs(1), recorder.finish())
            .await
            .expect("recorder stop waited for an unrelated DB owner")
            .unwrap();
        drop(held);
        assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        assert_eq!(rows(&db_path).await, complete("r1"));
        assert_eq!(run_record(&db_path, "r1").await.status, "failed");
    }

    #[tokio::test]
    async fn the_ledger_adds_only_what_the_recorder_has_not_written() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();
        db::create_run(&db_path, "r1", "get", "[\"f.py\"]", None, Some(5))
            .await
            .unwrap();

        // Mid-run: two steps recorded; the run is `running` and counts them.
        record_steps(
            &db_path,
            "r1",
            &[fx.row("f.py:a"), fx.row("f.py:part[k=1]")],
        )
        .await
        .unwrap();
        assert_eq!(rows(&db_path).await.len(), 2);
        let mid = run_record(&db_path, "r1").await;
        assert_eq!((mid.status.as_str(), mid.steps_executed), ("running", 2));
        assert_eq!(mid.finished_at, None);

        // End of run: the rest is added, nothing twice, and the counts are the final ones.
        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        assert_eq!(rows(&db_path).await, complete("r1"));
        let end = run_record(&db_path, "r1").await;
        assert_eq!(
            (end.status.as_str(), end.steps_executed, end.steps_cached),
            ("failed", 4, 1)
        );

        // Writing the ledger again (a replay onto a database that already has it) is a no-op.
        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        assert_eq!(rows(&db_path).await, complete("r1"));
    }

    #[tokio::test]
    async fn the_recorder_and_the_ledger_write_the_same_row() {
        let dir = tempfile::tempdir().unwrap();
        let fx = Fixture::new();
        let columns = "node_id, run_hash, artifact_path, artifact_format, artifact_size_bytes, \
                       elapsed_seconds, status, attempts, run_id";
        let mut seen = Vec::new();
        for (name, by_recorder) in [("recorder.db", true), ("ledger.db", false)] {
            let db_path = fresh_db(&dir, name).await;
            if by_recorder {
                db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
                    .await
                    .unwrap();
                record_steps(&db_path, "r1", &[fx.row("f.py:a")])
                    .await
                    .unwrap();
            } else {
                persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
            }
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(&db_path).await.unwrap();
            let mut found = conn
                .query(
                    &format!("SELECT {columns} FROM materializations WHERE node_id = 'f.py:a'"),
                    (),
                )
                .await
                .unwrap();
            let row = found.next().await.unwrap().expect("a row for f.py:a");
            seen.push(format!(
                "{:?}",
                (0..9)
                    .map(|i| row.get_value(i).unwrap())
                    .collect::<Vec<_>>()
            ));
        }
        assert_eq!(seen[0], seen[1]);
    }

    #[tokio::test]
    async fn the_recorder_writes_during_the_run_and_leaves_the_rest_to_the_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = fresh_db(&dir, "m.db").await;
        let fx = Fixture::new();

        db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
            .await
            .unwrap();
        let recorder = StepRecorder::start(db_path.clone(), "r1".to_string());
        recorder.record(fx.row("f.py:a"));
        recorder.record(fx.row("f.py:part[k=1]"));
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        while rows(&db_path).await.len() < 2 {
            assert!(Instant::now() < deadline, "the recorder never wrote");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        // Queued just before the run ends: finish() does not wait a full interval to write it.
        recorder.record(fx.row("f.py:part[k=2]"));
        let stopping = Instant::now();
        recorder.finish().await.unwrap();
        assert!(stopping.elapsed() < RECORD_INTERVAL);

        persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        assert_eq!(rows(&db_path).await, complete("r1"));
    }

    #[test]
    fn step_reports_name_their_upstream_and_the_digest_of_what_ran() {
        let mut fx = Fixture::new();
        fx.outputs.get_mut("f.py:a").unwrap().content_hash = Some("sha-a".to_string());
        fx.outputs.get_mut("f.py:cached").unwrap().content_hash = Some("sha-c".to_string());
        let source = "from barca import asset\n@asset()\ndef raw(): return 1\n@asset()\ndef rates(): return 2\n\
                      @asset(inputs={\"rates\": rates, \"raw\": raw})\ndef a(rates, raw): return raw\n\
                      @asset(inputs={\"raw\": raw})\ndef cached(raw): return raw\n\
                      @asset(inputs={\"a\": a})\ndef bad(a): return a\n";
        let dag =
            barca_python::link::build(&barca_python::parse::extract_nodes(source, "f.py").unwrap())
                .unwrap();
        let report = telemetry_report(
            &fx.ledger("r1"),
            &dag,
            at(std::time::UNIX_EPOCH, &no_clocks()),
        );
        let step = |id: &str| report.steps.iter().find(|s| s.node_id == id).unwrap();
        assert_eq!(step("f.py:a").upstream, ["f.py:rates", "f.py:raw"]);
        assert_eq!(step("f.py:a").digest.as_deref(), Some("sha-a"));
        // A cached step names its upstream but carries no digest: nothing was written.
        assert_eq!(step("f.py:cached").upstream, ["f.py:raw"]);
        assert_eq!(step("f.py:cached").digest, None);
        assert_eq!(step("f.py:bad").upstream, ["f.py:a"]);
        assert_eq!(step("f.py:bad").digest, None);
    }

    #[test]
    fn step_reports_place_each_node_in_the_pipeline_and_mark_what_was_skipped() {
        let fx = Fixture::new();
        let source = "from barca import asset, partitions, Schedule\n\
                      @asset(freshness=Schedule(\"0 6 * * *\"))\ndef a(): return 1\n\
                      @asset(partitions={\"k\": partitions([\"1\", \"2\"])})\ndef part(k): return 1\n\
                      @asset()\ndef cached(): return 1\n\
                      @asset(inputs={\"a\": a})\ndef bad(a): return a\n\
                      @asset(inputs={\"bad\": bad})\ndef after(bad): return bad\n";
        let dag =
            barca_python::link::build(&barca_python::parse::extract_nodes(source, "f.py").unwrap())
                .unwrap();
        let skipped = HashSet::from(["f.py:after".to_string(), "f.py:part".to_string()]);
        let clocks = no_clocks();
        let files = vec!["f.py".to_string()];
        let mut ledger = fx.ledger("r1");
        ledger.job = "f.py:after,f.py:a";
        let report = telemetry_report(
            &ledger,
            &dag,
            TelemetryRun {
                started: std::time::UNIX_EPOCH,
                clocks: &clocks,
                skipped: &skipped,
                files: &files,
                env: None,
            },
        );
        assert_eq!(report.targets, ["a", "after"]);
        assert_eq!(report.files, ["f.py"]);
        let step = |id: &str| report.steps.iter().find(|s| s.node_id == id).unwrap();
        assert_eq!(step("f.py:a").node.name, "a");
        assert_eq!(step("f.py:a").node.freshness, "schedule");
        assert_eq!(step("f.py:a").node.schedule.as_deref(), Some("0 6 * * *"));
        assert_eq!(step("f.py:a").partition, None);
        assert_eq!(step("f.py:part[k=1]").node.base_id, "f.py:part");
        assert_eq!(step("f.py:part[k=1]").partition.as_deref(), Some("k=1"));
        // `after` never ran: it is a skipped step. `part` ran some keys: those report it.
        let after = step("f.py:after");
        assert_eq!(after.outcome, crate::telemetry::StepOutcome::Skipped);
        assert_eq!(after.duration_ns, 0);
        assert_eq!(after.upstream, ["f.py:bad"]);
        assert!(!report.steps.iter().any(|s| s.node_id == "f.py:part"));
    }

    #[test]
    fn a_failed_step_span_lasts_its_recorded_elapsed_time() {
        let mut fx = Fixture::new();
        let started = 1_700_000_000_000_000_000u64;
        fx.failures[0].error.started_unix_ns = Some(started);
        fx.failures[0].error.elapsed_seconds = Some(270.25);
        fx.failures[0].error.attempts = 3;
        let dag = barca_python::link::build(&[]).unwrap();
        let run_started = std::time::UNIX_EPOCH + std::time::Duration::from_nanos(started);
        let report = telemetry_report(&fx.ledger("r1"), &dag, at(run_started, &no_clocks()));
        let bad = report
            .steps
            .iter()
            .find(|s| s.node_id == "f.py:bad")
            .unwrap();
        assert_eq!(bad.outcome, crate::telemetry::StepOutcome::Failed);
        assert_eq!(bad.start_unix_ns, started);
        assert_eq!(bad.duration_ns, 270_250_000_000);
        assert_eq!(bad.attempts, Some(3));

        // A failure with no time of its own (an upload) is still a mark at the end of the run.
        fx.failures[0].error.started_unix_ns = None;
        fx.failures[0].error.elapsed_seconds = None;
        let report = telemetry_report(&fx.ledger("r1"), &dag, at(run_started, &no_clocks()));
        let bad = report
            .steps
            .iter()
            .find(|s| s.node_id == "f.py:bad")
            .unwrap();
        assert_eq!(bad.start_unix_ns, started + 1_500_000_000);
        assert_eq!(bad.duration_ns, 0);

        // ... unless its worker reported a clock: the function ran, and its upload failed.
        let finished = started as f64 / 1e9 + 1.0;
        let clocks = HashMap::from([("f.py:bad".to_string(), (finished, 0.25))]);
        let report = telemetry_report(&fx.ledger("r1"), &dag, at(run_started, &clocks));
        let bad = report
            .steps
            .iter()
            .find(|s| s.node_id == "f.py:bad")
            .unwrap();
        assert_eq!(bad.duration_ns, 250_000_000);
        assert!(
            bad.start_unix_ns.abs_diff(started + 750_000_000) < 1_000,
            "{}",
            bad.start_unix_ns
        );
    }
}

#[cfg(test)]
mod telemetry_report_tests {
    use super::*;

    fn worker_error(message: &str) -> dispatch::StepError {
        dispatch::StepError {
            error_type: "WorkerError".to_string(),
            message: message.to_string(),
            traceback: String::new(),
            phase: None,
            attempts: 1,
            started_unix_ns: None,
            elapsed_seconds: None,
        }
    }

    #[test]
    fn the_exception_type_message_and_frames_are_separated() {
        let (ty, msg, stack) = exception_of(&worker_error(
            "ValueError: cannot publish\n  File \"p.py\", line 3, in publish\n    raise ValueError(\"cannot publish\")",
        ));
        assert_eq!(
            (ty.as_str(), msg.as_str()),
            ("ValueError", "cannot publish")
        );
        assert_eq!(
            stack.as_deref(),
            Some("  File \"p.py\", line 3, in publish\n    raise ValueError(\"cannot publish\")")
        );
    }

    #[test]
    fn a_message_that_quotes_a_traceback_stays_whole() {
        let (ty, msg, stack) = exception_of(&worker_error(
            "RuntimeError: bad config:\n  File \"/etc/x.conf\" is missing\nplease fix\n  File \"p.py\", line 9, in load\n    raise RuntimeError(m)",
        ));
        assert_eq!(ty, "RuntimeError");
        assert_eq!(
            msg,
            "bad config:\n  File \"/etc/x.conf\" is missing\nplease fix"
        );
        assert_eq!(
            stack.as_deref(),
            Some("  File \"p.py\", line 9, in load\n    raise RuntimeError(m)")
        );
    }

    #[test]
    fn an_error_without_frames_or_a_python_type_is_passed_through() {
        let mut upload = worker_error("upload to s3://b/x failed: ConnectionError: reset");
        upload.error_type = "UploadError".to_string();
        let (ty, msg, stack) = exception_of(&upload);
        assert_eq!(ty, "UploadError");
        assert_eq!(msg, "upload to s3://b/x failed: ConnectionError: reset");
        assert_eq!(stack, None);
        assert_eq!(
            exception_of(&worker_error("worker disconnected")).0,
            "WorkerError"
        );
    }
}
