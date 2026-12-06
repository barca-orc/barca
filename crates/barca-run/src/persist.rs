//! Recording a run: the run row, each step's row as it finishes, the final write, and the minute
//! backup of the metadata DB (RFC-0009). Also the telemetry report a finished run hands to the
//! configured integration.

use barca_db::db::materializations::{NewMaterialization, StepInsert};
use barca_db::db::runs::advance_steps_executed;
pub(crate) use barca_db::recording;
pub(crate) use recording::RunLedger;
use recording::write_terminal_ledger;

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
#[derive(Clone)]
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

/// What the recorder was told and has not written: the one place a finished step's row is
/// held until it is in the database (#655). The run thread adds to it; the recorder writes
/// what it holds and takes out what it wrote, so whatever is here when the recorder stops,
/// however it stopped, is what the end of the run still has to write
/// ([`StepRecorder::finish`]). The run itself keeps no second copy of a row it handed over.
#[derive(Clone, Default)]
struct Notes {
    held: Arc<std::sync::Mutex<Vec<Note>>>,
    arrived: Arc<tokio::sync::Notify>,
}

impl Notes {
    fn held(&self) -> std::sync::MutexGuard<'_, Vec<Note>> {
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn push(&self, note: Note) {
        self.held().push(note);
        self.arrived.notify_one();
    }
}

/// What the recorder had not written when it stopped ([`StepRecorder::finish`]): the rows of
/// finished steps, and the pending uploads that go before the rows recorded at a store
/// location.
#[derive(Default)]
pub(crate) struct Unwritten {
    pub(crate) owed: Vec<barca_db::pending_uploads::PendingUpload>,
    pub(crate) rows: Vec<NewMaterialization>,
}

pub(crate) struct StepRecorder {
    notes: Notes,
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
        let notes = Notes::default();
        let told = notes.clone();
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
                // Whether `told` may hold a note not written yet.
                let mut pending = false;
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
                        _ = tokio::time::sleep_until(next_write), if pending || plan_pending.is_some() => {
                            // The notes stay where they are until they are written: a copy
                            // is written, and exactly those are then taken out.
                            let batch: Vec<Note> = told.held().clone();
                            if batch.is_empty() && plan_pending.is_none() {
                                pending = false;
                                continue;
                            }
                            // A successful no-op replay never marks unchanged state dirty.
                            let writing = std::time::Instant::now();
                            let recorded = record_notes(
                                &db_path, &run_id, &batch, plan_pending.as_deref(),
                                barca_model::process::Until::cancelled(&stopped),
                            ).await;
                            add_busy(&writes, writing);
                            if let Ok((inserted, receipts)) = recorded {
                                generation += inserted;
                                // Counted while every batch before was written, so the count
                                // is of the first receipts and the end settles the rest.
                                let confirmed = batch
                                    .iter()
                                    .filter(|n| matches!(n, Note::Confirmed(..)))
                                    .count() as u64;
                                if receipts && receipts_in_order {
                                    receipts_written.fetch_add(confirmed, Ordering::Relaxed);
                                } else if confirmed > 0 {
                                    receipts_in_order = false;
                                }
                                let mut held = told.held();
                                held.drain(..batch.len());
                                pending = !held.is_empty();
                                // A long run's largest batch is not kept as capacity.
                                if held.capacity() > 4 * held.len().max(1024) {
                                    held.shrink_to_fit();
                                }
                                drop(held);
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
                        _ = told.arrived.notified() => {
                            pending = true;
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
            notes,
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
        self.notes.push(Note::Step(row));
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
        self.notes.push(Note::Owed(row, pending));
        let notes = self.notes.clone();
        let receipts = self.receipts.receipts.clone();
        move |hash| {
            receipts
                .lock()
                .expect("receipts lock")
                .push((store.clone(), hash.clone()));
            notes.push(Note::Confirmed(store, hash));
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
        let notes = self.notes.clone();
        move |hash| {
            row.path = store;
            // Match terminal persistence: a sensor already has its worker content hash.
            // Transfer hashes fill ordinary outputs, never replace that sensor identity.
            if row.output_hash.is_none() {
                row.output_hash = hash;
            }
            notes.push(Note::Step(row));
        }
    }

    /// Stop the background task and wait for it, so no connection is left open. The rows it
    /// had not written are returned, with its error if it stopped unexpectedly: they are
    /// [`persist_run`]'s to write (`RunLedger::unwritten`), in the order the recorder would
    /// have ([`record_notes`]). A receipt it had not written is settled from
    /// [`Self::receipt_log`].
    pub(crate) async fn finish(mut self) -> (Unwritten, Result<(), BarcaError>) {
        self.stop.cancel();
        self.wake.take();
        let stopped = self
            .task
            .take()
            .expect("recorder task owned")
            .await
            .map_err(|e| BarcaError::Other(format!("progress recorder stopped unexpectedly: {e}")));
        let held = std::mem::take(&mut *self.notes.held());
        // A receipt follows its row: one still held belongs to a row still held, or to one
        // written, which `ReceiptLog::unwritten` settles.
        let confirmed: HashMap<&str, Option<&str>> = held
            .iter()
            .filter_map(|note| match note {
                Note::Confirmed(store, hash) => Some((store.as_str(), hash.as_deref())),
                _ => None,
            })
            .collect();
        let mut unwritten = Unwritten::default();
        for note in &held {
            match note {
                Note::Step(row) => unwritten.rows.push(row.clone()),
                Note::Owed(row, pending) => {
                    let mut row = row.clone();
                    match confirmed.get(pending.store_path.as_str()) {
                        // Uploaded meanwhile: nothing is owed, and the row takes the digest
                        // as the receipt would have given it.
                        Some(hash) => {
                            if row.output_hash.is_none() {
                                row.output_hash = hash.map(str::to_string);
                            }
                        }
                        None => unwritten.owed.push(pending.clone()),
                    }
                    unwritten.rows.push(row);
                }
                Note::Confirmed(..) => {}
            }
        }
        (unwritten, stopped)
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
        let (error_type, error_message, error_traceback) =
            crate::telemetry::exception_of(&failure.error);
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
mod persist_tests;
