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
/// The run loop hands rows and exact estimates to a shared recorder queue; a background
/// task batches whatever has arrived and writes it with a short-lived connection, at most once per [`RECORD_INTERVAL`].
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
/// How long one checkpoint may take, its local copy and its upload together. Both run beside
/// the recorder's writes: the copy reads one snapshot of the database
/// (`barca_db::db::copy_for_backup`), so a row written meanwhile neither waits for it nor
/// starts it again, and the next checkpoint waits for this one. Up to 0.57 the recorder wrote
/// nothing during the copy, which had 60 s: on a database of gigabytes each commit by the
/// run's main thread started the copy again, no copy ended within the 60 s, and no checkpoint
/// of the run reached the store (#1272). Before that, one limit of 10 s for the copy and the
/// upload together stopped every checkpoint of a database too large to upload in that time
/// (#1192).
const CHECKPOINT_BUDGET: std::time::Duration = std::time::Duration::from_secs(660);

/// How many checkpoints in a row may fail before the run says so, once (RFC-0009 section 4.5).
const CHECKPOINT_FAILURES_REPORTED: u32 = 3;

/// What the recorder needs to back the database up on the minute checkpoint.
pub(crate) struct BackupCheckpoints {
    pub(crate) python: std::path::PathBuf,
    pub(crate) cfg: barca_model::config::ResolvedConfig,
    pub(crate) cancel: CancellationToken,
}

/// How long the recorder's writes may go on failing before the run stops holding, for the
/// runs waiting on them, the steps its workers reported (#654): those runs execute the steps
/// themselves from then on. Counted from the start of the first write that failed, to the
/// end of a later one (or of the same one).
///
/// It is the time a connection waits on the database's locks before it fails
/// ([`barca_db::db::BUSY_WAIT`], 5 s), because that is how long every writer of barca
/// already takes a database it cannot write to for a busy one. A write another process kept
/// out for that long fails once and has used the whole of it, so the steps are released as
/// it fails; a write refused at once (a full disk, a read-only file) is tried again every
/// [`RECORD_INTERVAL`] and the steps are released by the first try that fails 5 s or more
/// after the first began. A write that waits on the database's file lock
/// (`barca_db::db::DB_FILE_LOCK_WAIT`, 60 s) before it fails has used more than the bound and
/// releases as it fails, so the bound is on failing, not on how long one write takes to
/// fail. Shorter, and a database another process holds for a few seconds has
/// the waiting runs compute what was about to be given to them; without a bound, two runs
/// that each wait for a step the other reported never end while no row can be written.
const HANDOFF_PATIENCE: std::time::Duration = barca_db::db::BUSY_WAIT;

/// The host a run's shared steps are handed to other runs through (#654), for a run whose
/// host shares steps: told of each step row once it is written, and told to release the
/// steps other runs wait for when the rows have not been written for `patience`.
pub(crate) struct Handoff {
    pub(crate) host: Arc<dyn barca_engine::run_host::RunHost>,
    /// [`HANDOFF_PATIENCE`], or less in a test.
    pub(crate) patience: std::time::Duration,
}

impl Handoff {
    /// For `host`, when its runs share steps.
    pub(crate) fn of(host: &Arc<dyn barca_engine::run_host::RunHost>) -> Option<Self> {
        host.shares_steps().then(|| Self {
            host: host.clone(),
            patience: HANDOFF_PATIENCE,
        })
    }

    /// The step rows among `notes` are written: a run waiting on one of them may take it.
    fn recorded(&self, run_id: &str, notes: &[Note]) {
        for note in notes {
            if let Note::Step(row) | Note::Owed(row, _) = note {
                self.host
                    .step_recorded(run_id, &(row.node_id.clone(), row.run_hash().to_string()));
            }
        }
    }
}

/// What the recorder is told as a run goes on.
#[derive(Clone)]
pub(crate) enum Note {
    /// A finished step whose row is complete as it is.
    Step(NewMaterialization),
    /// Exact scheduling observations of keys whose coordinator items are finished.
    Estimates(Vec<(String, barca_model::node_estimate::NodeEstimate)>),
    /// A step that is computed and whose upload to the store was just queued (#1006): its row
    /// is written now, at its store location, after the pending upload that says the object
    /// is not known to be there yet.
    Owed(NewMaterialization, barca_db::pending_uploads::PendingUpload),
    /// The store confirmed the object at this location, with the digest of the bytes it
    /// received: the pending upload is cleared and a missing output hash filled.
    Confirmed(String, Option<String>),
    /// The store confirmed the upload this run took from an earlier run (#1323), with the
    /// digest: cleared like a confirmed one if the pending upload is still this run's, and
    /// kept pending if another run computed the result again meanwhile.
    Retried(barca_db::pending_uploads::PendingUpload, Option<String>),
    /// The upload this run took from an earlier run failed again, at this store location
    /// with this error: the pending upload, if still this run's, is given back with the
    /// error now, for the next command or a run that waits for it, and not when the run ends.
    GivenBack(String, String),
}

/// The store locations the store confirmed in this run, with each receipt's digest, in the
/// order the store confirmed them: the order the recorder is told of them.
type Receipts = Arc<std::sync::Mutex<Vec<(String, barca_db::pending_uploads::Settled)>>>;

/// The receipts of a run and how many of them, from the first, the recorder has written
/// ([`StepRecorder::receipt_log`]).
#[derive(Clone, Default)]
pub(crate) struct ReceiptLog {
    receipts: Receipts,
    /// The recorder wrote the first this many. It stops counting at the first batch it could
    /// not write, so what it counts is always a prefix.
    written: Arc<AtomicU64>,
    /// The store locations of the earlier runs' uploads the recorder found replaced by
    /// another run when it wrote their receipt ([`barca_db::pending_uploads::REPLACED`]).
    replaced: Arc<std::sync::Mutex<Vec<String>>>,
}

impl ReceiptLog {
    /// Every upload the store confirmed that the recorder has not written, as the
    /// pending-upload outcomes to settle when the run ends. Read it after
    /// [`StepRecorder::finish`]: until then the recorder may still be writing some of them.
    /// The earlier runs' uploads the recorder found replaced by another run, by store
    /// location. Read it after [`StepRecorder::finish`], like [`Self::unwritten`].
    pub(crate) fn replaced(&self) -> Vec<String> {
        self.replaced.lock().expect("replaced lock").clone()
    }

    pub(crate) fn unwritten(&self) -> Vec<(String, barca_db::pending_uploads::Settled)> {
        let written = self.written.load(Ordering::Relaxed) as usize;
        self.receipts
            .lock()
            .expect("receipts lock")
            .iter()
            .skip(written)
            .cloned()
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
/// finished steps, their exact scheduling estimates, and pending uploads that go before
/// the rows recorded at a store location.
#[derive(Default)]
pub(crate) struct Unwritten {
    pub(crate) owed: Vec<barca_db::pending_uploads::PendingUpload>,
    pub(crate) rows: Vec<NewMaterialization>,
    pub(crate) estimates: Vec<(String, barca_model::node_estimate::NodeEstimate)>,
}

pub(crate) struct StepRecorder {
    notes: Notes,
    /// Every receipt of the run, and how many the recorder wrote: [`Self::receipt_log`].
    receipts: ReceiptLog,
    /// The run's plan reasons as JSON (#925), written with the next batch.
    plan: tokio::sync::watch::Sender<Option<String>>,
    stop: CancellationToken,
    /// Stops the checkpoint under way. Not cancelled by [`Self::finish_keeping_checkpoint`],
    /// which hands it on ([`InFlight`]).
    abort: Option<CancellationToken>,
    /// Sent when the task has written its last row; the checkpoint under way may go on.
    rows_done: Option<tokio::sync::oneshot::Receiver<()>>,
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

/// What a checkpoint did, sent when its thread ends ([`checkpoint_thread`]).
type CheckpointOutcome =
    tokio::sync::oneshot::Receiver<Result<barca_store::backup::Taken, BarcaError>>;

/// Take one checkpoint (the copy, its hash, the comparison of its pages, the upload) on a
/// thread of its own, with a runtime of its own. On the recorder's thread it shared one
/// thread with the recorder's writes, which are synchronous SQLite work and take most of
/// that thread in a busy run: a checkpoint of a 1.7 GB database then took 30 s and more of a
/// run that recorded 2,000 steps a second, where the same work takes 6 s by itself (#1272).
fn checkpoint_thread(
    backups: Arc<BackupCheckpoints>,
    run_id: String,
    request: barca_store::backup::Request,
    abort: CancellationToken,
) -> CheckpointOutcome {
    let (done, outcome) = tokio::sync::oneshot::channel();
    let spawned = std::thread::Builder::new()
        .name("barca-checkpoint".into())
        .spawn(move || {
            let taken = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime.block_on(barca_store::backup::take_requested(
                    &backups.python,
                    &backups.cfg,
                    Some(&run_id),
                    request,
                    barca_model::process::Until {
                        cancel: Some(&abort),
                        deadline: Some(std::time::Instant::now() + CHECKPOINT_BUDGET),
                    },
                )),
                Err(e) => Err(BarcaError::Other(format!(
                    "cannot start the checkpoint's runtime: {e}"
                ))),
            };
            let _ = done.send(taken);
        });
    // No thread: `done` is dropped with the closure, which the recorder reads as a failed
    // checkpoint, and the next one tries again.
    drop(spawned);
    outcome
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

/// The recorder's row writes that fail (#654).
#[derive(Default)]
struct FailingWrites {
    /// When the first of the writes failing now began. `None` after a write that succeeded.
    since: Option<std::time::Instant>,
    /// The run said that its writes fail.
    warned: bool,
    /// The run said that it released steps other runs waited for.
    released: bool,
}

impl FailingWrites {
    /// The write that began at `began` failed with `error`. Says so the first time in a run,
    /// not for every try. Once the writes have failed for the handoff's patience
    /// ([`HANDOFF_PATIENCE`]), this failed write and every one after it release the steps the
    /// run reported that another run waits for, which is said once too.
    fn failed(
        &mut self,
        run_id: &str,
        began: std::time::Instant,
        error: &BarcaError,
        handoff: Option<&Handoff>,
    ) {
        let since = *self.since.get_or_insert(began);
        if !std::mem::replace(&mut self.warned, true) {
            barca_model::errln!(
                "[barca] warning: run {run_id} could not record its finished steps ({error}); it goes on, and writes them again every {} ms and when it ends",
                RECORD_INTERVAL.as_millis()
            );
        }
        let Some(handoff) = handoff else {
            return;
        };
        if since.elapsed() < handoff.patience {
            return;
        }
        let released = handoff.host.release_unrecorded(run_id);
        if released > 0 && !std::mem::replace(&mut self.released, true) {
            barca_model::errln!(
                "[barca] warning: run {run_id} has not recorded its finished steps for {:.0} s ({error}); the runs waiting for one of them compute it themselves from here",
                since.elapsed().as_secs_f64()
            );
        }
    }
}

impl StepRecorder {
    #[cfg(test)]
    pub(crate) fn start(db_path: String, run_id: String) -> Self {
        Self::start_with_backups(db_path, run_id, None, None)
    }

    /// With `handoff`, the run's host is told of each step row once it is written.
    pub(crate) fn start_with_backups(
        db_path: String,
        run_id: String,
        backups: Option<BackupCheckpoints>,
        handoff: Option<Handoff>,
    ) -> Self {
        Self::start_handing_off(
            db_path,
            run_id,
            backups,
            handoff,
            RECORD_INTERVAL,
            CHECKPOINT_INTERVAL,
        )
    }

    // Private timing injection exercises real backups without a public test knob.
    #[cfg(test)]
    fn start_with_intervals(
        db_path: String,
        run_id: String,
        backups: Option<BackupCheckpoints>,
        record_interval: std::time::Duration,
        checkpoint_interval: std::time::Duration,
    ) -> Self {
        Self::start_handing_off(
            db_path,
            run_id,
            backups,
            None,
            record_interval,
            checkpoint_interval,
        )
    }

    fn start_handing_off(
        db_path: String,
        run_id: String,
        backups: Option<BackupCheckpoints>,
        handoff: Option<Handoff>,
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
        let abort = backups
            .as_ref()
            .map_or_else(CancellationToken::new, |p| p.cancel.child_token());
        let aborted = abort.clone();
        let (rows_done_tx, rows_done) = tokio::sync::oneshot::channel::<()>();
        let busy = Arc::new(AtomicU64::new(0));
        let writes = busy.clone();
        let receipts = ReceiptLog::default();
        let receipts_written = receipts.written.clone();
        let receipts_replaced = receipts.replaced.clone();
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
                // The row writes that fail: when the first of those failing now began, and
                // what the run has said of it (each once).
                let mut failing = FailingWrites::default();
                let mut checkpoint =
                    tokio::time::interval_at(started + checkpoint_interval, checkpoint_interval);
                checkpoint.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                // The checkpoint under way (its copy, then its upload), and the generation
                // its copy holds at least.
                let mut uploading: Option<(u64, CheckpointOutcome)> = None;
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
                                Some(&receipts_replaced),
                            ).await;
                            add_busy(&writes, writing);
                            // A write the end of the run interrupted did not fail: the end
                            // writes its rows.
                            if let Err(error) = &recorded
                                && !stopped.is_cancelled()
                            {
                                failing.failed(&run_id, writing, error, handoff.as_ref());
                            }
                            if let Ok((inserted, receipts)) = recorded {
                                failing.since = None;
                                generation += inserted;
                                // The rows are in the database: the runs waiting on one of
                                // these steps are given it now, not before (#654).
                                if let Some(handoff) = &handoff {
                                    handoff.recorded(&run_id, &batch);
                                }
                                // Counted while every batch before was written, so the count
                                // is of the first receipts and the end settles the rest.
                                let confirmed = batch
                                    .iter()
                                    .filter(|n| matches!(n, Note::Confirmed(..) | Note::Retried(..)))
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
                                // Not due, or another backup of the database is under way.
                                Ok(Ok(taken)) if taken.skipped => continue,
                                Ok(Ok(taken)) => {
                                    backed_up = snapshot_generation;
                                    match taken.upload {
                                        Some(Err(why)) => Some(why),
                                        _ => None,
                                    }
                                }
                                Ok(Err(_)) if aborted.is_cancelled() => None,
                                Ok(Err(error)) => Some(error.to_string()),
                                Err(_) => Some("the checkpoint's thread ended early".to_string()),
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
                    // The copy and its upload go on beside the writes, on a thread of their
                    // own: the outcome is read above. The copy is of one snapshot, so it holds
                    // every row written before it began, and maybe not the ones written while
                    // it reads.
                    uploading = Some((
                        generation,
                        checkpoint_thread(
                            backups.clone().expect("backups enabled"),
                            run_id.clone(),
                            request,
                            aborted.clone(),
                        ),
                    ));
                }
                // The run is ending and every row this task writes is written. A checkpoint
                // under way goes on, to its end or until it is told to stop ([`InFlight`]):
                // stopping it here threw away what it had uploaded, and the backup at the end
                // of the run then sent the same pages again, or the whole database (#1272).
                let _ = rows_done_tx.send(());
                // Not kept for the checkpoint: the host outlives the run only as long as
                // something holds it, and what the run did not record is released with it.
                drop(handoff);
                if let Some((_, checkpoint)) = uploading {
                    let _ = checkpoint.await;
                }
            },
        );
        Self {
            notes,
            wake: Some(wake),
            receipts,
            plan,
            stop,
            abort: Some(abort),
            rows_done: Some(rows_done),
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

    /// Hand off changed exact estimates with finished rows, without another connection or
    /// commit on the run thread. Pending estimates return with the recorder's unwritten tail.
    pub(crate) fn estimates(
        &self,
        estimates: Vec<(String, barca_model::node_estimate::NodeEstimate)>,
    ) {
        if !estimates.is_empty() {
            self.notes.push(Note::Estimates(estimates));
        }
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
            receipts.lock().expect("receipts lock").push((
                store.clone(),
                barca_db::pending_uploads::Settled::Uploaded(hash.clone()),
            ));
            notes.push(Note::Confirmed(store, hash));
        }
    }

    /// The receipt handler of a result an earlier run left pending, which the run `run` took
    /// (`taken`, as claimed) and uploads beside its work (#1323): the store's confirmation
    /// clears the pending upload and fills a missing output hash, as for the run's own
    /// ([`Self::computed`]), if the pending upload is still that run's. If another run
    /// computed the result again meanwhile, what was confirmed is the earlier copy: the
    /// upload is kept pending ([`ReceiptLog::replaced`]). Only the transfer owner calls it.
    /// Never blocks.
    pub(crate) fn retried(
        &self,
        taken: barca_db::pending_uploads::PendingUpload,
        run: String,
    ) -> impl FnOnce(Option<String>) + Send + 'static {
        let notes = self.notes.clone();
        let receipts = self.receipts.receipts.clone();
        move |hash| {
            receipts.lock().expect("receipts lock").push((
                taken.store_path.clone(),
                barca_db::pending_uploads::Settled::Retried {
                    run,
                    upload: Box::new(taken.clone()),
                    sha256: hash.clone(),
                },
            ));
            notes.push(Note::Retried(taken, hash));
        }
    }

    /// The handler of a failed upload of a result this run took from an earlier run
    /// ([`Self::retried`]), at `store_path`: given the error, it has the pending upload
    /// written back as no longer this run's ([`barca_db::pending_uploads::Settled::Released`])
    /// while the run goes on. Until then the row read as in flight by this run, and a
    /// command waiting for it waited until this run ended. The end of the run settles it the
    /// same way again, which changes nothing once it is written. Never blocks.
    pub(crate) fn retry_failed(&self, store_path: String) -> impl FnOnce(String) + Send + 'static {
        let notes = self.notes.clone();
        move |error| notes.push(Note::GivenBack(store_path, error))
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

    /// Stop the background task and wait for it, so no connection is left open. Rows it had
    /// not written yet are left to [`persist_run`]. A checkpoint under way is stopped.
    #[cfg(test)]
    pub(crate) async fn finish(self) -> (Unwritten, Result<(), BarcaError>) {
        let (unwritten, checkpoint) = self.finish_keeping_checkpoint().await;
        let result = match checkpoint {
            Ok(checkpoint) => {
                checkpoint.stop().await;
                Ok(())
            }
            Err(e) => Err(e),
        };
        (unwritten, result)
    }

    /// Stop row writes, return their unwritten tail and keep a checkpoint already under way.
    /// The caller records the tail before completing the run, then waits for or stops the checkpoint.
    pub(crate) async fn finish_keeping_checkpoint(
        mut self,
    ) -> (Unwritten, Result<InFlight, BarcaError>) {
        self.stop.cancel();
        self.wake.take();
        let task = self.task.take().expect("recorder task owned");
        let abort = self.abort.take().expect("recorder abort owned");
        let failed = |e| BarcaError::Other(format!("progress recorder stopped unexpectedly: {e}"));
        let checkpoint = match self.rows_done.take().expect("recorder signal owned").await {
            Ok(()) => Ok(InFlight {
                task: Some(task),
                abort,
            }),
            Err(_) => {
                abort.cancel();
                match task.await {
                    Ok(()) => Ok(InFlight { task: None, abort }),
                    Err(e) => Err(failed(e)),
                }
            }
        };
        let held = std::mem::take(&mut *self.notes.held());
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
                Note::Estimates(estimates) => unwritten.estimates.extend(estimates.iter().cloned()),
                Note::Owed(row, pending) => {
                    let mut row = row.clone();
                    match confirmed.get(pending.store_path.as_str()) {
                        Some(hash) => {
                            if row.output_hash.is_none() {
                                row.output_hash = hash.map(str::to_string);
                            }
                        }
                        None => unwritten.owed.push(pending.clone()),
                    }
                    unwritten.rows.push(row);
                }
                Note::Confirmed(..) | Note::Retried(..) | Note::GivenBack(..) => {}
            }
        }
        (unwritten, checkpoint)
    }
}

/// The checkpoint that was under way when a run stopped recording
/// ([`StepRecorder::finish_keeping_checkpoint`]), on the recorder's thread. Dropped without
/// [`Self::wait`], it is told to stop.
pub(crate) struct InFlight {
    /// The recorder's thread, which ends with the checkpoint; `None` when it has ended.
    task: Option<tokio::task::JoinHandle<()>>,
    abort: CancellationToken,
}

impl InFlight {
    /// Wait for the checkpoint to end: confirmed by the store, failed, or stopped by the
    /// run's own cancellation. Returns at once when none was under way.
    pub(crate) async fn wait(mut self) {
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }

    /// Stop the checkpoint and wait for its helper to be gone and its staged files removed.
    pub(crate) async fn stop(mut self) {
        self.abort.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }

    /// Whether the recorder's thread is still going: a checkpoint is under way, or was a
    /// moment ago.
    pub(crate) fn under_way(&self) -> bool {
        self.task.as_ref().is_some_and(|t| !t.is_finished())
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.abort.cancel();
    }
}
impl Drop for StepRecorder {
    fn drop(&mut self) {
        // Cancellation lets an in-flight backup helper clean its staged copy.
        self.stop.cancel();
        if let Some(abort) = &self.abort {
            abort.cancel();
        }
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
        &[],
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
    replaced: Option<&std::sync::Mutex<Vec<String>>>,
) -> Result<(u64, bool), BarcaError> {
    let mut owed = Vec::new();
    let mut rows = Vec::new();
    let mut confirmed = Vec::new();
    let mut estimates = Vec::new();
    for note in notes {
        match note {
            Note::Step(row) => rows.push(row.clone()),
            Note::Estimates(values) => estimates.extend(values.iter().cloned()),
            Note::Owed(row, pending) => {
                owed.push(pending.clone());
                rows.push(row.clone());
            }
            Note::Confirmed(store, hash) => confirmed.push((
                store.clone(),
                barca_db::pending_uploads::Settled::Uploaded(hash.clone()),
            )),
            Note::Retried(taken, hash) => confirmed.push((
                taken.store_path.clone(),
                barca_db::pending_uploads::Settled::Retried {
                    run: run_id.to_string(),
                    upload: Box::new(taken.clone()),
                    sha256: hash.clone(),
                },
            )),
            Note::GivenBack(store, error) => confirmed.push((
                store.clone(),
                barca_db::pending_uploads::Settled::Released {
                    run: run_id.to_string(),
                    error: error.clone(),
                },
            )),
        }
    }
    barca_db::pending_uploads::record(db_path, &owed).await?;
    let written = record_steps_with_until(db_path, run_id, &rows, &estimates, plan, until).await?;
    let settled = barca_db::pending_uploads::settle(db_path, &confirmed).await;
    if let (Ok(found), Some(replaced)) = (&settled, replaced) {
        replaced
            .lock()
            .expect("replaced lock")
            .extend(found.iter().cloned());
    }
    Ok((written, settled.is_ok()))
}

async fn record_steps_with_until(
    db_path: &str,
    run_id: &str,
    rows: &[NewMaterialization],
    estimates: &[(String, barca_model::node_estimate::NodeEstimate)],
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
        // Scheduling estimates are best effort, as in terminal persistence. Their failure
        // must not roll back correctly recorded results or progress counters.
        upsert_cost_estimates(&conn, estimates).await;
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
