//! The handle to the transfer helper: queueing uploads and fetches, awaiting them, stopping it.

use super::io::io_task;
use super::launch::{Launching, fail_all};
use super::{
    ArtifactLayout, Failed, Outcome, Pending, ReplyRx, Request, TransferFailure, TransferReport,
    UploadFailedNotice, UploadNotice, UploadProgress, UploadProgressReader, UploadTally,
    local_path, upload_snapshot_prefix,
};
use barca_model::BarcaError;
use barca_model::config::ResolvedConfig;
use barca_proc::protocol::TransferRequest;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

/// A helper that is not started yet: the first request starts it (#593).
pub(super) struct Deferred {
    pub(super) cmd: Command,
    pub(super) req_rx: mpsc::UnboundedReceiver<Request>,
}

/// Handle to the transfer helper process.
pub struct TransferClient {
    pub(super) layout: ArtifactLayout,
    /// The helper process; `None` until a deferred client sends its first request.
    pub(super) child: Option<Child>,
    /// Open for as long as the helper should live (see [`Launching`]).
    pub(super) _lifeline: Option<tokio::process::ChildStdin>,
    pub(super) req_tx: mpsc::UnboundedSender<Request>,
    pub(super) io_task: Option<JoinHandle<()>>,
    /// Set by [`Self::deferred`] until the first request starts the helper.
    pub(super) deferred: Option<Deferred>,
    pub(super) socket_path: PathBuf,
    pub(super) next_id: u64,
    /// Uploads queued since the helper started ([`Self::uploads_queued`]).
    pub(super) uploads_queued: usize,
    /// The answers to every upload since the helper started, and what of them and of the
    /// queued bytes earlier drains collected ([`Self::upload_progress_reader`]).
    pub(super) tally: Arc<UploadTally>,
    pub(super) drained: UploadProgress,
    pub(super) queued_bytes: u64,
    /// Uploads queued and not yet collected by [`Self::drain`], oldest first.
    pub(super) uploads: VecDeque<Pending>,
    /// Outcomes `drain` has collected but not reported yet: (key, store, outcome). Only
    /// non-empty when a `drain` was dropped before it finished (the run was cancelled).
    pub(super) settled: Vec<(String, String, Outcome)>,
    /// In-flight fetches keyed by local mirror path, so an artifact consumed
    /// by several steps is downloaded once.
    pub(super) fetches: HashMap<PathBuf, Pending>,
    /// Wakes the holder of [`Self::upload_first`] when an upload is queued, and when this
    /// client is dropped. After `req_tx`: fields are dropped in this order, so the holder
    /// that wakes then finds the client gone.
    pub(super) wake: WakeOnDrop,
}

/// Wakes the task that waits in [`UploadFirst::unanswered`] when the client is dropped.
#[derive(Default)]
pub(super) struct WakeOnDrop(Arc<tokio::sync::Notify>);

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

/// Asks the helper to send some of the uploads it has queued next
/// ([`TransferClient::upload_first`], #1364). It does not keep the helper alive.
pub struct UploadFirst {
    req_tx: mpsc::WeakUnboundedSender<Request>,
    tally: Arc<UploadTally>,
    wake: Arc<tokio::sync::Notify>,
}

impl UploadFirst {
    /// Wait until an upload of this run has no answer from the helper yet: true then, and
    /// at once while there is one. False when the client is gone. A run with nothing to
    /// upload waits here and reads nothing.
    pub async fn unanswered(&self) -> bool {
        loop {
            if self.req_tx.upgrade().is_none() {
                return false;
            }
            if self.tally.queued.load(Ordering::Relaxed)
                > self.tally.answered.load(Ordering::Relaxed)
            {
                return true;
            }
            // An upload queued, or the client dropped, since the looks above left a permit.
            self.wake.notified().await;
        }
    }

    /// Ask for the uploads to the store locations `stores` next: ahead of the uploads
    /// queued before them, not of an upload that has started. One the helper does not have
    /// queued is left as it is, so asking again for the same one changes nothing. Returns
    /// false when the helper is gone.
    pub fn ask(&self, stores: &[String]) -> bool {
        let Some(req_tx) = self.req_tx.upgrade() else {
            return false;
        };
        if stores.is_empty() {
            return !req_tx.is_closed();
        }
        let (reply, _) = oneshot::channel();
        req_tx
            .send(Request {
                frame: TransferRequest::First {
                    remotes: stores.to_vec(),
                },
                reply,
                uploaded: None,
                failed: None,
                tally: None,
            })
            .is_ok()
    }
}

impl TransferClient {
    /// Start `python -m barca._transfer` for this run's artifact store. The helper is running
    /// when this returns; [`Launching::connect`] waits for it to be ready.
    pub fn launch(
        python: &Path,
        cfg: &ResolvedConfig,
        run_id: &str,
    ) -> Result<Launching, BarcaError> {
        let (cmd, socket_path, layout) = Self::command(python, cfg, run_id)?;
        Launching::start(cmd, socket_path, layout)
    }

    /// A client whose helper is started only when the first request is sent: a run that
    /// transfers nothing starts no helper (#593). Unlike [`Self::launch`], a helper that fails
    /// to start is reported by the requests, each failing with the reason.
    pub fn deferred(python: &Path, cfg: &ResolvedConfig, run_id: &str) -> Result<Self, BarcaError> {
        let (cmd, socket_path, layout) = Self::command(python, cfg, run_id)?;
        Ok(Self::deferred_with(cmd, socket_path, layout))
    }

    /// A client that starts `cmd` as its helper at its first request (see [`Self::deferred`]).
    pub(super) fn deferred_with(
        cmd: Command,
        socket_path: PathBuf,
        layout: ArtifactLayout,
    ) -> Self {
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        Self {
            layout,
            child: None,
            _lifeline: None,
            req_tx,
            io_task: None,
            deferred: Some(Deferred { cmd, req_rx }),
            socket_path,
            next_id: 0,
            uploads_queued: 0,
            tally: Arc::default(),
            drained: UploadProgress::default(),
            queued_bytes: 0,
            uploads: VecDeque::new(),
            settled: Vec::new(),
            fetches: HashMap::new(),
            wake: WakeOnDrop::default(),
        }
    }

    /// The handle that asks the helper to send next some of the uploads it has queued, the
    /// run's own and the ones earlier runs left pending, and that knows when there are any.
    pub fn upload_first(&self) -> UploadFirst {
        UploadFirst {
            req_tx: self.req_tx.downgrade(),
            tally: self.tally.clone(),
            wake: self.wake.0.clone(),
        }
    }

    /// Whether the helper process was started (a deferred client's starts on its first request).
    pub fn started(&self) -> bool {
        self.child.is_some()
    }

    /// Start a deferred client's helper: it connects in the background, and the requests
    /// queued meanwhile wait for it.
    fn start_deferred(&mut self) {
        let Some(Deferred { cmd, req_rx }) = self.deferred.take() else {
            return;
        };
        match Launching::start(cmd, self.socket_path.clone(), self.layout.clone()) {
            Ok(Launching {
                child,
                lifeline,
                hello,
                ..
            }) => {
                self.child = Some(child);
                self._lifeline = lifeline;
                self.io_task = Some(tokio::spawn(async move {
                    match hello.await {
                        Ok(Ok(stream)) => io_task(stream, req_rx).await,
                        Ok(Err(why)) => fail_all(req_rx, why).await,
                        Err(join) => {
                            fail_all(req_rx, format!("transfer helper hello task failed: {join}"))
                                .await
                        }
                    }
                }));
            }
            Err(e) => self.io_task = Some(tokio::spawn(fail_all(req_rx, e.to_string()))),
        }
    }

    /// The helper's command line, socket and path layout for this run's artifact store.
    fn command(
        python: &Path,
        cfg: &ResolvedConfig,
        run_id: &str,
    ) -> Result<(Command, PathBuf, ArtifactLayout), BarcaError> {
        std::fs::create_dir_all(&cfg.local_artifact_dir)?;
        let local_root = std::fs::canonicalize(&cfg.local_artifact_dir)?;
        let layout = ArtifactLayout::new(local_root, &cfg.artifact_root);

        let mut cmd = barca_proc::helper_proc::python_module(
            python,
            "barca._transfer",
            cfg.storage_options_json.as_deref(),
        );
        cmd.arg("--inspection-cache")
            .arg(cfg.inspection_cache_path());
        cmd.env(
            "BARCA_UPLOAD_SNAPSHOT_PREFIX",
            upload_snapshot_prefix(run_id)?,
        );
        cmd.env(
            "BARCA_TRANSFER_CONCURRENCY",
            cfg.transfer_concurrency.to_string(),
        )
        .env(
            "BARCA_TRANSFER_TIMEOUT",
            cfg.transfer_timeout_secs.to_string(),
        );
        let socket_path =
            barca_proc::protocol::socket_path(run_id, "transfer").map_err(BarcaError::Other)?;
        Ok((cmd, socket_path, layout))
    }

    #[cfg(test)]
    /// Start `cmd` as the helper (it receives `BARCA_SOCKET`) and wait for it
    /// to connect.
    pub async fn spawn(
        cmd: Command,
        socket_path: PathBuf,
        layout: ArtifactLayout,
    ) -> Result<Self, BarcaError> {
        Launching::start(cmd, socket_path, layout)?.connect().await
    }

    pub fn layout(&self) -> &ArtifactLayout {
        &self.layout
    }

    fn send(&mut self, build: impl FnOnce(u64) -> TransferRequest) -> ReplyRx {
        self.send_observed(build, None, None, None)
    }

    fn send_observed(
        &mut self,
        build: impl FnOnce(u64) -> TransferRequest,
        uploaded: Option<UploadNotice>,
        failed: Option<UploadFailedNotice>,
        tally: Option<(Arc<UploadTally>, u64)>,
    ) -> ReplyRx {
        self.start_deferred();
        self.next_id += 1;
        let (tx, rx) = oneshot::channel();
        let request = Request {
            frame: build(self.next_id),
            reply: tx,
            uploaded,
            failed,
            tally,
        };
        if let Err(mpsc::error::SendError(request)) = self.req_tx.send(request) {
            if let Some((tally, queued_bytes)) = &request.tally {
                tally
                    .answered_bytes
                    .fetch_add(*queued_bytes, Ordering::Relaxed);
                tally.failed.fetch_add(1, Ordering::Relaxed);
                tally.answered.fetch_add(1, Ordering::Relaxed);
            }
            let _ = request.reply.send(Err(Failed {
                message: "transfer helper is not running".to_string(),
                attempts: 0,
                missing: false,
            }));
        }
        rx
    }

    /// Queue an upload of a worker-reported local artifact. Returns its store
    /// location, or None when `local` is not under the local artifact dir.
    pub fn upload(&mut self, key: &str, local: &str) -> Option<String> {
        self.queue_upload(key, local, local, None, None, false)
    }

    /// Queue the upload of a result an earlier run left pending (#1323), from its reusable
    /// local path. The helper sends it beside this run's transfers, never ahead of them
    /// (`earlier` of [`TransferRequest::Put`]); [`Self::drain`] collects it with the run's
    /// own. `uploaded` is told when the store confirmed it, `failed` when the helper answers
    /// that the upload failed: the run gives the result back then, not when it ends.
    pub fn upload_earlier(
        &mut self,
        key: &str,
        local: &str,
        uploaded: UploadNotice,
        failed: UploadFailedNotice,
    ) -> Option<String> {
        self.queue_upload(key, local, local, Some(uploaded), Some(failed), true)
    }

    pub fn upload_confirmed(
        &mut self,
        key: &str,
        local: &str,
        source: &str,
        uploaded: UploadNotice,
    ) -> Option<String> {
        self.queue_upload(key, local, source, Some(uploaded), None, false)
    }

    fn queue_upload(
        &mut self,
        key: &str,
        local: &str,
        source: &str,
        uploaded: Option<UploadNotice>,
        failed: Option<UploadFailedNotice>,
        earlier: bool,
    ) -> Option<String> {
        let store = self.layout.store_for(local)?;
        self.uploads_queued += 1;
        let bytes = std::fs::metadata(source).map_or(0, |m| m.len());
        self.queued_bytes += bytes;
        let tally = Some((self.tally.clone(), bytes));
        let rx = self.send_observed(
            |id| TransferRequest::Put {
                id,
                local: source.to_string(),
                remote: store.clone(),
                earlier,
            },
            uploaded,
            failed,
            tally,
        );
        self.tally.queued.fetch_add(1, Ordering::Relaxed);
        self.wake.0.notify_one();
        self.uploads.push_back(Pending {
            key: key.to_string(),
            store: store.clone(),
            bytes,
            rx,
        });
        Some(store)
    }

    /// Ensure the artifact stored at `store` is present at its local mirror
    /// path, queueing a download if needed. Returns the local path, or None
    /// when `store` is not under the store root.
    ///
    /// `sha256` is the hash the artifact was recorded with. With it, a local
    /// copy is hashed and replaced by the store's copy unless it matches; a
    /// store copy that does not match either is still used, and reported in
    /// `TransferReport::mismatched`. Without it, any local copy is taken as
    /// it is.
    pub fn fetch(&mut self, key: &str, store: &str, sha256: Option<&str>) -> Option<PathBuf> {
        let local = self.layout.local_for(store)?;
        if (sha256.is_none() && local.is_file()) || self.fetches.contains_key(&local) {
            return Some(local);
        }
        let rx = self.send(|id| TransferRequest::Get {
            id,
            remote: store.to_string(),
            local: local.to_string_lossy().into_owned(),
            sha256: sha256.map(str::to_string),
        });
        self.fetches.insert(
            local.clone(),
            Pending {
                key: key.to_string(),
                store: store.to_string(),
                bytes: 0,
                rx,
            },
        );
        Some(local)
    }

    /// Whether the local mirror of `store` is there and, when `sha256` is given, has that hash:
    /// what a fetch would find without downloading. Hashed here, without the helper (#593).
    pub(crate) fn has_local_copy(&self, store: &str, sha256: Option<&str>) -> bool {
        self.layout.local_for(store).is_some_and(|local| {
            local.is_file()
                && sha256
                    .is_none_or(|h| barca_model::hash::file_sha256(&local).is_ok_and(|l| l == h))
        })
    }

    /// Wait for the fetches of `locals` (paths not being fetched are ready).
    pub async fn await_fetches(&mut self, locals: &[PathBuf]) -> TransferReport {
        let mut report = TransferReport::default();
        for local in locals {
            let Some(p) = self.fetches.remove(local) else {
                continue;
            };
            match settle(p.rx).await {
                Ok(t) => {
                    if t.fetched {
                        report.transferred += 1;
                        report.bytes += t.bytes;
                    }
                    if t.mismatch {
                        report.mismatched.push((p.key, p.store, t.sha256));
                    }
                }
                Err(f) => report.failures.push(TransferFailure {
                    key: p.key,
                    store: p.store,
                    message: f.message,
                    attempts: f.attempts,
                    missing: f.missing,
                }),
            }
        }
        report
    }

    /// Ask the helper whether the artifact store is there: its bucket, container or root
    /// directory exists and can be listed. `Err` carries the store's own error (or a timeout,
    /// or a helper that is gone). Nothing is created in the store.
    pub async fn probe(&mut self) -> Result<(), String> {
        self.probe_root(self.layout.store_root().to_string()).await
    }

    /// Startup permits a new directory store: check its existing ancestor without creating it.
    pub async fn preflight(&mut self) -> Result<(), String> {
        let root = match local_path(self.layout.store_root()) {
            Some(path) => {
                let mut path = path.to_path_buf();
                while !path.exists() {
                    if !path.pop() {
                        break;
                    }
                }
                path.to_string_lossy().into_owned()
            }
            None => self.layout.store_root().to_string(),
        };
        self.probe_root(root).await
    }

    /// Whether each object of `stores` is in the store, in the same order: its size and, for a
    /// store that is a plain directory, its SHA-256. `Ok(None)` when it is not there; `Err` when
    /// the store could not say (permissions, a store that cannot be reached). Moves no bytes.
    /// The requests are all sent before
    /// any answer is awaited, so the helper asks the store about them concurrently: one round
    /// trip's wait, not one per object.
    pub async fn stat_all(
        &mut self,
        stores: &[String],
    ) -> Vec<Result<Option<(u64, Option<String>)>, String>> {
        let replies: Vec<ReplyRx> = stores
            .iter()
            .map(|store| {
                self.send(|id| TransferRequest::Stat {
                    id,
                    remote: store.clone(),
                })
            })
            .collect();
        let mut out = Vec::with_capacity(replies.len());
        for rx in replies {
            out.push(match settle(rx).await {
                Ok(t) => Ok(Some((t.bytes, t.sha256))),
                Err(f) if f.missing => Ok(None),
                Err(f) => Err(f.message),
            });
        }
        out
    }

    async fn probe_root(&mut self, root: String) -> Result<(), String> {
        let rx = self.send(|id| TransferRequest::Probe { id, root });
        settle(rx).await.map(|_| ()).map_err(|f| f.message)
    }

    /// Number of uploads queued since the helper started, drained or not.
    pub fn uploads_queued(&self) -> usize {
        self.uploads_queued
    }

    /// Number of uploads queued since the last drain.
    pub fn pending_uploads(&self) -> usize {
        self.uploads.len()
    }

    /// How far the uploads queued since the last drain are, read while [`Self::drain`] holds
    /// the client: the ones the helper has answered of the ones queued, and their bytes.
    pub fn upload_progress_reader(&self) -> UploadProgressReader {
        UploadProgressReader {
            tally: self.tally.clone(),
            base: self.drained,
            queued: (self.uploads.len() + self.settled.len()) as u64,
            queued_bytes: self.queued_bytes.saturating_sub(self.drained.queued_bytes),
        }
    }

    /// Stop waiting for the uploads queued since the last drain whose key `leave` accepts and
    /// that have no answer yet: [`Self::drain`] then waits for the others only. A run that
    /// failed leaves an earlier run's results this way (#1323). The helper still has them and
    /// may finish some before it is stopped; their `uploaded` notice still runs then. Returns
    /// the keys left. The ones already answered stay, for `drain` to report.
    pub fn leave_unanswered(&mut self, leave: impl Fn(&str) -> bool) -> Vec<String> {
        let mut left = Vec::new();
        let mut kept = VecDeque::with_capacity(self.uploads.len());
        for mut p in std::mem::take(&mut self.uploads) {
            if !leave(&p.key) {
                kept.push_back(p);
                continue;
            }
            match p.rx.try_recv() {
                Ok(outcome) => self.settled.push((p.key, p.store, outcome)),
                Err(oneshot::error::TryRecvError::Closed) => {
                    self.settled
                        .push((p.key, p.store, Err(Failed::helper_exited())));
                }
                Err(oneshot::error::TryRecvError::Empty) => {
                    self.queued_bytes = self.queued_bytes.saturating_sub(p.bytes);
                    left.push(p.key);
                }
            }
        }
        self.uploads = kept;
        left
    }

    /// Await every upload queued since the last drain.
    ///
    /// Safe to drop midway (a cancelled run does): an upload leaves the queue only together
    /// with its outcome, so [`Self::abort`] still knows which uploads were never confirmed.
    pub async fn drain(&mut self) -> TransferReport {
        while let Some(next) = self.uploads.front_mut() {
            let outcome = (&mut next.rx)
                .await
                .unwrap_or_else(|_| Err(Failed::helper_exited()));
            let p = self.uploads.pop_front().expect("the upload just awaited");
            self.settled.push((p.key, p.store, outcome));
        }
        self.drained = UploadProgress {
            answered: self.tally.answered.load(Ordering::Relaxed),
            queued: 0,
            bytes: self.tally.bytes.load(Ordering::Relaxed),
            queued_bytes: self.queued_bytes,
            answered_bytes: self.tally.answered_bytes.load(Ordering::Relaxed),
            failed: self.tally.failed.load(Ordering::Relaxed),
        };
        let mut report = TransferReport::default();
        for (key, store, outcome) in self.settled.drain(..) {
            match outcome {
                Ok(t) => {
                    report.transferred += 1;
                    report.bytes += t.bytes;
                    if let Some(h) = t.sha256 {
                        report.hashes.insert(key, h);
                    }
                }
                Err(f) => report.failures.push(TransferFailure {
                    key,
                    store,
                    message: f.message,
                    attempts: f.attempts,
                    missing: f.missing,
                }),
            }
        }
        report
    }

    /// Finish in-flight transfers and stop the helper.
    pub async fn shutdown(mut self) {
        let Some(child) = self.child.as_mut() else {
            return; // never started
        };
        let _ = self.req_tx.send(Request {
            frame: TransferRequest::Shutdown,
            reply: oneshot::channel().0,
            uploaded: None,
            failed: None,
            tally: None,
        });
        if tokio::time::timeout(Duration::from_secs(30), child.wait())
            .await
            .is_err()
        {
            let _ = child.kill().await;
        }
        if let Some(task) = &self.io_task {
            task.abort();
        }
        std::fs::remove_file(&self.socket_path).ok();
    }

    /// Stop the helper now, abandoning queued and in-flight transfers (it is
    /// asked to stop first, so it removes the temp files it was writing; see
    /// [`barca_proc::helper_proc`]). Returns the keys of uploads not confirmed
    /// complete — their artifacts may be missing from the store, so they
    /// must not be recorded — and the hash of each upload that was confirmed.
    pub async fn abort(mut self) -> (Vec<String>, HashMap<String, String>) {
        if let Some(child) = self.child.as_mut() {
            barca_proc::helper_proc::stop(child).await;
        }
        // The socket owner may be finishing a successful notification as the helper
        // stops. Await its cancellation before inspecting receipts, so every row it
        // queued has its matching outcome available to terminal accounting.
        if let Some(task) = self.io_task.as_mut() {
            task.abort();
            let _ = task.await;
        }
        let mut unconfirmed = Vec::new();
        let mut hashes = HashMap::new();
        let collected = self
            .settled
            .drain(..)
            .map(|(key, _, outcome)| (key, outcome));
        let queued = self.uploads.iter_mut().map(|p| {
            (
                p.key.clone(),
                p.rx.try_recv()
                    .unwrap_or_else(|_| Err(Failed::helper_exited())),
            )
        });
        for (key, outcome) in collected.chain(queued) {
            match outcome {
                Ok(t) => {
                    if let Some(h) = t.sha256 {
                        hashes.insert(key, h);
                    }
                }
                Err(_) => unconfirmed.push(key),
            }
        }
        std::fs::remove_file(&self.socket_path).ok();
        (unconfirmed, hashes)
    }
}

async fn settle(rx: ReplyRx) -> Outcome {
    rx.await.unwrap_or_else(|_| Err(Failed::helper_exited()))
}
