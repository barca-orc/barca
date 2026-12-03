//! Background artifact transfer between the local artifact dir and a separate
//! artifact store (remote URI or shared directory).
//!
//! Workers only ever write and read local files under
//! [`ResolvedConfig::local_artifact_dir`]. When the store is separate
//! ([`ResolvedConfig::remote_artifacts`]), one long-lived helper process —
//! `python -m barca._transfer`, so fsspec and its credential chains stay the
//! only cloud-auth surface — moves bytes in the background:
//!
//! - **upload**: after a step completes, its artifact is queued for upload
//!   while downstream steps keep running against the local copy;
//! - **fetch**: a cache hit recorded by another machine is downloaded to its
//!   local mirror path before any step consumes it;
//! - **drain**: before run results are persisted, every upload is awaited, so
//!   the metadata DB never references an artifact missing from the store.
//!
//! Local and store paths map by prefix substitution ([`ArtifactLayout`]): the
//! store keeps the worker's `{asset}/{hh}/{run_hash}{ext}` layout verbatim.

use barca_model::BarcaError;
use barca_model::config::ResolvedConfig;
use barca_proc::protocol::{FrameReader, TransferReply, TransferRequest, encode_message};
use std::collections::{HashMap, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::net::UnixListener;
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

pub use barca_model::uri::diagnostic_uri;
pub use barca_model::uri::local_path;

/// Shared run-owned upload staging identity, handed to workers and the helper.
pub fn upload_snapshot_prefix(run_id: &str) -> std::io::Result<PathBuf> {
    Ok(std::env::current_dir()?
        .join(".barca/staging")
        .join(std::process::id().to_string())
        .join(format!("upload-{run_id}-")))
}

// ─── Path mapping ────────────────────────────────────────────────────────────

/// Maps artifact paths between the local artifact dir and the store root.
#[derive(Debug, Clone)]
pub struct ArtifactLayout {
    /// Absolute, symlink-resolved local root (what workers are given).
    local_root: PathBuf,
    /// Store root without a trailing slash.
    store_root: String,
}

impl ArtifactLayout {
    /// `local_root` must be absolute; [`TransferClient::start`] canonicalizes it.
    pub fn new(local_root: impl Into<PathBuf>, store_root: &str) -> Self {
        Self {
            local_root: local_root.into(),
            store_root: store_root.trim_end_matches('/').to_string(),
        }
    }

    pub fn local_root(&self) -> &Path {
        &self.local_root
    }

    /// The store root, without a trailing slash.
    pub fn store_root(&self) -> &str {
        &self.store_root
    }

    /// Store location of a local artifact path, or None when the path is not
    /// under the local root.
    pub fn store_for(&self, local: &str) -> Option<String> {
        let rel = Path::new(local).strip_prefix(&self.local_root).ok()?;
        let parts: Vec<&str> = rel
            .components()
            .map(|c| match c {
                Component::Normal(s) => s.to_str(),
                _ => None,
            })
            .collect::<Option<_>>()?;
        if parts.is_empty() {
            return None;
        }
        Some(format!("{}/{}", self.store_root, parts.join("/")))
    }

    /// Local mirror path of a store location, or None when it is not under
    /// the store root (or would escape the local root).
    pub fn local_for(&self, stored: &str) -> Option<PathBuf> {
        let rel = stored.strip_prefix(&self.store_root)?.strip_prefix('/')?;
        let mut out = self.local_root.clone();
        for seg in rel.split('/') {
            if seg.is_empty() || seg == "." || seg == ".." {
                return None;
            }
            out.push(seg);
        }
        Some(out)
    }
}

// ─── Client ──────────────────────────────────────────────────────────────────

/// A transfer that did not complete. `key` is the caller's label (node id).
#[derive(Debug, Clone)]
pub struct TransferFailure {
    pub key: String,
    pub store: String,
    pub message: String,
    /// Attempts made before giving up (0 if the request never reached a
    /// running helper).
    pub attempts: u32,
    /// The source of the transfer does not exist: for a fetch, the object is
    /// not in the store (rather than the store being unreachable).
    pub missing: bool,
}

/// Outcome of [`TransferClient::drain`] / [`TransferClient::await_fetches`].
#[derive(Debug, Default)]
pub struct TransferReport {
    pub transferred: usize,
    pub bytes: u64,
    pub failures: Vec<TransferFailure>,
    /// SHA-256 of each uploaded artifact, by the caller's key.
    pub hashes: HashMap<String, String>,
    /// Fetches (key, store location, the store copy's SHA-256) whose store copy does not have
    /// the recorded hash. The store's copy was used.
    pub mismatched: Vec<(String, String, Option<String>)>,
}

/// A finished transfer: the local file's size and hash, and whether bytes moved
/// (false when a fetch found a local copy with the recorded hash).
#[derive(Debug, Clone)]
pub struct Transferred {
    pub bytes: u64,
    pub sha256: Option<String>,
    pub fetched: bool,
    /// The store's copy does not have the hash the fetch carried.
    pub mismatch: bool,
}

/// Why a transfer did not complete.
#[derive(Debug, Clone)]
struct Failed {
    message: String,
    attempts: u32,
    /// See [`TransferFailure::missing`].
    missing: bool,
}

impl Failed {
    /// The helper is gone, so nothing is known about the store.
    fn helper_exited() -> Self {
        Self {
            message: "transfer helper exited".to_string(),
            attempts: 1,
            missing: false,
        }
    }
}

/// The finished transfer, or why it failed.
type Outcome = Result<Transferred, Failed>;
type ReplyRx = oneshot::Receiver<Outcome>;
type ReplyTx = oneshot::Sender<Outcome>;

/// Coordinator-side upload observation; never runs for a failed/unconfirmed request.
pub(crate) type UploadNotice = Box<dyn FnOnce(&Transferred) + Send>;

struct Request {
    frame: TransferRequest,
    reply: ReplyTx,
    uploaded: Option<UploadNotice>,
    /// Counts the reply of an upload, confirmed or failed.
    tally: Option<Arc<UploadTally>>,
}

/// Uploads that have their answer from the helper, counted by the I/O loop as replies arrive
/// ([`TransferClient::upload_progress_reader`]).
#[derive(Debug, Default)]
struct UploadTally {
    answered: AtomicU64,
    /// Bytes of the confirmed ones.
    bytes: AtomicU64,
}

/// Where the uploads queued since the last [`TransferClient::drain`] are: how many have their
/// answer (confirmed or failed) of how many, and the bytes of the confirmed ones of the bytes
/// queued (each local file's size when it was queued).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UploadProgress {
    pub answered: u64,
    pub queued: u64,
    pub bytes: u64,
    pub queued_bytes: u64,
}

/// Reads the progress of the uploads a [`TransferClient::drain`] is waiting for, without the
/// client ([`TransferClient::upload_progress_reader`]).
#[derive(Debug, Clone)]
pub struct UploadProgressReader {
    tally: Arc<UploadTally>,
    base: UploadProgress,
    queued: u64,
    queued_bytes: u64,
}

impl UploadProgressReader {
    pub fn read(&self) -> UploadProgress {
        UploadProgress {
            answered: self
                .tally
                .answered
                .load(Ordering::Relaxed)
                .saturating_sub(self.base.answered)
                .min(self.queued),
            queued: self.queued,
            bytes: self
                .tally
                .bytes
                .load(Ordering::Relaxed)
                .saturating_sub(self.base.bytes),
            queued_bytes: self.queued_bytes,
        }
    }
}

struct Pending {
    key: String,
    store: String,
    rx: ReplyRx,
}

/// A transfer helper that has been started and has not connected yet.
///
/// The helper is started early so its start-up overlaps planning. A background task accepts its
/// connection and completes the hello as soon as the helper connects; [`Self::connect`] takes
/// the stream and starts the I/O loop. Whatever happens in between, the helper does not outlive
/// this value: [`Self::stop`] stops it and waits for it to be gone, and dropping the value kills
/// it on the spot. So a command that fails or is cancelled before its helper was ever used
/// leaves no process behind to find the socket gone.
pub struct Launching {
    child: Child,
    /// The helper's lifeline (see [`barca_proc::helper_proc::give_lifeline`]). Kept out of `child`,
    /// whose `wait` would close it.
    lifeline: Option<tokio::process::ChildStdin>,
    socket_path: PathBuf,
    layout: ArtifactLayout,
    /// Accepts the helper's connection and hello (10 seconds from connect, not from planning).
    hello: JoinHandle<Result<tokio::net::UnixStream, String>>,
}

impl Launching {
    fn start(
        mut cmd: Command,
        socket_path: PathBuf,
        layout: ArtifactLayout,
    ) -> Result<Self, BarcaError> {
        std::fs::remove_file(&socket_path).ok();
        let listener = UnixListener::bind(&socket_path)
            .map_err(|e| BarcaError::Other(format!("transfer socket bind: {e}")))?;
        barca_proc::helper_proc::shield_from_ctrl_c(&mut cmd);
        barca_proc::helper_proc::give_lifeline(&mut cmd);
        cmd.env("BARCA_SOCKET", &socket_path)
            // Its warnings go to barca's stderr, through the pipe barca owns when that could
            // lose its reader (`barca_model::term`).
            .stdout(Stdio::inherit())
            .stderr(barca_model::term::child_output())
            .kill_on_drop(true);
        let mut child = barca_proc::helper_proc::spawn(&mut cmd).map_err(|e| {
            std::fs::remove_file(&socket_path).ok();
            BarcaError::Other(format!("failed to spawn transfer helper: {e}"))
        })?;
        // One line per helper process, so a test can count them (#593).
        if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
            barca_model::errln!("[trace]  transfer helper started");
        }
        let hello = tokio::spawn(async move { accept(&listener).await });
        Ok(Self {
            lifeline: child.stdin.take(),
            child,
            socket_path,
            layout,
            hello,
        })
    }

    /// Wait for the helper's hello task (started in [`Self::start`]) and begin the I/O loop.
    pub async fn connect(mut self) -> Result<TransferClient, BarcaError> {
        let accepted = tokio::select! {
            hello = &mut self.hello => match hello {
                Ok(Ok(stream)) => Ok(stream),
                Ok(Err(why)) => Err(why),
                Err(join) => Err(format!("transfer helper hello task failed: {join}")),
            },
            status = self.child.wait() => Err(format!(
                "transfer helper exited before connecting ({}) — is barca installed \
                 with the extras for this artifact store?",
                status.map(|s| s.to_string()).unwrap_or_else(|e| e.to_string())
            )),
        };
        let stream = match accepted {
            Ok(stream) => stream,
            Err(why) => {
                self.stop().await;
                return Err(BarcaError::Other(why));
            }
        };
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let io_task = tokio::spawn(io_task(stream, req_rx));
        Ok(TransferClient {
            layout: self.layout,
            child: Some(self.child),
            _lifeline: self.lifeline,
            req_tx,
            io_task: Some(io_task),
            deferred: None,
            socket_path: self.socket_path,
            next_id: 0,
            uploads_queued: 0,
            tally: Arc::default(),
            drained: UploadProgress::default(),
            queued_bytes: 0,
            uploads: VecDeque::new(),
            settled: Vec::new(),
            fetches: HashMap::new(),
        })
    }

    /// Stop the helper, which may still be starting, and return once it is gone.
    pub async fn stop(mut self) {
        if !self.hello.is_finished() {
            self.hello.abort();
            let _ = self.hello.await;
        }
        barca_proc::helper_proc::stop(&mut self.child).await;
        std::fs::remove_file(&self.socket_path).ok();
    }
}

/// Take the helper's connection from `listener` and check its hello (10 seconds at most).
async fn accept(listener: &UnixListener) -> Result<tokio::net::UnixStream, String> {
    let accepted = tokio::time::timeout(Duration::from_secs(10), async {
        let (mut stream, _) = listener.accept().await?;
        barca_proc::protocol::accept_hello(&mut stream, "transfer").await?;
        Ok::<_, std::io::Error>(stream)
    })
    .await;
    match accepted {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(e)) => Err(format!("transfer helper connection/protocol: {e}")),
        Err(_) => Err(format!(
            "timeout waiting for transfer helper to connect and announce protocol v{}; \
             reinstall barca in this Python environment",
            barca_proc::protocol::PROTOCOL_VERSION
        )),
    }
}

/// Answer every request, now and later, with `message`: the helper could not be started.
async fn fail_all(mut req_rx: mpsc::UnboundedReceiver<Request>, message: String) {
    req_rx.close();
    while let Some(Request { reply, .. }) = req_rx.recv().await {
        let _ = reply.send(Err(Failed {
            message: message.clone(),
            attempts: 0,
            missing: false,
        }));
    }
}

/// A helper that is not started yet: the first request starts it (#593).
struct Deferred {
    cmd: Command,
    req_rx: mpsc::UnboundedReceiver<Request>,
}

/// Handle to the transfer helper process.
pub struct TransferClient {
    layout: ArtifactLayout,
    /// The helper process; `None` until a deferred client sends its first request.
    child: Option<Child>,
    /// Open for as long as the helper should live (see [`Launching`]).
    _lifeline: Option<tokio::process::ChildStdin>,
    req_tx: mpsc::UnboundedSender<Request>,
    io_task: Option<JoinHandle<()>>,
    /// Set by [`Self::deferred`] until the first request starts the helper.
    deferred: Option<Deferred>,
    socket_path: PathBuf,
    next_id: u64,
    /// Uploads queued since the helper started ([`Self::uploads_queued`]).
    uploads_queued: usize,
    /// The answers to every upload since the helper started, and what of them and of the
    /// queued bytes earlier drains collected ([`Self::upload_progress_reader`]).
    tally: Arc<UploadTally>,
    drained: UploadProgress,
    queued_bytes: u64,
    /// Uploads queued and not yet collected by [`Self::drain`], oldest first.
    uploads: VecDeque<Pending>,
    /// Outcomes `drain` has collected but not reported yet: (key, store, outcome). Only
    /// non-empty when a `drain` was dropped before it finished (the run was cancelled).
    settled: Vec<(String, String, Outcome)>,
    /// In-flight fetches keyed by local mirror path, so an artifact consumed
    /// by several steps is downloaded once.
    fetches: HashMap<PathBuf, Pending>,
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
    fn deferred_with(cmd: Command, socket_path: PathBuf, layout: ArtifactLayout) -> Self {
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
        self.send_observed(build, None, None)
    }

    fn send_observed(
        &mut self,
        build: impl FnOnce(u64) -> TransferRequest,
        uploaded: Option<UploadNotice>,
        tally: Option<Arc<UploadTally>>,
    ) -> ReplyRx {
        self.start_deferred();
        self.next_id += 1;
        let (tx, rx) = oneshot::channel();
        let request = Request {
            frame: build(self.next_id),
            reply: tx,
            uploaded,
            tally,
        };
        if let Err(mpsc::error::SendError(request)) = self.req_tx.send(request) {
            if let Some(tally) = &request.tally {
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
        self.queue_upload(key, local, local, None)
    }

    pub fn upload_confirmed(
        &mut self,
        key: &str,
        local: &str,
        source: &str,
        uploaded: UploadNotice,
    ) -> Option<String> {
        self.queue_upload(key, local, source, Some(uploaded))
    }

    fn queue_upload(
        &mut self,
        key: &str,
        local: &str,
        source: &str,
        uploaded: Option<UploadNotice>,
    ) -> Option<String> {
        let store = self.layout.store_for(local)?;
        self.uploads_queued += 1;
        self.queued_bytes += std::fs::metadata(source).map_or(0, |m| m.len());
        let tally = Some(self.tally.clone());
        let rx = self.send_observed(
            |id| TransferRequest::Put {
                id,
                local: source.to_string(),
                remote: store.clone(),
            },
            uploaded,
            tally,
        );
        self.uploads.push_back(Pending {
            key: key.to_string(),
            store: store.clone(),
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

/// Owns the socket: writes requests, routes replies to their waiters. On
/// disconnect, every outstanding waiter is failed (dropping its sender), so
/// no caller can hang on a dead helper.
///
/// Full duplex in one task (#1001). Replies are read through a [`FrameReader`], which keeps a
/// partly received reply when another branch of the `select!` wins. Requests are queued as
/// encoded bytes and written as the socket accepts them, so a request waiting for room never
/// stops the loop reading replies: the helper sends replies while it reads requests, and a
/// loop that only read between whole writes could fill both directions of the socket and
/// wait on the helper while the helper waited on it.
async fn io_task(mut stream: tokio::net::UnixStream, mut req_rx: mpsc::UnboundedReceiver<Request>) {
    use tokio::io::AsyncWriteExt;
    let trace = std::env::var("BARCA_TRACE_TIMING").is_ok();
    type Waiter = (
        ReplyTx,
        Option<UploadNotice>,
        Option<Arc<UploadTally>>,
        Instant,
        String,
    );
    let mut pending: HashMap<u64, Waiter> = HashMap::new();
    let (mut reader, mut writer) = stream.split();
    let mut replies = FrameReader::new();
    // Encoded requests not yet taken by the socket.
    let mut outgoing: Vec<u8> = Vec::new();
    let mut requests_open = true;
    loop {
        tokio::select! {
            req = req_rx.recv(), if requests_open => {
                let Some(Request { frame: req, reply: tx, uploaded, tally }) = req else {
                    // No more requests: send what is queued, then stop.
                    requests_open = false;
                    if outgoing.is_empty() { break }
                    continue;
                };
                let entry = match &req {
                    TransferRequest::Put { id, remote, .. } => Some((*id, format!("put {}", diagnostic_uri(remote)))),
                    TransferRequest::Get { id, remote, .. } => Some((*id, format!("get {}", diagnostic_uri(remote)))),
                    TransferRequest::Probe { id, root } => Some((*id, format!("probe {}", diagnostic_uri(root)))),
                    TransferRequest::Stat { id, remote } => Some((*id, format!("stat {}", diagnostic_uri(remote)))),
                    TransferRequest::Shutdown => None,
                };
                match encode_message(&req) {
                    Ok(frame) => outgoing.extend_from_slice(&frame),
                    Err(_) => {
                        let _ = tx.send(Err(Failed::helper_exited()));
                        continue;
                    }
                }
                if let Some((id, what)) = entry {
                    pending.insert(id, (tx, uploaded, tally, Instant::now(), what));
                }
            }
            // `write` is cancel safe: when another branch wins, nothing was written.
            written = writer.write(&outgoing), if !outgoing.is_empty() => {
                match written {
                    Ok(n) if n > 0 => {
                        outgoing.drain(..n);
                        if outgoing.is_empty() {
                            if !requests_open { break }
                            // Do not keep a burst's buffer for the life of the run.
                            outgoing.shrink_to(64 * 1024);
                        }
                    }
                    // The helper is gone: the requests waiting in `pending` fail below.
                    _ => break,
                }
            }
            reply = replies.next::<_, TransferReply>(&mut reader) => {
                let (id, result) = match reply {
                    Ok(Some(TransferReply::Done { id, size_bytes, sha256, fetched, mismatch })) => {
                        (id, Ok(Transferred { bytes: size_bytes, sha256, fetched, mismatch }))
                    }
                    Ok(Some(TransferReply::Error { id, message, attempts, missing })) => {
                        (id, Err(Failed { message, attempts, missing }))
                    }
                    Ok(None) | Err(_) => break,
                };
                if let Some((tx, uploaded, tally, t0, what)) = pending.remove(&id) {
                    if let Some(tally) = tally {
                        if let Ok(t) = &result {
                            tally.bytes.fetch_add(t.bytes, Ordering::Relaxed);
                        }
                        tally.answered.fetch_add(1, Ordering::Relaxed);
                    }
                    if trace {
                        barca_model::errln!(
                            "[trace]  transfer {what} {} in {:.1}ms",
                            if result.is_ok() { "done" } else { "FAILED" },
                            t0.elapsed().as_secs_f64() * 1000.0
                        );
                    }
                    if let (Ok(transferred), Some(uploaded)) = (&result, uploaded) {
                        uploaded(transferred);
                    }
                    let _ = tx.send(result);
                }
            }
        }
    }
    // Fail everything still waiting, plus requests that arrive later.
    drop(pending);
    req_rx.close();
    while let Some(Request { reply: tx, .. }) = req_rx.recv().await {
        let _ = tx.send(Err(Failed::helper_exited()));
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
