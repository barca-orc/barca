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

use barca_proc::protocol::TransferRequest;
use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::oneshot;

mod client;
mod io;
mod launch;

pub use barca_model::uri::diagnostic_uri;
pub use barca_model::uri::local_path;
pub use client::{TransferClient, UploadFirst};
pub use launch::Launching;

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
    ///
    /// A packed local copy (`barca_model::packs`: a range of a pack file) is the copy of the
    /// object its file was: the pack names the run hash, and with it the file's path.
    pub fn store_for(&self, local: &str) -> Option<String> {
        let unpacked;
        let local = if barca_model::packs::is_packed(local) {
            unpacked = barca_model::packs::loose_path(local)?;
            unpacked.as_str()
        } else {
            local
        };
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

/// Told that an upload failed, when the helper says so: its message and how many attempts
/// it made. Not told when the helper is gone, or when the upload is abandoned.
pub type UploadFailedNotice = Box<dyn FnOnce(&str, u32) + Send>;

struct Request {
    frame: TransferRequest,
    reply: ReplyTx,
    uploaded: Option<UploadNotice>,
    failed: Option<UploadFailedNotice>,
    /// Counts the reply of an upload, confirmed or failed, with the size it was queued with.
    tally: Option<(Arc<UploadTally>, u64)>,
}

/// Uploads that have their answer from the helper, counted by the I/O loop as replies arrive
/// ([`TransferClient::upload_progress_reader`]).
#[derive(Debug, Default)]
struct UploadTally {
    /// Uploads queued since the helper started.
    queued: AtomicU64,
    answered: AtomicU64,
    /// Bytes of the confirmed ones.
    bytes: AtomicU64,
    /// The size each answered one was queued with, confirmed or failed.
    answered_bytes: AtomicU64,
    /// The answered ones that failed.
    failed: AtomicU64,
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
    /// The queued size of the answered ones, confirmed or failed: `queued_bytes` less this
    /// is the size of the `queued - answered` uploads still without an answer.
    pub answered_bytes: u64,
    /// The answered ones that failed.
    pub failed: u64,
}

impl UploadProgress {
    /// How many uploads have no answer yet, and their queued size: one set, so a line that
    /// gives both never says `0 (28 B)` when every upload has failed.
    pub fn unanswered(&self) -> (u64, u64) {
        (
            self.queued.saturating_sub(self.answered),
            self.queued_bytes.saturating_sub(self.answered_bytes),
        )
    }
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
            answered_bytes: self
                .tally
                .answered_bytes
                .load(Ordering::Relaxed)
                .saturating_sub(self.base.answered_bytes)
                .min(self.queued_bytes),
            failed: self
                .tally
                .failed
                .load(Ordering::Relaxed)
                .saturating_sub(self.base.failed),
        }
    }
}

struct Pending {
    key: String,
    store: String,
    /// An upload's size when it was queued; 0 for a fetch.
    bytes: u64,
    rx: ReplyRx,
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
