//! Metadata backups and `barca state restore` (RFC-0009).
//!
//! With a remote store (`[remote] uri`), the store is this machine's backup and read-through
//! cache. Routine checkpoints, served-run ends and the server timer share a configurable
//! admission interval (default one minute). Final standalone/server backups bypass it.
//! Copies go to `<backups>/<name>.db` beside the database
//! (`.barca/backups/`) and then to `{uri}/{env}/state/backups/<name>.db` in the store, each with
//! a `<name>.json` sidecar ([`Sidecar`]). Names are the UTC time to the millisecond and a short
//! suffix ([`name_at`]). A copy that would be the same bytes as the newest one
//! is not taken. Each place keeps the [`BACKUPS_KEPT`] newest, pruned after a successful write.
//!
//! Nothing is ever downloaded before a run: this machine's database is the truth for this
//! machine. [`restore`] is the only way a database comes back from a backup, and it runs only
//! when asked.
//!
//! SQLite's online backup API copies the database in batches. The completed private file is hashed.
//! The store side is `python -m barca._state` (one process per backup),
//! so the fsspec extras stay the only cloud-auth surface.
//!
//! **Which machine.** A store without a server is one machine's backup (DIRECTION.md). Each
//! sidecar names the host and the project directory that wrote it ([`Writer`]). Pruning the
//! store keeps the newest backup of every other writer, a backup that finds another writer's
//! backup newer than its own previous one warns once per process ([`warn_interleaved`]), and
//! `barca state restore` without `--from` prefers this machine's newest backup.

use barca_model::BarcaError;
use barca_model::config::{BACKUPS_KEPT, ResolvedConfig};
use barca_model::process::Until;
use barca_proc::helper_proc::{OutputFailed, run_to_output};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

mod cadence;
mod checksum;
pub mod deferred;
pub mod delta;
mod integrity;
mod local;
mod presence;
pub use cadence::{BUDGET, Request, SLACK, interval};
use delta::Delta;
pub use presence::{Other as OtherServer, Presence};

/// What a backup's `<name>.json` sidecar says about it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Sidecar {
    /// The run that took it, when a run did (`null` for `barca serve`'s minute backup).
    pub run_id: Option<String>,
    /// Run and materialization rows in the copy.
    pub rows: u64,
    /// Whole-file SHA-256, or a versioned SHA-256 page-tree root.
    pub digest: String,
    /// The barca that wrote it.
    pub barca_version: String,
    /// The metadata format of the copy (`PRAGMA user_version`; `specs/interfaces/metadata-schema.md`).
    pub db_format: i64,
    /// The host that wrote it (`null` in a sidecar from before 0.29).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// The project directory that wrote it, absolute (`null` before 0.29).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// In the store, a backup kept as the pages that changed since another one
    /// (`<name>.pages`); absent for a whole copy (`<name>.db`) and in sidecars before 0.52.
    /// A local sidecar carries it once the store has confirmed the delta.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<Delta>,
}

/// Who writes backups: this host and this project directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Writer {
    pub host: String,
    pub project: String,
}

impl Writer {
    /// This host, and the project directory whose metadata database is `db_path` (the
    /// directory holding its `.barca/`), absolute.
    pub fn of(db_path: &str) -> Self {
        let db = Path::new(db_path);
        let abs = if db.is_absolute() {
            db.to_path_buf()
        } else {
            std::env::current_dir().unwrap_or_default().join(db)
        };
        let dir = abs
            .ancestors()
            .find(|a| a.file_name().is_some_and(|n| n == ".barca"))
            .and_then(Path::parent)
            .or_else(|| abs.parent())
            .unwrap_or(&abs)
            .to_path_buf();
        let project = std::fs::canonicalize(&dir).unwrap_or(dir);
        Self {
            host: barca_model::process::local_host(),
            project: project.to_string_lossy().into_owned(),
        }
    }

    /// Whether `host` and `project` (from a sidecar) are this writer. `None` when the sidecar
    /// does not say (written before 0.29).
    fn is(&self, host: Option<&str>, project: Option<&str>) -> Option<bool> {
        let host = host?;
        Some(host == self.host && project.is_none_or(|p| p == self.project))
    }

    /// `host` for another host, `host:/path` for another directory on this one.
    pub fn describe(&self, host: &str, project: Option<&str>) -> String {
        match project {
            Some(p) if host == self.host => format!("{host}:{p}"),
            _ => host.to_string(),
        }
    }
}

static INTERLEAVED_WARNED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The warning when `store` also holds `name`, taken by `other` after this writer's own newest
/// backup. Once per process.
pub fn warn_interleaved(store: &str, other: &str, name: &str) {
    use std::sync::atomic::Ordering;
    if INTERLEAVED_WARNED.swap(true, Ordering::Relaxed) {
        return;
    }
    barca_model::errln!(
        "[barca] warning: {store} also holds backups from {other} (the newest {name}), taken \
         after this machine's own: two machines are backing up to one store, and nothing \
         coordinates them. barca state restore picks this machine's newest backup unless given \
         --from. To share state between machines, use a server (barca docs server-mode); \
         otherwise give each machine its own [remote] uri"
    );
}

/// `2026-10-14T18-02-11.123Z-1a2b3c4d.db`: the UTC time to the millisecond, then the first eight
/// hex digits of a digest of this machine's host name, the database's path and the copy's
/// digest. Several directories backing up to one store location in the same millisecond still
/// get different names (#487); names sort by age ([`order_key`]).
pub(crate) fn name_at(at: chrono::DateTime<chrono::Utc>, db_path: &str, digest: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(barca_model::process::local_host().as_bytes());
    h.update(b"\n");
    h.update(db_path.as_bytes());
    h.update(b"\n");
    h.update(digest.as_bytes());
    let suffix: String = h.finalize()[..4]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("{}Z-{suffix}.db", at.format("%Y-%m-%dT%H-%M-%S%.3f"))
}

/// Whether `name` has the form of a backup ([`name_at`]), or the to-the-second form 0.26.0
/// wrote (`2026-10-14T18-02-11Z.db`), which is still listed, restored and pruned. Nothing else
/// in a backup directory is ever listed or removed.
pub fn is_backup_name(name: &str) -> bool {
    let b = name.as_bytes();
    let digits = |r: std::ops::Range<usize>| b[r].iter().all(u8::is_ascii_digit);
    let second = b.len() >= 23
        && digits(0..4)
        && b[4] == b'-'
        && digits(5..7)
        && b[7] == b'-'
        && digits(8..10)
        && b[10] == b'T'
        && digits(11..13)
        && b[13] == b'-'
        && digits(14..16)
        && b[16] == b'-'
        && digits(17..19);
    if !second {
        return false;
    }
    let rest = &b[19..];
    rest == b"Z.db"
        || (rest.len() == 17
            && rest[0] == b'.'
            && rest[1..4].iter().all(u8::is_ascii_digit)
            && &rest[4..6] == b"Z-"
            && rest[6..14]
                .iter()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c))
            && &rest[14..] == b".db")
}

/// What backups sort by, oldest first: a to-the-second name counts as millisecond `.000`.
fn order_key(name: &str) -> String {
    match name.strip_suffix("Z.db") {
        Some(second) if second.len() == 19 => format!("{second}.000Z"),
        _ => name.to_string(),
    }
}

fn stem(name: &str) -> &str {
    name.strip_suffix(".db").unwrap_or(name)
}

fn sidecar_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{}.json", stem(name)))
}

/// Marks a local backup the store has not confirmed yet. Removed by a successful upload; while
/// it is there, the next backup uploads the newest copy even when nothing changed.
fn unsent_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{}.unsent", stem(name)))
}

/// Files owned by the local backup layout, relative to the project's `.barca/`.
/// A directory merely named `backups` and unrelated files are not quota exemptions.
pub(crate) fn owned_local_file(rel: &Path) -> bool {
    let Some(parts): Option<Vec<_>> = rel.iter().map(|p| p.to_str()).collect() else {
        return false;
    };
    let index_file = |name: &str| {
        matches!(
            name,
            ".barca-backup-index-owner" | "index.json" | "index.tmp" | "dirty"
        ) || name.strip_prefix("level-").is_some_and(|level| {
            level.len() == 1 && level.bytes().all(|c| matches!(c, b'0'..=b'4'))
        })
    };
    match parts.as_slice() {
        ["backups", ".backup-page-index", name] => return index_file(name),
        ["envs", env, "backups", ".backup-page-index", name]
            if !env.is_empty()
                && env
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')) =>
        {
            return index_file(name);
        }
        _ => {}
    }
    let name = match parts.as_slice() {
        ["backups", name] => *name,
        ["envs", env, "backups", name]
            if !env.is_empty()
                && env
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')) =>
        {
            *name
        }
        _ => return false,
    };
    if deferred::owned_name(name) || deferred::staging_name(name) {
        return true;
    }
    if matches!(
        name,
        ".covered-run"
            | ".admission.lock"
            | ".last-attempt"
            | ".last-attempt.tmp"
            | ".deferred.lock"
    ) {
        return true;
    }
    if is_backup_name(name) {
        return true;
    }
    for suffix in [".json", ".unsent"] {
        if let Some(stem) = name.strip_suffix(suffix)
            && is_backup_name(&format!("{stem}.db"))
        {
            return true;
        }
    }
    if let Some(stem) = name
        .strip_prefix('.')
        .and_then(|s| s.strip_suffix(".json.tmp"))
    {
        return is_backup_name(&format!("{stem}.db"));
    }
    let tmp = name
        .strip_suffix("-wal")
        .or_else(|| name.strip_suffix("-shm"))
        .unwrap_or(name);
    tmp.strip_prefix(".backup-")
        .and_then(|s| s.strip_suffix(".tmp"))
        .map(|s| {
            // A delta being staged: `.backup-<pid>.pages.tmp` and its `.pages-json.tmp`.
            s.strip_suffix(".pages")
                .or_else(|| s.strip_suffix(".pages-json"))
                .unwrap_or(s)
        })
        .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
}

/// The backups in `dir`, newest first.
fn local_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .filter(|n| is_backup_name(n))
        .collect();
    names.sort_unstable_by_key(|n| std::cmp::Reverse(order_key(n)));
    names
}

fn read_sidecar(path: &Path) -> Option<Sidecar> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

/// The run whose end-of-run backup was skipped last (#554), in the local backup directory.
fn covered_path(dir: &Path) -> PathBuf {
    dir.join(".covered-run")
}

/// Whether the end-of-run backup of `run_id`, a run that recorded no new result, may be skipped
/// (#554): every other run is already in a backup the store confirmed. That is, the newest local
/// backup has no unsent marker, and the run recorded before `run_id` succeeded and either took
/// it or was itself skipped by this rule. A run that was killed, cancelled (even after its
/// backup, while its output was fetched), failed, or failed to back up is then backed up by the
/// next run, whatever that run did.
pub async fn covered(cfg: &ResolvedConfig, run_id: &str) -> bool {
    let dir = cfg.local_backup_dir();
    let Some(newest) = local_names(&dir).into_iter().next() else {
        return false;
    };
    if unsent_path(&dir, &newest).exists() {
        return false;
    }
    let Some((previous, status)) = previous_run(&cfg.db_path, run_id).await else {
        return false;
    };
    if status != "success" {
        return false;
    }
    let took_it = read_sidecar(&sidecar_path(&dir, &newest))
        .and_then(|s| s.run_id)
        .is_some_and(|r| r == previous);
    took_it || std::fs::read_to_string(covered_path(&dir)).is_ok_and(|r| r.trim() == previous)
}

/// Remember that `run_id`'s end-of-run backup was skipped by [`covered`].
pub fn mark_covered(cfg: &ResolvedConfig, run_id: &str) {
    std::fs::write(covered_path(&cfg.local_backup_dir()), run_id).ok();
}

/// The run recorded last before `run_id`, and its status.
async fn previous_run(db_path: &str, run_id: &str) -> Option<(String, String)> {
    let _g = barca_db::db::db_guard().await;
    let (_db, conn) = barca_db::db::open_conn(db_path).await.ok()?;
    let mut rows = conn
        .query(
            "SELECT run_id, status FROM runs WHERE run_id != ?1 AND parent_run_id IS NULL ORDER BY rowid DESC LIMIT 1",
            [run_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    Some((row.get::<String>(0).ok()?, row.get::<String>(1).ok()?))
}

/// What one backup did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Taken {
    /// Admission skipped expensive work; this result proves no backup coverage.
    pub skipped: bool,
    /// The copy written now, or `None` when the database was still the newest copy.
    pub name: Option<String>,
    /// Its size, when one was written.
    pub size_bytes: u64,
    /// The upload to the store, when one was made: `Err` says why it failed. The local copy
    /// stands either way, and the next backup uploads it.
    pub upload: Option<Result<String, String>>,
    /// What a confirmed upload sent: the whole copy or its changed pages.
    pub sent: Option<Sent>,
}

/// What one upload put in the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    /// Bytes of the database file uploaded (`<name>.db` or `<name>.pages`), sidecar excluded.
    pub bytes: u64,
    /// The backup the changed pages apply to; `None` for a whole copy.
    pub base: Option<String>,
}

/// Take a backup of the database at `cfg.db_path` when a store is configured: write the local
/// copy (unless the database is still the newest copy), prune the local directory, then upload
/// the newest copy and prune the store, when it is not there yet. `Err` is a failure of the
/// local copy (the lock, the disk) or `until` stopping it ([`BarcaError::Cancelled`]); a failed
/// upload is [`Taken::upload`].
pub async fn take(
    python: &Path,
    cfg: &ResolvedConfig,
    run_id: Option<&str>,
    until: Until<'_>,
) -> Result<Taken, BarcaError> {
    take_requested(python, cfg, run_id, Request::Final, until).await
}

pub async fn take_requested(
    python: &Path,
    cfg: &ResolvedConfig,
    run_id: Option<&str>,
    request: Request,
    until: Until<'_>,
) -> Result<Taken, BarcaError> {
    match copy_requested(cfg, run_id, request, until).await? {
        Copy::Done(taken) => Ok(taken),
        Copy::Unsent(copied) => copied.upload(python, cfg, until).await,
    }
}

/// The first half of a backup ([`copy_requested`]): either there is nothing to upload, or a
/// local copy the store does not hold yet.
pub enum Copy {
    /// Admission skipped it, or the database is still the newest copy and the store has it.
    Done(Taken),
    Unsent(Copied),
}

/// A local backup the store does not hold yet. [`Self::upload`] sends it; until then, and
/// when it is dropped instead, the copy stays marked unsent and the next backup sends it.
/// Holds the backup admission of its database, so no other backup of it starts meanwhile.
pub struct Copied {
    taken: Taken,
    name: String,
    dir: PathBuf,
    store_dir: String,
    /// When its changed pages are sent and when the whole copy ([`delta::Limits`]).
    limits: delta::Limits,
    changes: Option<local::Changes>,
    _admission: cadence::Admission,
}

/// Take the local copy of a backup: admission, the copy, its hash, its name and sidecar, and
/// pruning the local directory. This is the part that reads the database; a run's recorder
/// waits for it and leaves the upload to a task of its own ([`Copied::upload`]).
pub async fn copy_requested(
    cfg: &ResolvedConfig,
    run_id: Option<&str>,
    request: Request,
    until: Until<'_>,
) -> Result<Copy, BarcaError> {
    let mut taken = Taken {
        skipped: false,
        name: None,
        size_bytes: 0,
        upload: None,
        sent: None,
    };
    let Some(store_dir) = cfg.backup_uri.as_deref() else {
        return Ok(Copy::Done(taken));
    };
    if !Path::new(&cfg.db_path).exists() {
        return Ok(Copy::Done(taken));
    }
    let Some(admission) = cadence::admit(cfg, request, until).await? else {
        taken.skipped = true;
        return Ok(Copy::Done(taken));
    };
    let dir = cfg.local_backup_dir();
    std::fs::create_dir_all(&dir).map_err(|e| {
        BarcaError::Other(format!(
            "failed to create the backup directory {}: {e}",
            dir.display()
        ))
    })?;
    clear_leftovers(&dir);
    let newest = local_names(&dir).into_iter().next();
    let (copied, changes) = local::copy(cfg, &dir, newest.as_deref(), run_id, until).await?;
    let name = match copied {
        Some((name, size)) => {
            taken.name = Some(name.clone());
            taken.size_bytes = size;
            prune_local(&dir);
            name
        }
        None => match newest {
            Some(name) if unsent_path(&dir, &name).exists() || request == Request::Deferred => name,
            _ => return Ok(Copy::Done(taken)),
        },
    };
    Ok(Copy::Unsent(Copied {
        taken,
        name,
        dir,
        store_dir: store_dir.to_string(),
        changes,
        limits: match request {
            Request::Final | Request::Deferred => delta::Limits::LAST,
            Request::Routine | Request::Early => delta::Limits::ROUTINE,
        },
        _admission: admission,
    }))
}

/// Remove what a backup that was killed left staged in `dir`: the directory its copy was
/// written in (marked by the database module, as large as the database), its changed pages and their sidecar
/// (`.backup-<pid>.*.tmp`), a sidecar on its way to its name (`.<name>.json.tmp`). The caller
/// holds the database's backup admission, and every backup stages under it, so nothing here
/// belongs to a backup still running. Nothing removed them before: each kill of a backup at
/// its copy left one more copy of the database on disk.
fn clear_leftovers(dir: &Path) {
    barca_db::db::clear_backup_staging(dir);
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let is_dir = entry.file_type().is_ok_and(|t| t.is_dir());
        if !is_dir
            && name.starts_with('.')
            && name != ".last-attempt.tmp"
            && (name.ends_with(".tmp") || name.ends_with(".tmp-wal") || name.ends_with(".tmp-shm"))
            && owned_local_file(&Path::new("backups").join(name))
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// The newest local backup older than `name` that the store has confirmed: the base its
/// changed pages are taken against. A copy still marked unsent is not in the store (its
/// upload failed, or was stopped), and changed pages against it could not be applied; taking
/// it as the base made the next backup a whole copy again, so a database whose whole copy
/// did not upload within one checkpoint's time never got a base at all (#1192).
fn confirmed_base(dir: &Path, name: &str) -> Option<String> {
    local_names(dir)
        .into_iter()
        .skip_while(|n| n != name)
        .skip(1)
        .find(|n| !unsent_path(dir, n).exists())
}

impl Copied {
    /// Upload the copy to the store, as the pages that changed since the newest backup the
    /// store confirmed when that is smaller, and prune the store. `Err` is `until` stopping
    /// the comparison of the pages ([`BarcaError::Cancelled`]); a failed upload is
    /// [`Taken::upload`].
    pub async fn upload(
        self,
        python: &Path,
        cfg: &ResolvedConfig,
        until: Until<'_>,
    ) -> Result<Taken, BarcaError> {
        let Copied {
            mut taken,
            name,
            dir,
            store_dir,
            limits,
            changes,
            _admission,
        } = self;
        let uploading = std::time::Instant::now();
        let pages = match confirmed_base(&dir, &name) {
            Some(base) => stage_delta(&dir, &name, &base, limits, changes.as_ref(), until).await?,
            None => None,
        };
        let delta_seconds = uploading.elapsed().as_secs_f64();
        let sent = upload(python, cfg, &dir, &name, pages.as_ref(), &store_dir, until).await;
        if let Some(pages) = &pages {
            pages.discard();
        }
        taken.upload = Some(sent.map(|(at, sent)| {
            taken.sent = Some(sent);
            at
        }));
        if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
            let bytes = std::fs::metadata(dir.join(&name))
                .map(|m| m.len())
                .unwrap_or(0);
            barca_model::errln!(
                "[timing] metadata backup upload: {bytes}-byte copy, {} bytes sent{} in {:.3} ms \
                 ({:.3} ms comparing pages; confirmed={})",
                taken.sent.as_ref().map_or(0, |s| s.bytes),
                if taken.sent.as_ref().is_some_and(|s| s.base.is_some()) {
                    " as changed pages"
                } else {
                    ""
                },
                uploading.elapsed().as_secs_f64() * 1000.0,
                delta_seconds * 1000.0,
                matches!(taken.upload, Some(Ok(_)))
            );
        }
        Ok(taken)
    }
}

/// The changed pages of local backup `name` against local backup `base`, staged beside them
/// with the sidecar the store gets for them ([`delta`]). `None` when a whole copy is due: no
/// sidecar for either, a different page size, too many changed pages, or a chain that is long
/// enough. A failure to stage them is not an error: the whole copy is uploaded instead.
async fn stage_delta(
    dir: &Path,
    name: &str,
    base: &str,
    limits: delta::Limits,
    changes: Option<&local::Changes>,
    until: Until<'_>,
) -> Result<Option<StagedPages>, BarcaError> {
    let (Some(mine), Some(theirs)) = (
        read_sidecar(&sidecar_path(dir, name)),
        read_sidecar(&sidecar_path(dir, base)),
    ) else {
        return Ok(None);
    };
    if theirs
        .delta
        .as_ref()
        .is_some_and(|d| d.depth >= limits.depth)
    {
        return Ok(None);
    }
    let staged = StagedPages {
        pages: dir.join(format!(".backup-{}.pages.tmp", std::process::id())),
        sidecar: dir.join(format!(".backup-{}.pages-json.tmp", std::process::id())),
    };
    let written = if let Some(changes) = changes.filter(|c| c.base == base) {
        delta::from_changed(
            &dir.join(name),
            &staged.pages,
            &changes.pages,
            limits.percent,
            until,
        )
    } else {
        let Ok(Some(mut differ)) = delta::Differ::open(
            &dir.join(base),
            &dir.join(name),
            &staged.pages,
            limits.percent,
        ) else {
            staged.discard();
            return Ok(None);
        };
        loop {
            if let Err(e) = until.check() {
                drop(differ);
                staged.discard();
                return Err(e);
            }
            match differ.step(1024) {
                Ok(false) => tokio::task::yield_now().await,
                Ok(true) => break,
                Err(_) => {
                    drop(differ);
                    staged.discard();
                    return Ok(None);
                }
            }
        }
        differ.finish()
    };
    let Ok(Some(written)) = written else {
        until.check()?;
        staged.discard();
        return Ok(None);
    };
    if limits.full_needed(theirs.delta.as_ref(), written.bytes, written.size_bytes) {
        staged.discard();
        return Ok(None);
    }
    let sidecar = Sidecar {
        delta: Some(Delta {
            base: base.to_string(),
            base_digest: theirs.digest.clone(),
            page_size: written.page_size,
            pages: written.pages,
            size_bytes: written.size_bytes,
            depth: theirs.delta.as_ref().map_or(0, |d| d.depth) + 1,
            chain_bytes: theirs.delta.as_ref().map_or(0, |d| d.chain_bytes) + written.bytes,
        }),
        ..mine
    };
    let written = serde_json::to_vec(&sidecar)
        .ok()
        .and_then(|json| std::fs::write(&staged.sidecar, json).ok());
    if written.is_none() {
        staged.discard();
        return Ok(None);
    }
    Ok(Some(staged))
}

/// A backup's changed pages and their sidecar, staged in the local backup directory for one
/// upload, then removed.
struct StagedPages {
    pages: PathBuf,
    sidecar: PathBuf,
}

impl StagedPages {
    fn discard(&self) {
        let _ = std::fs::remove_file(&self.pages);
        let _ = std::fs::remove_file(&self.sidecar);
    }
}

/// Give the staged copy its name and its sidecar. Returns the name and the size.
async fn write_local(
    dir: &Path,
    db_path: &str,
    staged: &Path,
    digest: String,
    run_id: Option<&str>,
) -> Result<(String, u64), BarcaError> {
    let failed = |what: &str, e: &dyn std::fmt::Display| {
        BarcaError::Other(format!("failed to {what} in {}: {e}", dir.display()))
    };
    let (rows, db_format) = count_rows(staged).await?;
    let name = name_at(chrono::Utc::now(), db_path, &digest);
    let writer = Writer::of(db_path);
    let sidecar = Sidecar {
        run_id: run_id.map(str::to_string),
        rows,
        digest,
        barca_version: env!("CARGO_PKG_VERSION").to_string(),
        db_format,
        host: Some(writer.host),
        project: Some(writer.project),
        delta: None,
    };
    let json = serde_json::to_vec(&sidecar).map_err(|e| failed("write a backup sidecar", &e))?;
    let size = std::fs::metadata(staged)
        .map_err(|e| failed("read the backup copy", &e))?
        .len();
    // The marker first and the sidecar last: a copy is listed with its sidecar only once it is
    // whole, and an interrupted backup is uploaded by the next one.
    std::fs::write(unsent_path(dir, &name), b"").map_err(|e| failed("mark a backup", &e))?;
    std::fs::rename(staged, dir.join(&name)).map_err(|e| failed("name a backup", &e))?;
    let side_tmp = dir.join(format!(".{}.json.tmp", stem(&name)));
    std::fs::write(&side_tmp, json).map_err(|e| failed("write a backup sidecar", &e))?;
    std::fs::rename(&side_tmp, sidecar_path(dir, &name))
        .map_err(|e| failed("write a backup sidecar", &e))?;
    Ok((name, size))
}

/// Run and materialization rows in the database at `path`, and its metadata format. Opens a
/// copy no other process knows about, so it takes no lock.
async fn count_rows(path: &Path) -> Result<(u64, i64), BarcaError> {
    let failed = |e: libsql::Error| BarcaError::Db(format!("failed to read the backup copy: {e}"));
    let db = libsql::Builder::new_local(path)
        .build()
        .await
        .map_err(failed)?;
    let conn = db.connect().map_err(failed)?;
    let format = barca_db::db::schema::ddl::read_version(&conn).await?;
    let mut rows = conn
        .query(
            "SELECT (SELECT COUNT(*) FROM runs) + (SELECT COUNT(*) FROM materializations)",
            (),
        )
        .await
        .map_err(failed)?;
    let count = match rows.next().await.map_err(failed)? {
        Some(row) => row.get::<i64>(0).map_err(failed)?,
        None => 0,
    };
    Ok((count.max(0) as u64, format))
}

/// Keep the [`BACKUPS_KEPT`] newest local backups, and the newest one the store has
/// confirmed when it is older than those: it is the base of the next backup's changed pages
/// ([`confirmed_base`]), and copies whose upload failed must not push it out.
fn prune_local(dir: &Path) {
    let names = local_names(dir);
    let base = names.iter().find(|n| !unsent_path(dir, n).exists());
    for old in names.iter().skip(BACKUPS_KEPT) {
        if Some(old) == base {
            continue;
        }
        let _ = std::fs::remove_file(dir.join(old));
        let _ = std::fs::remove_file(sidecar_path(dir, old));
        let _ = std::fs::remove_file(unsent_path(dir, old));
    }
}

/// Upload the local backup `name` to `store_dir` and prune the store. `Ok` is where it went
/// (credentials redacted); `Err` says why it did not.
async fn upload(
    python: &Path,
    cfg: &ResolvedConfig,
    dir: &Path,
    name: &str,
    pages: Option<&StagedPages>,
    store_dir: &str,
    until: Until<'_>,
) -> Result<(String, Sent), String> {
    let display = crate::transfer::diagnostic_uri(store_dir);
    // A store that is a plain directory (a network share) must be there: a share that is not
    // mounted leaves an empty mount point, and writing into it would put the backup on this
    // disk, where nobody looks for it.
    if let Some(root) = store_root_dir(cfg, store_dir)
        && !root.is_dir()
    {
        return Err(format!(
            "backup to {display} failed: the store directory {} is not there; nothing was written",
            root.display()
        ));
    }
    let versioned = read_sidecar(&sidecar_path(dir, name)).filter(|side| side.digest.contains(':'));
    let mut send_pages = pages;
    let done = loop {
        if send_pages.is_none()
            && let Some(side) = &versioned
        {
            checksum::matches_until(&dir.join(name), &side.digest, until)?;
        }
        let mut cmd = state_helper(python, cfg);
        cmd.arg("backup")
            .arg(dir.join(name))
            .arg(sidecar_path(dir, name))
            .arg(store_dir)
            .arg(BACKUPS_KEPT.to_string());
        if let Some(pages) = send_pages {
            cmd.arg(&pages.pages).arg(&pages.sidecar);
        }
        let out = helper(cmd, until)
            .await
            .map_err(|e| format!("backup to {display} failed: {e}"))?;
        let done = serde_json::from_slice::<Uploaded>(&out).ok();
        if done.as_ref().is_some_and(|d| d.form == "needs_full") {
            if send_pages.is_none() {
                return Err("backup helper requested a whole copy twice".into());
            }
            send_pages = None;
            continue;
        }
        break done;
    };
    let as_pages = done.as_ref().is_some_and(|d| d.form == "pages");
    let sent = Sent {
        bytes: done.as_ref().map_or(0, |d| d.bytes),
        base: None,
    };
    let sent = match pages {
        Some(pages) if as_pages => {
            // The store holds this backup as changed pages: its local sidecar says so, so the
            // next backup knows how long the chain is.
            let side_tmp = dir.join(format!(".{}.json.tmp", stem(name)));
            let base = read_sidecar(&pages.sidecar)
                .and_then(|s| s.delta)
                .map(|d| d.base);
            if std::fs::copy(&pages.sidecar, &side_tmp).is_ok() {
                let _ = std::fs::rename(&side_tmp, sidecar_path(dir, name));
            }
            Sent { base, ..sent }
        }
        _ => sent,
    };
    // Backups another writer took after this one's previous backup: two machines on one store.
    if let Some(done) = &done
        && let Some(newest) = done.others.first()
    {
        let here = Writer::of(&cfg.db_path);
        warn_interleaved(
            &display,
            &here.describe(&newest.host, newest.project.as_deref()),
            &newest.name,
        );
    }
    // Confirmed: no copy here is waiting for the store any more.
    for old in local_names(dir) {
        let _ = std::fs::remove_file(unsent_path(dir, &old));
    }
    let object = if as_pages {
        format!("{}.pages", stem(name))
    } else {
        name.to_string()
    };
    Ok((format!("{}/{object}", display.trim_end_matches('/')), sent))
}

/// What `barca._state backup` reports.
#[derive(Debug, Deserialize)]
struct Uploaded {
    /// `db`, `pages`, or `needs_full` before a versioned whole-copy retry.
    #[serde(default)]
    form: String,
    /// Bytes of the database file it uploaded.
    #[serde(default)]
    bytes: u64,
    /// Backups another writer took after this writer's previous one, newest first.
    #[serde(default)]
    others: Vec<OtherBackup>,
}

#[derive(Debug, Deserialize)]
struct OtherBackup {
    name: String,
    host: String,
    project: Option<String>,
}

/// For a store that is a plain directory, its root (`[remote] uri`): the backup prefix less
/// `/{env}/state/backups`. `None` for an object store.
fn store_root_dir(cfg: &ResolvedConfig, store_dir: &str) -> Option<PathBuf> {
    let local = crate::transfer::local_path(store_dir)?;
    let suffix = Path::new(&cfg.env).join("state").join("backups");
    let mut root = local.to_path_buf();
    if root.ends_with(&suffix) {
        for _ in 0..3 {
            root.pop();
        }
    }
    Some(root)
}

/// The metadata database was replaced: the sizes the cache size limit recorded on its last full
/// walk of `.barca/` no longer describe the files on disk, so it walks again next time. The
/// project is the current directory (the CLI and `serve` run from the project root).
fn forget_gc_survey() {
    if let Ok(root) = std::env::current_dir() {
        barca_model::layout::forget_gc_survey(&root.join(".barca"));
    }
}

/// `python -m barca._state`, with the resolved storage options (the one place it is launched).
pub(crate) fn state_helper(python: &Path, cfg: &ResolvedConfig) -> tokio::process::Command {
    barca_proc::helper_proc::python_module(
        python,
        "barca._state",
        cfg.storage_options_json.as_deref(),
    )
}

/// Run a `barca._state` helper to its end. `Err` is its own error line (or why it did not run).
async fn helper(cmd: tokio::process::Command, until: Until<'_>) -> Result<Vec<u8>, String> {
    let out = run_to_output(cmd, until.cancel, until.remaining())
        .await
        .map_err(|e| match e {
            OutputFailed::Cancelled => "stopped".to_string(),
            OutputFailed::TimedOut(limit) => {
                format!("it did not finish within {}s", limit.as_secs())
            }
            OutputFailed::Spawn(e) => format!("failed to start the state helper: {e}"),
        })?;
    if !out.status.success() {
        return Err(barca_proc::helper_proc::helper_cause(&out.stderr));
    }
    Ok(out.stdout)
}

// ─── Listing ─────────────────────────────────────────────────────────────────

/// One backup, as `barca state backups` lists it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackupEntry {
    /// 1 for the newest; what `barca state restore --from N` takes.
    pub index: usize,
    /// `2026-10-14T18-02-11.123Z-1a2b3c4d.db` (`2026-10-14T18-02-11Z.db` from 0.26.0).
    pub name: String,
    /// `local`, `store` or `both`.
    #[serde(rename = "where")]
    pub location: String,
    pub size_bytes: u64,
    pub run_id: Option<String>,
    pub rows: Option<u64>,
    /// SHA-256 of the copy, from its sidecar.
    pub digest: Option<String>,
    /// With a copy in both places: whether the two agree (same size and digest). `null` when
    /// there is only one.
    pub agree: Option<bool>,
    pub barca_version: Option<String>,
    pub db_format: Option<i64>,
    /// The host that took it, from its sidecar (`null` for a backup from before 0.29).
    pub host: Option<String>,
    /// The project directory that took it, absolute (`null` before 0.29).
    pub project: Option<String>,
    /// Whether this host and project directory took it (`null` when the sidecar does not say).
    pub mine: Option<bool>,
    /// The backup whose database the store's copy is changed pages of (`<name>.pages` in the
    /// store); `null` when the store holds a whole copy, or none. Additive in 0.52.
    #[serde(default)]
    pub base: Option<String>,
}

/// The newest backup another writer took after this writer's newest one, when there is one
/// (and this writer has one: a machine with none of its own may be taking over from another).
pub fn interleaved(backups: &[BackupEntry]) -> Option<&BackupEntry> {
    let own = backups.iter().position(|b| b.mine == Some(true))?;
    backups[..own]
        .iter()
        .find(|b| b.mine == Some(false) && b.host.is_some())
}

/// What `barca state backups` prints.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Backups {
    /// Newest first.
    pub backups: Vec<BackupEntry>,
    /// This environment's local backup directory.
    pub local_dir: String,
    /// The store's backup prefix (credentials redacted), or `null` without a store.
    pub store: Option<String>,
    /// Why the store could not be listed; the list then holds the local copies only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct StoreListing {
    backups: Vec<StoreBackup>,
}

#[derive(Debug, Deserialize)]
struct StoreBackup {
    name: String,
    size_bytes: u64,
    sidecar: Option<Sidecar>,
    /// Stored as changed pages (`<name>.pages`), not a whole copy.
    #[serde(default)]
    delta: bool,
}

/// One backup, wherever its copies are.
struct Found {
    local: Option<(u64, Option<Sidecar>)>,
    store: Option<Stored>,
}

/// A backup's copy in the store.
struct Stored {
    /// Size of the object: the whole database, or its changed pages.
    size: u64,
    sidecar: Option<Sidecar>,
    /// How it was stored, when it is changed pages: from its sidecar. A `.pages` object whose
    /// sidecar is missing or says nothing of a base is `Err`, and cannot be restored.
    delta: Option<Result<Delta, ()>>,
}

impl Stored {
    /// The size of the database it stands for.
    fn db_size(&self) -> u64 {
        match &self.delta {
            Some(Ok(d)) => d.size_bytes,
            _ => self.size,
        }
    }
}

/// Every backup of this environment, local and in the store, merged and newest first. A store
/// that cannot be listed is [`Backups::store_error`], not an error.
pub async fn list(python: &Path, cfg: &ResolvedConfig) -> Result<Backups, BarcaError> {
    let (found, store_error) = find(python, cfg).await;
    Ok(entries(cfg, &found, store_error))
}

async fn find(python: &Path, cfg: &ResolvedConfig) -> (BTreeMap<String, Found>, Option<String>) {
    let dir = cfg.local_backup_dir();
    let mut found: BTreeMap<String, Found> = BTreeMap::new();
    for name in local_names(&dir) {
        let Ok(meta) = std::fs::metadata(dir.join(&name)) else {
            continue;
        };
        found.insert(
            name.clone(),
            Found {
                local: Some((meta.len(), read_sidecar(&sidecar_path(&dir, &name)))),
                store: None,
            },
        );
    }
    let mut store_error = None;
    if let Some(store_dir) = cfg.backup_uri.as_deref() {
        match list_store(python, cfg, store_dir).await {
            Ok(listed) => {
                for b in listed
                    .backups
                    .into_iter()
                    .filter(|b| is_backup_name(&b.name))
                {
                    found
                        .entry(b.name)
                        .or_insert(Found {
                            local: None,
                            store: None,
                        })
                        .store = Some(Stored {
                        size: b.size_bytes,
                        delta: b
                            .delta
                            .then(|| b.sidecar.as_ref().and_then(|s| s.delta.clone()).ok_or(())),
                        sidecar: b.sidecar,
                    });
                }
            }
            Err(why) => store_error = Some(why),
        }
    }
    (found, store_error)
}

async fn list_store(
    python: &Path,
    cfg: &ResolvedConfig,
    store_dir: &str,
) -> Result<StoreListing, String> {
    let mut cmd = state_helper(python, cfg);
    cmd.arg("list").arg(store_dir);
    let limit = std::time::Duration::from_secs(cfg.transfer_timeout_secs.min(60));
    let display = crate::transfer::diagnostic_uri(store_dir);
    let out = helper(
        cmd,
        Until {
            cancel: None,
            deadline: Some(std::time::Instant::now() + limit),
        },
    )
    .await
    .map_err(|e| format!("could not list {display}: {e}"))?;
    serde_json::from_slice(&out).map_err(|e| format!("could not list {display}: {e}"))
}

fn entries(
    cfg: &ResolvedConfig,
    found: &BTreeMap<String, Found>,
    store_error: Option<String>,
) -> Backups {
    let here = Writer::of(&cfg.db_path);
    let mut newest_first: Vec<(&String, &Found)> = found.iter().collect();
    newest_first.sort_unstable_by_key(|(name, _)| std::cmp::Reverse(order_key(name)));
    let backups = newest_first
        .into_iter()
        .enumerate()
        .map(|(i, (name, f))| {
            let sidecar = f
                .local
                .as_ref()
                .and_then(|(_, s)| s.clone())
                .or_else(|| f.store.as_ref().and_then(|s| s.sidecar.clone()));
            let agree = match (&f.local, &f.store) {
                (Some((ls, lside)), Some(stored)) => Some(
                    *ls == stored.db_size()
                        && match (lside, &stored.sidecar) {
                            (Some(l), Some(s)) => l.digest == s.digest,
                            _ => true,
                        },
                ),
                _ => None,
            };
            BackupEntry {
                index: i + 1,
                name: name.clone(),
                location: match (&f.local, &f.store) {
                    (Some(_), Some(_)) => "both",
                    (Some(_), None) => "local",
                    _ => "store",
                }
                .to_string(),
                size_bytes: f
                    .local
                    .as_ref()
                    .map(|(s, _)| *s)
                    .or_else(|| f.store.as_ref().map(Stored::db_size))
                    .unwrap_or(0),
                run_id: sidecar.as_ref().and_then(|s| s.run_id.clone()),
                rows: sidecar.as_ref().map(|s| s.rows),
                digest: sidecar.as_ref().map(|s| s.digest.clone()),
                agree,
                barca_version: sidecar.as_ref().map(|s| s.barca_version.clone()),
                db_format: sidecar.as_ref().map(|s| s.db_format),
                host: sidecar.as_ref().and_then(|s| s.host.clone()),
                project: sidecar.as_ref().and_then(|s| s.project.clone()),
                mine: sidecar
                    .as_ref()
                    .and_then(|s| here.is(s.host.as_deref(), s.project.as_deref())),
                base: f
                    .store
                    .as_ref()
                    .and_then(|s| s.delta.as_ref())
                    .and_then(|d| d.as_ref().ok())
                    .map(|d| d.base.clone()),
            }
        })
        .collect();
    Backups {
        backups,
        local_dir: cfg.local_backup_dir().to_string_lossy().into_owned(),
        store: cfg
            .backup_uri
            .as_deref()
            .map(crate::transfer::diagnostic_uri),
        store_error,
    }
}

// ─── Restore ─────────────────────────────────────────────────────────────────

/// What `barca state restore` did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Restored {
    /// The backup put in place.
    pub restored: String,
    /// `local` or `store`: which copy was used; `file` for `--from <path>`.
    pub from: String,
    /// That copy's path or store location (credentials redacted).
    pub source: String,
    /// The database it replaced, now at `<db>.pre-restore`; `null` when there was none.
    pub pre_restore: Option<String>,
    pub rows: Option<u64>,
    pub run_id: Option<String>,
    /// The host that took the backup (`null` for `--from <path>` or a backup from before 0.29).
    pub host: Option<String>,
    /// The project directory that took it (`null` likewise).
    pub project: Option<String>,
}

/// Put a backup in place of the local database, only when asked. `from` is a path to a
/// database file (one [`reset`] moved aside, say), an index into the listing (1 = newest) or a
/// backup name (`.db` optional); `None` is the newest.
///
/// The chosen copy is staged next to the database and validated
/// ([`barca_db::state_validate`]: whole file, integrity, barca's tables, a format this version
/// can use) before anything is touched. The local copy is tried first when there is one, then
/// the store's. Then, under the database's lock, the current database (its log folded in) moves
/// to `<db>.pre-restore`, replacing an older one, and the copy takes its place.
///
/// Refused while `barca serve` holds this environment ([`ServeLock`]), as an infra error.
/// No backup at all, an unknown `from`, and a copy that is not valid are usage errors.
pub async fn restore(
    python: &Path,
    cfg: &ResolvedConfig,
    from: Option<&str>,
) -> Result<Restored, BarcaError> {
    if let Some(holder) = ServeLock::holder(cfg) {
        return Err(BarcaError::Other(format!(
            "cannot restore while barca serve is using this environment ({holder}). Nothing was \
             changed.\nStop the server, run barca state restore again, then start the server."
        )));
    }
    if let Some(sel) = from
        && Path::new(sel).is_file()
    {
        return restore_file(cfg, Path::new(sel)).await;
    }
    let (found, store_error) = find(python, cfg).await;
    let listing = entries(cfg, &found, store_error.clone());
    if listing.backups.is_empty() {
        let mut msg = format!(
            "no backup to restore: there is none in {}",
            listing.local_dir
        );
        match (&listing.store, &store_error) {
            (Some(store), Some(why)) => {
                return Err(BarcaError::Other(format!(
                    "{msg}, and the store {store} could not be listed: {why}"
                )));
            }
            (Some(store), None) => msg.push_str(&format!(" or {store}")),
            (None, _) => msg.push_str(
                " and no store is configured ([remote] uri). Backups are taken only with a \
                 store (barca docs remote)",
            ),
        }
        return Err(BarcaError::Usage(msg));
    }
    let index = match from {
        None => newest_mine(cfg, &listing.backups),
        Some(sel) => select(&listing.backups, sel)?,
    };
    let chosen = &listing.backups[index];
    let copies = &found[&chosen.name];
    let dir = cfg.local_backup_dir();
    let staged = PathBuf::from(format!("{}.restore-{}", cfg.db_path, std::process::id()));
    let mut refusals = Vec::new();
    for (place, here) in [
        ("local", copies.local.is_some()),
        ("store", copies.store.is_some()),
    ] {
        if !here {
            continue;
        }
        let source = match place {
            "local" => dir.join(&chosen.name).to_string_lossy().into_owned(),
            _ => crate::transfer::diagnostic_uri(&format!(
                "{}/{}",
                cfg.backup_uri
                    .as_deref()
                    .unwrap_or_default()
                    .trim_end_matches('/'),
                chosen.name
            )),
        };
        let staged_ok = match place {
            "local" => std::fs::copy(dir.join(&chosen.name), &staged)
                .map(drop)
                .map_err(|e| format!("could not copy {source}: {e}")),
            _ if copies.store.as_ref().is_some_and(|s| s.delta.is_some()) => {
                stage_chain(python, cfg, &found, &chosen.name, &staged).await
            }
            _ => fetch(python, cfg, &chosen.name, &staged).await,
        };
        if let Err(why) = staged_ok {
            refusals.push(format!("{place}: {why}"));
            discard(&staged);
            continue;
        }
        let sidecar = match place {
            "local" => copies
                .local
                .as_ref()
                .and_then(|(_, sidecar)| sidecar.as_ref()),
            _ => copies
                .store
                .as_ref()
                .and_then(|stored| stored.sidecar.as_ref()),
        };
        // Old whole-copy sidecars did not enforce their digest on restore. Versioned roots
        // always require an independent pass, even when SQLite considers the file valid.
        let chain_verified = place == "store"
            && copies
                .store
                .as_ref()
                .is_some_and(|stored| stored.delta.is_some());
        if !chain_verified
            && let Some(sidecar) = sidecar.filter(|sidecar| sidecar.digest.contains(':'))
            && let Err(why) = checksum::matches(&staged, &sidecar.digest)
        {
            refusals.push(format!("{place}: {why}"));
            discard(&staged);
            continue;
        }
        match validate(&staged).await {
            Ok(()) => {
                let pre_restore = swap(&cfg.db_path, &staged).await;
                discard(&staged);
                let pre_restore = pre_restore?;
                return Ok(Restored {
                    restored: chosen.name.clone(),
                    from: place.to_string(),
                    source,
                    pre_restore,
                    rows: chosen.rows,
                    run_id: chosen.run_id.clone(),
                    host: chosen.host.clone(),
                    project: chosen.project.clone(),
                });
            }
            Err(Invalid::Machine(e)) => {
                discard(&staged);
                return Err(e);
            }
            Err(Invalid::Copy(invalid)) => {
                discard(&staged);
                if invalid.kind == barca_db::state_validate::InvalidKind::Compatibility {
                    return Err(BarcaError::Usage(format!(
                        "backup {} cannot be restored by this barca: {}. Nothing was changed.",
                        chosen.name, invalid.why
                    )));
                }
                refusals.push(format!("{place} copy: {}", invalid.why));
            }
        }
    }
    let next = listing
        .backups
        .get(index + 1)
        .map(|b| {
            format!(
                " Restore the next newest instead: barca state restore --from {}",
                b.index
            )
        })
        .unwrap_or_default();
    Err(BarcaError::Usage(format!(
        "backup {} is not a database barca can use ({}). Nothing was changed.{next}",
        chosen.name,
        refusals.join("; ")
    )))
}

/// The backup `restore` takes without `--from`: this writer's newest, when it has one, saying
/// so when other writers' backups are newer; otherwise the newest.
fn newest_mine(cfg: &ResolvedConfig, backups: &[BackupEntry]) -> usize {
    let here = Writer::of(&cfg.db_path);
    match backups.iter().position(|b| b.mine == Some(true)) {
        Some(0) | None => {
            if let Some(b) = backups.first()
                && b.mine == Some(false)
                && let Some(host) = &b.host
            {
                barca_model::errln!(
                    "[barca] restoring the newest backup, {}, which {} took (this machine has \
                     none of its own)",
                    b.name,
                    here.describe(host, b.project.as_deref())
                );
            }
            0
        }
        Some(i) => {
            let mut others: Vec<String> = backups[..i]
                .iter()
                .map(|b| match &b.host {
                    Some(host) => here.describe(host, b.project.as_deref()),
                    None => "an older barca".to_string(),
                })
                .collect();
            others.sort();
            others.dedup();
            barca_model::errln!(
                "[barca] restoring this machine's newest backup, {} (#{}); the {} newer {} \
                 taken by {}. barca state restore --from 1 restores the newest",
                backups[i].name,
                backups[i].index,
                i,
                if i == 1 { "one was" } else { "ones were" },
                others.join(", ")
            );
            i
        }
    }
}

/// The index of the backup `sel` names: a 1-based position in the listing, or a name with or
/// without `.db`.
fn select(backups: &[BackupEntry], sel: &str) -> Result<usize, BarcaError> {
    if let Ok(n) = sel.parse::<usize>() {
        if n >= 1 && n <= backups.len() {
            return Ok(n - 1);
        }
        return Err(BarcaError::Usage(format!(
            "--from {n}: there are {} backups (1 is the newest); barca state backups lists them",
            backups.len()
        )));
    }
    let want = if sel.ends_with(".db") {
        sel.to_string()
    } else {
        format!("{sel}.db")
    };
    backups.iter().position(|b| b.name == want).ok_or_else(|| {
        BarcaError::Usage(format!(
            "--from {sel}: no such backup; barca state backups lists them"
        ))
    })
}

/// Rebuild the store's backup `name`, kept as changed pages, at `staged`: from the newest
/// whole copy its chain reaches (a local copy with the digest the chain expects, or the store's
/// whole copy), apply each `.pages` file in order, then check the result against the digest in
/// `name`'s sidecar. `Err` names the broken or missing link; the caller discards `staged`.
async fn stage_chain(
    python: &Path,
    cfg: &ResolvedConfig,
    found: &BTreeMap<String, Found>,
    name: &str,
    staged: &Path,
) -> Result<(), String> {
    let dir = cfg.local_backup_dir();
    let mut deltas: Vec<(String, Delta)> = Vec::new();
    let mut current = name.to_string();
    // The digest `current` must have: the one the delta after it was taken against.
    let mut expected: Option<String> = None;
    let local_base = loop {
        let after = deltas.last().map(|(n, _)| n.clone());
        if deltas.len() > 4 * delta::FULL_EVERY as usize {
            // Twice the longest chain barca writes ([`delta::Limits::LAST`]).
            return Err(format!(
                "the chain of changed pages from {name} is longer than barca writes; it is \
                 damaged"
            ));
        }
        let f = found.get(&current);
        if let (Some(after), Some(want)) = (&after, &expected) {
            let local = f.and_then(|f| f.local.as_ref());
            if local.is_some_and(|(_, side)| side.as_ref().is_some_and(|s| &s.digest == want)) {
                break true;
            }
            let Some(stored) = f.and_then(|f| f.store.as_ref()) else {
                return Err(format!(
                    "{after} is stored as the pages that changed since {current}, which is in \
                     neither the store nor {}",
                    dir.display()
                ));
            };
            if stored.sidecar.as_ref().map(|s| &s.digest) != Some(want) {
                return Err(format!(
                    "{after} is stored as the pages that changed since {current}, but the \
                     store's {current} is not the database they were taken against"
                ));
            }
        }
        let Some(stored) = f.and_then(|f| f.store.as_ref()) else {
            return Err(format!("{current} is not in the store"));
        };
        match &stored.delta {
            None => break false,
            Some(Err(())) => {
                return Err(format!(
                    "the store's {current} is changed pages without a sidecar naming their base"
                ));
            }
            Some(Ok(d)) => {
                expected = Some(d.base_digest.clone());
                deltas.push((current.clone(), d.clone()));
                current = d.base.clone();
            }
        }
    };
    if local_base {
        std::fs::copy(dir.join(&current), staged)
            .map_err(|e| format!("could not copy {}: {e}", dir.join(&current).display()))?;
    } else {
        fetch(python, cfg, &current, staged).await?;
    }
    let pages = PathBuf::from(format!("{}.pages", staged.display()));
    for (link, d) in deltas.iter().rev() {
        let object = format!("{}.pages", stem(link));
        let applied = match fetch(python, cfg, &object, &pages).await {
            Ok(()) => delta::apply(&pages, staged, d)
                .map_err(|e| format!("the store's {object} cannot be applied: {e}")),
            Err(e) => Err(e),
        };
        let _ = std::fs::remove_file(&pages);
        applied?;
    }
    let want = found
        .get(name)
        .and_then(|f| f.store.as_ref())
        .and_then(|s| s.sidecar.as_ref())
        .map(|s| s.digest.clone())
        .unwrap_or_default();
    checksum::matches(staged, &want).map_err(|why| {
        format!(
            "{name} rebuilt from {current} and {} changed-page backups: {why}",
            deltas.len()
        )
    })?;
    Ok(())
}

/// Download the store's `name` (a backup's `.db`, or its `.pages`) to `staged`.
async fn fetch(
    python: &Path,
    cfg: &ResolvedConfig,
    name: &str,
    staged: &Path,
) -> Result<(), String> {
    let store_dir = cfg.backup_uri.as_deref().unwrap_or_default();
    let uri = format!("{}/{name}", store_dir.trim_end_matches('/'));
    let mut cmd = state_helper(python, cfg);
    cmd.arg("fetch").arg(&uri).arg(staged);
    helper(cmd, Until::done()).await.map(drop).map_err(|e| {
        format!(
            "could not download {}: {e}",
            crate::transfer::diagnostic_uri(&uri)
        )
    })
}

enum Invalid {
    Copy(barca_db::state_validate::Invalid),
    Machine(BarcaError),
}

/// Validate the staged copy and fold whatever the migrations wrote into its main file, so it
/// is one self-contained database.
async fn validate(staged: &Path) -> Result<(), Invalid> {
    let path = staged.to_string_lossy();
    let (db, conn) =
        match barca_db::state_validate::open(&path, barca_db::state_validate::Pages::Check)
            .await
            .map_err(Invalid::Machine)?
        {
            Ok(valid) => valid,
            Err(invalid) => return Err(Invalid::Copy(invalid)),
        };
    barca_db::db::checkpoint(&conn)
        .await
        .map_err(Invalid::Machine)?;
    drop(conn);
    drop(db);
    if !barca_db::db::wal_is_clean(&path) {
        return Err(Invalid::Machine(BarcaError::Db(format!(
            "the write-ahead log of {path} is not empty after a checkpoint"
        ))));
    }
    barca_db::db::remove_sidecars(&path).map_err(Invalid::Machine)
}

fn discard(staged: &Path) {
    let _ = std::fs::remove_file(staged);
    let _ = barca_db::db::remove_sidecars(&staged.to_string_lossy());
}

/// Under the database's lock: keep the current database (log folded in when it can be) as
/// `<db>.pre-restore`, then move the staged copy into its place. Returns the pre-restore path, when
/// there was a database to move.
async fn swap(db_path: &str, staged: &Path) -> Result<Option<String>, BarcaError> {
    let io = |what: String, e: std::io::Error| BarcaError::Db(format!("failed to {what}: {e}"));
    let _lock = barca_db::db::lock_db(db_path).await?;
    let mut pre = format!("{db_path}.pre-restore");
    if deferred::references(db_path, Path::new(&pre))? {
        pre = format!("{pre}-{}", barca_db::db::generate_run_id());
    }
    let had = Path::new(db_path).exists();
    if had {
        // A database that cannot be opened is moved aside as it is, with its log beside it.
        let _ = barca_db::db::fold_log(db_path).await;
        for suffix in ["", "-wal", "-shm"] {
            let old = format!("{pre}{suffix}");
            match std::fs::remove_file(&old) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io(format!("remove {old}"), e)),
            }
        }
        deferred::relocating(db_path, Path::new(&pre))?;
        // The database keeps its name until the restored copy takes it in one rename below: a
        // command that reads without the lock never finds no database (it failed with
        // "unable to open" in the moment between two renames). The old file gets its second
        // name by a link; where the filesystem has none it is moved, as before.
        if std::fs::hard_link(db_path, &pre).is_err() {
            std::fs::rename(db_path, &pre)
                .map_err(|e| io(format!("move {db_path} to {pre}"), e))?;
        }
        if !barca_db::db::wal_is_clean(db_path) {
            std::fs::rename(format!("{db_path}-wal"), format!("{pre}-wal"))
                .map_err(|e| io(format!("move {db_path}-wal aside"), e))?;
        }
    }
    barca_db::db::remove_sidecars(db_path)?;
    std::fs::File::open(staged)
        .and_then(|f| f.sync_all())
        .map_err(|e| io(format!("sync {}", staged.display()), e))?;
    std::fs::rename(staged, db_path)
        .map_err(|e| io(format!("move {} to {db_path}", staged.display()), e))?;
    forget_gc_survey();
    if let Some(parent) = Path::new(db_path).parent() {
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        std::fs::File::open(parent).and_then(|d| d.sync_all()).ok();
    }
    Ok(had.then_some(pre))
}

// ─── Reset ───────────────────────────────────────────────────────────────────

/// What `barca state reset` (and the server's `POST /state/reset`) did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export, rename = "ResetResult"))]
pub struct Reset {
    /// The metadata database, now a new empty one.
    pub database: String,
    /// Where the database it replaced was moved: `<db>.reset-<UTC>` in the same directory.
    /// `null` when there was no database.
    pub moved_to: Option<String>,
    /// Every file moved: the database and, when they were there, its `-wal` and `-shm` beside
    /// it as `<moved_to>-wal` and `<moved_to>-shm`.
    pub moved: Vec<String>,
    /// The command that puts the moved database back (`barca state restore --from <moved_to>`,
    /// with `barca serve` stopped). `null` when nothing was moved.
    pub undo: Option<String>,
}

/// Start the metadata database over: under the database's lock, move it and its `-wal` and
/// `-shm` aside to `<db>.reset-<UTC>` in the same directory, and create an empty database in
/// its place. Nothing is deleted, artifacts are left alone, and a database that cannot be
/// opened (corrupt, a format this barca does not read) is moved as it is.
///
/// `admit` is called under the lock, before anything moves, with the runs the database says
/// are running in a process that is alive on this machine; an error from it refuses the reset
/// and nothing changes. The caller decides what counts as in flight (the CLI: any such run;
/// the server: those, and its own pending and running runs).
pub async fn reset<E: From<BarcaError>>(
    cfg: &ResolvedConfig,
    admit: impl FnOnce(&[String]) -> Result<(), E>,
) -> Result<Reset, E> {
    let db_path = cfg.db_path.as_str();
    if let Some(dir) = Path::new(db_path).parent()
        && !dir.as_os_str().is_empty()
    {
        std::fs::create_dir_all(dir)
            .map_err(|e| BarcaError::Db(format!("failed to create {}: {e}", dir.display())))?;
    }
    let _lock = barca_db::db::lock_db(db_path).await?;
    let had = Path::new(db_path).exists();
    let running = if had {
        match barca_db::db::connect_locked(db_path).await {
            Some((_db, conn)) => barca_db::db::runs_alive_here(&conn, db_path).await,
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };
    admit(&running)?;
    let mut moved = Vec::new();
    let mut moved_to = None;
    if had {
        // Fold the log in when it can be, so the moved file is one database on its own; a
        // database that cannot be opened moves with its log beside it.
        let _ = barca_db::db::fold_log(db_path).await;
        let stamp = chrono::Utc::now().format("%Y-%m-%dT%H-%M-%S%.3fZ");
        let aside = format!("{db_path}.reset-{stamp}");
        for suffix in ["", "-wal", "-shm"] {
            if Path::new(&format!("{aside}{suffix}")).exists() {
                return Err(BarcaError::Db(format!(
                    "{aside}{suffix} already exists; retry in a moment. Nothing was changed."
                ))
                .into());
            }
        }
        deferred::relocating(db_path, Path::new(&aside))?;
        for suffix in ["", "-wal", "-shm"] {
            let from = format!("{db_path}{suffix}");
            let to = format!("{aside}{suffix}");
            match std::fs::rename(&from, &to) {
                Ok(()) => moved.push(to),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && !suffix.is_empty() => {}
                Err(e) => {
                    return Err(
                        BarcaError::Db(format!("failed to move {from} to {to}: {e}")).into(),
                    );
                }
            }
        }
        moved_to = Some(aside);
    }
    barca_db::db::init_locked(db_path).await?;
    forget_gc_survey();
    if let Some(parent) = Path::new(db_path).parent() {
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        std::fs::File::open(parent).and_then(|d| d.sync_all()).ok();
    }
    let undo = moved_to.as_ref().map(|aside| {
        let mut cmd = format!(
            "barca state restore --from {}",
            crate::text::shell_quote(aside)
        );
        if cfg.env != barca_model::config::DEFAULT_ENV {
            cmd.push_str(&format!(" --env {}", crate::text::shell_quote(&cfg.env)));
        }
        cmd
    });
    Ok(Reset {
        database: db_path.to_string(),
        moved_to,
        moved,
        undo,
    })
}

/// [`restore`] from a database file named by its path (as [`reset`] leaves one), with its
/// `-wal` beside it when there is one.
async fn restore_file(cfg: &ResolvedConfig, file: &Path) -> Result<Restored, BarcaError> {
    let source = std::fs::canonicalize(file)
        .unwrap_or_else(|_| file.to_path_buf())
        .to_string_lossy()
        .into_owned();
    if Path::new(&source) == Path::new(&cfg.db_path)
        || std::fs::canonicalize(&cfg.db_path).is_ok_and(|db| db == Path::new(&source))
    {
        return Err(BarcaError::Usage(format!(
            "--from {}: that is the current database. Nothing was changed.",
            file.display()
        )));
    }
    if let Some(parent) = Path::new(&cfg.db_path)
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent).map_err(|error| {
            BarcaError::Other(format!(
                "could not create metadata directory {}: {error}. Nothing was changed.",
                parent.display()
            ))
        })?;
    }
    let staged = PathBuf::from(format!("{}.restore-{}", cfg.db_path, std::process::id()));
    let staged_str = staged.to_string_lossy().into_owned();
    let copied = std::fs::copy(file, &staged).map(drop).and_then(|()| {
        let wal = format!("{source}-wal");
        if !barca_db::db::wal_is_clean(&source) {
            std::fs::copy(&wal, format!("{staged_str}-wal")).map(drop)?;
        }
        Ok(())
    });
    if let Err(e) = copied {
        discard(&staged);
        return Err(BarcaError::Other(format!(
            "could not copy {source}: {e}. Nothing was changed."
        )));
    }
    match validate(&staged).await {
        Ok(()) => {
            let pre_restore = swap(&cfg.db_path, &staged).await;
            discard(&staged);
            Ok(Restored {
                restored: file
                    .file_name()
                    .map_or_else(|| source.clone(), |n| n.to_string_lossy().into_owned()),
                from: "file".to_string(),
                source,
                pre_restore: pre_restore?,
                rows: None,
                run_id: None,
                host: None,
                project: None,
            })
        }
        Err(Invalid::Machine(e)) => {
            discard(&staged);
            Err(e)
        }
        Err(Invalid::Copy(invalid)) => {
            discard(&staged);
            Err(BarcaError::Usage(format!(
                "{} is not a database barca can use: {}. Nothing was changed.",
                file.display(),
                invalid.why
            )))
        }
    }
}

// ─── barca serve's hold on an environment ────────────────────────────────────

/// Held by `barca serve` for its lifetime: an exclusive lock on `serve.lock` beside the
/// database, which says who holds it. The lock goes with the process, however it ends. It lets
/// `barca state restore` refuse to replace the database under a server, and it decides which
/// server the recorded run queue belongs to: a writing server that holds it, and nobody once
/// that server has exited.
pub struct ServeLock {
    _file: std::fs::File,
}

/// Why [`ServeLock::acquire`] did not take the lock.
#[derive(Debug)]
pub enum NotLocked {
    /// Another server holds it: what that server wrote in the file (`barca serve` when it
    /// cannot be read).
    Held(String),
    /// The file could not be created, opened, locked or written, for the reason given. Whether
    /// another server is running on this environment is then unknown.
    Unavailable(String),
}

impl ServeLock {
    /// `serve.lock`, beside the metadata database.
    pub fn path(cfg: &ResolvedConfig) -> PathBuf {
        Path::new(&cfg.db_path)
            .parent()
            .map_or_else(|| PathBuf::from("serve.lock"), |d| d.join("serve.lock"))
    }

    /// Take the lock, naming this server (`what`, e.g. its address). Serving goes on when it
    /// cannot be taken; [`NotLocked`] says whether a server holds it.
    pub fn acquire(cfg: &ResolvedConfig, what: &str) -> Result<Self, NotLocked> {
        use std::io::{Seek, Write};
        let unavailable = |e: std::io::Error| NotLocked::Unavailable(e.to_string());
        let path = Self::path(cfg);
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(unavailable)?;
        }
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(unavailable)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(NotLocked::Held(Self::named(&path)));
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(unavailable(e)),
        }
        file.set_len(0).map_err(unavailable)?;
        file.rewind().map_err(unavailable)?;
        write!(
            file,
            "barca serve, pid {} on {}, {what}",
            std::process::id(),
            barca_model::process::local_host()
        )
        .map_err(unavailable)?;
        Ok(Self { _file: file })
    }

    /// What the holder wrote in the lock file.
    fn named(path: &Path) -> String {
        std::fs::read_to_string(path)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "barca serve".to_string())
    }

    /// Who holds the lock, when someone does.
    pub fn holder(cfg: &ResolvedConfig) -> Option<String> {
        let path = Self::path(cfg);
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .ok()?;
        match file.try_lock() {
            Ok(()) => None,
            Err(std::fs::TryLockError::WouldBlock) => Some(Self::named(&path)),
            Err(std::fs::TryLockError::Error(_)) => None,
        }
    }
}

#[cfg(test)]
mod tests;
