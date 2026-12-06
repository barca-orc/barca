//! Durable requests for a successful local run's backup on the next pipeline command.
//! Requests contain no credentials. A nonce prevents an older completion from clearing a
//! newer request. File identity and pre-recorded alternate paths survive reset/restore.
use super::{Request, Taken};
use barca_model::{BarcaError, config::ResolvedConfig, process::Until};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Identity {
    device: u64,
    inode: u64,
}
impl Identity {
    fn read(path: &Path) -> std::io::Result<Self> {
        let metadata = fs::metadata(path)?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    fn name(&self) -> String {
        format!(".deferred-db-{:016x}-{:016x}.json", self.device, self.inode)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Pending {
    version: u8,
    identity: Identity,
    paths: Vec<PathBuf>,
    run_id: String,
    nonce: String,
}
fn failed(error: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("deferred metadata backup: {error}"))
}
fn absolute(path: &Path) -> std::io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}
fn directory(db_path: &str) -> PathBuf {
    Path::new(db_path)
        .parent()
        .unwrap_or(Path::new("."))
        .join("backups")
}

pub(super) fn owned_name(name: &str) -> bool {
    let Some(stem) = name
        .strip_prefix(".deferred-db-")
        .and_then(|s| s.strip_suffix(".json"))
    else {
        return false;
    };
    let Some((device, inode)) = stem.split_once('-') else {
        return false;
    };
    [device, inode]
        .iter()
        .all(|part| part.len() == 16 && part.bytes().all(|b| b.is_ascii_hexdigit()))
}
pub(super) fn staging_name(name: &str) -> bool {
    name.strip_prefix(".deferred-request-")
        .and_then(|s| s.strip_suffix(".pending-write"))
        .is_some_and(|token| token.len() == 6 && token.bytes().all(|b| b.is_ascii_alphanumeric()))
}
fn read(path: &Path) -> Result<Pending, BarcaError> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(failed)?
        .take(65537)
        .read_to_end(&mut bytes)
        .map_err(failed)?;
    if bytes.len() > 65536 {
        return Err(failed("request is too large"));
    }
    let pending: Pending = serde_json::from_slice(&bytes).map_err(failed)?;
    if pending.version != 1
        || pending.paths.is_empty()
        || pending.paths.len() > 2
        || pending.run_id.len() > 256
        || pending.nonce.len() > 256
        || path.file_name().and_then(|n| n.to_str()) != Some(pending.identity.name().as_str())
    {
        return Err(failed("invalid request identity or version"));
    }
    Ok(pending)
}
// Caller holds this environment's DB lock, including when a source was moved aside.
fn write(dir: &Path, pending: &Pending) -> Result<(), BarcaError> {
    fs::create_dir_all(dir).map_err(failed)?;
    let mut temp = tempfile::Builder::new()
        .prefix(".deferred-request-")
        .suffix(".pending-write")
        .tempfile_in(dir)
        .map_err(failed)?;
    temp.write_all(&serde_json::to_vec(pending).map_err(failed)?)
        .map_err(failed)?;
    temp.as_file().sync_all().map_err(failed)?;
    temp.persist(dir.join(pending.identity.name()))
        .map_err(failed)?;
    File::open(dir)
        .and_then(|file| file.sync_all())
        .map_err(failed)
}
fn jobs(dir: &Path) -> Result<Vec<(PathBuf, Pending)>, BarcaError> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(failed(error)),
    };
    let mut jobs = Vec::new();
    for entry in entries {
        let entry = entry.map_err(failed)?;
        if entry.file_type().map_err(failed)?.is_file()
            && entry.file_name().to_str().is_some_and(staging_name)
        {
            fs::remove_file(entry.path()).map_err(failed)?;
            continue;
        }
        if entry.file_type().map_err(failed)?.is_file()
            && entry.file_name().to_str().is_some_and(owned_name)
        {
            jobs.push((entry.path(), read(&entry.path())?));
        }
    }
    jobs.sort_by(|a, b| a.1.nonce.cmp(&b.1.nonce));
    Ok(jobs)
}

/// Durable before reporting deferral. Repeated requests for one ledger coalesce to its
/// newest run: a snapshot of that ledger contains the earlier runs too.
pub async fn enqueue(cfg: &ResolvedConfig, run_id: &str) -> Result<(), BarcaError> {
    let _lock = barca_db::db::lock_db(&cfg.db_path).await?;
    let path = absolute(Path::new(&cfg.db_path)).map_err(failed)?;
    let pending = Pending {
        version: 1,
        identity: Identity::read(&path).map_err(failed)?,
        paths: vec![path],
        run_id: run_id.to_string(),
        nonce: barca_db::db::generate_run_id(),
    };
    write(&cfg.local_backup_dir(), &pending)
}

/// Record both names before moving a ledger. Either name remains usable if the process
/// dies on either side of the rename. Caller already holds the live database's lock.
pub(super) fn relocating(db_path: &str, destination: &Path) -> Result<(), BarcaError> {
    let source = Path::new(db_path);
    let Ok(identity) = Identity::read(source) else {
        return Ok(());
    };
    let dir = directory(db_path);
    for (_, mut pending) in jobs(&dir)? {
        if pending.identity != identity {
            continue;
        }
        pending
            .paths
            .retain(|path| Identity::read(path).ok().as_ref() == Some(&identity));
        pending.paths.truncate(1);
        let destination = absolute(destination).map_err(failed)?;
        if !pending.paths.contains(&destination) {
            pending.paths.push(destination);
        }
        write(&dir, &pending)?;
    }
    Ok(())
}
/// Preserve an older pre-restore file while a deferred request still references its ledger.
pub(super) fn references(db_path: &str, path: &Path) -> Result<bool, BarcaError> {
    let Ok(identity) = Identity::read(path) else {
        return Ok(false);
    };
    Ok(jobs(&directory(db_path))?
        .iter()
        .any(|(_, pending)| pending.identity == identity))
}

/// Completed attempts and independently failed source requests from one retry pass.
#[derive(Default)]
pub struct Resumed {
    pub completed: Vec<Taken>,
    pub failed: Vec<String>,
}

/// Whether this environment has a durable request, without opening a database.
pub fn has_pending(cfg: &ResolvedConfig) -> bool {
    cfg.backup_uri.is_some()
        && fs::read_dir(cfg.local_backup_dir())
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| entry.file_name().to_str().is_some_and(owned_name))
}

/// Retry before a new local pipeline starts. Failures retain the request. A source moved
/// by reset/restore is still backed up; a replacement at its old path cannot satisfy it.
pub async fn resume(
    python: &Path,
    cfg: &ResolvedConfig,
    until: Until<'_>,
) -> Result<Resumed, BarcaError> {
    if !has_pending(cfg) {
        return Ok(Resumed::default());
    }
    let dir = cfg.local_backup_dir();
    let pending = {
        let _lock = barca_db::db::lock_db(&cfg.db_path).await?;
        jobs(&dir)?
    };
    if pending.is_empty() {
        return Ok(Resumed::default());
    }
    let claim = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(".deferred.lock"))
        .map_err(failed)?;
    match claim.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Ok(Resumed::default()),
        Err(error) => return Err(failed(error)),
    }
    // Re-read after claiming: another retry may have completed between discovery and claim.
    let mut pending = {
        let _lock = barca_db::db::lock_db(&cfg.db_path).await?;
        jobs(&dir)?
    };
    let live = Identity::read(Path::new(&cfg.db_path)).ok();
    pending.sort_by_key(|(_, request)| {
        (
            Some(request.identity.clone()) == live,
            request.nonce.clone(),
        )
    });
    let mut report = Resumed::default();
    for (file, request) in pending {
        match resume_one(python, cfg, &dir, &file, &request, until).await {
            Ok(taken) => report.completed.push(taken),
            Err(BarcaError::Cancelled) => return Err(BarcaError::Cancelled),
            Err(error) => report.failed.push(error.to_string()),
        }
    }
    Ok(report)
}

async fn resume_one(
    python: &Path,
    cfg: &ResolvedConfig,
    dir: &Path,
    file: &Path,
    request: &Pending,
    until: Until<'_>,
) -> Result<Taken, BarcaError> {
    until.check()?;
    let source = request
        .paths
        .iter()
        .find(|path| Identity::read(path).ok().as_ref() == Some(&request.identity))
        .ok_or_else(|| {
            failed(format!(
                "source ledger for {} was moved or removed; request remains at {}",
                request.run_id,
                file.display()
            ))
        })?;
    if Identity::read(source).ok().as_ref() != Some(&request.identity) {
        return Err(failed("source ledger was replaced before its copy"));
    }
    let run_present = barca_db::db::get_run(&source.to_string_lossy(), &request.run_id)
        .await?
        .is_some();
    let mut source_cfg = cfg.clone();
    source_cfg.db_path = source.display().to_string();
    let copied = super::copy_requested(
        &source_cfg,
        run_present.then_some(request.run_id.as_str()),
        Request::Deferred,
        until,
    )
    .await?;
    let super::Copy::Unsent(copied) = copied else {
        return Err(failed("source ledger did not produce a retryable backup"));
    };
    validate_source_copy(source, &request.identity, &copied)?;
    let taken = copied.upload(python, &source_cfg, until).await?;
    if matches!(taken.upload, Some(Ok(_))) {
        super::mark_covered(&source_cfg, &request.run_id);
        acknowledge(cfg, dir, file, &request.nonce).await?;
    }
    Ok(taken)
}

fn validate_source_copy(
    source: &Path,
    expected: &Identity,
    copied: &super::Copied,
) -> Result<(), BarcaError> {
    if Identity::read(source).ok().as_ref() == Some(expected) {
        return Ok(());
    }
    // The source changed while copying. Only remove a copy created by this attempt;
    // an unchanged retry may reference a pre-existing confirmed or unsent backup.
    if copied.taken.name.is_some() {
        for path in [
            super::sidecar_path(&copied.dir, &copied.name),
            super::unsent_path(&copied.dir, &copied.name),
            copied.dir.join(&copied.name),
        ] {
            fs::remove_file(path).map_err(failed)?;
        }
        File::open(&copied.dir)
            .and_then(|file| file.sync_all())
            .map_err(failed)?;
    }
    Err(failed(
        "source ledger was replaced during its copy; request remains pending",
    ))
}

async fn acknowledge(
    cfg: &ResolvedConfig,
    dir: &Path,
    file: &Path,
    nonce: &str,
) -> Result<bool, BarcaError> {
    let _lock = barca_db::db::lock_db(&cfg.db_path).await?;
    if !read(file)
        .ok()
        .is_some_and(|current| current.nonce == nonce)
    {
        return Ok(false);
    }
    fs::remove_file(file).map_err(failed)?;
    File::open(dir)
        .and_then(|file| file.sync_all())
        .map_err(failed)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::super::tests::{cfg, python, with_runs};
    use super::*;

    #[tokio::test]
    async fn requests_are_durable_coalesce_and_retry_even_an_unchanged_confirmed_copy() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg(dir.path());
        let python = python(dir.path());
        with_runs(&cfg, 1).await;
        let runs = barca_db::db::get_recent_runs(&cfg.db_path, 10)
            .await
            .unwrap();
        let run = &runs[0].run_id;
        enqueue(&cfg, run).await.unwrap();
        let first = jobs(&cfg.local_backup_dir()).unwrap()[0].1.nonce.clone();
        enqueue(&cfg, run).await.unwrap();
        let pending = jobs(&cfg.local_backup_dir()).unwrap();
        assert_eq!(pending.len(), 1);
        assert_ne!(pending[0].1.nonce, first);
        let report = resume(&python, &cfg, Until::done()).await.unwrap();
        assert!(report.failed.is_empty());
        assert!(matches!(report.completed[0].upload, Some(Ok(_))));
        assert!(jobs(&cfg.local_backup_dir()).unwrap().is_empty());
        // A crash after upload but before acknowledging can leave a redundant request.
        // It still confirms a real upload to the currently configured store.
        enqueue(&cfg, run).await.unwrap();
        let report = resume(&python, &cfg, Until::done()).await.unwrap();
        assert!(matches!(report.completed[0].upload, Some(Ok(_))));
        assert!(jobs(&cfg.local_backup_dir()).unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_older_completion_preserves_a_newer_request() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg(dir.path());
        with_runs(&cfg, 1).await;
        let runs = barca_db::db::get_recent_runs(&cfg.db_path, 10)
            .await
            .unwrap();
        enqueue(&cfg, &runs[0].run_id).await.unwrap();
        let (file, old) = jobs(&cfg.local_backup_dir()).unwrap().pop().unwrap();
        enqueue(&cfg, &runs[0].run_id).await.unwrap();
        assert!(
            !acknowledge(&cfg, &cfg.local_backup_dir(), &file, &old.nonce)
                .await
                .unwrap()
        );
        assert_ne!(read(&file).unwrap().nonce, old.nonce);
    }

    #[tokio::test]
    async fn repeated_restores_keep_both_ledgers_until_their_requests_are_confirmed() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg(dir.path());
        let python = python(dir.path());
        let mut preserved = Vec::new();
        for index in 0..2 {
            with_runs(&cfg, 1).await;
            let runs = barca_db::db::get_recent_runs(&cfg.db_path, 10)
                .await
                .unwrap();
            enqueue(&cfg, &runs[0].run_id).await.unwrap();
            let stage = dir.path().join(format!("restored-{index}.db"));
            barca_db::db::init_db(stage.to_str().unwrap())
                .await
                .unwrap();
            preserved.push(
                super::super::swap(&cfg.db_path, &stage)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert_ne!(preserved[0], preserved[1]);
        assert!(preserved.iter().all(|path| Path::new(path).is_file()));
        assert_eq!(jobs(&cfg.local_backup_dir()).unwrap().len(), 2);
        let report = resume(&python, &cfg, Until::done()).await.unwrap();
        assert!(report.failed.is_empty(), "{:?}", report.failed);
        assert_eq!(report.completed.len(), 2);
        assert!(
            report
                .completed
                .iter()
                .all(|taken| matches!(taken.upload, Some(Ok(_))))
        );
        assert!(jobs(&cfg.local_backup_dir()).unwrap().is_empty());
    }

    #[tokio::test]
    async fn replacement_after_copy_is_refused_before_any_store_publication() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg(dir.path());
        with_runs(&cfg, 1).await;
        let run = barca_db::db::get_recent_runs(&cfg.db_path, 1)
            .await
            .unwrap()
            .remove(0);
        enqueue(&cfg, &run.run_id).await.unwrap();
        let (_, request) = jobs(&cfg.local_backup_dir()).unwrap().pop().unwrap();
        let super::super::Copy::Unsent(copied) =
            super::super::copy_requested(&cfg, Some(&run.run_id), Request::Deferred, Until::done())
                .await
                .unwrap()
        else {
            panic!("local copy")
        };
        super::super::reset::<BarcaError>(&cfg, |_| Ok(()))
            .await
            .unwrap();
        assert!(validate_source_copy(Path::new(&cfg.db_path), &request.identity, &copied).is_err());
        assert!(!copied.dir.join(&copied.name).exists());
        assert_eq!(jobs(&cfg.local_backup_dir()).unwrap().len(), 1);
        assert!(super::super::local_names(Path::new(cfg.backup_uri.as_ref().unwrap())).is_empty());
    }

    #[tokio::test]
    async fn cancellation_and_upload_failure_keep_the_request() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = cfg(dir.path());
        let python = python(dir.path());
        with_runs(&cfg, 1).await;
        let runs = barca_db::db::get_recent_runs(&cfg.db_path, 10)
            .await
            .unwrap();
        enqueue(&cfg, &runs[0].run_id).await.unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();
        assert!(matches!(
            resume(&python, &cfg, Until::cancelled(&cancel)).await,
            Err(BarcaError::Cancelled)
        ));
        assert_eq!(jobs(&cfg.local_backup_dir()).unwrap().len(), 1);
        cfg.backup_uri = Some(
            dir.path()
                .join("unmounted/default/state/backups")
                .display()
                .to_string(),
        );
        let report = resume(&python, &cfg, Until::done()).await.unwrap();
        assert!(matches!(report.completed[0].upload, Some(Err(_))));
        assert_eq!(jobs(&cfg.local_backup_dir()).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn reset_preserves_the_source_request_and_a_replacement_cannot_acknowledge_it() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg(dir.path());
        let python = python(dir.path());
        with_runs(&cfg, 1).await;
        let runs = barca_db::db::get_recent_runs(&cfg.db_path, 10)
            .await
            .unwrap();
        enqueue(&cfg, &runs[0].run_id).await.unwrap();
        let reset = super::super::reset::<BarcaError>(&cfg, |_| Ok(()))
            .await
            .unwrap();
        assert!(reset.moved_to.is_some());
        let pending = jobs(&cfg.local_backup_dir()).unwrap();
        assert_eq!(pending.len(), 1);
        assert_ne!(
            Identity::read(Path::new(&cfg.db_path)).unwrap(),
            pending[0].1.identity
        );
        let report = resume(&python, &cfg, Until::done()).await.unwrap();
        assert!(report.failed.is_empty(), "{:?}", report.failed);
        assert!(matches!(report.completed[0].upload, Some(Ok(_))));
        assert!(jobs(&cfg.local_backup_dir()).unwrap().is_empty());
        assert_eq!(barca_db::db::count_runs(&cfg.db_path).await.unwrap(), 0);
    }
}
