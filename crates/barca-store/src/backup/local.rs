//! Disposable process-local evidence connecting consecutive committed backup copies.
use super::integrity::Index;
use barca_db::db::{PageCopyBase, copy_changed_backup, copy_for_backup_tracked, rollover_backup};
use barca_model::{BarcaError, config::ResolvedConfig, process::Until};
use std::collections::{BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

#[derive(Clone)]
pub(super) struct Changes {
    pub base: String,
    pub pages: BTreeSet<u64>,
}

struct Cached {
    db: String,
    name: String,
    evidence: PageCopyBase,
    index: Index,
    accumulated: Option<Changes>,
}

// Admission serializes each database's backups. Take its evidence out before awaiting;
// different projects can copy concurrently. Eviction merely forces a full copy next time.
static CACHE: LazyLock<Mutex<VecDeque<Cached>>> = LazyLock::new(Default::default);
const INDEX_DIR: &str = ".backup-page-index";
const OWNER: &str = ".barca-backup-index-owner";
const MARKER: &[u8] = b"barca backup checksum index v1\n";

fn index_dir(dir: &Path) -> Option<PathBuf> {
    let path = dir.join(INDEX_DIR);
    match std::fs::create_dir(&path) {
        Ok(()) => std::fs::write(path.join(OWNER), MARKER).ok()?,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            if std::fs::symlink_metadata(&path)
                .ok()?
                .file_type()
                .is_symlink()
                || std::fs::read(path.join(OWNER)).ok()?.as_slice() != MARKER
            {
                return None;
            }
        }
        Err(_) => return None,
    }
    Some(path)
}

/// Publish a new local copy, and keep evidence only after its name and sidecar exist.
pub(super) async fn copy(
    cfg: &ResolvedConfig,
    dir: &Path,
    newest: Option<&str>,
    run_id: Option<&str>,
    until: Until<'_>,
) -> Result<(Option<(String, u64)>, Option<Changes>), BarcaError> {
    let started = std::time::Instant::now();
    let key = std::fs::canonicalize(&cfg.db_path)
        .unwrap_or_else(|_| PathBuf::from(&cfg.db_path))
        .display()
        .to_string();
    let mut cached = {
        let mut cache = CACHE.lock().unwrap();
        cache
            .iter()
            .position(|c| c.db == key)
            .and_then(|i| cache.remove(i))
    }
    .filter(|c| Some(c.name.as_str()) == newest);
    let previous = newest.and_then(|name| super::read_sidecar(&super::sidecar_path(dir, name)));
    let staged = dir.join(format!(".backup-{}.tmp", std::process::id()));
    let index_path = index_dir(dir);
    let confirmed = super::local_names(dir)
        .into_iter()
        .find(|name| !super::unsent_path(dir, name).exists());
    let result = async {
        let mut changes = None;
        let mut next_index = None;
        let mut source = None;
        let mut digest = None;
        if let (Some(old), Some(index_path)) = (&mut cached, &index_path)
            && Index::open(index_path).ok().as_ref() == Some(&old.index)
            && previous.as_ref().is_some_and(|side| side.digest == old.index.digest())
            && let Some(mut copied) = copy_changed_backup(&cfg.db_path, &dir.join(&old.name), &staged, &old.evidence, until).await?
        {
            if let Some(advanced) = advance(cfg, &staged, copied.source.as_ref(), until).await? {
                copied.wal_bytes_read += advanced.wal_bytes_read;
                copied.page_bytes_read += advanced.page_bytes_read;
                copied.changed.extend(advanced.changed);
                copied.source = advanced.source;
                copied.pages = advanced.pages;
                copied.changed.retain(|&page| page < copied.pages);
            }
            match old.index.update_until(&staged, index_path, &copied.changed, until) {
                Ok(work) => {
                    if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
                        barca_model::errln!("[timing] metadata backup pages: {} WAL bytes, {} page bytes, {} checksum database bytes, {} checksum index bytes in {:.3} ms", copied.wal_bytes_read, copied.page_bytes_read, work.database_bytes, work.index_bytes, started.elapsed().as_secs_f64() * 1000.0);
                    }
                    let mut accumulated = if confirmed.as_deref() == Some(&old.name) {
                        Some(Changes { base: old.name.clone(), pages: BTreeSet::new() })
                    } else {
                        old.accumulated.take().filter(|c| Some(c.base.as_str()) == confirmed.as_deref())
                    };
                    if let Some(accumulated) = &mut accumulated {
                        accumulated.pages.extend(copied.changed);
                        accumulated.pages.retain(|&page| page < copied.pages);
                    }
                    changes = accumulated;
                    source = copied.source;
                    digest = Some(old.index.digest());
                    next_index = Some(old.index.clone());
                }
                Err(_) => { until.check()?; }
            }
        }
        if digest.is_none() {
            let _ = std::fs::remove_file(&staged);
            let Some(full) = copy_for_backup_tracked(&cfg.db_path, &staged, previous.as_ref().map(|s| s.digest.as_str()), until).await? else { return Ok((None, None)); };
            digest = Some(full.digest);
            source = full.source;
            let advanced = if index_path.is_some() {
                advance(cfg, &staged, source.as_ref(), until).await?
            } else { None };
            let changed_after_full = advanced.is_some();
            if let Some(advanced) = advanced { source = advanced.source; }
            if let Some(index_path) = &index_path
                && let Some(size) = super::delta::page_size(&staged)
            {
                match Index::build_until(&staged, index_path, size, until) {
                    Ok((index, _)) => { digest = Some(index.digest()); next_index = Some(index); }
                    Err(_) => { until.check()?; }
                }
            }
            if changed_after_full && next_index.is_none() {
                digest = Some(barca_model::hash::file_sha256(&staged).map_err(|e| BarcaError::Other(e.to_string()))?);
            }
        }
        let digest = digest.expect("a completed copy has a digest");
        if previous.as_ref().is_some_and(|side| side.digest == digest) {
            // No new backup name; bind the refreshed evidence to the existing immutable file.
            let returned = changes.clone();
            if let (Some(name), Some(source), Some(index)) = (newest, source, next_index) {
                remember(key.clone(), dir, name, source, index, changes, until).await?;
            }
            return Ok((None, returned));
        }
        let (name, size) = super::write_local(dir, &cfg.db_path, &staged, digest, run_id).await?;
        let returned = changes.as_ref().map(|c| Changes { base: c.base.clone(), pages: c.pages.clone() });
        if let (Some(source), Some(index)) = (source, next_index) {
            remember(key.clone(), dir, &name, source, index, changes, until).await?;
        }
        Ok((Some((name, size)), returned))
    }.await;
    let _ = std::fs::remove_file(&staged);
    let _ = barca_db::db::remove_sidecars(&staged.to_string_lossy());
    result
}

async fn remember(
    db: String,
    dir: &Path,
    name: &str,
    source: barca_db::db::BackupSource,
    index: Index,
    accumulated: Option<Changes>,
    until: Until<'_>,
) -> Result<(), BarcaError> {
    let Ok(evidence) = source.bind(&dir.join(name)) else {
        return Ok(());
    };
    until.check()?;
    let mut cache = CACHE.lock().unwrap();
    cache.push_back(Cached {
        db,
        name: name.to_string(),
        evidence,
        index,
        accumulated,
    });
    while cache.len() > 8 {
        cache.pop_front();
    }
    Ok(())
}

// Fold a large WAL before publication. Apply the rollover's header frame to the private
// copy too, so its digest and next prefix describe exactly the same bytes. An idle backup
// then stays unchanged instead of creating a backup merely for our own initialization.
async fn advance(
    cfg: &ResolvedConfig,
    staged: &Path,
    source: Option<&barca_db::db::BackupSource>,
    until: Until<'_>,
) -> Result<Option<barca_db::db::ChangedBackup>, BarcaError> {
    if std::fs::metadata(format!("{}-wal", cfg.db_path)).map_or(0, |m| m.len()) < 16 * 1024 * 1024 {
        return Ok(None);
    }
    let Some(base) = source.and_then(|source| source.clone().bind(staged).ok()) else {
        return Ok(None);
    };
    let Some(rolled) = rollover_backup(&cfg.db_path, &base, until).await? else {
        return Ok(None);
    };
    copy_changed_backup(&cfg.db_path, staged, staged, &rolled, until).await
}

#[cfg(test)]
mod tests {
    use super::*;

    // Probe the OS independently of the backup path: the runtime must use a full copy
    // on tmpfs/ext4 while retaining changed-page evidence on clone-capable filesystems.
    fn clone_supported(source: &Path, dest: &Path) -> bool {
        #[cfg(target_os = "linux")]
        let result = {
            use std::os::fd::AsRawFd;
            let source = std::fs::File::open(source).unwrap();
            let dest = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(dest)
                .unwrap();
            // Both descriptors are live and refer to private test files.
            unsafe { libc::ioctl(dest.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) }
        };
        #[cfg(target_os = "macos")]
        let result = {
            use std::os::unix::ffi::OsStrExt;
            let source = std::ffi::CString::new(source.as_os_str().as_bytes()).unwrap();
            let dest = std::ffi::CString::new(dest.as_os_str().as_bytes()).unwrap();
            // The C strings are live and the private destination does not exist.
            unsafe { libc::clonefile(source.as_ptr(), dest.as_ptr(), 0) }
        };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (source, dest);
            return false;
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let error = std::io::Error::last_os_error();
            let _ = std::fs::remove_file(dest);
            if result == 0 {
                return true;
            }
            assert!(
                matches!(
                    error.raw_os_error(),
                    Some(libc::EXDEV | libc::EOPNOTSUPP | libc::ENOTTY | libc::EINVAL)
                ),
                "{error}"
            );
            false
        }
    }

    #[tokio::test]
    async fn consecutive_store_copies_use_changed_evidence_and_idle_copies_stay_unchanged() {
        for ballast in [1048576, 4 * 1048576, 20 * 1048576] {
            barca_db::db::isolate_thread();
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = barca_model::config::resolve_with(
                None,
                dir.path(),
                barca_model::config::Vars::NONE,
            )
            .unwrap();
            cfg.db_path = dir.path().join(".barca/metadata.db").display().to_string();
            std::fs::create_dir_all(Path::new(&cfg.db_path).parent().unwrap()).unwrap();
            barca_db::db::init_db(&cfg.db_path).await.unwrap();
            let db = libsql::Builder::new_local(&cfg.db_path)
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            let mut rows = conn.query("PRAGMA wal_autocheckpoint=0", ()).await.unwrap();
            while rows.next().await.unwrap().is_some() {}
            drop(rows);
            conn.execute("CREATE TABLE payload(b BLOB)", ())
                .await
                .unwrap();
            conn.execute("INSERT INTO payload VALUES (zeroblob(?1))", [ballast])
                .await
                .unwrap();
            let backups = cfg.local_backup_dir();
            std::fs::create_dir_all(&backups).unwrap();
            let (first, _) = copy(&cfg, &backups, None, None, Until::done())
                .await
                .unwrap();
            let first = first.unwrap().0;
            let can_clone = clone_supported(&backups.join(&first), &backups.join("clone-probe"));
            std::fs::remove_file(super::super::unsent_path(&backups, &first)).unwrap();
            conn.execute("INSERT INTO payload VALUES ('changed')", ())
                .await
                .unwrap();
            let (second, changes) = copy(&cfg, &backups, Some(&first), None, Until::done())
                .await
                .unwrap();
            let second = second.unwrap().0;
            if can_clone {
                let changes = changes
                    .as_ref()
                    .expect("validated WAL/index and COW clone path");
                assert_eq!(changes.base, first);
                assert!(changes.pages.len() < 8);
            } else {
                assert!(
                    changes.is_none(),
                    "unsupported cloning uses a full snapshot"
                );
            }
            let side =
                super::super::read_sidecar(&super::super::sidecar_path(&backups, &second)).unwrap();
            super::super::checksum::matches(&backups.join(&second), &side.digest).unwrap();
            let copied = libsql::Builder::new_local(backups.join(&second))
                .flags(libsql::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .build()
                .await
                .unwrap();
            let copy_conn = copied.connect().unwrap();
            let mut rows = copy_conn
                .query("SELECT count(*) FROM payload", ())
                .await
                .unwrap();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                2
            );
            drop(rows);
            drop(copy_conn);
            drop(copied);
            let (idle, retry_changes) = copy(&cfg, &backups, Some(&second), None, Until::done())
                .await
                .unwrap();
            assert!(idle.is_none());
            if can_clone {
                let retry_changes =
                    retry_changes.expect("idle retry keeps confirmed-base evidence");
                let changes = changes.unwrap();
                assert_eq!(retry_changes.base, first);
                assert_eq!(retry_changes.pages, changes.pages);
            } else {
                assert!(retry_changes.is_none());
            }
            if ballast == 20 * 1048576 {
                assert!(
                    std::fs::metadata(format!("{}-wal", cfg.db_path))
                        .unwrap()
                        .len()
                        < 1048576
                );
            }
            barca_db::db::fold_log(&cfg.db_path).await.unwrap();
        }
    }
}
