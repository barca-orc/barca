//! A committed SQLite snapshot copied by changed pages onto a filesystem clone.
//!
//! No file-stat comparison is used as proof of which WAL frames committed. SQLite's writer
//! transaction holds that boundary while `wal_pages` validates the committed frame chain.
//! The same WAL generation and validated prefix prove coverage. A controlled rollover can
//! bind a new generation only while the base is current and no foreign commit intervenes;
//! any other reset forces the ordinary online backup. File stats only invalidate candidates.

use super::wal_pages::Position;
use barca_model::{BarcaError, process::Until};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::Path;
use std::sync::{Arc, Mutex};

fn failed(error: impl std::fmt::Display) -> BarcaError {
    BarcaError::Db(format!("incremental metadata backup: {error}"))
}

enum HeldReader {
    Raw {
        _connection: super::online_backup::Connection,
        _activity: super::read_activity::BackupReader,
    },
    Local {
        _database: libsql::Database,
        _connection: libsql::Connection,
        _activity: super::read_activity::BackupReader,
    },
}

struct ReadLease(Mutex<Option<HeldReader>>);

// Weak ownership lets explicit maintenance release backup readers without owning the
// store's cache. Dead entries are removed whenever a lease is registered or released.
type RegisteredLease = (std::path::PathBuf, std::sync::Weak<ReadLease>);
static LEASES: std::sync::LazyLock<Mutex<Vec<RegisteredLease>>> =
    std::sync::LazyLock::new(Default::default);

fn lease(path: &Path, reader: HeldReader) -> Arc<ReadLease> {
    let lease = Arc::new(ReadLease(Mutex::new(Some(reader))));
    let path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut leases = LEASES.lock().unwrap();
    leases.retain(|(_, reader)| reader.strong_count() != 0);
    leases.push((path, Arc::downgrade(&lease)));
    lease
}

/// Release this process's retained backup readers before explicit checkpoint/restore.
/// This invalidates no backup bytes: future incremental reuse checks the actual WAL again.
pub fn release_backup_leases(db_path: &str) {
    let path = Path::new(db_path);
    let path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut leases = LEASES.lock().unwrap();
    leases.retain(|(registered, weak)| {
        let Some(reader) = weak.upgrade() else {
            return false;
        };
        if *registered == path {
            reader.0.lock().unwrap().take();
        }
        true
    });
}

impl std::fmt::Debug for ReadLease {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("ReadLease")
            .field("active", &self.0.lock().unwrap().is_some())
            .finish()
    }
}

fn activity(path: &Path) -> super::read_activity::BackupReader {
    let activity = super::read_activity::BackupReader::new(path);
    activity.hold();
    activity
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Stamp {
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl Stamp {
    fn read(path: &Path) -> io::Result<Self> {
        let m = fs::metadata(path)?;
        Ok(Self {
            device: m.dev(),
            inode: m.ino(),
            size: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        })
    }
    fn same_file(&self, other: &Self) -> bool {
        self.device == other.device && self.inode == other.inode
    }
}

/// Evidence that the main database file and a WAL prefix describe a backed-up snapshot.
/// Fields are private: a caller obtains it only from a tracked full or changed-page copy.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupSource {
    main: Stamp,
    wal: Option<Position>,
    // A controlled rollover starts from the checkpointed base: include its header write.
    #[serde(default)]
    from_wal_start: bool,
    page_size: u32,
    pages: u64,
    #[serde(skip)]
    lease: Option<Arc<ReadLease>>,
}

/// Bind snapshot evidence to an immutable local backup after its final rename.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PageCopyBase {
    source: BackupSource,
    file: Stamp,
}

impl BackupSource {
    pub(super) fn with_raw_lease(
        mut self,
        connection: super::online_backup::Connection,
        path: &Path,
    ) -> Self {
        self.lease = Some(lease(
            path,
            HeldReader::Raw {
                _connection: connection,
                _activity: activity(path),
            },
        ));
        self
    }
    pub fn bind(self, backup: &Path) -> io::Result<PageCopyBase> {
        let file = Stamp::read(backup)?;
        if Some(file.size) != self.pages.checked_mul(u64::from(self.page_size)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "backup evidence size differs",
            ));
        }
        Ok(PageCopyBase { source: self, file })
    }
}

impl PageCopyBase {
    /// Release the read transaction before an explicit checkpoint, restore or reset.
    /// Persisted evidence is still checked against the actual WAL before any later reuse.
    pub fn release_lease(&self) {
        if let Some(lease) = &self.source.lease {
            lease.0.lock().unwrap().take();
        }
    }
}

/// What the bounded copy read. The caller hashes exactly `changed` in its checksum index.
pub struct ChangedBackup {
    pub changed: BTreeSet<u64>,
    pub page_size: u32,
    pub pages: u64,
    pub wal_bytes_read: u64,
    pub page_bytes_read: u64,
    pub source: Option<BackupSource>,
}

/// Captured immediately before and after pinning the online backup's read transaction.
pub(super) struct Origin {
    main: Stamp,
    wal: Option<Position>,
}

impl Origin {
    pub(super) fn before(path: &Path) -> Option<Self> {
        let wal = Position::read(path).ok()??;
        if wal.backfilled >= wal.frames {
            return None;
        }
        Some(Self {
            main: Stamp::read(path).ok()?,
            wal: Some(wal),
        })
    }
    pub(super) fn pinned(self, path: &Path) -> Option<Self> {
        let after = Position::read(path).ok()??;
        (self.main.same_file(&Stamp::read(path).ok()?)
            && after.backfilled < after.frames
            && self.wal.as_ref()?.same_commit(&after))
        .then_some(self)
    }
    /// The caller still holds the exact pinned reader. Retain its WAL generation; no
    /// checkpoint or file timestamp is used to infer coverage after a generation reset.
    pub(super) fn finish(&self, path: &Path, page_size: u32, pages: u64) -> Option<BackupSource> {
        coverage(path, &self.main, self.wal.as_ref()?, page_size, pages)
    }
}

pub(super) fn geometry(path: &Path) -> io::Result<(u32, u64)> {
    let file = File::open(path)?;
    let mut header = [0; 100];
    file.read_exact_at(&mut header, 0)?;
    if &header[..16] != b"SQLite format 3\0" {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not SQLite"));
    }
    let n = u16::from_be_bytes([header[16], header[17]]);
    let size = if n == 1 { 65536 } else { u32::from(n) };
    let bytes = file.metadata()?.len();
    if !(512..=65536).contains(&size)
        || !size.is_power_of_two()
        || bytes == 0
        || !bytes.is_multiple_of(u64::from(size))
        || bytes / u64::from(size) >= u64::from(u32::MAX)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid SQLite geometry",
        ));
    }
    Ok((size, bytes / u64::from(size)))
}

async fn open(path: &Path) -> Result<(libsql::Database, libsql::Connection), libsql::Error> {
    let db = libsql::Builder::new_local(path)
        .flags(libsql::OpenFlags::SQLITE_OPEN_READ_WRITE)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    Ok((db, conn))
}

async fn scalar(conn: &libsql::Connection, sql: &str) -> Result<u64, libsql::Error> {
    let mut rows = conn.query(sql, ()).await?;
    let value = rows
        .next()
        .await?
        .ok_or(libsql::Error::QueryReturnedNoRows)?
        .get::<i64>(0)?;
    Ok(value.max(0) as u64)
}

fn coverage(
    path: &Path,
    identity: &Stamp,
    wal: &Position,
    page_size: u32,
    pages: u64,
) -> Option<BackupSource> {
    let main = Stamp::read(path).ok()?;
    let current = Position::read(path).ok()??;
    if !identity.same_file(&main)
        || current.salt != wal.salt
        || current.frames < wal.frames
        || wal.page_size != page_size
        || u64::from(wal.pages) != pages
    {
        return None;
    }
    Some(BackupSource {
        main,
        wal: Some(wal.clone()),
        from_wal_start: false,
        page_size,
        pages,
        lease: None,
    })
}

/// Reset a retained WAL only when the local base is still the current committed snapshot.
/// A competing commit or busy reader refuses rollover evidence; the caller uses a full copy
/// if that loses the old generation. The initialization transaction writes only the existing
/// user_version, and its WAL frames are included in the next changed-page copy.
pub async fn rollover_backup(
    db_path: &str,
    base: &PageCopyBase,
    until: Until<'_>,
) -> Result<Option<PageCopyBase>, BarcaError> {
    rollover_with_gap(db_path, base, until, std::future::ready(())).await
}

// The gap future lets the race test schedule a foreign commit at the point where SQLite
// requires us to release its writer lock. Production introduces no work in this interval.
async fn rollover_with_gap(
    db_path: &str,
    base: &PageCopyBase,
    until: Until<'_>,
    gap: impl std::future::Future<Output = ()>,
) -> Result<Option<PageCopyBase>, BarcaError> {
    until.check()?;
    let path = Path::new(db_path);
    let _file_lock = super::lock_db_with_until(db_path, until).await?;
    if base.source.from_wal_start
        || !Stamp::read(path)
            .ok()
            .is_some_and(|m| m.same_file(&base.source.main))
    {
        return Ok(None);
    }
    let Some(prefix) = &base.source.wal else {
        return Ok(None);
    };
    let Ok((db, conn)) = open(path).await else {
        return Ok(None);
    };
    if conn.execute("BEGIN IMMEDIATE", ()).await.is_err() {
        return Ok(None);
    }
    if !Position::read(path)
        .ok()
        .flatten()
        .is_some_and(|p| p.same_commit(prefix))
    {
        return Ok(None);
    }
    let version = scalar(&conn, "PRAGMA user_version").await.map_err(failed)?;
    let before = scalar(&conn, "PRAGMA data_version").await.map_err(failed)?;
    base.release_lease();
    conn.execute("ROLLBACK", ()).await.map_err(failed)?;
    // Checkpoint cannot run inside a writer transaction. data_version on this same
    // connection detects a foreign commit anywhere in the unlocked interval.
    // https://www.sqlite.org/pragma.html#pragma_data_version
    until.check()?;
    if super::checkpoint(&conn).await.is_err() {
        return Ok(None);
    }
    gap.await;
    until.check()?;
    scalar(&conn, "PRAGMA wal_autocheckpoint=0")
        .await
        .map_err(failed)?;
    if conn.execute("BEGIN IMMEDIATE", ()).await.is_err() {
        return Ok(None);
    }
    if scalar(&conn, "PRAGMA data_version").await.map_err(failed)? != before
        || !Stamp::read(path)
            .ok()
            .is_some_and(|m| m.same_file(&base.source.main))
    {
        return Ok(None);
    }
    conn.execute(&format!("PRAGMA user_version={version}"), ())
        .await
        .map_err(failed)?;
    conn.execute("COMMIT", ()).await.map_err(failed)?;
    let Some(before_pin) = Position::read(path).ok().flatten() else {
        return Ok(None);
    };
    conn.execute("BEGIN", ()).await.map_err(failed)?;
    scalar(&conn, "SELECT count(*) FROM sqlite_schema")
        .await
        .map_err(failed)?;
    let Some(after_pin) = Position::read(path).ok().flatten() else {
        return Ok(None);
    };
    if !before_pin.same_commit(&after_pin)
        || before_pin.backfilled >= before_pin.frames
        || after_pin.backfilled >= after_pin.frames
        || scalar(&conn, "PRAGMA data_version").await.map_err(failed)? != before
        || before_pin.pages as u64 != base.source.pages
        || before_pin.page_size != base.source.page_size
    {
        return Ok(None);
    }
    let mut source = base.source.clone();
    source.wal = Some(after_pin);
    source.from_wal_start = true;
    source.lease = Some(lease(
        path,
        HeldReader::Local {
            _database: db,
            _connection: conn,
            _activity: activity(path),
        },
    ));
    until.check()?;
    Ok(Some(PageCopyBase {
        source,
        file: base.file.clone(),
    }))
}

fn clone_file(source: &Path, dest: &Path) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    let result = {
        use std::os::fd::AsRawFd;
        let source = File::open(source)?;
        let dest = OpenOptions::new().write(true).create_new(true).open(dest)?;
        // Both descriptors are owned for the call. FICLONE creates an independent COW image.
        unsafe { libc::ioctl(dest.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) }
    };
    #[cfg(target_os = "macos")]
    let result = {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let source = CString::new(source.as_os_str().as_bytes()).map_err(io::Error::other)?;
        let dest = CString::new(dest.as_os_str().as_bytes()).map_err(io::Error::other)?;
        // The private staging destination does not exist; both C strings live for the call.
        unsafe { libc::clonefile(source.as_ptr(), dest.as_ptr(), 0) }
    };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    return Ok(false);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        if result == 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        if matches!(
            error.raw_os_error(),
            Some(libc::EXDEV | libc::EOPNOTSUPP | libc::ENOTTY | libc::EINVAL)
        ) {
            Ok(false)
        } else {
            Err(error)
        }
    }
}

/// Try a bounded copy. Missing evidence and unsupported clone filesystems return `None`;
/// the caller then takes the existing online full backup. Cancellation is never fallback.
pub async fn copy_changed_backup(
    db_path: &str,
    base: &Path,
    copy: &Path,
    evidence: &PageCopyBase,
    until: Until<'_>,
) -> Result<Option<ChangedBackup>, BarcaError> {
    until.check()?;
    let result = changed_copy(db_path, base, copy, evidence, until).await;
    until.check()?;
    result
}

async fn changed_copy(
    db_path: &str,
    base: &Path,
    copy: &Path,
    evidence: &PageCopyBase,
    until: Until<'_>,
) -> Result<Option<ChangedBackup>, BarcaError> {
    let path = Path::new(db_path);
    let _file_lock = super::lock_db_with_until(db_path, until).await?;
    if !Stamp::read(path)
        .ok()
        .is_some_and(|m| m.same_file(&evidence.source.main))
        || Stamp::read(base).ok().as_ref() != Some(&evidence.file)
    {
        return Ok(None);
    }
    let Ok((_db, conn)) = open(path).await else {
        return Ok(None);
    };
    // Reserve SQLite's writer lock as well as Barca's file lock: foreign SQLite writers
    // do not obey our file lock. No application data is written by this transaction.
    if conn.execute("BEGIN IMMEDIATE", ()).await.is_err() {
        return Ok(None);
    }
    if !Stamp::read(path)
        .ok()
        .is_some_and(|m| m.same_file(&evidence.source.main))
    {
        return Ok(None);
    }
    let Ok(Some(current)) = Position::read(path) else {
        return Ok(None);
    };
    let Some(prefix) = evidence
        .source
        .wal
        .as_ref()
        .filter(|w| w.salt == current.salt)
    else {
        return Ok(None);
    };
    if evidence.source.pages != u64::from(prefix.pages)
        || evidence.source.page_size != prefix.page_size
        || evidence
            .source
            .pages
            .checked_mul(u64::from(evidence.source.page_size))
            != Some(evidence.file.size)
    {
        return Ok(None);
    }
    let page_size = scalar(&conn, "PRAGMA page_size").await.map_err(failed)? as u32;
    let pages = scalar(&conn, "PRAGMA page_count").await.map_err(failed)?;
    if page_size != evidence.source.page_size
        || pages == 0
        || pages >= u64::from(u32::MAX)
        || current.page_size != page_size
        || u64::from(current.pages) != pages
    {
        return Ok(None);
    }
    let wal = path.with_file_name(format!(
        "{}-wal",
        path.file_name().unwrap().to_string_lossy()
    ));
    let (changed_pages, wal_bytes_read) = {
        match current.changed_until(
            &wal,
            (!evidence.source.from_wal_start).then_some(prefix),
            until,
        ) {
            Ok(changed) => (changed.pages, changed.read_bytes),
            Err(_) => {
                until.check()?;
                return Ok(None);
            }
        }
    };
    let parent = copy
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let stage = super::snapshots::backup_stage(parent).map_err(failed)?;
    let staged = stage.path().join(".tmp-pages");
    if !clone_file(base, &staged).map_err(failed)? {
        return Ok(None);
    }
    let dest = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&staged)
        .map_err(failed)?;
    dest.set_len(pages * u64::from(page_size)).map_err(failed)?;
    let mut body = vec![0; page_size as usize];
    let wal_file = File::open(&wal).map_err(failed)?;
    let mut changed = BTreeSet::new();
    let mut page_bytes_read = 0;
    for (page, offset) in changed_pages {
        until.check()?;
        wal_file.read_exact_at(&mut body, offset).map_err(failed)?;
        dest.write_all_at(&body, u64::from(page) * u64::from(page_size))
            .map_err(failed)?;
        page_bytes_read += u64::from(page_size);
        changed.insert(u64::from(page));
    }
    // Hash newly allocated zero/reserved pages too; a shrink removes them by truncation.
    changed.extend(evidence.source.pages..pages);
    if !Stamp::read(path)
        .ok()
        .is_some_and(|m| m.same_file(&evidence.source.main))
        || Stamp::read(base).ok().as_ref() != Some(&evidence.file)
    {
        return Ok(None);
    }
    conn.execute("ROLLBACK", ()).await.map_err(failed)?;
    let before = Position::read(path).ok().flatten();
    conn.execute("BEGIN", ()).await.map_err(failed)?;
    scalar(&conn, "SELECT count(*) FROM sqlite_schema")
        .await
        .map_err(failed)?;
    let after = Position::read(path).ok().flatten();
    let can_pin = before
        .as_ref()
        .is_some_and(|p| p.same_commit(&current) && p.backfilled < p.frames)
        && after
            .as_ref()
            .is_some_and(|p| p.same_commit(&current) && p.backfilled < p.frames);
    let source = if can_pin {
        coverage(path, &evidence.source.main, &current, page_size, pages).map(|mut source| {
            source.lease = Some(lease(
                path,
                HeldReader::Local {
                    _database: _db,
                    _connection: conn,
                    _activity: activity(path),
                },
            ));
            source
        })
    } else if current.same_commit(prefix)
        && evidence
            .source
            .lease
            .as_ref()
            .is_some_and(|l| l.0.lock().unwrap().is_some())
    {
        coverage(path, &evidence.source.main, &current, page_size, pages).map(|mut source| {
            source.lease = evidence.source.lease.clone();
            source
        })
    } else {
        None
    };
    dest.set_permissions(fs::metadata(path).map_err(failed)?.permissions())
        .map_err(failed)?;
    dest.sync_all().map_err(failed)?;
    until.check()?;
    fs::rename(&staged, copy).map_err(failed)?;
    Ok(Some(ChangedBackup {
        changed,
        page_size,
        pages,
        wal_bytes_read,
        page_bytes_read,
        source,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture(
        ballast: i64,
    ) -> (
        tempfile::TempDir,
        String,
        libsql::Database,
        libsql::Connection,
        std::path::PathBuf,
        PageCopyBase,
    ) {
        super::super::isolate_thread();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("metadata.db").display().to_string();
        super::super::init_db(&db_path).await.unwrap();
        let (db, conn) = super::super::connect(&db_path).await.unwrap();
        let mut rows = conn.query("PRAGMA wal_autocheckpoint=0", ()).await.unwrap();
        while rows.next().await.unwrap().is_some() {}
        drop(rows);
        conn.execute("CREATE TABLE left_pair(n INTEGER PRIMARY KEY)", ())
            .await
            .unwrap();
        conn.execute("CREATE TABLE right_pair(n INTEGER PRIMARY KEY)", ())
            .await
            .unwrap();
        conn.execute("CREATE TABLE ballast(b BLOB)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO ballast VALUES (zeroblob(?1))", [ballast])
            .await
            .unwrap();
        let base = dir.path().join("base.db");
        let copy = super::super::copy_for_backup_tracked(&db_path, &base, None, Until::done())
            .await
            .unwrap()
            .unwrap();
        let source = copy
            .source
            .expect("unbackfilled WAL yields a snapshot lease");
        let evidence = source.bind(&base).unwrap();
        (dir, db_path, db, conn, base, evidence)
    }

    async fn pairs(conn: &libsql::Connection, first: i64, end: i64) {
        conn.execute("BEGIN IMMEDIATE", ()).await.unwrap();
        for n in first..end {
            conn.execute("INSERT INTO left_pair VALUES (?1)", [n])
                .await
                .unwrap();
            conn.execute("INSERT INTO right_pair VALUES (?1)", [n])
                .await
                .unwrap();
        }
        conn.execute("COMMIT", ()).await.unwrap();
    }

    async fn valid_pairs(path: &Path, expected: u64) {
        let db = libsql::Builder::new_local(path)
            .flags(libsql::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut integrity = conn.query("PRAGMA integrity_check", ()).await.unwrap();
        assert_eq!(
            integrity
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
            "ok"
        );
        drop(integrity);
        assert_eq!(
            scalar(&conn, "SELECT count(*) FROM left_pair")
                .await
                .unwrap(),
            expected
        );
        assert_eq!(
            scalar(&conn, "SELECT count(*) FROM right_pair")
                .await
                .unwrap(),
            expected
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT count(*) FROM (SELECT n FROM left_pair EXCEPT SELECT n FROM right_pair)"
            )
            .await
            .unwrap(),
            0
        );
    }

    fn has_clone(base: &Path, dir: &Path) -> bool {
        let probe = dir.join("clone-probe");
        let supported = clone_file(base, &probe).unwrap();
        if probe.exists() {
            fs::remove_file(probe).unwrap();
        }
        supported
    }

    #[tokio::test]
    async fn closing_kept_connections_releases_backup_leases_and_folds_the_log() {
        let (_dir, path, db, conn, _base, evidence) = fixture(1024).await;
        drop(conn);
        drop(db);
        // Like a run finishing beside an older checkpoint: its owner has written to the
        // current WAL generation before command exit closes that connection.
        super::super::create_run(&path, "exit-run", "get", "[]", None, Some(1))
            .await
            .unwrap();
        super::super::close_connections();
        assert!(
            evidence
                .source
                .lease
                .as_ref()
                .unwrap()
                .0
                .lock()
                .unwrap()
                .is_none()
        );
        assert!(super::super::wal_is_clean(&path));
    }

    #[tokio::test]
    async fn explicit_checkpoints_release_only_their_database_backup_readers() {
        let (_a_dir, a, _a_db, a_conn, _a_base, a_evidence) = fixture(1024).await;
        let (_b_dir, b, _b_db, _b_conn, _b_base, b_evidence) = fixture(1024).await;
        super::super::checkpoint(&a_conn).await.unwrap();
        assert!(
            a_evidence
                .source
                .lease
                .as_ref()
                .unwrap()
                .0
                .lock()
                .unwrap()
                .is_none()
        );
        assert!(
            b_evidence
                .source
                .lease
                .as_ref()
                .unwrap()
                .0
                .lock()
                .unwrap()
                .is_some()
        );
        super::super::fold_log(&b).await.unwrap();
        assert!(
            b_evidence
                .source
                .lease
                .as_ref()
                .unwrap()
                .0
                .lock()
                .unwrap()
                .is_none()
        );
        assert!(super::super::wal_is_clean(&a));
        assert!(super::super::wal_is_clean(&b));
    }

    #[tokio::test]
    async fn rollover_keeps_only_new_generation_frames_and_preserves_the_snapshot() {
        let (dir, path, _db, conn, mut base, mut evidence) = fixture(1048576).await;
        for n in 0..3 {
            let old_salt = evidence.source.wal.as_ref().unwrap().salt;
            let rolled = rollover_backup(&path, &evidence, Until::done())
                .await
                .unwrap()
                .expect("uncontended rollover");
            assert_ne!(rolled.source.wal.as_ref().unwrap().salt, old_salt);
            assert!(rolled.source.from_wal_start);
            let wal = dir.path().join("metadata.db-wal");
            assert!(fs::metadata(&wal).unwrap().len() < 65536);
            pairs(&conn, n, n + 1).await;
            let next = dir.path().join(format!("rolled-{n}.db"));
            let Some(changed) = copy_changed_backup(&path, &base, &next, &rolled, Until::done())
                .await
                .unwrap()
            else {
                return;
            };
            assert!(
                changed.changed.contains(&0),
                "include the rollover header transaction"
            );
            assert!(changed.wal_bytes_read < 65536);
            valid_pairs(&next, (n + 1) as u64).await;
            evidence = changed.source.unwrap().bind(&next).unwrap();
            base = next;
        }
    }

    #[tokio::test]
    async fn a_foreign_commit_in_the_checkpoint_gap_invalidates_rollover_evidence() {
        let (dir, path, _db, conn, base, evidence) = fixture(1024).await;
        let result = rollover_with_gap(&path, &evidence, Until::done(), async {
            pairs(&conn, 0, 1).await;
        })
        .await
        .unwrap();
        assert!(result.is_none());
        let out = dir.path().join("after-gap.db");
        assert!(
            copy_changed_backup(&path, &base, &out, &evidence, Until::done())
                .await
                .unwrap()
                .is_none()
        );
        super::super::copy_for_backup(&path, &out, None, Until::done())
            .await
            .unwrap();
        valid_pairs(&out, 1).await;
    }

    #[tokio::test]
    async fn an_external_reader_refuses_rollover_without_waiting() {
        let (_dir, path, _db, _conn, _base, evidence) = fixture(1024).await;
        let (_reader_db, reader) = open(Path::new(&path)).await.unwrap();
        reader.execute("BEGIN", ()).await.unwrap();
        scalar(&reader, "SELECT count(*) FROM sqlite_schema")
            .await
            .unwrap();
        assert!(
            rollover_backup(&path, &evidence, Until::done())
                .await
                .unwrap()
                .is_none()
        );
        reader.execute("ROLLBACK", ()).await.unwrap();
    }

    #[tokio::test]
    async fn rollover_refuses_a_base_behind_the_current_commit() {
        let (_dir, path, _db, conn, _base, evidence) = fixture(1024).await;
        pairs(&conn, 0, 1).await;
        assert!(
            rollover_backup(&path, &evidence, Until::done())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            evidence
                .source
                .lease
                .as_ref()
                .unwrap()
                .0
                .lock()
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn changed_pages_restore_one_committed_snapshot_and_advance_the_lease() {
        let (dir, path, _db, conn, base, evidence) = fixture(1048576).await;
        // tmpfs and filesystems without COW cloning exercise the full-copy fallback. Local
        // verification runs this test with a disk-backed TMPDIR supporting FICLONE.
        if !has_clone(&base, dir.path()) {
            return;
        }
        pairs(&conn, 0, 4).await;
        let copy = dir.path().join("changed.db");
        let changed = copy_changed_backup(&path, &base, &copy, &evidence, Until::done())
            .await
            .unwrap()
            .expect("supported clone and retained WAL prefix");
        assert!(!changed.changed.is_empty());
        assert!(changed.wal_bytes_read < evidence.file.size / 8);
        assert!(changed.page_bytes_read < evidence.file.size / 8);
        valid_pairs(&copy, 4).await;
        let next = changed
            .source
            .expect("the next snapshot is pinned")
            .bind(&copy)
            .unwrap();
        drop(evidence);
        pairs(&conn, 4, 8).await;
        let last = dir.path().join("last.db");
        let changed = copy_changed_backup(&path, &copy, &last, &next, Until::done())
            .await
            .unwrap()
            .expect("new lease protects the WAL generation");
        valid_pairs(&last, 8).await;
        assert!(changed.page_bytes_read < next.file.size / 8);
    }

    #[tokio::test]
    async fn a_wal_reset_is_not_inferred_safe_from_file_timestamps() {
        let (dir, path, _db, conn, base, mut evidence) = fixture(1048576).await;
        let busy = super::super::maintain_wal(&path, 1).await.unwrap().unwrap();
        assert!(busy.busy);
        assert!(busy.blocker.unwrap().contains("metadata backup"));
        evidence.release_lease();
        let mut rows = conn
            .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        drop(rows);
        pairs(&conn, 0, 2).await;
        // Even erasing every metadata-stamp difference cannot establish coverage of a new
        // WAL epoch. It must be refused rather than silently omitting prior transactions.
        evidence.source.main = Stamp::read(Path::new(&path)).unwrap();
        let copy = dir.path().join("must-not-exist.db");
        assert!(
            copy_changed_backup(&path, &base, &copy, &evidence, Until::done())
                .await
                .unwrap()
                .is_none()
        );
        assert!(!copy.exists());
        super::super::copy_for_backup(&path, &copy, None, Until::done())
            .await
            .unwrap()
            .unwrap();
        valid_pairs(&copy, 2).await;
    }

    #[tokio::test]
    async fn replacing_the_base_or_cancelling_never_publishes_a_partial_copy() {
        let (dir, path, _db, conn, base, evidence) = fixture(1048576).await;
        pairs(&conn, 0, 2).await;
        let moved = dir.path().join("moved.db");
        fs::rename(&base, &moved).unwrap();
        fs::copy(&moved, &base).unwrap();
        let copy = dir.path().join("must-not-exist.db");
        assert!(
            copy_changed_backup(&path, &base, &copy, &evidence, Until::done())
                .await
                .unwrap()
                .is_none()
        );
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();
        let stopped = Until {
            cancel: Some(&cancel),
            deadline: None,
        };
        assert!(matches!(
            copy_changed_backup(&path, &base, &copy, &evidence, stopped).await,
            Err(BarcaError::Cancelled)
        ));
        assert!(!copy.exists());
    }

    #[tokio::test]
    async fn fixed_changes_read_the_same_bytes_at_two_database_sizes() {
        let mut measured = Vec::new();
        for ballast in [1048576, 4194304] {
            let (dir, path, _db, conn, base, evidence) = fixture(ballast).await;
            if !has_clone(&base, dir.path()) {
                barca_model::errln!(
                    "page-copy size comparison: filesystem has no COW clone support"
                );
                return;
            }
            pairs(&conn, 0, 4).await;
            let copy = dir.path().join("changed.db");
            let changed = copy_changed_backup(&path, &base, &copy, &evidence, Until::done())
                .await
                .unwrap()
                .expect("retained WAL and COW clone support");
            valid_pairs(&copy, 4).await;
            barca_model::errln!(
                "page-copy size comparison: {} database bytes, {} WAL bytes and {} page bytes read",
                evidence.file.size,
                changed.wal_bytes_read,
                changed.page_bytes_read
            );
            measured.push((changed.wal_bytes_read, changed.page_bytes_read));
        }
        assert_eq!(measured[0], measured[1]);
        assert!(measured[0].0 < 65536 && measured[0].1 < 65536);
    }

    #[tokio::test]
    async fn a_full_copy_keeps_its_own_boundary_when_another_connection_commits_between_steps() {
        let (dir, path, _db, conn, base, evidence) = fixture(8388608).await;
        if !has_clone(&base, dir.path()) {
            return;
        }
        pairs(&conn, 0, 4).await;
        let frozen = dir.path().join("frozen.db");
        File::create(&frozen).unwrap();
        let mut backup =
            super::super::online_backup::Backup::open_tracked(Path::new(&path), &frozen)
                .await
                .unwrap();
        let mut next = 4;
        while backup.step().unwrap() != libsql::ffi::SQLITE_DONE {
            // This connection bypasses Barca's file lock, exactly as a foreign SQLite
            // writer does. Both rows commit together between two copy steps.
            pairs(&conn, next, next + 1).await;
            next += 1;
            assert!(
                next < 20,
                "copy restarted instead of retaining its snapshot"
            );
        }
        assert!(next > 4, "fixture must need multiple copy steps");
        let source = backup
            .source(Path::new(&path), &frozen)
            .expect("the original snapshot still has its WAL prefix");
        drop(backup);
        valid_pairs(&frozen, 4).await;
        let new_evidence = source.bind(&frozen).unwrap();
        drop(evidence);
        let latest = dir.path().join("latest.db");
        let changed = copy_changed_backup(&path, &frozen, &latest, &new_evidence, Until::done())
            .await
            .unwrap()
            .expect("intervening commits remain in the retained WAL");
        valid_pairs(&latest, next as u64).await;
        assert!(changed.wal_bytes_read < 65536);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn unsupported_cross_filesystem_clone_leaves_full_copy_fallback_available() {
        if !Path::new("/dev/shm").is_dir() {
            return;
        }
        let (_dir, path, _db, conn, base, evidence) = fixture(1048576).await;
        let other = tempfile::tempdir_in("/dev/shm").unwrap();
        if fs::metadata(other.path()).unwrap().dev() == fs::metadata(&base).unwrap().dev() {
            return;
        }
        pairs(&conn, 0, 2).await;
        let copy = other.path().join("fallback.db");
        assert!(
            copy_changed_backup(&path, &base, &copy, &evidence, Until::done())
                .await
                .unwrap()
                .is_none()
        );
        assert!(!copy.exists());
        super::super::copy_for_backup(&path, &copy, None, Until::done())
            .await
            .unwrap()
            .unwrap();
        valid_pairs(&copy, 2).await;
    }
}
