//! SQLite's incremental backup interface, using the very same SQLite VFS as libsql.
//!
//! **One snapshot per copy.** A database in WAL mode is copied inside one read transaction of
//! the source connection ([`Connection::pin`]): the copy is of the database as it was when the
//! transaction began, and commits made meanwhile, by any connection of any process, go to the
//! log and do not touch it. Without the transaction SQLite starts the copy again at page one
//! whenever another connection commits between two steps, so a copy that takes longer than
//! the time between two commits never ended: a run's own main thread commits at each phase it
//! prepares, and on a database of gigabytes the copy takes longer than a phase (#1272). The
//! price is the log: it cannot be folded past the snapshot while the copy reads, so it grows
//! by what is committed meanwhile and is folded after.
//!
//! A database in another journal mode has no snapshot to hold (a read transaction there
//! would keep every writer out), so it is copied as before: a few pages per step, started
//! again by a commit, and in one step after three restarts.
use super::*;
use libsql::ffi;
use std::ffi::{CStr, CString};
use std::os::unix::ffi::OsStrExt;

pub(super) struct Connection(*mut ffi::sqlite3);

// FULLMUTEX connections have one owner; a backup lease can move that owner into a mutex.
unsafe impl Send for Connection {}

impl Connection {
    fn open(path: &Path, flags: i32) -> Result<Self, BarcaError> {
        let path = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| BarcaError::Db("invalid backup path".into()))?;
        let mut handle = std::ptr::null_mut();
        // SQLite returns an owned handle (possibly null on OOM) even on failure.
        let rc = unsafe {
            ffi::sqlite3_open_v2(
                path.as_ptr(),
                &mut handle,
                flags | ffi::SQLITE_OPEN_FULLMUTEX,
                std::ptr::null(),
            )
        };
        let conn = Self(handle);
        if rc != ffi::SQLITE_OK {
            return Err(conn.error());
        }
        Ok(conn)
    }

    /// Whether the database is in WAL mode.
    fn wal(&self) -> Result<bool, BarcaError> {
        let mut stmt = std::ptr::null_mut();
        let sql = c"PRAGMA main.journal_mode";
        let rc = unsafe {
            ffi::sqlite3_prepare_v2(self.0, sql.as_ptr(), -1, &mut stmt, std::ptr::null_mut())
        };
        if rc != ffi::SQLITE_OK {
            return Err(self.error());
        }
        let mode = unsafe {
            if ffi::sqlite3_step(stmt) == ffi::SQLITE_ROW {
                let text = ffi::sqlite3_column_text(stmt, 0);
                (!text.is_null()).then(|| {
                    CStr::from_ptr(text.cast())
                        .to_string_lossy()
                        .to_ascii_lowercase()
                })
            } else {
                None
            }
        };
        let rc = unsafe { ffi::sqlite3_finalize(stmt) };
        match mode {
            Some(mode) => Ok(mode == "wal"),
            None if rc != ffi::SQLITE_OK => Err(self.error()),
            None => Ok(false),
        }
    }

    /// Begin a read transaction and read from the database, which fixes the snapshot every
    /// later read of this connection sees until it closes. `false` when the database is not
    /// in WAL mode: nothing is held then.
    fn pin(&self) -> Result<bool, BarcaError> {
        // The first connection after the last one closed rebuilds the log's index under a
        // lock for a moment; wait for that instead of failing.
        unsafe { ffi::sqlite3_busy_timeout(self.0, 5000) };
        if !self.wal()? {
            return Ok(false);
        }
        let rc = unsafe {
            ffi::sqlite3_exec(
                self.0,
                c"BEGIN; SELECT count(*) FROM sqlite_schema;".as_ptr(),
                None,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        if rc != ffi::SQLITE_OK {
            return Err(self.error());
        }
        Ok(true)
    }

    fn error(&self) -> BarcaError {
        // sqlite3_errmsg accepts a null handle (out of memory).
        let message = unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(self.0)) };
        BarcaError::Db(format!(
            "online metadata backup: {}",
            message.to_string_lossy()
        ))
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_close(self.0);
        }
    }
}

pub(super) struct Backup {
    handle: *mut ffi::sqlite3_backup,
    dest: Connection,
    _source: Option<Connection>,
    copied_pages: i32,
    restarts: u32,
    /// The source connection holds one snapshot for the whole copy ([`Connection::pin`]).
    pinned: bool,
    activity: super::read_activity::BackupReader,
    origin: Option<super::page_copy::Origin>,
}

/// Pages per step under a snapshot: 4 MiB of 4 KiB pages. Nothing can restart the copy, so a
/// step is only as short as the caller's deadline and its other tasks need.
const PINNED_STEP_PAGES: i32 = 1024;

/// Copies started again by a commit beside them, in this process (a database not in WAL mode;
/// a test counts them).
pub(super) static RESTARTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
// Exclusive ownership, serialized connections, and no shared access across tasks.
unsafe impl Send for Backup {}

impl Backup {
    pub(super) async fn open(source: &Path, dest: &Path) -> Result<Self, BarcaError> {
        Self::open_inner(source, dest, false).await
    }

    pub(super) async fn open_tracked(source: &Path, dest: &Path) -> Result<Self, BarcaError> {
        Self::open_inner(source, dest, true).await
    }

    async fn open_inner(source: &Path, dest: &Path, track: bool) -> Result<Self, BarcaError> {
        initialize_libsql().await?;
        let activity = super::read_activity::BackupReader::new(source);
        let before = track
            .then(|| super::page_copy::Origin::before(source))
            .flatten();
        let source_path = source;
        let source = Connection::open(source, ffi::SQLITE_OPEN_READONLY)?;
        let pinned = source.pin()?;
        let origin = before
            .filter(|_| pinned)
            .and_then(|origin| origin.pinned(source_path));
        if pinned {
            activity.hold();
        }
        let dest = Connection::open(dest, ffi::SQLITE_OPEN_READWRITE)?;
        let handle = unsafe {
            ffi::sqlite3_backup_init(dest.0, c"main".as_ptr(), source.0, c"main".as_ptr())
        };
        if handle.is_null() {
            return Err(dest.error());
        }
        Ok(Self {
            handle,
            dest,
            _source: Some(source),
            copied_pages: 0,
            restarts: 0,
            pinned,
            activity,
            origin,
        })
    }

    /// Transfer the exact pinned reader into a lease; do not infer coverage after a reset.
    pub(super) fn source(
        &mut self,
        path: &Path,
        copy: &Path,
    ) -> Option<super::page_copy::BackupSource> {
        let (page_size, pages) = super::page_copy::geometry(copy).ok()?;
        let source = self.origin.as_ref()?.finish(path, page_size, pages)?;
        if self.handle.is_null() {
            return None;
        }
        // Finish the backup before transferring its source connection. A live backup
        // handle would otherwise keep sqlite3_close busy when the lease is released.
        let handle = std::mem::replace(&mut self.handle, std::ptr::null_mut());
        if unsafe { ffi::sqlite3_backup_finish(handle) } != ffi::SQLITE_OK {
            return None;
        }
        Some(source.with_raw_lease(self._source.take()?, path))
    }

    pub(super) fn step(&mut self) -> Result<i32, BarcaError> {
        // Under a snapshot the source's read transaction stays open between steps. Without
        // one there is no enclosing transaction: SQLite releases the source lock on return.
        let pages = if self.pinned {
            PINNED_STEP_PAGES
        } else if self.restarts >= 3 {
            -1
        } else {
            64
        };
        let _active = (!self.pinned).then(|| self.activity.stepping());
        let rc = unsafe { ffi::sqlite3_backup_step(self.handle, pages) };
        if rc == ffi::SQLITE_OK {
            let copied = unsafe {
                ffi::sqlite3_backup_pagecount(self.handle)
                    - ffi::sqlite3_backup_remaining(self.handle)
            };
            // An external commit restarts SQLite at page one. Ordinary steps
            // always advance until DONE, even when the database grows.
            if copied <= self.copied_pages {
                self.restarts += 1;
                RESTARTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                barca_model::errln!(
                    "[barca] metadata backup restarted {} time(s){}",
                    self.restarts,
                    if self.restarts == 3 {
                        "; finishing in a single step"
                    } else {
                        ""
                    }
                );
            }
            self.copied_pages = copied;
        }
        match rc {
            ffi::SQLITE_DONE | ffi::SQLITE_OK | ffi::SQLITE_BUSY | ffi::SQLITE_LOCKED => Ok(rc),
            _ => Err(self.dest.error()),
        }
    }
}
impl Drop for Backup {
    fn drop(&mut self) {
        // Exactly once, before either of the owned connections closes.
        unsafe {
            if !self.handle.is_null() {
                ffi::sqlite3_backup_finish(self.handle);
            }
        }
    }
}
