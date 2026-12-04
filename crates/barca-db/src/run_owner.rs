//! Whether the process that started a `running` run is gone, decided only from what this
//! process can observe.
//!
//! A run row records the coordinator's pid and host name (#220): a `running` row on this host
//! whose pid is gone is `interrupted`. In a container that never fires (#290): the
//! coordinator is pid 1, the next start is pid 1 again ("alive"), and the host name changes
//! with every start ("another machine's run").
//!
//! The rule here has three answers ([`Owner`]), and the third is the default. A run is
//! `interrupted` only on an observation that can only be made when its process is gone.
//! Whenever that observation cannot be made, by this process, on this kernel, through this
//! filesystem, the answer is [`Owner::Unknown`] and the run stays `running`. Who the reader
//! and the owner say they are (machine id, host name) never decides anything by itself.
//!
//! Two things can be observed:
//!
//! - **The process table**, when the reader is on the owner's kernel (same boot id) and in
//!   its pid namespace: no process with the owner's pid, or one with another start time,
//!   means the owner is gone. Start ticks are compared only when both time namespace
//!   identities are known and equal. (A restarted container often gets the pid namespace number of
//!   the one it replaces; a number is only handed out again after its namespace, and every
//!   process in it, is gone, so the lookup is right then as well.)
//! - **The marker**: a FIFO the owner created in the project directory
//!   (`run-owners/<token>.fifo`) and holds open for reading for as long as it has a run in
//!   flight. The kernel closes it when the process ends, however it ended, and opening a
//!   FIFO for writing without blocking fails with `ENXIO` exactly when no process has it
//!   open for reading. That is one kernel's bookkeeping for one inode, so "no reader" means
//!   something only when the reader shows that it reaches the inode the owner held
//!   ([`judge`] says how for each case).
//!
//! The rules ([`judge`]):
//!
//! 1. **Same kernel, same pid namespace.** The process table decides. The marker is not
//!    asked to confirm it. Something other than the owner can hold a marker open (Docker
//!    Desktop's file sharing does, on the host, once a container has looked at the file),
//!    and that would keep a killed run `running` on the machine it ran on. Nor would
//!    asking help in the one case where a boot id does not name one kernel: two machines
//!    resumed from the same memory snapshot. Their process tables differ once a process
//!    dies on one of them, and a FIFO on a directory they share over the network has its
//!    readers counted by each kernel separately, so the marker agrees with the table on
//!    both. That case is not decidable from either machine and is the stated limit.
//! 2. **Same kernel, another pid namespace** (two containers, a container and its Linux
//!    host). The marker decides, when it is the same inode: same device and inode number,
//!    and the same file handle (Linux, `name_to_handle_at`) or a local disk (macOS, which
//!    has no handles). Docker Desktop's bind mounts give no file handle: `Unknown`.
//! 3. **Another kernel** (the boot ids differ). A process there cannot be observed, with one
//!    exception: the kernel it ran on has shut down. That is established from the marker
//!    alone: both the owner and the reader see it on a local disk filesystem (not a network
//!    or VM-shared mount; "cannot tell" counts as not local), it is the same filesystem
//!    and inode, and it has no reader. A local disk is mounted by one kernel at a time, so
//!    the reader's kernel is the one that has it now, the owner's had it before, and the
//!    owner's kernel, with every process on it, is gone. An owner still alive on another
//!    machine, a clone or the host of this container, reached the directory through a
//!    mount that is not local on one side or the other, and the rule does not apply.
//!
//! What rule 3 cannot tell apart is a block-for-block copy of the disk (a cloned or
//! restored virtual machine) taken while the run was going: the copy has the marker, same
//! filesystem and inode, with no reader. The copy's own history then says `interrupted`
//! for that run, which in that copy of the history it is.
//!
//! Nothing depends on a clock, so a suspended laptop, a stopped process (it keeps its pid
//! and its open files) or a clock step cannot make a live run look dead, and a killed run
//! reads `interrupted` at once.
//!
//! Readers never write: [`System`] opens and closes the marker, nothing else. The marker is
//! removed by its owner when its runs have ended, and otherwise by a starting run
//! ([`sweep`]) once no `running` row names it, never on a judgement about liveness.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

/// The directory of owner markers, next to the metadata database.
const DIR: &str = "run-owners";

/// What this process can establish about the process that owns a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Owner {
    /// It exists.
    Alive,
    /// It does not exist any more.
    Gone,
    /// Neither can be established from here. The run stays `running`.
    Unknown,
}

/// Who started a run: what the starting process knew about itself. Stored as JSON in
/// `runs.owner`. Every field may be empty or absent when it could not be read; a rule that
/// needs it then does not apply.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Identity {
    /// The running kernel: random per boot, the same in every container on it.
    #[serde(default)]
    pub boot: String,
    /// The machine, across restarts. Empty in most containers.
    #[serde(default)]
    pub machine: String,
    /// The pid namespace (Linux), as `readlink /proc/self/ns/pid` gives it.
    #[serde(default)]
    pub pidns: String,
    /// The time namespace (Linux): process start times are shown relative to it.
    #[serde(default)]
    pub timens: String,
    /// The process's start time in clock ticks since boot (Linux, `/proc/<pid>/stat`).
    #[serde(default)]
    pub start: Option<u64>,
    /// The marker FIFO this process holds open in the project directory, if it has one.
    #[serde(default)]
    pub fifo: Option<FifoId>,
}

/// A marker FIFO as its owner saw it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FifoId {
    /// `run-owners/<token>.fifo`.
    pub token: String,
    pub dev: u64,
    pub ino: u64,
    /// The kernel's handle for the inode (Linux). `None` where the filesystem gives none.
    #[serde(default)]
    pub handle: Option<String>,
    /// The filesystem it is on, by an id that outlasts a restart (the volume's UUID on
    /// macOS, `statfs`'s id on Linux). Empty when there is none.
    #[serde(default)]
    pub fs: String,
    /// Whether that is a local disk filesystem as far as the owner could tell.
    #[serde(default)]
    pub local: bool,
}

/// What the reading process is.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Here {
    pub boot: String,
    pub machine: String,
    pub host: String,
    pub pidns: String,
    pub timens: String,
    /// Whether this system names inodes by file handles (Linux). Where it does, a marker
    /// without one cannot be verified; where it does not (macOS), a local disk's device
    /// and inode number have to do.
    pub handles: bool,
}

/// What a lookup of a pid in the reader's process table shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Process {
    /// No process has this pid.
    Absent,
    /// One has, started at this time (`None` when the start time cannot be read).
    Present(Option<u64>),
}

/// What the reader sees of a marker FIFO.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Marker {
    /// No such file here.
    Missing,
    /// The file is here.
    Present {
        dev: u64,
        ino: u64,
        handle: Option<String>,
        /// Whether a process has it open for reading; `None` when that could not be asked
        /// (it is not a FIFO, or it changed while it was asked).
        reader: Option<bool>,
        /// The filesystem's lasting id; empty when there is none.
        fs: String,
        /// Whether it is on a local disk filesystem: one that one kernel at a time has
        /// mounted. False for network and VM-shared mounts and whenever it cannot be told.
        local: bool,
    },
}

/// What [`judge`] asks of the machine. The real one is [`System`]; tests supply their own.
pub(crate) trait Observer {
    fn here(&self) -> Here;
    fn process(&self, pid: i64) -> Process;
    fn marker(&self, token: &str) -> Marker;
}

/// What the reader's view of the marker establishes about the owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Witness {
    /// It is the owner's inode on this kernel and a process has it open for reading.
    Held,
    /// It is the owner's inode on this kernel and no process has it open for reading.
    Free,
    /// It is not there, not verifiably the owner's, or could not be asked.
    Silent,
}

/// The marker as a witness on the owner's own kernel (rules 1 and 2): the same device and
/// inode number, and the same file handle, or, where neither side has handles (macOS), a
/// local disk.
fn witness(fifo: Option<&FifoId>, seen: &Marker, handles: bool) -> Witness {
    let (
        Some(fifo),
        Marker::Present {
            dev,
            ino,
            handle,
            reader,
            local,
            ..
        },
    ) = (fifo, seen)
    else {
        return Witness::Silent;
    };
    let same_inode = *dev == fifo.dev
        && *ino == fifo.ino
        && match (&fifo.handle, handle) {
            (Some(theirs), Some(ours)) => theirs == ours,
            (None, None) => !handles && *local && fifo.local,
            _ => false,
        };
    match (same_inode, reader) {
        (true, Some(true)) => Witness::Held,
        (true, Some(false)) => Witness::Free,
        _ => Witness::Silent,
    }
}

/// Rule 3's observation: the kernel the owner ran on has shut down. Both sides see the
/// marker on a local disk filesystem, it is the same filesystem and the same inode, and
/// nobody on this kernel has it open. (The device number is not compared: it can change
/// from one boot to the next.)
fn owners_kernel_is_gone(fifo: Option<&FifoId>, seen: &Marker) -> bool {
    let (
        Some(fifo),
        Marker::Present {
            ino,
            handle,
            reader,
            fs,
            local,
            ..
        },
    ) = (fifo, seen)
    else {
        return false;
    };
    fifo.local
        && *local
        && !fifo.fs.is_empty()
        && fifo.fs == *fs
        && fifo.ino == *ino
        && fifo.handle == *handle
        && *reader == Some(false)
}

/// The rule (see the module docs). `pid` is the run row's.
///
/// `Gone` is returned in three places, each on an observation: the process table of the
/// owner's kernel and namespace shows no such process; the owner's marker has no reader on the owner's kernel; the owner's kernel
/// has shut down.
pub(crate) fn judge(pid: Option<i64>, id: &Identity, on: &dyn Observer) -> Owner {
    let here = on.here();
    if id.boot.is_empty() || here.boot.is_empty() {
        return Owner::Unknown;
    }
    let fifo = id.fifo.as_ref();
    let seen = match fifo {
        Some(fifo) => on.marker(&fifo.token),
        None => Marker::Missing,
    };

    // 3. Another kernel.
    if id.boot != here.boot {
        // Two different machines never have the same local disk; when both name
        // themselves and the names differ, something is not as it seems.
        let other_machine =
            !id.machine.is_empty() && !here.machine.is_empty() && id.machine != here.machine;
        return if !other_machine && owners_kernel_is_gone(fifo, &seen) {
            Owner::Gone
        } else {
            Owner::Unknown
        };
    }

    let witness = witness(fifo, &seen, here.handles);

    // 1. This kernel and this pid namespace: the process table answers. A namespace that
    // could not be read is not known to be the same one. A missing pid is conclusive
    // regardless of time namespace; start ticks require a proven shared time namespace.
    if let Some(pid) = pid
        && !id.pidns.is_empty()
        && id.pidns == here.pidns
    {
        let gone = match (on.process(pid), id.start) {
            (Process::Absent, _) => Some(true),
            (Process::Present(Some(now)), Some(then))
                if !id.timens.is_empty() && id.timens == here.timens =>
            {
                Some(now != then)
            }
            // A process has the pid and it cannot be told whether it is the same one.
            (Process::Present(_), _) => None,
        };
        match gone {
            Some(true) => return Owner::Gone,
            Some(false) => return Owner::Alive,
            None => {}
        }
    }

    // 2. This kernel: the marker.
    match witness {
        Witness::Held => Owner::Alive,
        Witness::Free => Owner::Gone,
        Witness::Silent => Owner::Unknown,
    }
}

/// Judge the owner recorded in `owner_json` (the `runs.owner` column). Anything that does
/// not parse is [`Owner::Unknown`].
pub(crate) fn judge_json(pid: Option<i64>, owner_json: &str, on: &dyn Observer) -> Owner {
    match serde_json::from_str::<Identity>(owner_json) {
        Ok(id) => judge(pid, &id, on),
        Err(_) => Owner::Unknown,
    }
}

/// Whether the run recorded with `pid`, `host` and `owner_json` (the `runs.owner` column) was
/// started by this process: its pid, and the same kernel, pid namespace and start time (or,
/// for a row that recorded no owner, the same host).
pub(crate) fn is_this_process(pid: Option<i64>, host: &str, owner_json: &str) -> bool {
    let me = i64::from(std::process::id());
    if pid != Some(me) {
        return false;
    }
    if owner_json.is_empty() {
        return host == barca_model::process::local_host();
    }
    match serde_json::from_str::<Identity>(owner_json) {
        Ok(id) => {
            id.boot == sys::boot_id()
                && id.pidns == sys::namespace("pid")
                && id.start == sys::start_time(me)
        }
        Err(_) => false,
    }
}

/// The marker token named by a `runs.owner` value, if any.
pub fn token_of(owner_json: &str) -> Option<String> {
    serde_json::from_str::<Identity>(owner_json)
        .ok()
        .and_then(|id| id.fifo)
        .map(|fifo| fifo.token)
        .filter(|token| is_token(token))
}

/// True for a string that can be a marker token. Tokens are read back from the database,
/// which may have come from anywhere, and become part of a file name.
fn is_token(token: &str) -> bool {
    token.len() == 32 && token.bytes().all(|b| b.is_ascii_hexdigit())
}

fn dir_for(db_path: &str) -> PathBuf {
    // A read view's link is in a temp dir: the markers are beside the database it reads.
    Path::new(crate::db::database_of(db_path).as_ref())
        .parent()
        .unwrap_or_else(|| Path::new(""))
        .join(DIR)
}

fn marker_path(dir: &Path, token: &str) -> PathBuf {
    dir.join(format!("{token}.fifo"))
}

// ─── The real machine ─────────────────────────────────────────────────────────

/// What this process observes, for markers in the directory of one database.
pub(crate) struct System {
    dir: PathBuf,
}

impl System {
    pub(crate) fn for_db(db_path: &str) -> Self {
        Self {
            dir: dir_for(db_path),
        }
    }
}

impl Observer for System {
    fn here(&self) -> Here {
        Here {
            boot: sys::boot_id(),
            machine: sys::machine_id(),
            host: barca_model::process::local_host(),
            pidns: sys::namespace("pid"),
            timens: sys::namespace("time"),
            handles: cfg!(target_os = "linux"),
        }
    }

    fn process(&self, pid: i64) -> Process {
        sys::process(pid)
    }

    fn marker(&self, token: &str) -> Marker {
        if !is_token(token) {
            return Marker::Missing;
        }
        sys::marker(&marker_path(&self.dir, token))
    }
}

/// Whether a process has the FIFO at `path` open for reading: `Some(true)`, `Some(false)`
/// (`ENXIO`), or `None` when the open failed for another reason. Opens for writing without
/// blocking and closes again; nothing is written.
fn has_reader(path: &Path) -> Option<bool> {
    use std::os::unix::fs::OpenOptionsExt;
    match fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
    {
        Ok(_) => Some(true),
        Err(e) if e.raw_os_error() == Some(libc::ENXIO) => Some(false),
        Err(_) => None,
    }
}

mod sys {
    use super::{Marker, Process, has_reader};
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    use std::path::Path;

    #[cfg(not(target_os = "macos"))]
    fn read_trimmed(path: &str) -> String {
        std::fs::read_to_string(path)
            .map(|s| s.trim().to_string())
            .unwrap_or_default()
    }

    #[cfg(target_os = "macos")]
    fn sysctl_string(name: &str) -> String {
        let Ok(name) = std::ffi::CString::new(name) else {
            return String::new();
        };
        let mut buf = [0u8; 128];
        let mut len = buf.len();
        // SAFETY: `buf` is `len` bytes long and the kernel writes at most `len` bytes.
        let rc = unsafe {
            libc::sysctlbyname(
                name.as_ptr(),
                buf.as_mut_ptr().cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 {
            return String::new();
        }
        let end = buf[..len].iter().position(|&b| b == 0).unwrap_or(len);
        String::from_utf8_lossy(&buf[..end]).trim().to_string()
    }

    /// Identifies the running kernel: random per boot.
    pub(super) fn boot_id() -> String {
        #[cfg(target_os = "macos")]
        {
            sysctl_string("kern.bootsessionuuid")
        }
        #[cfg(not(target_os = "macos"))]
        {
            read_trimmed("/proc/sys/kernel/random/boot_id")
        }
    }

    /// Identifies the machine across restarts, where it has such an id.
    pub(super) fn machine_id() -> String {
        #[cfg(target_os = "macos")]
        {
            sysctl_string("kern.uuid")
        }
        #[cfg(not(target_os = "macos"))]
        {
            read_trimmed("/etc/machine-id")
        }
    }

    /// A namespace of this process (`pid`, `time`), as the kernel names it; empty when it
    /// cannot be read. macOS has one process table for everything: its pid namespace is
    /// `host`, and it has no other.
    pub(super) fn namespace(kind: &str) -> String {
        if cfg!(target_os = "macos") {
            return if kind == "pid" { "host" } else { "" }.to_string();
        }
        std::fs::read_link(format!("/proc/self/ns/{kind}"))
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default()
    }

    /// True when `/proc` shows this process's own pid namespace: the pid `/proc/self` gives
    /// is the one `getpid` gives, and the process has no other (`NSpid` lists one number
    /// per nested namespace, outermost first as `/proc` sees it). A `/proc` mounted for
    /// another namespace numbers processes differently, and looking a pid up in it would
    /// find some other process.
    fn proc_is_ours() -> bool {
        let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
            return false;
        };
        let me = std::process::id().to_string();
        status
            .lines()
            .find_map(|line| line.strip_prefix("NSpid:"))
            .is_some_and(|pids| pids.split_whitespace().eq([me.as_str()]))
    }

    /// The start time of a process, in clock ticks since boot (Linux only), when `/proc`
    /// can be trusted to mean the same pids as this process does.
    pub(super) fn start_time(pid: i64) -> Option<u64> {
        if !proc_is_ours() {
            return None;
        }
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // The second field is the command in parentheses and may itself contain spaces and
        // parentheses; the start time is the 20th field after it.
        let after = &stat[stat.rfind(')')? + 1..];
        after.split_whitespace().nth(19)?.parse().ok()
    }

    pub(super) fn process(pid: i64) -> Process {
        let Ok(raw) = libc::pid_t::try_from(pid) else {
            return Process::Present(None);
        };
        if raw <= 0 {
            return Process::Present(None);
        }
        // SAFETY: signal 0 sends nothing; it only checks that the pid exists.
        let rc = unsafe { libc::kill(raw, 0) };
        let absent = rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
        if absent {
            Process::Absent
        } else {
            Process::Present(start_time(pid))
        }
    }

    /// The kernel's handle for the inode at `path` (Linux): on every filesystem that has
    /// one it names the inode itself, where an inode number may not.
    #[cfg(target_os = "linux")]
    pub(super) fn file_handle(path: &Path) -> Option<String> {
        use std::os::unix::ffi::OsStrExt;
        const MAX: usize = 128;
        // struct file_handle { unsigned int handle_bytes; int handle_type; char f_handle[]; }
        #[repr(C)]
        struct Handle {
            bytes: libc::c_uint,
            kind: libc::c_int,
            data: [u8; MAX],
        }
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut handle = Handle {
            bytes: MAX as libc::c_uint,
            kind: 0,
            data: [0; MAX],
        };
        let mut mount_id: libc::c_int = 0;
        // SAFETY: `handle` has room for the `MAX` bytes it announces, and the path is a
        // NUL-terminated string.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_name_to_handle_at,
                libc::AT_FDCWD,
                c_path.as_ptr(),
                &mut handle as *mut Handle,
                &mut mount_id as *mut libc::c_int,
                0,
            )
        };
        if rc != 0 {
            return None;
        }
        let len = (handle.bytes as usize).min(MAX);
        let hex: String = handle.data[..len]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        Some(format!("{}:{hex}", handle.kind))
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn file_handle(_path: &Path) -> Option<String> {
        None
    }

    fn c_path(path: &Path) -> Option<std::ffi::CString> {
        use std::os::unix::ffi::OsStrExt;
        std::ffi::CString::new(path.as_os_str().as_bytes()).ok()
    }

    /// Whether `path` is on a local disk filesystem, and that filesystem's lasting id.
    /// "Local" is a filesystem that one kernel at a time has mounted from a disk: not a
    /// network mount, not a directory a virtual machine shares with its host. Anything
    /// that is not known to be one is not local.
    #[cfg(target_os = "macos")]
    pub(super) fn filesystem(path: &Path) -> (bool, String) {
        let Some(c_path) = c_path(path) else {
            return (false, String::new());
        };
        // SAFETY: `statfs` fills the struct it is given; the path is NUL-terminated.
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statfs(c_path.as_ptr(), &mut st) } != 0 {
            return (false, String::new());
        }
        let local = (st.f_flags & libc::MNT_LOCAL as u32) != 0;

        // The volume's UUID: the device number in `statfs` can change between boots.
        #[repr(C)]
        struct VolumeUuid {
            length: u32,
            uuid: [u8; 16],
        }
        // SAFETY: an all-zero `attrlist` is a valid one to fill in.
        let mut attrs: libc::attrlist = unsafe { std::mem::zeroed() };
        attrs.bitmapcount = libc::ATTR_BIT_MAP_COUNT;
        attrs.volattr = libc::ATTR_VOL_INFO | libc::ATTR_VOL_UUID;
        let mut out = VolumeUuid {
            length: 0,
            uuid: [0; 16],
        };
        // SAFETY: the buffer is as large as the size passed, and the attributes asked for
        // (a length and one 16-byte UUID) fit it.
        let rc = unsafe {
            libc::getattrlist(
                c_path.as_ptr(),
                (&mut attrs as *mut libc::attrlist).cast(),
                (&mut out as *mut VolumeUuid).cast(),
                std::mem::size_of::<VolumeUuid>(),
                0,
            )
        };
        let complete = rc == 0 && out.length as usize >= std::mem::size_of::<VolumeUuid>();
        if !complete || out.uuid == [0; 16] {
            return (local, String::new());
        }
        let hex: String = out.uuid.iter().map(|b| format!("{b:02x}")).collect();
        (local, hex)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn filesystem(path: &Path) -> (bool, String) {
        // The disk filesystems: each is mounted from a block device by one kernel.
        const LOCAL: [i64; 6] = [
            0xEF53,      // ext2, ext3, ext4
            0x5846_5342, // xfs
            0x9123_683E, // btrfs
            0xF2F5_2010, // f2fs
            0x2FC1_2FC1, // zfs
            0xCA45_1A4E, // bcachefs
        ];
        let Some(c_path) = c_path(path) else {
            return (false, String::new());
        };
        // SAFETY: `statfs` fills the struct it is given; the path is NUL-terminated.
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statfs(c_path.as_ptr(), &mut st) } != 0 {
            return (false, String::new());
        }
        let local = LOCAL.contains(&(st.f_type as i64 & 0xFFFF_FFFF));
        // SAFETY: `fsid_t` is two C ints on Linux.
        let id: [libc::c_int; 2] = unsafe { std::mem::transmute(st.f_fsid) };
        let fs = if id == [0, 0] {
            String::new()
        } else {
            format!("{:08x}{:08x}", id[0] as u32, id[1] as u32)
        };
        (local, fs)
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    pub(super) fn filesystem(_path: &Path) -> (bool, String) {
        (false, String::new())
    }

    pub(super) fn marker(path: &Path) -> Marker {
        let Ok(before) = std::fs::symlink_metadata(path) else {
            return Marker::Missing;
        };
        if !before.file_type().is_fifo() {
            // Something else has the name: nothing can be asked of it.
            return Marker::Present {
                dev: before.dev(),
                ino: before.ino(),
                handle: None,
                reader: None,
                fs: String::new(),
                local: false,
            };
        }
        let handle = file_handle(path);
        let reader = has_reader(path);
        // The same file before and after the question, or the answer is about another one.
        let unchanged = std::fs::symlink_metadata(path)
            .is_ok_and(|after| after.dev() == before.dev() && after.ino() == before.ino());
        let (local, fs) = filesystem(path);
        Marker::Present {
            dev: before.dev(),
            ino: before.ino(),
            handle,
            reader: if unchanged { reader } else { None },
            fs,
            local,
        }
    }
}

// ─── The owner's side ─────────────────────────────────────────────────────────

/// What this process holds for the runs it has in flight in one directory.
struct Session {
    /// The `runs.owner` value of its runs.
    owner_json: String,
    token: Option<String>,
    /// The read end of the marker FIFO. Closed (by the kernel, at the latest) when the
    /// process ends.
    _reader: Option<File>,
    runs: HashSet<String>,
}

static SESSIONS: Mutex<Option<HashMap<PathBuf, Session>>> = Mutex::new(None);

/// A random 32-digit hex token.
fn new_token() -> String {
    use std::hash::{BuildHasher, Hasher};
    // `RandomState` is keyed from the operating system's random source.
    let random = |salt: u64| {
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u64(salt);
        hasher.finish()
    };
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!(
        "{:016x}{:016x}",
        random(nanos),
        random(u64::from(std::process::id()))
    )
}

/// Create the marker FIFO and hold its read end. `None` when the directory cannot hold one
/// or a FIFO does not behave as one here: the run is then judged without it.
fn hold_marker(dir: &Path) -> Option<(FifoId, File)> {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    fs::create_dir_all(dir).ok()?;
    let token = new_token();
    let path = marker_path(dir, &token);
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: the path is a NUL-terminated string.
    if unsafe { libc::mkfifo(c_path.as_ptr(), 0o644) } != 0 {
        return None;
    }
    let held = (|| {
        // Before anybody reads it, a writer must be refused; once this process does, a
        // writer must get in. Otherwise the file says nothing about its owner.
        if has_reader(&path) != Some(false) {
            return None;
        }
        // `O_NONBLOCK`: opening the read end of a FIFO otherwise waits for a writer. The
        // standard library opens with `O_CLOEXEC`, so no child process inherits it.
        let reader = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)
            .ok()?;
        if has_reader(&path) != Some(true) {
            return None;
        }
        let meta = fs::symlink_metadata(&path).ok()?;
        let (local, fs) = sys::filesystem(&path);
        let id = FifoId {
            token,
            dev: meta.dev(),
            ino: meta.ino(),
            handle: sys::file_handle(&path),
            fs,
            local,
        };
        Some((id, reader))
    })();
    if held.is_none() {
        fs::remove_file(&path).ok();
    }
    held
}

/// This process as the owner of a run it is about to start in the directory of `db_path`:
/// the value for `runs.owner`. Empty when not even the kernel can be identified; such a run
/// is judged by pid and host name, as before.
///
/// The first run of a process in a directory creates the marker; further runs share it.
pub(crate) fn claim(db_path: &str, run_id: &str) -> String {
    let dir = dir_for(db_path);
    let mut sessions = SESSIONS.lock().unwrap_or_else(|p| p.into_inner());
    let sessions = sessions.get_or_insert_with(HashMap::new);
    if let Some(session) = sessions.get_mut(&dir) {
        let marker_there = session
            .token
            .as_ref()
            .is_none_or(|token| marker_path(&dir, token).exists());
        if marker_there {
            session.runs.insert(run_id.to_string());
            return session.owner_json.clone();
        }
        // Somebody removed the marker: start over with a new one.
        sessions.remove(&dir);
    }
    let boot = sys::boot_id();
    if boot.is_empty() {
        return String::new();
    }
    let held = hold_marker(&dir);
    let identity = Identity {
        boot,
        machine: sys::machine_id(),
        pidns: sys::namespace("pid"),
        timens: sys::namespace("time"),
        start: sys::start_time(i64::from(std::process::id())),
        fifo: held.as_ref().map(|(id, _)| id.clone()),
    };
    let owner_json = serde_json::to_string(&identity).unwrap_or_default();
    sessions.insert(
        dir,
        Session {
            owner_json: owner_json.clone(),
            token: held.as_ref().map(|(id, _)| id.token.clone()),
            _reader: held.map(|(_, reader)| reader),
            runs: HashSet::from([run_id.to_string()]),
        },
    );
    owner_json
}

/// A run of this process has recorded its outcome. When it was the last one in flight in
/// its directory, the marker is removed: its owner needs no witness any more.
pub fn release(db_path: &str, run_id: &str) {
    let dir = dir_for(db_path);
    let mut sessions = SESSIONS.lock().unwrap_or_else(|p| p.into_inner());
    let Some(sessions) = sessions.as_mut() else {
        return;
    };
    let Some(session) = sessions.get_mut(&dir) else {
        return;
    };
    session.runs.remove(run_id);
    if !session.runs.is_empty() {
        return;
    }
    if let Some(session) = sessions.remove(&dir)
        && let Some(token) = &session.token
    {
        fs::remove_file(marker_path(&dir, token)).ok();
    }
}

/// How old a marker must be before it is removed for having no `running` row. A marker is
/// created an instant before its first row is written; this is that instant, with room.
const UNNAMED_GRACE: Duration = Duration::from_secs(3600);

/// Remove the markers no `running` row names (`named`) and that are older than
/// [`UNNAMED_GRACE`] as of `now`. Called by a starting run.
///
/// No judgement about anybody's liveness is involved, so it cannot be wrong about a live
/// run: a run in flight has a `running` row that names its marker, and that marker stays
/// for as long as the row says `running`, whoever sweeps.
pub(crate) fn sweep(db_path: &str, named: &HashSet<String>, now: SystemTime) {
    let Ok(entries) = fs::read_dir(dir_for(db_path)) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(token) = name.to_str().and_then(|n| n.strip_suffix(".fifo")) else {
            continue;
        };
        if !is_token(token) || named.contains(token) {
            continue;
        }
        let old = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|at| now.duration_since(at).ok())
            .is_some_and(|age| age > UNNAMED_GRACE);
        if old {
            fs::remove_file(entry.path()).ok();
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
