//! The open file descriptors `--watch` may spend on watching directories (#1380).
//!
//! On macOS a watched directory costs descriptors: FSEvents opens one for the directory and
//! one for each directory above it, for every watched directory on its own (measured, macOS
//! 26: 13 for a directory 10 levels below the root, 17 at 14 levels). A process started by launchd has a
//! soft limit of 256 (macOS adds 2304 to a process's soft limit, up to the hard limit, when it
//! starts its first file-event stream), and a few hundred followed directories of a deep
//! project need more than that; with the hard limit at 256 too, a few dozen do.
//!
//! What happened then (0.63.9): the watching library (notify 9.0.0) counts watched
//! directories, not descriptors, and allows `limit / 12` of them. Past the limit
//! `FSEventStreamCreate` returns no stream, and the library's handling of that frees the
//! stream's context a second time (`FsEventWatcher::run`): the server died of SIGSEGV or
//! SIGBUS with nothing on stderr. The fault is in the library and is still there in 9.0.1,
//! so the server keeps away from it: it raises its limit ([`raise_limit`]) and asks for no
//! more directories than fit in what is free ([`admit`]); the rest are reported and seen by
//! the next request.
//!
//! On Linux a watch is an inotify watch and costs no descriptor: nothing is raised and
//! nothing is refused here. The kernel's own limits (`fs.inotify.max_user_watches`) are
//! reported by the watcher when they are reached (`crate::watch`).

use std::path::{Path, PathBuf};

/// Whether a watched directory holds open descriptors on this platform.
pub const COSTS_DESCRIPTORS: bool = cfg!(target_os = "macos");

/// The soft limit the server raises its own to, when the hard limit allows. A bound, because
/// the hard limit is usually "unlimited" on macOS, where the kernel refuses a soft limit above
/// `kern.maxfilesperproc`, and because the limit is inherited by every worker the server
/// starts. macOS adds 2304 to it at the first file-event stream, so the process ends at 10496:
/// about 308 watched directories 14 levels deep within [`SHARE`].
const RAISE_TO: u64 = 8192;

/// The part of the limit that watching may use: one half. The rest is for requests, the
/// metadata database, workers' sockets and the files a load reads.
const SHARE: u64 = 2;

/// Descriptors kept free of watching whatever else is open, so that a load and a request
/// still have some while the event stream is made again.
const MARGIN: u64 = 32;

/// The soft and hard limit on open descriptors, `None` where there is none to read.
fn limits() -> Option<(u64, u64)> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid `rlimit` for the call to fill in.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return None;
    }
    Some((limit.rlim_cur, limit.rlim_max))
}

/// The soft limit on open descriptors.
pub fn limit() -> Option<u64> {
    limits().map(|(soft, _)| soft)
}

/// Raise the soft limit on open descriptors to the hard limit, and to [`RAISE_TO`] at most.
/// `Some((before, after))` when it was raised. A limit that is high enough already, or that
/// the system refuses to raise, is left as it is.
pub fn raise_limit() -> Option<(u64, u64)> {
    let (soft, hard) = limits()?;
    let wanted = raised(soft, hard)?;
    let limit = libc::rlimit {
        rlim_cur: wanted as libc::rlim_t,
        rlim_max: hard as libc::rlim_t,
    };
    // SAFETY: `limit` is a valid `rlimit`; the call changes this process's limit only.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
        return None;
    }
    Some((soft, wanted))
}

/// The soft limit to ask for, `None` when `soft` is not to be raised. An unlimited hard
/// limit (`RLIM_INFINITY`) is a number above [`RAISE_TO`] like any other.
fn raised(soft: u64, hard: u64) -> Option<u64> {
    let wanted = hard.min(RAISE_TO);
    (wanted > soft).then_some(wanted)
}

/// The descriptors open in this process, `None` where they cannot be counted.
pub fn open() -> Option<u64> {
    // The listing holds one of its own while it is read.
    let listed = std::fs::read_dir("/dev/fd").ok()?.count() as u64;
    Some(listed.saturating_sub(1))
}

/// The most descriptors watching `dir` holds: one for each directory on the way to it from
/// the root and itself, and two more (measured), with one to spare.
pub fn cost(dir: &Path) -> u64 {
    dir.components().count() as u64 + 3
}

/// The fewest descriptors watching `dir` holds: one for each directory on the way to it.
fn least_cost(dir: &Path) -> u64 {
    dir.components().count() as u64
}

/// The descriptors watching may use now: [`SHARE`] of the limit, and no more than what is
/// free once the directories watched now (`watched`) are given up, which is what the
/// watcher does before it makes its stream again. `None` where watching costs none, or
/// where the limit cannot be read; nothing when the open descriptors cannot be counted.
pub fn budget(watched: impl Iterator<Item = impl AsRef<Path>>) -> Option<u64> {
    if !COSTS_DESCRIPTORS {
        return None;
    }
    let held = watched.map(|dir| least_cost(dir.as_ref())).sum();
    let limit = limit()?;
    // What cannot be counted is taken for all of them: the listing needs a descriptor of
    // its own, and has none when the process is at its limit.
    Some(within(limit, open().unwrap_or(limit), held))
}

/// [`budget`] for a limit of `limit`, `open` descriptors open and at least `held` of them
/// held by the directories watched now.
fn within(limit: u64, open: u64, held: u64) -> u64 {
    let others = open.saturating_sub(held);
    let free = limit.saturating_sub(others).saturating_sub(MARGIN);
    free.min(limit / SHARE)
}

/// The first of `dirs` whose [`cost`]s together fit in `budget`, and the rest. With no
/// budget every directory is admitted.
pub fn admit(dirs: Vec<PathBuf>, budget: Option<u64>) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let Some(budget) = budget else {
        return (dirs, Vec::new());
    };
    let mut spent = 0;
    // In order: once one does not fit, none after it is admitted, so the directories watched
    // do not depend on how deep the ones after them are.
    let fits = dirs
        .iter()
        .position(|dir| {
            spent += cost(dir);
            spent > budget
        })
        .unwrap_or(dirs.len());
    let mut admitted = dirs;
    let refused = admitted.split_off(fits);
    (admitted, refused)
}

#[cfg(test)]
mod tests {
    use super::{RAISE_TO, admit, cost, limit, open, raised, within};
    use std::path::PathBuf;

    /// The soft limit goes to the hard limit, and to the bound when the hard limit is higher
    /// or unlimited; one that is there already is not lowered.
    #[test]
    fn the_soft_limit_is_raised_to_the_hard_limit_within_a_bound() {
        assert_eq!(raised(256, u64::MAX), Some(RAISE_TO), "unlimited");
        assert_eq!(raised(256, 1_048_576), Some(RAISE_TO));
        assert_eq!(raised(256, 4096), Some(4096));
        assert_eq!(raised(256, 256), None);
        assert_eq!(raised(RAISE_TO, u64::MAX), None);
        assert_eq!(raised(1_048_576, u64::MAX), None, "never lowered");
    }

    /// The defect (#1380): 21 directories 14 levels deep were asked for at a limit of 256,
    /// which is 357 descriptors. Half the limit is the most, and less when other descriptors
    /// leave less than that free.
    #[test]
    fn watching_gets_half_the_limit_and_no_more_than_is_free() {
        // 50 open, none of them a watch's: half the limit.
        assert_eq!(within(256, 50, 0), 128);
        // 200 open, 120 of them the watches that are given up first: 256 - 80 - 32 is free.
        assert_eq!(within(256, 200, 120), 128);
        assert_eq!(within(256, 200, 0), 24);
        // Everything is taken: nothing is watched, and nothing underflows.
        assert_eq!(within(256, 256, 0), 0);
        assert_eq!(within(256, 300, 0), 0);
        assert_eq!(within(8192, 60, 0), 4096);
    }

    #[test]
    fn directories_are_admitted_in_order_until_one_does_not_fit() {
        let deep = |name: &str| PathBuf::from(format!("/a/b/c/d/e/f/g/h/i/j/k/l/{name}"));
        // 14 levels: the 17 descriptors measured.
        assert_eq!(cost(&deep("x")), 17);
        let dirs: Vec<PathBuf> = (0..30).map(|n| deep(&format!("h{n}"))).collect();
        // At a limit of 256: seven of them, 119 descriptors.
        let (admitted, refused) = admit(dirs.clone(), Some(128));
        assert_eq!(admitted, dirs[..7]);
        assert_eq!(refused, dirs[7..]);
        // A shallow directory after one that did not fit is not admitted in its place.
        let mixed = vec![deep("a"), deep("b"), PathBuf::from("/s")];
        let (admitted, refused) = admit(mixed.clone(), Some(20));
        assert_eq!(admitted, mixed[..1]);
        assert_eq!(refused, mixed[1..]);
        assert_eq!(admit(dirs.clone(), Some(0)), (Vec::new(), dirs.clone()));
        // Where watching costs no descriptor there is no budget.
        assert_eq!(admit(dirs.clone(), None), (dirs, Vec::new()));
    }

    /// The process's own numbers can be read on the platforms the tests run on.
    #[test]
    fn the_limit_and_the_open_descriptors_can_be_read() {
        let limit = limit().expect("no descriptor limit");
        let open = open().expect("open descriptors cannot be counted");
        assert!(open > 0);
        assert!(open <= limit, "{open} open at a limit of {limit}");
    }
}
