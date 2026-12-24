//! Which writing servers are alive on an environment, one by one (#1358).
//!
//! `serve.lock` says that some server holds the environment. It does not say which other
//! writing servers are running beside the holder, and a file created again after it was deleted
//! says nothing at all. So every writing `barca serve` also holds an exclusive OS lock on a
//! file of its own, `servers/<pid>.<ms>.lock` beside the database, for its lifetime: the lock
//! goes with the process however it ends, so a file nobody holds is a dead server's. A queue
//! row names the server that accepted it by that file ([`Presence::id`]), and the server that
//! acts as the holder of the environment says so in its file's text ([`HOLDS`]).
//!
//! A file that is missing proves nothing by itself (someone deleted it): its server is then
//! judged by its pid when it ran on this host, and counts as gone otherwise.

use barca_model::config::ResolvedConfig;
use std::path::{Path, PathBuf};

/// The directory of the servers' files, beside the metadata database.
const DIR: &str = "servers";

/// How the text of the file of the server that acts as the holder of the environment ends.
const HOLDS: &str = " (holds serve.lock)";

/// This writing server's own file, locked until the process ends.
pub struct Presence {
    file: std::fs::File,
    path: PathBuf,
    id: String,
    what: String,
}

/// Another writing server's file, as [`Presence::others`] found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Other {
    /// What a queue row of that server names ([`Presence::id`]).
    pub id: String,
    /// What it wrote of itself: `barca serve, pid <pid> on <host>, <address>`.
    pub text: String,
    /// Its process holds the file's lock.
    pub alive: bool,
    /// It says it acts as the holder of the environment.
    pub holds: bool,
}

fn dir(cfg: &ResolvedConfig) -> PathBuf {
    Path::new(&cfg.db_path)
        .parent()
        .map_or_else(|| PathBuf::from(DIR), |d| d.join(DIR))
}

/// `<pid>.<ms>` of an id, when it is one: ids are read back from the database and become part
/// of a file name.
fn stem(id: &str) -> Option<&str> {
    let stem = id.split_once('@').map_or(id, |(stem, _)| stem);
    let (pid, ms) = stem.split_once('.')?;
    let digits = |s: &str| !s.is_empty() && s.len() <= 20 && s.bytes().all(|b| b.is_ascii_digit());
    (digits(pid) && digits(ms)).then_some(stem)
}

/// Whether the file at `path` is locked by a live process. `None` when there is no file.
fn held(path: &Path) -> Option<bool> {
    let file = match std::fs::OpenOptions::new().read(true).open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        // It is there and cannot be asked: not known to be gone.
        Err(_) => return Some(true),
    };
    Some(match file.try_lock_shared() {
        Ok(()) => false,
        Err(std::fs::TryLockError::WouldBlock) => true,
        Err(std::fs::TryLockError::Error(_)) => true,
    })
}

impl Presence {
    /// Create and lock this server's file, naming it (`what`, its address). The error is one
    /// line saying why there is none; the rows this server accepts then name nobody, and are
    /// taken over as the rows of a server before this record were.
    pub fn enter(cfg: &ResolvedConfig, what: &str) -> Result<Self, String> {
        let dir = dir(cfg);
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
        let pid = std::process::id();
        let ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let host = barca_model::process::local_host();
        let path = dir.join(format!("{pid}.{ms}.lock"));
        // Created and locked under a name no reader looks at, then renamed: a file is never
        // seen here before its server holds it, so it is never taken for a dead server's.
        let staged = dir.join(format!(".{pid}.{ms}.tmp"));
        let shown = path.display().to_string();
        let io = |e: std::io::Error| format!("cannot take {shown}: {e}");
        let file = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&staged)
            .map_err(io)?;
        let locked = match file.try_lock() {
            Ok(()) => std::fs::rename(&staged, &path).map_err(io),
            Err(std::fs::TryLockError::WouldBlock) => {
                Err(format!("cannot take {shown}: it is locked"))
            }
            Err(std::fs::TryLockError::Error(e)) => Err(io(e)),
        };
        if let Err(why) = locked {
            let _ = std::fs::remove_file(&staged);
            return Err(why);
        }
        let me = Self {
            file,
            path,
            id: format!("{pid}.{ms}@{host}"),
            what: format!("barca serve, pid {pid} on {host}, {what}"),
        };
        me.write(false).map_err(io)?;
        Ok(me)
    }

    fn write(&self, holds: bool) -> std::io::Result<()> {
        use std::io::{Seek, Write};
        let mut file = &self.file;
        file.set_len(0)?;
        file.rewind()?;
        write!(file, "{}{}", self.what, if holds { HOLDS } else { "" })
    }

    /// What a queue row this server accepted names: `<pid>.<ms>@<host>`.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Say in the file that this server acts as the holder of the environment.
    pub fn holds_environment(&self) {
        let _ = self.write(true);
    }

    /// Remove the file: this server stops and leaves no row another server must notice.
    pub fn leave(self) {
        let _ = std::fs::remove_file(&self.path);
    }

    /// The other servers' files, live or not. `me` is this server's id, when it has a file.
    pub fn others(cfg: &ResolvedConfig, me: Option<&str>) -> Vec<Other> {
        let dir = dir(cfg);
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Vec::new();
        };
        let mine = me.and_then(stem);
        let mut found = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str().and_then(|n| n.strip_suffix(".lock")) else {
                continue;
            };
            if stem(name) != Some(name) || mine == Some(name) {
                continue;
            }
            let path = entry.path();
            let Some(alive) = held(&path) else { continue };
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            let host = text
                .split_once(" on ")
                .and_then(|(_, rest)| rest.split_once(", "))
                .map_or("", |(host, _)| host);
            found.push(Other {
                id: format!("{name}@{host}"),
                holds: text.trim_end().ends_with(HOLDS),
                text: text.trim_end().trim_end_matches(HOLDS).to_string(),
                alive,
            });
        }
        found.sort_by(|a, b| a.id.cmp(&b.id));
        found
    }

    /// Whether the server a queue row names (`id`) is alive. `me` is this server's id.
    ///
    /// Its file decides when it is there. Without the file: alive when it ran on this host
    /// and a process other than this one has its pid (a reused pid reads as alive: its rows
    /// then wait, which is what they did before servers were recorded).
    pub fn alive(cfg: &ResolvedConfig, id: &str) -> bool {
        let Some(stem) = stem(id) else {
            return false;
        };
        if let Some(held) = held(&dir(cfg).join(format!("{stem}.lock"))) {
            return held;
        }
        let host = id.split_once('@').map_or("", |(_, host)| host);
        let pid = stem
            .split_once('.')
            .and_then(|(pid, _)| pid.parse::<i64>().ok());
        match pid {
            Some(pid) => {
                host == barca_model::process::local_host()
                    && pid != i64::from(std::process::id())
                    && barca_model::process::pid_alive(pid)
            }
            None => false,
        }
    }

    /// Remove the file of a server that is gone (`id`), once its rows have been dealt with.
    /// A file somebody holds is left.
    pub fn forget(cfg: &ResolvedConfig, id: &str) {
        let Some(stem) = stem(id) else { return };
        let path = dir(cfg).join(format!("{stem}.lock"));
        if held(&path) == Some(false) {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::backup::tests::cfg;

    #[test]
    fn a_file_is_alive_while_its_server_holds_it_and_gone_after() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = cfg(tmp.path());
        assert!(Presence::others(&cfg, None).is_empty());
        let first = Presence::enter(&cfg, "http://127.0.0.1:1").unwrap();
        let id = first.id().to_string();
        assert!(Presence::alive(&cfg, &id));
        assert!(Presence::others(&cfg, Some(&id)).is_empty());
        let seen = Presence::others(&cfg, None);
        assert_eq!(seen.len(), 1);
        assert!(seen[0].alive && !seen[0].holds, "{seen:?}");
        assert_eq!(seen[0].id, id);
        assert!(seen[0].text.ends_with(", http://127.0.0.1:1"), "{seen:?}");

        first.holds_environment();
        let seen = Presence::others(&cfg, None);
        assert!(seen[0].holds && seen[0].text.ends_with(":1"), "{seen:?}");
        // A live server's file is not removed by another.
        Presence::forget(&cfg, &id);
        assert!(Presence::alive(&cfg, &id));

        // The lock goes with the handle, as it does with the process.
        let Presence { file, .. } = first;
        drop(file);
        assert!(!Presence::alive(&cfg, &id));
        let seen = Presence::others(&cfg, None);
        assert!(!seen[0].alive && seen[0].holds, "{seen:?}");
        Presence::forget(&cfg, &id);
        assert!(Presence::others(&cfg, None).is_empty());
    }

    #[test]
    fn a_missing_file_is_judged_by_the_pid_on_this_host_and_never_names_this_process() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = cfg(tmp.path());
        let host = barca_model::process::local_host();
        let me = std::process::id();
        // This process under another start time: a pid that was used again, by us.
        assert!(!Presence::alive(&cfg, &format!("{me}.1@{host}")));
        // pid 1 is always there.
        assert!(Presence::alive(&cfg, &format!("1.1@{host}")));
        assert!(!Presence::alive(&cfg, "1.1@another-host"));
        // Not ids: nothing is opened under such a name.
        for id in ["", "x", "../1.1@h", "1@h", "1.x@h"] {
            assert!(!Presence::alive(&cfg, id), "{id}");
        }
    }
}
