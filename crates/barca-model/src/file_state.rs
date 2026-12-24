//! The state of a file as its metadata gives it, for telling whether it changed between two
//! looks without reading it.

use std::path::Path;
use std::time::{Duration, SystemTime};

/// A regular file's size, modification time, change time and inode. The change time is the
/// one a program cannot set: an edit that keeps the size and puts the old modification time
/// back (`touch -r`, some sync tools) still moves it.
///
/// Two equal states are the same file with the same content, except for a write within the
/// filesystem's clock tick (a few milliseconds on Linux) of the first look that also keeps
/// the size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileState {
    modified: SystemTime,
    changed: SystemTime,
    len: u64,
    inode: u64,
}

impl FileState {
    /// The state of the file at `path` now, symlinks followed. `None` when there is no
    /// readable regular file (a directory's own time says nothing about the files in it).
    pub fn of(path: &Path) -> Option<Self> {
        Self::from_metadata(&std::fs::metadata(path).ok()?)
    }

    /// [`FileState::of`] from metadata read already (symlinks followed), for a caller that
    /// needs it for something else too.
    pub fn from_metadata(meta: &std::fs::Metadata) -> Option<Self> {
        if !meta.is_file() {
            return None;
        }
        let modified = meta.modified().ok()?;
        #[cfg(unix)]
        let (changed, inode) = {
            use std::os::unix::fs::MetadataExt;
            let changed = SystemTime::UNIX_EPOCH
                + Duration::new(
                    u64::try_from(meta.ctime()).ok()?,
                    u32::try_from(meta.ctime_nsec()).ok()?,
                );
            (changed, meta.ino())
        };
        #[cfg(not(unix))]
        let (changed, inode) = (modified, 0);
        Some(Self {
            modified,
            changed,
            len: meta.len(),
            inode,
        })
    }

    /// True when the file was modified or changed within `window` before `now`: a second
    /// write in the same tick of the filesystem's clock, with the same size, would not show
    /// in its state yet. A time after `now` (a file dated ahead) is not within it: the next
    /// write dates the file back, which shows.
    pub fn written_within(&self, now: SystemTime, window: Duration) -> bool {
        [self.modified, self.changed]
            .iter()
            .any(|at| now.duration_since(*at).is_ok_and(|age| age <= window))
    }
}

#[cfg(test)]
mod tests {
    use super::FileState;
    use std::time::{Duration, SystemTime};

    #[test]
    fn a_state_differs_after_any_edit_and_is_none_for_what_is_not_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("p.py");
        std::fs::write(&file, "x = 1\n").unwrap();
        let first = FileState::of(&file).unwrap();
        assert_eq!(
            FileState::of(&file).unwrap(),
            first,
            "looking changes nothing"
        );
        let now = SystemTime::now();
        let window = Duration::from_secs(2);
        assert!(first.written_within(now, window), "just written");
        assert!(!first.written_within(now + Duration::from_secs(5), window));
        // Dated ahead of the clock: not a recent write.
        assert!(!first.written_within(now - Duration::from_secs(60), window));

        // An edit that keeps the size and puts the old modification time back is another
        // state too: the change time moved. (The times are a few milliseconds coarse, so the
        // edit is made a moment later.)
        let modified = std::fs::metadata(&file).unwrap().modified().unwrap();
        std::thread::sleep(Duration::from_millis(30));
        std::fs::write(&file, "x = 2\n").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().modified().unwrap(),
            modified
        );
        assert_ne!(
            FileState::of(&file).unwrap(),
            first,
            "same size, same modification time, other content"
        );
        // Another file put in its place with the same content.
        let second = FileState::of(&file).unwrap();
        std::fs::write(dir.path().join("q.py"), "x = 2\n").unwrap();
        std::fs::rename(dir.path().join("q.py"), &file).unwrap();
        assert_ne!(FileState::of(&file).unwrap(), second);
        // A directory or a missing file has none.
        assert!(FileState::of(dir.path()).is_none());
        assert!(FileState::of(&dir.path().join("missing.py")).is_none());
    }
}
