//! Dev-mode file watcher (`--watch`). Bumps [`crate::sources::Sources::generation`] and reloads the
//! graph whenever a source file changes, so the read routes ([`crate::read_cache`]) and the
//! scheduler reflect edits without a restart.
//!
//! This is a local-development convenience only. In production the server is
//! started without `--watch`, no watcher thread is spawned, and the static
//! analysis cache simply persists for the process lifetime.

use crate::sources::Sources;
use crate::state::AppState;
use notify::event::ModifyKind;
use notify::{Event, EventKind, PathOp, Watcher};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use std::time::Duration;

// The scheduler observes `AppState.dag_generation` to reload its job set.

/// Minimum interval between cache invalidations.
const DEBOUNCE: Duration = Duration::from_millis(250);

/// The longest the watcher waits for files that keep changing to be still before it loads
/// anyway (#1362): a file rewritten more often than [`DEBOUNCE`] is never still, and what
/// changed in the other files meanwhile was not loaded until a request asked.
const QUIET_CAP: Duration = Duration::from_secs(1);

/// Owns both native notifications and the one coalesced async refresh task.
pub struct SourceWatcher {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for SourceWatcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Which events are a change of the sources. Notifications are per directory, so a watched
/// directory also reports the files in it that the graph does not depend on.
#[derive(Default)]
struct Concerns {
    /// The directories of the configured files: a write to any `.py` file in one of them
    /// loads the graph again, whether the server was started with that file or not.
    dirs: Vec<PathBuf>,
    /// The other files the loaded graph was read from (`Dag::files_read`), found or not. Their
    /// directories are watched for them alone: the project root is one of them whenever a
    /// module was looked for there, and most of what is written there is not the graph's.
    files: RwLock<HashSet<PathBuf>>,
    /// The directories of `files`, there or not.
    read_dirs: RwLock<HashSet<PathBuf>>,
}

impl Concerns {
    fn of(&self, event: &Event) -> bool {
        // Reading source during reload is not another edit: ignore access events
        // to prevent the loader and watcher continuously waking one another.
        if matches!(event.kind, EventKind::Access(_)) {
            return false;
        }
        // Something came, went or was renamed, as opposed to being written.
        let structural = matches!(
            event.kind,
            EventKind::Create(_) | EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
        );
        event.paths.iter().any(|path| {
            let python = path.extension().is_some_and(|ext| ext == "py");
            if !python && !structural {
                return false;
            }
            let path = resolved(path);
            (python && self.file(&path)) || (structural && self.leads(&path))
        })
    }

    /// True for a `.py` file in a configured file's directory, and for a file the graph was
    /// read from.
    fn file(&self, path: &Path) -> bool {
        path.parent()
            .is_some_and(|dir| self.dirs.iter().any(|d| d == dir))
            || self.files.read().unwrap().contains(path)
            || self.names(path)
    }

    /// True when `path` is a directory the graph was read from, or one above it: the
    /// directory, or one on the way to it, was deleted, renamed or made. The files in it are
    /// then gone or new, and their own events may never come: FSEvents often reports only
    /// the removal of a deleted directory that was watched, not of the files in it (#1362:
    /// `rm -r` of a followed directory loaded nothing in 10 of 14 runs on macOS), and a
    /// directory that was not there was not watched when its files were written.
    fn leads(&self, path: &Path) -> bool {
        self.dirs.iter().any(|dir| dir.starts_with(path))
            || self
                .read_dirs
                .read()
                .unwrap()
                .iter()
                .any(|dir| dir.starts_with(path))
    }

    /// True when a file the graph was read from, found missing when it was read, is the file
    /// at `path` under another spelling: a reference written `other/B.py` loads `other/b.py`
    /// on a filesystem that ignores case, and the watcher reports the name the directory has.
    /// A file that was there is in `files` under that name already ([`Concerns::read`]).
    fn names(&self, path: &Path) -> bool {
        let Some(name) = path.file_name() else {
            return false;
        };
        let files = self.files.read().unwrap();
        files
            .iter()
            .filter(|file| {
                file.parent() == path.parent()
                    && file.file_name().is_some_and(|other| {
                        other != name
                            && other.to_string_lossy().to_lowercase()
                                == name.to_string_lossy().to_lowercase()
                    })
            })
            .any(|file| file.canonicalize().is_ok_and(|real| real == path))
    }

    /// Each file as it was written, with its directory resolved; under the name its directory
    /// has for it when that is another one (a filesystem that ignores case); and, for a
    /// symlink, the file it leads to, whose content is what was read.
    fn read(&self, files: &[PathBuf]) {
        // Each directory is listed once, however many of its files were read.
        let mut listings = Listings::new();
        let files: HashSet<PathBuf> = files
            .iter()
            .flat_map(|file| {
                let written = resolved(file);
                let named = named(&written, &mut listings);
                let target = written.canonicalize().ok();
                [Some(written), named, target].into_iter().flatten()
            })
            .collect();
        *self.read_dirs.write().unwrap() = files
            .iter()
            .filter_map(|file| file.parent().map(Path::to_path_buf))
            .collect();
        *self.files.write().unwrap() = files;
    }

    /// The directories to watch for the files the graph was read from.
    #[cfg(test)]
    fn read_dirs(&self) -> HashSet<PathBuf> {
        self.read_dirs.read().unwrap().clone()
    }

    /// The directories to watch: the configured ones and those of the files the graph was
    /// read from ([`target`]). Only the latter are kept to the project root `root`: a
    /// configured file is watched for wherever it is (`barca serve ../ext/base.py`), so
    /// that its directory made again after it was deleted is seen.
    fn needed(&self, root: &Path) -> HashSet<PathBuf> {
        let read_dirs = self.read_dirs.read().unwrap();
        let configured = self.dirs.iter().filter_map(|dir| target(dir, None));
        let read = read_dirs.iter().filter_map(|dir| target(dir, Some(root)));
        configured.chain(read).collect()
    }
}

/// The directory to watch for the files of `dir`: `dir`, or while it is not there the nearest
/// directory above it that is, which reports the first missing directory on the way to `dir`
/// being made ([`Concerns::leads`]). Not above `within`, when one is given: a directory
/// outside it that is not there is not watched for, and what appears in it is seen by the
/// next request.
fn target(dir: &Path, within: Option<&Path>) -> Option<PathBuf> {
    if dir.is_dir() {
        return Some(dir.to_path_buf());
    }
    dir.ancestors()
        .skip(1)
        .take_while(|above| within.is_none_or(|root| above.starts_with(root)))
        .find(|above| above.is_dir())
        .map(Path::to_path_buf)
}

/// The names in each directory looked at, by their lowercase form.
type Listings = HashMap<PathBuf, HashMap<String, Vec<std::ffi::OsString>>>;

/// `path` under the name its directory has for it: on a filesystem that ignores case, the
/// spelling on disk and not the one asked for. `None` when nothing is there. The file itself
/// is not resolved when it is a symlink: the watcher reports the link.
fn named(path: &Path, listings: &mut Listings) -> Option<PathBuf> {
    let (dir, name) = (path.parent()?, path.file_name()?);
    if path.symlink_metadata().is_err() {
        return None;
    }
    let listing = listings.entry(dir.to_path_buf()).or_insert_with(|| {
        let mut names: HashMap<String, Vec<std::ffi::OsString>> = HashMap::new();
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let entry = entry.file_name();
            names
                .entry(entry.to_string_lossy().to_lowercase())
                .or_default()
                .push(entry);
        }
        names
    });
    let spellings = listing.get(&name.to_string_lossy().to_lowercase())?;
    match spellings.iter().find(|spelling| *spelling == name) {
        // Where case tells names apart, the one asked for is the one that was read.
        Some(_) => Some(path.to_path_buf()),
        None => spellings.first().map(|spelling| dir.join(spelling)),
    }
}

/// `path` as a watcher reports it: absolute, with the symlinks of its directory resolved (a
/// file that was deleted or is not there yet has none of its own to resolve). Where the
/// directory is not there either, the symlinks of the nearest directory above it that is: a
/// watcher reports a directory made later under that name.
fn resolved(path: &Path) -> PathBuf {
    let dir = barca_service::load::source_dir(path);
    let dir = std::path::absolute(&dir).unwrap_or(dir);
    let mut missing = Vec::new();
    let mut above = dir.as_path();
    let dir = loop {
        if let Ok(real) = above.canonicalize() {
            break missing.iter().rev().fold(real, |dir, name| dir.join(name));
        }
        match (above.parent(), above.file_name()) {
            (Some(parent), Some(name)) => {
                missing.push(name);
                above = parent;
            }
            _ => break dir.clone(),
        }
    };
    match path.file_name() {
        Some(name) => dir.join(name),
        None => dir,
    }
}

/// The directories a watcher watches, kept to the ones needed.
struct Watches<W> {
    watcher: W,
    watched: HashSet<PathBuf>,
}

impl<W: Watcher> Watches<W> {
    /// Watch `needed` and nothing else (#1362).
    ///
    /// Every needed directory is asked for again, watched already or not. inotify watches the
    /// directory that was at a path, not the path: once that directory is deleted its watch
    /// is gone, and one made again under the same name reports nothing until it is asked for
    /// again. Asking for one that is watched changes nothing.
    ///
    /// A directory no longer needed is given up. The set only grew before, and on macOS each
    /// watched directory holds one open descriptor for itself and each directory above it.
    fn set(&mut self, needed: &HashSet<PathBuf>) {
        let mut ops: Vec<PathOp> = self
            .watched
            .difference(needed)
            .cloned()
            .map(PathOp::unwatch)
            .collect();
        ops.extend(needed.iter().cloned().map(PathOp::watch_non_recursive));
        let mut watched = needed.clone();
        // One call for all of them: FSEvents starts its stream again once, not once for
        // each directory. It stops at the first that fails, and says what is left.
        while !ops.is_empty() {
            let Err(error) = self.watcher.update_paths(ops) else {
                break;
            };
            match &error.origin {
                // Deleted since it was looked at, or over the watcher's limit: not watched.
                Some(PathOp::Watch(path, _)) => {
                    watched.remove(path);
                }
                // A deleted directory's watch may be gone already. Any other failure is
                // tried again after the next load.
                Some(PathOp::Unwatch(path))
                    if !matches!(error.source.kind, notify::ErrorKind::WatchNotFound) =>
                {
                    watched.insert(path.clone());
                }
                _ => {}
            }
            ops = error.remaining;
        }
        self.watched = watched;
    }
}

/// Follow the graph last loaded, whoever loaded it: `follow` is given the files it was read
/// from, which are the ones to watch.
///
/// The loads are marked as seen before the graph is taken: a load that ends after the mark
/// wakes the watcher again ([`spawn`]). Marking them after following (#1362) lost a request's
/// load that ended in between, and a directory it first read stayed unwatched until the next
/// load.
///
/// True when a file of that graph changed before its directory was watched. A load ends
/// before the watcher watches the directories it first read (and those made again since the
/// load before it): an edit there between the load's look at the file and the watch has no
/// event, and the graph stayed as it was until a request or another event. So once the
/// directories are watched the files are looked at again, once for each load (`checked` is
/// the last one looked at): a load that failed leaves the graph before it, which is not
/// looked at a second time.
async fn follow_loaded(
    sources: &Sources,
    loads: &mut tokio::sync::watch::Receiver<u64>,
    checked: &mut u64,
    follow: &mut impl FnMut(&barca_service::dag::Dag),
) -> bool {
    let load = *loads.borrow_and_update();
    let Some(dag) = sources.last_loaded().await else {
        return false;
    };
    follow(&dag);
    std::mem::replace(checked, load) != load && sources.loaded_is_stale().await
}

/// Why the watcher loads again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wake {
    /// The watcher reported a change of the sources.
    Event,
    /// A file changed with no event for it ([`follow_loaded`]).
    Missed,
}

/// Follow the graph last loaded and each one loaded after it (a request's, a run's) until
/// the sources change. `None` when the watcher is gone.
async fn next_change(
    sources: &Sources,
    changes: &mut tokio::sync::watch::Receiver<()>,
    loads: &mut tokio::sync::watch::Receiver<u64>,
    checked: &mut u64,
    follow: &mut impl FnMut(&barca_service::dag::Dag),
) -> Option<Wake> {
    loop {
        if follow_loaded(sources, loads, checked, follow).await {
            return Some(Wake::Missed);
        }
        tokio::select! {
            changed = changes.changed() => return changed.ok().map(|()| Wake::Event),
            loaded = loads.changed() => loaded.ok()?,
        }
    }
}

/// Wait, after a change of the sources, until the graph is worth loading.
///
/// `settled` false: the files changed while the last graph was loading too, so they may be
/// changing all the time (a generated module, a sync tool). Loading after each change would
/// keep every request waiting behind this task's loads, so wait until nothing has changed for
/// a moment, and for [`QUIET_CAP`] at most. Requests load for themselves meanwhile.
///
/// After a change no event reported ([`Wake::Missed`]) there may be none to wait on: files
/// that keep changing where no directory can be watched, each load seeing them change. Then
/// the wait is [`QUIET_CAP`], so that such files cost a load a second as watched ones do.
async fn quiet(changes: &mut tokio::sync::watch::Receiver<()>, settled: bool, wake: Wake) {
    if wake == Wake::Missed && !settled {
        return tokio::time::sleep(QUIET_CAP).await;
    }
    tokio::time::sleep(DEBOUNCE).await;
    let began = tokio::time::Instant::now();
    while !settled && changes.has_changed().unwrap_or(false) && began.elapsed() < QUIET_CAP {
        changes.mark_unchanged();
        tokio::time::sleep(DEBOUNCE).await;
    }
}

/// Watch original configured sources, including files currently excluded from the graph, and
/// the other files the loaded graph was read from.
pub fn spawn(state: AppState) -> notify::Result<SourceWatcher> {
    let generation = state.reads.sources.generation.clone();
    // A watch channel stores one pending refresh, regardless of editor event volume.
    let (changed, mut changes) = tokio::sync::watch::channel(());
    let mut concerns = Concerns::default();
    // Watch each file's parent directory (non-recursively). Editors frequently
    // replace files atomically, which directory-level watching catches reliably.
    // By the name a watcher reports, so that a directory is watched once however it is written.
    for f in &state.config.files {
        let dir = barca_service::load::source_dir(Path::new(f));
        let dir: PathBuf = resolved(&dir.join("_")).parent().unwrap_or(&dir).into();
        if !concerns.dirs.contains(&dir) {
            concerns.dirs.push(dir);
        }
    }
    let concerns = Arc::new(concerns);
    let seen = concerns.clone();
    let reported = generation.clone();
    let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
        let Ok(event) = res else { return };
        if !seen.of(&event) {
            return;
        }
        // The scheduler re-reads its job set on its next tick, and the read cache loads the
        // graph again ([`crate::read_cache::Reads::inspect_dag`]).
        reported.fetch_add(1, Ordering::Relaxed);
        changed.send_replace(());
    })?;
    for dir in &concerns.dirs {
        watcher.watch(dir, notify::RecursiveMode::NonRecursive)?;
    }
    let mut watches = Watches {
        watcher,
        watched: concerns.dirs.iter().cloned().collect(),
    };

    let sources = state.reads.sources.clone();
    let root = &state.config.resolved.project_root;
    let root = root.canonicalize().unwrap_or_else(|_| root.clone());
    let mut loads = sources.loads.subscribe();
    let task = tokio::spawn(async move {
        // A file the graph was read from outside those directories (a helper module, a
        // pipeline file a group or an input names, a path looked at and found missing) is
        // watched from the load that first reads it: until that load ends nothing says it is
        // one, so a change to it in the moment between has no event: the files are looked
        // at once it is watched ([`follow_loaded`]). For a file in a directory that is not
        // there, the nearest directory above it is watched ([`target`]).
        let mut follow = |dag: &barca_service::dag::Dag| {
            concerns.read(&dag.files_read);
            watches.set(&concerns.needed(&root));
        };
        let mut checked = 0;
        loop {
            let settled = match sources.loaded_graph().await {
                Ok(graph) => graph.settled,
                Err(error) => {
                    barca_service::errln!("[barca] source reload failed: {error}");
                    true
                }
            };
            // Until the next change of the sources, follow the graph every other load puts in
            // force (a request's, a run's).
            let next = next_change(
                &sources,
                &mut changes,
                &mut loads,
                &mut checked,
                &mut follow,
            );
            let Some(wake) = next.await else {
                return;
            };
            if wake == Wake::Missed {
                // As the watcher does for a change it reports.
                generation.fetch_add(1, Ordering::Relaxed);
            }
            quiet(&mut changes, settled, wake).await;
        }
    });
    Ok(SourceWatcher { task })
}

#[cfg(test)]
mod tests {
    use super::{
        Concerns, DEBOUNCE, QUIET_CAP, Wake, Watches, follow_loaded, next_change, quiet, resolved,
        target,
    };
    use notify::Watcher;
    use notify::event::{
        AccessKind, CreateKind, DataChange, EventKind, MetadataKind, ModifyKind, RemoveKind,
        RenameMode,
    };
    use std::collections::HashSet;
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    fn event(kind: EventKind, path: &Path) -> notify::Event {
        notify::Event::new(kind).add_path(path.to_path_buf())
    }

    /// A watched directory reports every file in it. A write to a `.py` file the graph does
    /// not depend on, in a directory watched only for a file that was read there, is not a
    /// change of the sources; a write to a file that was read, or one appearing where a module
    /// was looked for, is. In a configured file's directory any `.py` file is, as before.
    #[test]
    fn only_the_files_the_graph_was_read_from_concern_it_outside_a_configured_directory() {
        let dir = tempfile::tempdir().unwrap();
        let (configured, lib) = (dir.path().join("pipeline"), dir.path().join("lib"));
        std::fs::create_dir_all(&configured).unwrap();
        std::fs::create_dir_all(&lib).unwrap();
        std::fs::write(lib.join("helper.py"), "x = 1\n").unwrap();
        let concerns = Concerns {
            dirs: vec![configured.canonicalize().unwrap()],
            ..Default::default()
        };
        // What the loaded graph was read from: a helper, and two paths found missing.
        concerns.read(&[
            lib.join("helper.py"),
            lib.join("looked_for.py"),
            dir.path().join("looked_for.py"),
        ]);
        let write = EventKind::Modify(ModifyKind::Data(DataChange::Any));
        let create = EventKind::Create(CreateKind::File);
        let remove = EventKind::Remove(RemoveKind::File);
        // The watcher reports paths with the directory's symlinks resolved.
        let real = dir.path().canonicalize().unwrap();
        let yes = [
            (write, real.join("lib/helper.py")),
            (remove, real.join("lib/helper.py")),
            (create, real.join("lib/looked_for.py")),
            (create, real.join("looked_for.py")),
            (write, real.join("pipeline/served.py")),
            (create, real.join("pipeline/unrelated.py")),
        ];
        for (kind, path) in yes {
            assert!(concerns.of(&event(kind, &path)), "{kind:?} {path:?}");
        }
        let no = [
            (write, real.join("lib/scratch.py")),
            (create, real.join("lib/scratch.py")),
            (write, real.join("scratch.py")),
            (write, real.join("lib/helper.pyc")),
            (write, real.join("lib/.helper.py.swp")),
            (write, real.join("pipeline/run.log")),
            (write, real.join("pipeline/deeper/served.py")),
            (
                EventKind::Access(AccessKind::Any),
                real.join("lib/helper.py"),
            ),
            (
                EventKind::Access(AccessKind::Any),
                real.join("pipeline/served.py"),
            ),
        ];
        for (kind, path) in no {
            assert!(!concerns.of(&event(kind, &path)), "{kind:?} {path:?}");
        }
        // One event may name several paths (a rename): one of them is enough.
        let rename = notify::Event::new(EventKind::Modify(ModifyKind::Any))
            .add_path(real.join("lib/helper.py.tmp"))
            .add_path(real.join("lib/helper.py"));
        assert!(concerns.of(&rename));

        // The next load read other files: the old ones no longer concern the graph.
        concerns.read(&[lib.join("other.py")]);
        assert!(!concerns.of(&event(write, &real.join("lib/helper.py"))));
        assert!(concerns.of(&event(write, &real.join("lib/other.py"))));

        // A symlink that was read: the link and the file it leads to, in its own directory.
        let elsewhere = real.join("elsewhere");
        std::fs::create_dir_all(&elsewhere).unwrap();
        std::fs::write(elsewhere.join("target.py"), "x = 1\n").unwrap();
        std::os::unix::fs::symlink(elsewhere.join("target.py"), lib.join("link.py")).unwrap();
        concerns.read(&[lib.join("link.py")]);
        assert!(concerns.of(&event(write, &real.join("lib/link.py"))));
        assert!(concerns.of(&event(write, &elsewhere.join("target.py"))));
        assert!(!concerns.of(&event(write, &elsewhere.join("scratch.py"))));
        assert_eq!(
            concerns.read_dirs(),
            [real.join("lib"), elsewhere].into_iter().collect()
        );
    }

    /// The defect (#1344, review 2): on a filesystem that ignores case, a reference written
    /// `other/B.py` loads `other/b.py`, the watcher reports `other/b.py`, and the two were
    /// compared as written, so an edit loaded nothing. Where the filesystem tells the two
    /// spellings apart there is no such file to load and nothing to check.
    #[test]
    fn a_file_read_under_another_spelling_of_its_name_concerns_the_graph() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let other = real.join("other");
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("b.py"), "x = 1\n").unwrap();
        if !other.join("B.py").is_file() {
            return;
        }
        let concerns = Concerns::default();
        // As the reference spells them: one file that is there, one that is not yet.
        concerns.read(&[other.join("B.py"), other.join("Later.py")]);
        let write = EventKind::Modify(ModifyKind::Data(DataChange::Any));
        let create = EventKind::Create(CreateKind::File);
        let remove = EventKind::Remove(RemoveKind::File);
        assert!(concerns.of(&event(write, &other.join("b.py"))));
        assert!(!concerns.of(&event(write, &other.join("c.py"))));
        // Deleted: nothing is there to ask the filesystem about, and the name it had is known.
        std::fs::remove_file(other.join("b.py")).unwrap();
        assert!(concerns.of(&event(remove, &other.join("b.py"))));
        // A file appearing where one was looked for, under the directory's spelling.
        assert!(
            !concerns.of(&event(create, &other.join("later.py"))),
            "not there"
        );
        std::fs::write(other.join("later.py"), "x = 1\n").unwrap();
        assert!(concerns.of(&event(create, &other.join("later.py"))));
        assert!(!concerns.of(&event(create, &other.join("latex.py"))));
    }

    /// A path is compared as the watcher reports it, whichever way it was written and whether
    /// or not the file is there.
    #[test]
    fn a_path_is_resolved_through_its_directory() {
        // This test reads the working directory, which the tests of this binary leave once.
        crate::test_support::leave_source_tree();
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(real.join("lib")).unwrap();
        std::os::unix::fs::symlink(real.join("lib"), real.join("link")).unwrap();
        assert_eq!(
            resolved(&real.join("link/absent.py")),
            real.join("lib/absent.py")
        );
        assert_eq!(
            resolved(&real.join("lib/../lib/absent.py")),
            real.join("lib/absent.py")
        );
        let relative = resolved(Path::new("absent.py"));
        assert_eq!(
            relative,
            std::env::current_dir()
                .unwrap()
                .canonicalize()
                .unwrap()
                .join("absent.py")
        );
        // A directory that is not there cannot be resolved; the path is still absolute.
        assert!(resolved(Path::new("no-such-dir/absent.py")).is_absolute());
    }

    /// The defect (#1362): on macOS `rm -r` of a followed directory, some seconds after it
    /// was loaded, was reported in 10 of 14 runs as the removal of the directory alone, with
    /// no event for the file in it, and only `.py` paths were looked at: the watcher loaded
    /// nothing. A directory the graph was read from that goes, comes or is renamed is a
    /// change of the sources, and so is one on the way to it.
    #[test]
    fn a_directory_the_graph_was_read_from_that_goes_or_comes_concerns_it() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let (configured, later) = (real.join("pipeline"), real.join("later"));
        std::fs::create_dir_all(&configured).unwrap();
        std::fs::create_dir_all(&later).unwrap();
        std::fs::write(later.join("combos.py"), "x = 1\n").unwrap();
        let concerns = Concerns {
            dirs: vec![configured.clone()],
            ..Default::default()
        };
        // A file that was read, and one looked for two directories down, neither there.
        concerns.read(&[later.join("combos.py"), real.join("pkg/sub/mod.py")]);
        let removed = EventKind::Remove(RemoveKind::Folder);
        let created = EventKind::Create(CreateKind::Folder);
        let renamed = EventKind::Modify(ModifyKind::Name(RenameMode::Any));
        let yes = [
            (removed, later.clone()),
            (EventKind::Remove(RemoveKind::Any), later.clone()),
            (renamed, later.clone()),
            (created, later.clone()),
            (created, real.join("pkg")),
            (created, real.join("pkg/sub")),
            (removed, configured.clone()),
            // Everything was in it.
            (removed, real.clone()),
        ];
        for (kind, path) in yes {
            assert!(concerns.of(&event(kind, &path)), "{kind:?} {path:?}");
        }
        let no = [
            (created, real.join("other")),
            (removed, real.join("pkg/other")),
            (created, later.join("__pycache__")),
            (created, configured.join("deeper")),
            // Written to or touched, not made or deleted: its files report for themselves.
            (
                EventKind::Modify(ModifyKind::Data(DataChange::Any)),
                later.clone(),
            ),
            (
                EventKind::Modify(ModifyKind::Metadata(MetadataKind::Any)),
                later.clone(),
            ),
            (EventKind::Access(AccessKind::Any), later.clone()),
        ];
        for (kind, path) in no {
            assert!(!concerns.of(&event(kind, &path)), "{kind:?} {path:?}");
        }
        // The next load read nothing there.
        concerns.read(&[]);
        assert!(!concerns.of(&event(removed, &later)));
    }

    /// A directory that is not there cannot be watched, and what was made in it later was
    /// seen by no one until a request asked (#1362). The nearest directory above it that is
    /// there is watched for it: inside the project root only for a file the graph was read
    /// from, and wherever it is for a configured file's (`barca serve ../ext/base.py`, whose
    /// directory deleted and made again was not seen, nor an edit in it afterwards).
    #[test]
    fn a_directory_that_is_not_there_is_watched_for_from_the_nearest_one_above_it() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let root = real.join("project");
        std::fs::create_dir_all(root.join("pkg")).unwrap();
        let within = Some(root.as_path());
        assert_eq!(target(&root.join("pkg"), within), Some(root.join("pkg")));
        assert_eq!(
            target(&root.join("pkg/a/b"), within),
            Some(root.join("pkg"))
        );
        assert_eq!(target(&root.join("later"), within), Some(root.clone()));
        // Outside the project root: itself when it is there, nothing above it.
        assert_eq!(target(&real, within), Some(real.clone()));
        assert_eq!(target(&real.join("outside/lib"), within), None);
        // With no bound: the nearest one that is there, whatever it is in.
        assert_eq!(target(&real.join("outside/lib"), None), Some(real.clone()));

        let concerns = Concerns {
            dirs: vec![root.join("pkg")],
            ..Default::default()
        };
        concerns.read(&[
            root.join("pkg/helper.py"),
            root.join("later/combos.py"),
            real.join("outside/lib/x.py"),
        ]);
        assert_eq!(
            concerns.needed(&root),
            [root.join("pkg"), root.clone()].into_iter().collect()
        );
        // A configured file outside the project root whose directory is not there: the
        // directory above it is watched, and reports the directory being made.
        let served = Concerns {
            dirs: vec![real.join("ext/pipeline")],
            ..Default::default()
        };
        served.read(&[real.join("ext/pipeline/base.py"), real.join("ext/lib/x.py")]);
        assert_eq!(served.needed(&root), [real.clone()].into_iter().collect());
        let created = EventKind::Create(CreateKind::Folder);
        assert!(served.of(&event(created, &real.join("ext"))));
        assert!(!served.of(&event(created, &real.join("other"))));
        std::fs::create_dir_all(real.join("ext/pipeline")).unwrap();
        assert_eq!(
            served.needed(&root),
            [real.join("ext/pipeline")].into_iter().collect()
        );
        // Under a symlinked directory, a file in a directory that is not there is named as a
        // watcher will report it once the directory is made.
        std::os::unix::fs::symlink(&root, real.join("link")).unwrap();
        assert_eq!(
            resolved(&real.join("link/later/deeper/combos.py")),
            root.join("later/deeper/combos.py")
        );
    }

    fn watched(watches: &Watches<notify::RecommendedWatcher>) -> HashSet<PathBuf> {
        let paths = watches.watcher.watched_paths().unwrap();
        paths.into_iter().map(|watched| watched.path).collect()
    }

    /// The defects (#1362): the watch set only grew, so a directory no file was read from any
    /// more stayed watched (on macOS with an open descriptor for it and each directory above
    /// it), and a directory deleted and made again was skipped as watched already, which on
    /// Linux left the new one unwatched.
    #[test]
    fn only_the_needed_directories_are_watched_and_one_made_again_is_watched_again() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let (a, b) = (real.join("a"), real.join("b"));
        std::fs::create_dir_all(&a).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        let (events, reported) = std::sync::mpsc::channel();
        let mut watches = Watches {
            watcher: notify::recommended_watcher(events).unwrap(),
            watched: HashSet::new(),
        };
        let both: HashSet<PathBuf> = [a.clone(), b.clone()].into_iter().collect();
        watches.set(&both);
        assert_eq!(watched(&watches), both);
        // Asked for again: nothing changes.
        watches.set(&both);
        assert_eq!(watched(&watches), both);

        let only_b: HashSet<PathBuf> = [b.clone()].into_iter().collect();
        watches.set(&only_b);
        assert_eq!(watched(&watches), only_b, "a is no longer read from");
        assert_eq!(watches.watched, only_b);

        // Deleted and made again under the same name, then asked for again as after a load.
        std::fs::remove_dir_all(&b).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        watches.set(&only_b);
        assert_eq!(watched(&watches), only_b);
        std::fs::write(b.join("x.py"), "x = 1\n").unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            let event = reported
                .recv_timeout(left)
                .expect("no event from the directory that was made again")
                .unwrap();
            if event.paths.contains(&b.join("x.py")) {
                break;
            }
        }

        // One that is not there is not recorded as watched; one that was deleted is given up
        // without an error.
        std::fs::remove_dir_all(&b).unwrap();
        let gone: HashSet<PathBuf> = [a.clone(), real.join("gone")].into_iter().collect();
        watches.set(&gone);
        let only_a: HashSet<PathBuf> = [a].into_iter().collect();
        assert_eq!(watches.watched, only_a);
        assert_eq!(watched(&watches), only_a);
    }

    /// The defect (#1362): while a file the graph was read from was rewritten more often than
    /// every 250 ms and each load saw it change, the watcher waited for it to be still and
    /// never loaded: what changed in the other files was not loaded until a request asked.
    #[tokio::test(start_paused = true)]
    async fn files_that_never_stop_changing_are_loaded_after_a_bounded_wait() {
        let (changed, mut changes) = tokio::sync::watch::channel(());
        let changed = std::sync::Arc::new(changed);
        let sender = changed.clone();
        let writer = tokio::spawn(async move {
            loop {
                sender.send_replace(());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        tokio::task::yield_now().await;
        // The last load saw no change: one moment's wait, as before.
        let began = tokio::time::Instant::now();
        quiet(&mut changes, true, Wake::Event).await;
        assert_eq!(began.elapsed(), DEBOUNCE);
        // It did: wait for the files to be still, but not for ever.
        let began = tokio::time::Instant::now();
        let wait = quiet(&mut changes, false, Wake::Event);
        tokio::time::timeout(Duration::from_secs(3600), wait)
            .await
            .expect("the watcher waits for as long as the files keep changing");
        assert!(began.elapsed() >= QUIET_CAP, "{:?}", began.elapsed());
        assert!(
            began.elapsed() <= QUIET_CAP + 2 * DEBOUNCE,
            "{:?}",
            began.elapsed()
        );
        // The change that ended the wait is still there to start the next load.
        assert!(changes.has_changed().unwrap());

        // Files that stop changing are waited for until they have been still for a moment.
        writer.abort();
        let _ = writer.await;
        let began = tokio::time::Instant::now();
        quiet(&mut changes, false, Wake::Event).await;
        assert_eq!(began.elapsed(), 2 * DEBOUNCE);
        assert!(!changes.has_changed().unwrap_or(false));

        // A change no event reported has no events to wait on. After a load that saw no file
        // change, one moment; after one that did, the whole limit, so that files that change
        // in every load where nothing can be watched cost one load a second and no more.
        let began = tokio::time::Instant::now();
        quiet(&mut changes, true, Wake::Missed).await;
        assert_eq!(began.elapsed(), DEBOUNCE);
        let began = tokio::time::Instant::now();
        quiet(&mut changes, false, Wake::Missed).await;
        assert_eq!(began.elapsed(), QUIET_CAP);
    }

    fn sources(dir: &Path) -> crate::sources::Sources {
        let mut resolved = barca_service::config::resolve_in(None, dir).unwrap();
        resolved.db_path = dir.join("metadata.db").display().to_string();
        crate::sources::Sources::new(std::sync::Arc::new(crate::ServeConfig {
            files: vec!["p.py".into()],
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            watch: true,
            schedule: false,
            timezone: "utc".into(),
            python: "python3".into(),
            resolved,
            read_only: true,
        }))
    }

    fn read_from(file: &str) -> barca_service::dag::Dag {
        let mut dag = barca_service::dag::Dag::from_parts(Default::default()).unwrap();
        dag.files_read = vec![PathBuf::from(file)];
        dag
    }

    /// The defect (#1362): the watcher followed the graph its own load gave and then marked
    /// every load as seen. A request's load that ended in between was never followed: a
    /// directory it first read stayed unwatched until the next load.
    #[tokio::test]
    async fn a_load_that_ends_while_another_is_followed_is_followed_too() {
        crate::test_support::leave_source_tree();
        let dir = tempfile::tempdir().unwrap();
        let sources = sources(dir.path());
        sources.put_loaded(read_from("first/a.py"));
        let mut loads = sources.loads.subscribe();
        let mut followed: Vec<Vec<PathBuf>> = Vec::new();
        let mut follow = |dag: &barca_service::dag::Dag| {
            followed.push(dag.files_read.clone());
            if followed.len() == 1 {
                // A request's load ends while the watcher is at work on the first graph.
                sources.put_loaded(read_from("second/b.py"));
            }
        };
        let mut checked = 0;
        follow_loaded(&sources, &mut loads, &mut checked, &mut follow).await;
        assert!(
            loads.has_changed().unwrap(),
            "the load that ended meanwhile does not wake the watcher"
        );
        loads.changed().await.unwrap();
        follow_loaded(&sources, &mut loads, &mut checked, &mut follow).await;
        assert!(!loads.has_changed().unwrap());
        assert_eq!(
            followed,
            [
                vec![PathBuf::from("first/a.py")],
                vec![PathBuf::from("second/b.py")]
            ]
        );
    }

    /// A graph read from `file`, seen as it is now.
    fn seen(file: &Path) -> barca_service::dag::Dag {
        let mut dag = barca_service::dag::Dag::from_parts(Default::default()).unwrap();
        dag.files_read = vec![file.to_path_buf()];
        let state = barca_service::file_state::FileState::of(file).unwrap();
        dag.files_seen = [(file.to_path_buf(), state)].into_iter().collect();
        dag
    }

    /// The defect (#1362, review): a load ends, and puts its result in force, before the
    /// watcher watches the directories it first read. An edit there in between has no event,
    /// and with only `--watch` to load it the graph stayed as it was until a request or
    /// another event (1 run in 30 on Linux, 1 in 52 on macOS; every run with 300 ms slept
    /// before the directories were watched). `follow` stands for watching them here: the
    /// edit is made in it, and nothing is sent on `changes`. The clock is paused, so a wait
    /// that nothing ends runs out at once.
    #[tokio::test(start_paused = true)]
    async fn an_edit_made_before_its_directory_is_watched_is_loaded() {
        crate::test_support::leave_source_tree();
        let dir = tempfile::tempdir().unwrap();
        let sources = sources(dir.path());
        let helper = dir.path().join("lib/helper.py");
        std::fs::create_dir_all(helper.parent().unwrap()).unwrap();
        std::fs::write(&helper, "x = 1\n").unwrap();
        let (changed, mut changes) = tokio::sync::watch::channel(());
        let mut loads = sources.loads.subscribe();
        let mut checked = 0;
        let hour = Duration::from_secs(3600);

        // No edit: the watcher waits for an event.
        sources.put_loaded(seen(&helper));
        let mut follows = 0;
        let mut follow = |_: &barca_service::dag::Dag| follows += 1;
        let next = next_change(
            &sources,
            &mut changes,
            &mut loads,
            &mut checked,
            &mut follow,
        );
        assert!(tokio::time::timeout(hour, next).await.is_err());
        assert_eq!(follows, 1);

        // The next load ends, and the file is written before its directory is watched.
        sources.put_loaded(seen(&helper));
        let mut edit = |_: &barca_service::dag::Dag| std::fs::write(&helper, "x = 12\n").unwrap();
        let next = next_change(&sources, &mut changes, &mut loads, &mut checked, &mut edit);
        let wake = tokio::time::timeout(hour, next)
            .await
            .expect("an edit made before the directory was watched is never loaded");
        assert_eq!(wake, Some(Wake::Missed));

        // The same graph is looked at once: a load that fails leaves it there, and the
        // watcher must not start one load after the other for it.
        let mut follow = |_: &barca_service::dag::Dag| {};
        let next = next_change(
            &sources,
            &mut changes,
            &mut loads,
            &mut checked,
            &mut follow,
        );
        assert!(tokio::time::timeout(hour, next).await.is_err());

        // A reported change is one as before, and the end of the watcher ends the wait.
        changed.send_replace(());
        let next = next_change(
            &sources,
            &mut changes,
            &mut loads,
            &mut checked,
            &mut follow,
        );
        assert_eq!(next.await, Some(Wake::Event));
        drop(changed);
        let next = next_change(
            &sources,
            &mut changes,
            &mut loads,
            &mut checked,
            &mut follow,
        );
        assert_eq!(next.await, None);
    }
}
