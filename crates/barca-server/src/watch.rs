//! Dev-mode file watcher (`--watch`). Bumps [`crate::sources::Sources::generation`] and reloads the
//! graph whenever a source file changes, so the read routes ([`crate::read_cache`]) and the
//! scheduler reflect edits without a restart.
//!
//! This is a local-development convenience only. In production the server is
//! started without `--watch`, no watcher thread is spawned, and the static
//! analysis cache simply persists for the process lifetime.

use crate::state::AppState;
use notify::{Event, RecursiveMode, Watcher};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};

// The scheduler observes `AppState.dag_generation` to reload its job set.

/// Minimum interval between cache invalidations (milliseconds).
const DEBOUNCE_MS: u64 = 250;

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
}

impl Concerns {
    fn of(&self, event: &Event) -> bool {
        // Reading source during reload is not another edit: ignore access events
        // to prevent the loader and watcher continuously waking one another.
        if matches!(event.kind, notify::EventKind::Access(_)) {
            return false;
        }
        event
            .paths
            .iter()
            .filter(|path| path.extension().is_some_and(|ext| ext == "py"))
            .any(|path| {
                let path = resolved(path);
                path.parent()
                    .is_some_and(|dir| self.dirs.iter().any(|d| d == dir))
                    || self.files.read().unwrap().contains(&path)
                    || self.names(&path)
            })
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
        *self.files.write().unwrap() = files
            .iter()
            .flat_map(|file| {
                let written = resolved(file);
                let named = named(&written, &mut listings);
                let target = written.canonicalize().ok();
                [Some(written), named, target].into_iter().flatten()
            })
            .collect();
    }

    /// The directories to watch for the files the graph was read from.
    fn read_dirs(&self) -> HashSet<PathBuf> {
        let files = self.files.read().unwrap();
        files
            .iter()
            .filter_map(|file| file.parent().map(Path::to_path_buf))
            .collect()
    }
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
/// file that was deleted or is not there yet has none of its own to resolve).
fn resolved(path: &Path) -> PathBuf {
    let dir = barca_service::load::source_dir(path);
    let dir = dir
        .canonicalize()
        .or_else(|_| std::path::absolute(&dir))
        .unwrap_or(dir);
    match path.file_name() {
        Some(name) => dir.join(name),
        None => dir,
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
    let mut watched: Vec<PathBuf> = Vec::new();
    for f in &state.config.files {
        let dir = barca_service::load::source_dir(Path::new(f));
        let dir: PathBuf = resolved(&dir.join("_")).parent().unwrap_or(&dir).into();
        if !watched.contains(&dir) {
            concerns.dirs.push(dir.clone());
            watched.push(dir);
        }
    }
    let concerns = Arc::new(concerns);
    let seen = concerns.clone();
    let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
        let Ok(event) = res else { return };
        if !seen.of(&event) {
            return;
        }
        // The scheduler re-reads its job set on its next tick, and the read cache loads the
        // graph again ([`crate::read_cache::Reads::inspect_dag`]).
        generation.fetch_add(1, Ordering::Relaxed);
        changed.send_replace(());
    })?;
    for dir in &watched {
        watcher.watch(dir, RecursiveMode::NonRecursive)?;
    }

    let mut loads = state.reads.sources.loads.subscribe();
    let task = tokio::spawn(async move {
        // A file the graph was read from outside those directories (a helper module, a
        // pipeline file a group or an input names, a path looked at and found missing) is
        // watched from the load that first reads it: until that load ends nothing says it is
        // one, so a change to it in the moment between is seen by the next request. A
        // directory that does not exist yet cannot be watched: what appears in it is seen by
        // the next request, not by the schedule, and watched from that request's load on.
        //
        // inotify watches the directory that was at a path, not the path: once that directory
        // is deleted its watch is gone, and one made again under the same name reports
        // nothing. So on Linux each load asks for its directories again: asking for one that
        // is watched changes nothing, and one that was made again is watched from this load
        // on, like one that was not there before. (macOS watches the path: there is nothing
        // to ask for again.)
        let again = cfg!(target_os = "linux");
        let mut follow = |dag: &barca_service::dag::Dag| {
            concerns.read(&dag.files_read);
            for dir in concerns.read_dirs() {
                let known = watched.contains(&dir);
                if (again || !known)
                    && dir.is_dir()
                    && watcher.watch(&dir, RecursiveMode::NonRecursive).is_ok()
                    && !known
                {
                    watched.push(dir);
                }
            }
        };
        loop {
            let settled = match state.reads.sources.loaded_graph().await {
                Ok(graph) => {
                    follow(&graph.dag);
                    graph.settled
                }
                Err(error) => {
                    barca_service::errln!("[barca] source reload failed: {error}");
                    true
                }
            };
            loads.mark_unchanged();
            // Until the next change of the sources, follow the graph every other load puts in
            // force (a request's, a run's): the files it was read from are the ones to watch.
            loop {
                tokio::select! {
                    changed = changes.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        break;
                    }
                    loaded = loads.changed() => {
                        if loaded.is_err() {
                            return;
                        }
                        if let Some(dag) = state.reads.sources.last_loaded().await {
                            follow(&dag);
                        }
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(DEBOUNCE_MS)).await;
            // The files changed while the last graph was loading, twice: they may be changing
            // all the time (a generated module, a sync tool). Loading after each change
            // would keep every request waiting behind this task's loads, so wait until
            // nothing has changed for a moment. Requests load for themselves meanwhile.
            while !settled && changes.has_changed().unwrap_or(false) {
                changes.mark_unchanged();
                tokio::time::sleep(std::time::Duration::from_millis(DEBOUNCE_MS)).await;
            }
        }
    });
    Ok(SourceWatcher { task })
}

#[cfg(test)]
mod tests {
    use super::{Concerns, resolved};
    use notify::event::{AccessKind, CreateKind, DataChange, EventKind, ModifyKind, RemoveKind};
    use std::path::Path;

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
}
