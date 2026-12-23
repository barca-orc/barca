//! Dev-mode file watcher (`--watch`). Bumps [`crate::sources::Sources::generation`] and reloads the
//! graph whenever a source file changes, so the read routes ([`crate::read_cache`]) and the
//! scheduler reflect edits without a restart.
//!
//! This is a local-development convenience only. In production the server is
//! started without `--watch`, no watcher thread is spawned, and the static
//! analysis cache simply persists for the process lifetime.

use crate::state::AppState;
use notify::{Event, RecursiveMode, Watcher};
use std::collections::HashSet;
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
            })
    }

    fn read(&self, files: &[PathBuf]) {
        *self.files.write().unwrap() = files.iter().map(|file| resolved(file)).collect();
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
    let mut watched: Vec<PathBuf> = Vec::new();
    for f in &state.config.files {
        let dir = barca_service::load::source_dir(Path::new(f));
        if !watched.contains(&dir) {
            concerns
                .dirs
                .push(resolved(&dir.join("_")).parent().unwrap_or(&dir).into());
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

    let task = tokio::spawn(async move {
        loop {
            match state.reads.loaded_dag().await {
                // A file the graph was read from outside those directories (a helper module,
                // a pipeline file a group or an input names, a path looked at and found
                // missing) is watched from the load that first reads it: until this load ends
                // nothing says it is one, so a change to it in the moment between is seen by
                // the next request. A directory that does not exist yet cannot be watched:
                // what appears in it is seen by the next request, not by the schedule.
                Ok(dag) => {
                    concerns.read(&dag.files_read);
                    for file in &dag.files_read {
                        let dir = barca_service::load::source_dir(file);
                        if !watched.contains(&dir)
                            && dir.is_dir()
                            && watcher.watch(&dir, RecursiveMode::NonRecursive).is_ok()
                        {
                            watched.push(dir);
                        }
                    }
                }
                Err(error) => barca_service::errln!("[barca] source reload failed: {error}"),
            }
            if changes.changed().await.is_err() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(DEBOUNCE_MS)).await;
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
    }

    /// A path is compared as the watcher reports it, whichever way it was written and whether
    /// or not the file is there.
    #[test]
    fn a_path_is_resolved_through_its_directory() {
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
