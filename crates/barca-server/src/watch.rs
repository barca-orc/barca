//! Dev-mode file watcher (`--watch`). Bumps [`crate::sources::Sources::generation`] and reloads the
//! graph whenever a source file changes, so the read routes ([`crate::read_cache`]) and the
//! scheduler reflect edits without a restart.
//!
//! This is a local-development convenience only. In production the server is
//! started without `--watch`, no watcher thread is spawned, and the static
//! analysis cache simply persists for the process lifetime.

use crate::state::AppState;
use notify::{Event, RecursiveMode, Watcher};
use std::path::Path;
use std::sync::atomic::Ordering;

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

/// Watch original configured sources, including files currently excluded from the graph, and
/// the directories of the other files the loaded graph was read from.
pub fn spawn(state: AppState) -> notify::Result<SourceWatcher> {
    let generation = state.reads.sources.generation.clone();
    // A watch channel stores one pending refresh, regardless of editor event volume.
    let (changed, mut changes) = tokio::sync::watch::channel(());
    let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
        let Ok(event) = res else { return };
        // Reading source during reload is not another edit: ignore access events
        // to prevent the loader and watcher continuously waking one another.
        if matches!(event.kind, notify::EventKind::Access(_)) {
            return;
        }

        // Only invalidate on changes to .py files.
        let has_py = event
            .paths
            .iter()
            .any(|p| p.extension().is_some_and(|ext| ext == "py"));
        if !has_py {
            return;
        }

        // The scheduler re-reads its job set on its next tick, and the read cache loads the
        // graph again ([`crate::read_cache::Reads::inspect_dag`]).
        generation.fetch_add(1, Ordering::Relaxed);
        changed.send_replace(());
    })?;

    // Watch each file's parent directory (non-recursively). Editors frequently
    // replace files atomically, which directory-level watching catches reliably.
    let mut watched: Vec<std::path::PathBuf> = Vec::new();
    for f in &state.config.files {
        let dir = barca_service::load::source_dir(Path::new(f));
        if watched.contains(&dir) {
            continue;
        }
        watcher.watch(&dir, RecursiveMode::NonRecursive)?;
        watched.push(dir);
    }

    let task = tokio::spawn(async move {
        loop {
            match state.reads.loaded_dag().await {
                // A file the graph was read from outside those directories (a helper module,
                // a pipeline file a group or an input names, a path looked at and found
                // missing) is watched from the load that first reads it. A directory that
                // does not exist yet cannot be watched: what appears in it is seen by the
                // next request, not by the schedule.
                Ok(dag) => {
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
