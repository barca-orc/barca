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

/// How often the watcher looks at the files of the loaded graph for itself, with no event
/// (#1362): one `stat` of each. An event is a hint the system may not give: macOS drops file
/// events under load without a word (an independent listener beside the server missed the
/// same edits), a directory over the limit on watches has none ([`Watches::set`]), and some
/// filesystems (a network mount, a directory shared into a container) report nothing. What
/// changed there was loaded by the next request and never by the watcher; now it is within
/// this long.
const RECHECK: Duration = Duration::from_secs(5);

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
    ///
    /// Each one once, the configured ones first and the others by name: where not all of them
    /// can be watched ([`Watches::set`]) the first ones are, and the same ones after each load.
    fn needed(&self, root: &Path) -> Vec<PathBuf> {
        let read_dirs = self.read_dirs.read().unwrap();
        let mut read: Vec<PathBuf> = read_dirs
            .iter()
            .filter_map(|dir| target(dir, Some(root)))
            .collect();
        read.sort();
        let configured = self.dirs.iter().filter_map(|dir| target(dir, None));
        let mut seen = HashSet::new();
        configured
            .chain(read)
            .filter(|dir| seen.insert(dir.clone()))
            .collect()
    }
}

/// True when the watcher says it lost events and what it watches must be looked at again:
/// FSEvents' `MustScanSubDirs` (its queue, or the kernel's, was full) and inotify's
/// `IN_Q_OVERFLOW`. Such a notice names a directory above the watched ones or none at all,
/// so it concerned nothing ([`Concerns::of`]) and was ignored (#1362).
fn dropped(event: &Event) -> bool {
    event.need_rescan()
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

/// Why a needed directory is not watched.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Why {
    /// It would take more open descriptors than watching may use (macOS,
    /// [`crate::watch_budget`]): the limit on them.
    Descriptors(u64),
    /// The watcher's limit on watches, or the system's (inotify's `max_user_watches`).
    Limit,
    /// The watcher refused it for another reason: its message.
    Refused(String),
}

impl Why {
    fn of(error: &notify::Error) -> Self {
        match error.kind {
            notify::ErrorKind::MaxFilesWatch => Why::Limit,
            _ => Why::Refused(error.to_string()),
        }
    }
}

impl std::fmt::Display for Why {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Why::Descriptors(limit) => write!(
                f,
                "open file limit {limit}: raise it with `ulimit -n` before starting the server"
            ),
            Why::Limit if cfg!(target_os = "linux") => f.write_str(
                "the system's limit on watches is reached: raise fs.inotify.max_user_watches",
            ),
            Why::Limit => f.write_str("the watcher's limit on watched directories is reached"),
            Why::Refused(message) => f.write_str(message),
        }
    }
}

/// The directories a watcher watches, kept to the ones needed.
struct Watches<W> {
    watcher: W,
    /// The directories the watcher was asked for and did not refuse.
    watched: HashSet<PathBuf>,
    /// The watcher could not start after the last change, so `watched` reports nothing.
    stopped: bool,
}

impl<W: Watcher> Watches<W> {
    fn new(watcher: W) -> Self {
        Self {
            watcher,
            watched: HashSet::new(),
            stopped: false,
        }
    }

    /// Watch `needed` and nothing else (#1362), as far as the open descriptors allow
    /// (#1380). The directories that are not watched, each with the reason.
    fn set(&mut self, needed: Vec<PathBuf>) -> Vec<(PathBuf, Why)> {
        let held = self.watched.iter().filter(|_| !self.stopped);
        let budget = crate::watch_budget::budget(held);
        self.set_within(needed, budget)
    }

    /// [`Watches::set`] with `budget` descriptors for watching (`None`: as many as needed).
    ///
    /// Every needed directory is asked for again, watched already or not. inotify watches the
    /// directory that was at a path, not the path: once that directory is deleted its watch
    /// is gone, and one made again under the same name reports nothing until it is asked for
    /// again. Asking for one that is watched changes nothing.
    ///
    /// A directory no longer needed is given up. The set only grew before, and on macOS each
    /// watched directory holds one open descriptor for itself and each directory above it.
    ///
    /// Those descriptors are counted before the watcher is asked. Asked for more than the
    /// process may open, FSEvents makes no stream, and the watching library then frees
    /// memory twice ([`crate::watch_budget`]): the server died on a signal. So the first
    /// needed directories that fit are asked for, and the rest are returned as not watched.
    fn set_within(&mut self, needed: Vec<PathBuf>, budget: Option<u64>) -> Vec<(PathBuf, Why)> {
        let (needed, over) = crate::watch_budget::admit(needed, budget);
        let limit = crate::watch_budget::limit().unwrap_or(0);
        let mut unwatched: Vec<(PathBuf, Why)> = over
            .into_iter()
            .map(|dir| (dir, Why::Descriptors(limit)))
            .collect();
        let mut watched: HashSet<PathBuf> = needed.iter().cloned().collect();
        // What is given up comes first, so that its place is free for what is asked for.
        let mut ops: Vec<PathOp> = self
            .watched
            .difference(&watched)
            .cloned()
            .map(PathOp::unwatch)
            .collect();
        ops.extend(needed.into_iter().map(PathOp::watch_non_recursive));
        self.stopped = false;
        // One call for all of them: FSEvents starts its stream again once, not once for
        // each directory. It stops at the first that fails, and says what is left.
        while !ops.is_empty() {
            let Err(error) = self.watcher.update_paths(ops) else {
                break;
            };
            match &error.origin {
                // Deleted since it was looked at: the load that sees it gone asks again.
                Some(PathOp::Watch(path, _)) => {
                    watched.remove(path);
                    if !matches!(error.source.kind, notify::ErrorKind::PathNotFound) {
                        unwatched.push((path.clone(), Why::of(&error.source)));
                    }
                }
                // A deleted directory's watch may be gone already. Any other failure is
                // tried again after the next load.
                Some(PathOp::Unwatch(path)) => {
                    if !matches!(error.source.kind, notify::ErrorKind::WatchNotFound) {
                        watched.insert(path.clone());
                    }
                }
                // No other operation is asked for.
                Some(_) => {}
                // Every directory was taken, and the watcher did not start with them: none
                // reports anything. They are asked for again after the next load.
                None => {
                    self.stopped = true;
                    let why = Why::of(&error.source);
                    unwatched.extend(watched.iter().map(|dir| (dir.clone(), why.clone())));
                }
            }
            ops = error.remaining;
        }
        self.watched = watched;
        unwatched
    }
}

/// How many directories a line about the ones not watched names.
const NAMED: usize = 3;

/// Says on stderr which needed directories are not watched (#1380): one line when there are
/// some, however many, and one more only when they change. Nothing was said before: an edit
/// in such a directory was loaded by the next request and never by the watcher.
#[derive(Default)]
struct Unwatched {
    /// What the last line was about.
    said: Vec<(PathBuf, Why)>,
}

impl Unwatched {
    /// The line to print after `unwatched` of `needed` directories were not watched, if
    /// that is news. Paths are shown from the project root `root` where they are in it.
    fn line(
        &mut self,
        mut unwatched: Vec<(PathBuf, Why)>,
        needed: usize,
        root: &Path,
    ) -> Option<String> {
        unwatched.sort_by(|a, b| a.0.cmp(&b.0));
        if unwatched == self.said {
            return None;
        }
        self.said = unwatched;
        if self.said.is_empty() {
            return Some("[barca] watch: every directory is watched again".into());
        }
        let name = |dir: &Path| match dir.strip_prefix(root) {
            Ok(inside) if inside.as_os_str().is_empty() => ".".to_string(),
            Ok(inside) => inside.display().to_string(),
            Err(_) => dir.display().to_string(),
        };
        let names: Vec<String> = self.said.iter().take(NAMED).map(|(d, _)| name(d)).collect();
        let mut names = names.join(", ");
        if self.said.len() > NAMED {
            names.push_str(&format!(" and {} more", self.said.len() - NAMED));
        }
        let mut reasons: Vec<String> = Vec::new();
        for (_, why) in &self.said {
            let why = why.to_string();
            if !reasons.contains(&why) {
                reasons.push(why);
            }
        }
        let count = self.said.len();
        Some(format!(
            "[barca] watch: {count} of {needed} {} not watched: {} ({}). Edits there are loaded \
             within {} s, or by the next request.",
            if needed == 1 {
                "directory is"
            } else {
                "directories are"
            },
            names,
            reasons.join("; "),
            RECHECK.as_secs(),
        ))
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

/// What wakes the watcher besides a load: the changes of the sources the watcher reported,
/// and its notices that events were lost ([`dropped`]).
struct Reports {
    changes: tokio::sync::watch::Receiver<()>,
    dropped: tokio::sync::watch::Receiver<()>,
}

/// Follow the graph last loaded and each one loaded after it (a request's, a run's) until
/// the sources change. `None` when the watcher is gone.
///
/// A change is one the watcher reported, or one found by looking at the graph's files
/// ([`Wake::Missed`]): once after each load ([`follow_loaded`]), when the watcher says it
/// lost events, and every [`RECHECK`] while `recheck`. The caller passes `recheck` false
/// after a load that failed: the graph before it stays and its files stay changed, and a
/// look every few seconds would start that load again each time. A report, a notice or
/// another load still ends the wait.
async fn next_change(
    sources: &Sources,
    reports: &mut Reports,
    loads: &mut tokio::sync::watch::Receiver<u64>,
    checked: &mut u64,
    recheck: bool,
    follow: &mut impl FnMut(&barca_service::dag::Dag),
) -> Option<Wake> {
    loop {
        if follow_loaded(sources, loads, checked, follow).await {
            return Some(Wake::Missed);
        }
        // Until another load: its graph is followed first.
        loop {
            tokio::select! {
                changed = reports.changes.changed() => {
                    return changed.ok().map(|()| Wake::Event);
                }
                loaded = loads.changed() => {
                    loaded.ok()?;
                    break;
                }
                told = reports.dropped.changed() => told.ok()?,
                () = tokio::time::sleep(RECHECK), if recheck => {}
            }
            if sources.loaded_is_stale().await {
                return Some(Wake::Missed);
            }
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

/// What is printed when no watcher can be made ([`spawn`] fails): the server runs without
/// one. On Linux that is the limit on inotify instances of the user when the error is "too
/// many open files" (seen with `fs.inotify.max_user_instances` at 0), which the error does
/// not name.
pub fn disabled_line(error: &notify::Error) -> String {
    let too_many = matches!(
        &error.kind,
        notify::ErrorKind::Io(io) if io.raw_os_error() == Some(libc::EMFILE)
    );
    let hint = if too_many && cfg!(target_os = "linux") {
        " (the limit on inotify instances may be reached: fs.inotify.max_user_instances)"
    } else {
        ""
    };
    format!("[barca] watch disabled: {error}{hint}. Edits are seen on the next request.")
}

/// Watch original configured sources, including files currently excluded from the graph, and
/// the other files the loaded graph was read from.
pub fn spawn(state: AppState) -> notify::Result<SourceWatcher> {
    let generation = state.reads.sources.generation.clone();
    // A watch channel stores one pending refresh, regardless of editor event volume.
    let (changed, changes) = tokio::sync::watch::channel(());
    // And one pending notice that events were lost.
    let (lost, dropped_events) = tokio::sync::watch::channel(());
    let mut reports = Reports {
        changes,
        dropped: dropped_events,
    };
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
    // Watching costs open descriptors on macOS, and a process started by launchd may open
    // 256, which macOS raises to 2560 at the first file-event stream (#1380).
    if crate::watch_budget::COSTS_DESCRIPTORS
        && let Some((before, after)) = crate::watch_budget::raise_limit()
    {
        barca_service::errln!("[barca] watch: open file limit raised from {before} to {after}");
    }
    let watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
        let Ok(event) = res else { return };
        if dropped(&event) {
            // Nothing says which events: the watcher looks at the files ([`next_change`]).
            lost.send_replace(());
        }
        if !seen.of(&event) {
            return;
        }
        // The scheduler re-reads its job set on its next tick, and the read cache loads the
        // graph again ([`crate::read_cache::Reads::inspect_dag`]).
        reported.fetch_add(1, Ordering::Relaxed);
        changed.send_replace(());
    })?;
    let mut watches = Watches::new(watcher);
    let mut report = Unwatched::default();

    let sources = state.reads.sources.clone();
    let root = &state.config.resolved.project_root;
    let root = root.canonicalize().unwrap_or_else(|_| root.clone());
    let watching = sources.watching.clone();
    // The directories of the configured files, before anything is loaded.
    let mut watch = move |concerns: &Concerns| {
        let needed = concerns.needed(&root);
        let count = needed.len();
        let unwatched = watches.set(needed);
        // For `GET /health`: until now only stderr said that some are not watched.
        *watching.write().unwrap() = Some(barca_service::served::WatchHealth {
            directories: count,
            unwatched: unwatched.len(),
        });
        if let Some(line) = report.line(unwatched, count, &root) {
            barca_service::errln!("{line}");
        }
    };
    watch(&concerns);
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
            watch(&concerns);
        };
        let mut checked = 0;
        loop {
            let (settled, failed) = match sources.loaded_graph().await {
                Ok(graph) => (graph.settled, false),
                Err(error) => {
                    barca_service::errln!("[barca] source reload failed: {error}");
                    (true, true)
                }
            };
            // Until the next change of the sources, follow the graph every other load puts in
            // force (a request's, a run's).
            let next = next_change(
                &sources,
                &mut reports,
                &mut loads,
                &mut checked,
                !failed,
                &mut follow,
            );
            let Some(wake) = next.await else {
                return;
            };
            if wake == Wake::Missed {
                // As the watcher does for a change it reports.
                generation.fetch_add(1, Ordering::Relaxed);
            }
            quiet(&mut reports.changes, settled, wake).await;
        }
    });
    Ok(SourceWatcher { task })
}

#[cfg(test)]
mod tests {
    use super::{
        Concerns, DEBOUNCE, QUIET_CAP, RECHECK, Reports, Unwatched, Wake, Watches, Why, dropped,
        follow_loaded, next_change, quiet, resolved, target,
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

    /// A file is read under the name a reference gives it and reported under the name its
    /// directory has: the two are compared as the watcher reports them. The spellings every
    /// filesystem has, `..` segments and a directory that is a symlink (the test of the other
    /// one, letter case, checked nothing on a filesystem that tells case apart, #1362).
    #[test]
    fn a_file_read_under_another_spelling_of_its_name_concerns_the_graph() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let other = real.join("other");
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("b.py"), "x = 1\n").unwrap();
        std::fs::write(other.join("c.py"), "x = 1\n").unwrap();
        std::os::unix::fs::symlink(&other, real.join("link")).unwrap();
        let concerns = Concerns::default();
        // As references spell them: through `..`, through the link, and one not there yet.
        concerns.read(&[
            real.join("other/../other/b.py"),
            real.join("link/c.py"),
            real.join("link/../link/later.py"),
        ]);
        assert_eq!(concerns.read_dirs(), [other.clone()].into_iter().collect());
        let write = EventKind::Modify(ModifyKind::Data(DataChange::Any));
        let create = EventKind::Create(CreateKind::File);
        let remove = EventKind::Remove(RemoveKind::File);
        for (kind, name) in [
            (write, "b.py"),
            (remove, "b.py"),
            (write, "c.py"),
            (create, "later.py"),
        ] {
            assert!(
                concerns.of(&event(kind, &other.join(name))),
                "{kind:?} {name}"
            );
        }
        assert!(!concerns.of(&event(write, &other.join("d.py"))));
        // The link itself replaced or removed is the directory going or coming.
        let renamed = EventKind::Modify(ModifyKind::Name(RenameMode::Any));
        assert!(concerns.of(&event(renamed, &other)));
    }

    /// The defect (#1344, review 2): on a filesystem that ignores case, a reference written
    /// `other/B.py` loads `other/b.py`, the watcher reports `other/b.py`, and the two were
    /// compared as written, so an edit loaded nothing. Where the filesystem tells the two
    /// spellings apart they are two files: `B.py` is not there, and a write to `b.py` is not
    /// a change of it.
    #[test]
    fn a_file_read_under_another_case_of_its_name_concerns_the_graph_where_case_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let other = real.join("other");
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("b.py"), "x = 1\n").unwrap();
        let concerns = Concerns::default();
        // As the reference spells them: one file that is there, one that is not yet.
        concerns.read(&[other.join("B.py"), other.join("Later.py")]);
        let write = EventKind::Modify(ModifyKind::Data(DataChange::Any));
        let create = EventKind::Create(CreateKind::File);
        let remove = EventKind::Remove(RemoveKind::File);
        assert!(!concerns.of(&event(write, &other.join("c.py"))));
        if !other.join("B.py").is_file() {
            // Case is told apart (Linux): the file that was looked for is `B.py`.
            assert!(!concerns.of(&event(write, &other.join("b.py"))));
            assert!(!concerns.of(&event(create, &other.join("later.py"))));
            assert!(concerns.of(&event(create, &other.join("B.py"))));
            assert!(concerns.of(&event(create, &other.join("Later.py"))));
            // Both are there: each is itself, and neither is taken for the other.
            std::fs::write(other.join("B.py"), "x = 1\n").unwrap();
            concerns.read(&[other.join("B.py")]);
            assert!(concerns.of(&event(write, &other.join("B.py"))));
            assert!(!concerns.of(&event(write, &other.join("b.py"))));
            return;
        }
        assert!(concerns.of(&event(write, &other.join("b.py"))));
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
        // The configured file's directory first.
        assert_eq!(concerns.needed(&root), [root.join("pkg"), root.clone()]);
        // A configured file outside the project root whose directory is not there: the
        // directory above it is watched, and reports the directory being made.
        let served = Concerns {
            dirs: vec![real.join("ext/pipeline")],
            ..Default::default()
        };
        served.read(&[real.join("ext/pipeline/base.py"), real.join("ext/lib/x.py")]);
        assert_eq!(served.needed(&root), std::slice::from_ref(&real));
        let created = EventKind::Create(CreateKind::Folder);
        assert!(served.of(&event(created, &real.join("ext"))));
        assert!(!served.of(&event(created, &real.join("other"))));
        std::fs::create_dir_all(real.join("ext/pipeline")).unwrap();
        assert_eq!(served.needed(&root), [real.join("ext/pipeline")]);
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

    /// The defect (#1362): the watch set only grew, so a directory no file was read from any
    /// more stayed watched, on macOS with an open descriptor for it and each directory above
    /// it (40 directories followed and deleted: 64 to 580 descriptors, none released). No
    /// file event is waited for here.
    #[test]
    fn only_the_needed_directories_are_watched() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let (a, b) = (real.join("a"), real.join("b"));
        std::fs::create_dir_all(&a).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        let (events, _reported) = std::sync::mpsc::channel();
        let mut watches = Watches::new(notify::recommended_watcher(events).unwrap());
        let set =
            |dirs: &[&PathBuf]| -> HashSet<PathBuf> { dirs.iter().copied().cloned().collect() };
        let both = set(&[&a, &b]);
        assert_eq!(watches.set(vec![a.clone(), b.clone()]), []);
        assert_eq!(watched(&watches), both);
        // Asked for again: nothing changes.
        assert_eq!(watches.set(vec![a.clone(), b.clone()]), []);
        assert_eq!(watched(&watches), both);

        let only_b = set(&[&b]);
        assert_eq!(watches.set(vec![b.clone()]), []);
        assert_eq!(watched(&watches), only_b, "a is no longer read from");
        assert_eq!(watches.watched, only_b);

        // Deleted and made again under the same name, then asked for again as after a load.
        std::fs::remove_dir_all(&b).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        assert_eq!(watches.set(vec![b.clone()]), []);
        assert_eq!(watched(&watches), only_b);

        // One that is not there is not recorded as watched, and is not reported either: the
        // load that sees it gone asks for what is there. One that was deleted is given up
        // without an error.
        std::fs::remove_dir_all(&b).unwrap();
        assert_eq!(watches.set(vec![a.clone(), real.join("gone")]), []);
        let only_a = set(&[&a]);
        assert_eq!(watches.watched, only_a);
        assert_eq!(watched(&watches), only_a);

        // Many directories, then one: the watcher has given the others up, and where a
        // watched directory holds open descriptors (macOS) the process has them back.
        // Other tests of this binary open files meanwhile, a few at a time: the margins are
        // half of what the directories hold, which is more than ten each.
        let many: Vec<PathBuf> = (0..30).map(|n| real.join(format!("m{n:02}"))).collect();
        for dir in &many {
            std::fs::create_dir_all(dir).unwrap();
        }
        let open = || crate::watch_budget::open().unwrap();
        let before = open();
        assert_eq!(watches.set_within(many.clone(), None), []);
        assert_eq!(watched(&watches).len(), many.len());
        let held = open().saturating_sub(before);
        assert_eq!(watches.set_within(vec![a.clone()], None), []);
        assert_eq!(watched(&watches), only_a);
        if crate::watch_budget::COSTS_DESCRIPTORS {
            assert!(held >= many.len() as u64, "{held} descriptors for 30");
            let left = open().saturating_sub(before);
            assert!(
                left <= held / 2,
                "{left} of the {held} descriptors the directories held are still open"
            );
        }
        // And with nothing to watch, nothing is.
        assert_eq!(watches.set_within(Vec::new(), None), []);
        assert_eq!(watched(&watches), HashSet::new());
    }

    /// The defect (#1362): a directory deleted and made again was skipped as watched
    /// already, which on Linux left the new one unwatched (inotify watches the directory
    /// that was at a path, not the path).
    ///
    /// This is the one test here that waits for the system to deliver a file event. Linux
    /// does within milliseconds. macOS drops events while the machine is busy (other builds
    /// running: an independent listener misses them too), and then this fails there; it is
    /// kept apart from [`only_the_needed_directories_are_watched`] so that nothing else
    /// fails with it.
    #[test]
    fn a_directory_made_again_is_watched_again() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let b = real.join("b");
        std::fs::create_dir_all(&b).unwrap();
        let (events, reported) = std::sync::mpsc::channel();
        let mut watches = Watches::new(notify::recommended_watcher(events).unwrap());
        assert_eq!(watches.set(vec![b.clone()]), []);
        std::fs::remove_dir_all(&b).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        // Asked for again, as after a load.
        assert_eq!(watches.set(vec![b.clone()]), []);
        std::fs::write(b.join("x.py"), "x = 1\n").unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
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
    }

    /// The defect (#1380): at a limit of 256 open descriptors (a process started by launchd)
    /// the server asked for every needed directory. With 24 of them 13 levels deep FSEvents
    /// made no stream and the watching library freed memory twice: the server died on
    /// SIGSEGV or SIGBUS after its first load. Only the directories whose descriptors fit are
    /// asked for now, in order, and the rest are returned to be reported. The real watcher is
    /// used: with FSEvents the descriptors are real ones.
    #[test]
    fn directories_beyond_the_descriptors_for_watching_are_not_asked_for() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let dirs: Vec<PathBuf> = (0..30).map(|n| real.join(format!("h{n:02}"))).collect();
        for dir in &dirs {
            std::fs::create_dir_all(dir).unwrap();
        }
        let each = crate::watch_budget::cost(&dirs[0]);
        let (events, _reported) = std::sync::mpsc::channel();
        let mut watches = Watches::new(notify::recommended_watcher(events).unwrap());
        // Descriptors for four of them and a part of the fifth.
        let unwatched = watches.set_within(dirs.clone(), Some(4 * each + each / 2));
        let first: HashSet<PathBuf> = dirs[..4].iter().cloned().collect();
        assert_eq!(watched(&watches), first);
        assert_eq!(watches.watched, first);
        let refused: Vec<&PathBuf> = unwatched.iter().map(|(dir, _)| dir).collect();
        assert_eq!(refused, dirs[4..].iter().collect::<Vec<_>>());
        assert!(
            unwatched
                .iter()
                .all(|(_, why)| matches!(why, Why::Descriptors(_))),
            "{unwatched:?}"
        );
        // The same answer after the next load, and all of them once there is room.
        assert_eq!(
            watches.set_within(dirs.clone(), Some(4 * each)).len(),
            dirs.len() - 4
        );
        assert_eq!(watches.set_within(dirs.clone(), None), []);
        assert_eq!(watched(&watches).len(), dirs.len());
        // With no descriptors at all nothing is watched, and what was is given up.
        assert_eq!(watches.set_within(dirs.clone(), Some(0)).len(), dirs.len());
        assert_eq!(watched(&watches), HashSet::new());
    }

    /// A watcher that takes `room` directories and refuses the rest as the system does at
    /// its limit on watches (inotify's `max_user_watches`), or that cannot start.
    struct Limited {
        room: usize,
        watched: Vec<PathBuf>,
        starts: bool,
    }

    impl Watcher for Limited {
        fn new<F: notify::EventHandler>(_: F, _: notify::Config) -> notify::Result<Self> {
            unreachable!("made by the tests")
        }

        fn watch(&mut self, path: &Path, _: notify::RecursiveMode) -> notify::Result<()> {
            if self.watched.iter().any(|watched| watched == path) {
                return Ok(());
            }
            if self.watched.len() >= self.room {
                return Err(notify::Error::new(notify::ErrorKind::MaxFilesWatch));
            }
            self.watched.push(path.to_path_buf());
            Ok(())
        }

        fn unwatch(&mut self, path: &Path) -> notify::Result<()> {
            let at = self.watched.iter().position(|watched| watched == path);
            let at = at.ok_or_else(notify::Error::watch_not_found)?;
            self.watched.remove(at);
            Ok(())
        }

        fn update_paths(
            &mut self,
            ops: Vec<notify::PathOp>,
        ) -> Result<(), notify::UpdatePathsError> {
            let mut ops = ops.into_iter();
            while let Some(op) = ops.next() {
                let done = match &op {
                    notify::PathOp::Watch(path, _) => {
                        self.watch(path, notify::RecursiveMode::NonRecursive)
                    }
                    notify::PathOp::Unwatch(path) => self.unwatch(path),
                    _ => unreachable!("no other operation is asked for"),
                };
                if let Err(source) = done {
                    let left = ops.collect();
                    return Err(notify::UpdatePathsError::new(source, Some(op), left));
                }
            }
            if self.starts {
                return Ok(());
            }
            // As FSEvents does when its stream cannot start: every path is taken first.
            let source = notify::Error::generic("no stream");
            Err(notify::UpdatePathsError::new(source, None, Vec::new()))
        }

        fn kind() -> notify::WatcherKind {
            notify::WatcherKind::NullWatcher
        }
    }

    /// The defect (#1380): a directory the watcher refused was dropped without a word, on
    /// Linux too (inotify's `max_user_watches`), and edits in it were loaded by the next
    /// request only. Each one is returned with the reason, the ones after it are still
    /// asked for, and it is asked for again after the next load.
    #[test]
    fn a_directory_the_watcher_refuses_is_reported_and_asked_for_again() {
        let dirs: Vec<PathBuf> = ["/p/a", "/p/b", "/p/c", "/p/d"].map(PathBuf::from).into();
        let mut watches = Watches::new(Limited {
            room: 2,
            watched: Vec::new(),
            starts: true,
        });
        let limit = |dir: &PathBuf| (dir.clone(), Why::Limit);
        let unwatched = watches.set_within(dirs.clone(), None);
        assert_eq!(unwatched, [limit(&dirs[2]), limit(&dirs[3])]);
        assert_eq!(watches.watcher.watched, dirs[..2]);
        assert_eq!(watches.watched, dirs[..2].iter().cloned().collect());
        // The first is no longer needed: its place goes to the next one.
        let unwatched = watches.set_within(dirs[1..].to_vec(), None);
        assert_eq!(unwatched, [limit(&dirs[3])]);
        assert_eq!(watches.watcher.watched, dirs[1..3]);
        // The limit was raised meanwhile.
        watches.watcher.room = 4;
        assert_eq!(watches.set_within(dirs.clone(), None), []);
        assert_eq!(watches.watcher.watched.len(), 4);

        // A watcher that does not start reports nothing from any directory: all of them are
        // returned, and asked for again once it does.
        watches.watcher.starts = false;
        let unwatched = watches.set_within(dirs.clone(), None);
        assert_eq!(unwatched.len(), 4);
        assert!(watches.stopped);
        assert!(
            unwatched.iter().all(
                |(_, why)| matches!(why, Why::Refused(message) if message.contains("no stream"))
            ),
            "{unwatched:?}"
        );
        watches.watcher.starts = true;
        assert_eq!(watches.set_within(dirs.clone(), None), []);
        assert!(!watches.stopped);
    }

    /// A server that cannot make a watcher says so and runs without one, as before; the line
    /// now says what that means, and on Linux which limit "too many open files" is.
    #[test]
    fn a_watcher_that_cannot_be_made_is_reported_with_what_follows() {
        let error = notify::Error::io(std::io::Error::from_raw_os_error(libc::EMFILE));
        let line = super::disabled_line(&error);
        assert!(line.starts_with("[barca] watch disabled: "), "{line}");
        assert!(
            line.ends_with(". Edits are seen on the next request."),
            "{line}"
        );
        assert_eq!(
            line.contains("fs.inotify.max_user_instances"),
            cfg!(target_os = "linux"),
            "{line}"
        );
        let other = super::disabled_line(&notify::Error::generic("no backend"));
        assert_eq!(
            other,
            "[barca] watch disabled: no backend. Edits are seen on the next request."
        );
    }

    /// The defect (#1380): nothing said that a directory was not watched. One line says so,
    /// however many there are, names three of them from the project root, and is printed
    /// again only when the directories change.
    #[test]
    fn the_directories_that_are_not_watched_are_named_in_one_line() {
        let root = Path::new("/work/project");
        let mut report = Unwatched::default();
        assert_eq!(report.line(Vec::new(), 30, root), None, "all are watched");
        let over = |name: &str| (root.join(name), Why::Descriptors(256));
        let unwatched: Vec<_> = ["h07", "h04", "h05", "h06", "h08"].map(over).into();
        let line = report.line(unwatched.clone(), 30, root).unwrap();
        assert_eq!(
            line,
            "[barca] watch: 5 of 30 directories are not watched: h04, h05, h06 and 2 more \
             (open file limit 256: raise it with `ulimit -n` before starting the server). \
             Edits there are loaded within 5 s, or by the next request."
        );
        assert_eq!(line.lines().count(), 1);
        // After the next load, the same ones in another order: nothing more is said.
        let mut again = unwatched.clone();
        again.reverse();
        assert_eq!(report.line(again, 30, root), None);
        // Other ones, for other reasons, outside the project root and the root itself.
        let unwatched = vec![
            (PathBuf::from("/work/ext"), Why::Limit),
            (root.to_path_buf(), Why::Refused("no stream".into())),
            (root.join("lib"), Why::Limit),
        ];
        let line = report.line(unwatched, 3, root).unwrap();
        assert!(
            line.starts_with(
                "[barca] watch: 3 of 3 directories are not watched: /work/ext, ., lib ("
            )
        );
        assert!(line.contains("; no stream)"), "{line}");
        assert_eq!(line.matches("limit").count(), 1, "each reason once: {line}");
        let line = report.line(vec![over("only")], 1, root).unwrap();
        assert!(line.starts_with("[barca] watch: 1 of 1 directory is not watched: only ("));
        assert_eq!(
            report.line(Vec::new(), 1, root).unwrap(),
            "[barca] watch: every directory is watched again"
        );
        assert_eq!(report.line(Vec::new(), 1, root), None);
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

    /// What the watcher reports, with the senders a test reports through.
    fn reports() -> (
        tokio::sync::watch::Sender<()>,
        tokio::sync::watch::Sender<()>,
        Reports,
    ) {
        let (changed, changes) = tokio::sync::watch::channel(());
        let (lost, dropped) = tokio::sync::watch::channel(());
        (changed, lost, Reports { changes, dropped })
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
        let (changed, _lost, mut reports) = reports();
        let mut loads = sources.loads.subscribe();
        let mut checked = 0;
        let hour = Duration::from_secs(3600);

        // No edit: the watcher waits for an event, however often it looks at the files.
        sources.put_loaded(seen(&helper));
        let mut follows = 0;
        let mut follow = |_: &barca_service::dag::Dag| follows += 1;
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            true,
            &mut follow,
        );
        assert!(tokio::time::timeout(hour, next).await.is_err());
        assert_eq!(follows, 1);

        // The next load ends, and the file is written before its directory is watched.
        sources.put_loaded(seen(&helper));
        let mut edit = |_: &barca_service::dag::Dag| std::fs::write(&helper, "x = 12\n").unwrap();
        let began = tokio::time::Instant::now();
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            false,
            &mut edit,
        );
        let wake = tokio::time::timeout(hour, next)
            .await
            .expect("an edit made before the directory was watched is never loaded");
        assert_eq!(wake, Some(Wake::Missed));
        assert_eq!(
            began.elapsed(),
            Duration::ZERO,
            "at once, not at the next look"
        );

        // The same graph is looked at once: a load that fails leaves it there, and the
        // watcher must not start one load after the other for it.
        let mut follow = |_: &barca_service::dag::Dag| {};
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            false,
            &mut follow,
        );
        assert!(tokio::time::timeout(hour, next).await.is_err());

        // A reported change is one as before, and the end of the watcher ends the wait.
        changed.send_replace(());
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            true,
            &mut follow,
        );
        assert_eq!(next.await, Some(Wake::Event));
        drop(changed);
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            true,
            &mut follow,
        );
        assert_eq!(next.await, None);
    }

    /// The defect (#1362): the watcher loaded for the events it was given and for nothing
    /// else. macOS drops file events under load without a word, a directory over the limit
    /// on watches has none and some filesystems report nothing: an edit there, with only
    /// `GET /health` asked, was not loaded for as long as no request came. The watcher now
    /// looks at the graph's files every [`RECHECK`]. No event is sent here and the clock is
    /// paused: the wait is the timer's alone.
    #[tokio::test(start_paused = true)]
    async fn an_edit_no_event_reported_is_loaded_at_the_next_look() {
        crate::test_support::leave_source_tree();
        let dir = tempfile::tempdir().unwrap();
        let sources = sources(dir.path());
        let helper = dir.path().join("lib/helper.py");
        std::fs::create_dir_all(helper.parent().unwrap()).unwrap();
        std::fs::write(&helper, "x = 1\n").unwrap();
        let (_changed, _lost, mut reports) = reports();
        let mut loads = sources.loads.subscribe();
        let mut checked = 0;
        let hour = Duration::from_secs(3600);
        let mut follows = 0;
        let mut follow = |_: &barca_service::dag::Dag| follows += 1;

        // Files that are as they were loaded: an hour of looks wakes no one.
        sources.put_loaded(seen(&helper));
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            true,
            &mut follow,
        );
        assert!(tokio::time::timeout(hour, next).await.is_err());

        // Written with no event for it.
        std::fs::write(&helper, "x = 12\n").unwrap();
        let began = tokio::time::Instant::now();
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            true,
            &mut follow,
        );
        let wake = tokio::time::timeout(hour, next)
            .await
            .expect("an edit no event reported is never loaded by the watcher");
        assert_eq!(wake, Some(Wake::Missed));
        assert_eq!(began.elapsed(), RECHECK);

        // After a load that failed the graph before it is still there, changed files and
        // all: looking at it every few seconds would start that load again each time.
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            false,
            &mut follow,
        );
        assert!(tokio::time::timeout(hour, next).await.is_err());
        // Looking at the files does not watch them again: that is for a load.
        assert_eq!(follows, 3, "once for each wait");
    }

    /// The defect (#1362): when its queue of events overflows, the system says that events
    /// were lost and not which (FSEvents' `MustScanSubDirs`, inotify's `IN_Q_OVERFLOW`). The
    /// notice names a directory above the watched ones or none, so it concerned no file and
    /// was dropped: what changed meanwhile waited for the next request. It makes the watcher
    /// look at the files now, at once and also after a load that failed.
    #[tokio::test(start_paused = true)]
    async fn a_notice_that_events_were_lost_makes_the_watcher_look_at_the_files() {
        crate::test_support::leave_source_tree();
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap();
        let helper = real.join("lib/helper.py");
        std::fs::create_dir_all(helper.parent().unwrap()).unwrap();
        std::fs::write(&helper, "x = 1\n").unwrap();

        // As FSEvents gives it (a directory above) and as inotify does (no path).
        let rescan = || notify::Event::new(EventKind::Other).set_flag(notify::event::Flag::Rescan);
        let concerns = Concerns::default();
        concerns.read(std::slice::from_ref(&helper));
        for notice in [rescan().add_path(real.clone()), rescan()] {
            assert!(dropped(&notice), "{notice:?}");
            assert!(!concerns.of(&notice), "it names no file: {notice:?}");
        }
        let write = EventKind::Modify(ModifyKind::Data(DataChange::Any));
        assert!(!dropped(&event(write, &helper)));
        assert!(!dropped(&notify::Event::new(EventKind::Other)));

        let sources = sources(dir.path());
        let (_changed, lost, mut reports) = reports();
        let mut loads = sources.loads.subscribe();
        let mut checked = 0;
        let hour = Duration::from_secs(3600);
        let mut follow = |_: &barca_service::dag::Dag| {};
        sources.put_loaded(seen(&helper));

        // Events were lost and no file changed: nothing to load.
        lost.send_replace(());
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            false,
            &mut follow,
        );
        assert!(tokio::time::timeout(hour, next).await.is_err());

        // One of the lost events was this write.
        std::fs::write(&helper, "x = 12\n").unwrap();
        lost.send_replace(());
        let began = tokio::time::Instant::now();
        let next = next_change(
            &sources,
            &mut reports,
            &mut loads,
            &mut checked,
            false,
            &mut follow,
        );
        let wake = tokio::time::timeout(hour, next)
            .await
            .expect("a notice that events were lost starts no look at the files");
        assert_eq!(wake, Some(Wake::Missed));
        assert_eq!(began.elapsed(), Duration::ZERO);
    }
}
