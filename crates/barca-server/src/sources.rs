//! The graph this server runs and inspects: the configured source files, loaded once and
//! again when they change on disk.

use crate::config::ServeConfig;
use barca_service::file_state::FileState;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, RwLock};

/// How long source files must have been still before their state is trusted. Source files are
/// written by people and editors, rarely twice in a second.
pub(crate) const SOURCES_SETTLED: std::time::Duration = std::time::Duration::from_secs(2);

/// How often one request loads the graph before it gives up on configured files that keep
/// changing.
const LOAD_ATTEMPTS: usize = 3;

/// The size, modification time and change time of each source file, in the order of
/// `ServeConfig::files`. The change time is the one a program cannot set: an edit that keeps
/// the size and puts the old modification time back (`touch -r`, some sync tools) still
/// moves it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceStamp(Vec<FileStamp>);

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileStamp {
    modified: std::time::SystemTime,
    changed: std::time::SystemTime,
    len: u64,
}

impl FileStamp {
    /// `None` for what is not a regular file.
    fn of(meta: &std::fs::Metadata) -> Option<Self> {
        use std::os::unix::fs::MetadataExt;
        if !meta.is_file() {
            return None;
        }
        let changed = std::time::UNIX_EPOCH
            + std::time::Duration::new(
                u64::try_from(meta.ctime()).ok()?,
                u32::try_from(meta.ctime_nsec()).ok()?,
            );
        Some(Self {
            modified: meta.modified().ok()?,
            changed,
            len: meta.len(),
        })
    }
}

/// The state of each configured file, from the look its [`SourceStamp`] was made of: a graph
/// is read from its configured files too, and a request that looks at both asks once.
type Seen = HashMap<PathBuf, Option<FileState>>;

impl SourceStamp {
    /// The current state of `files`. `None` when one of them is not a readable regular file
    /// (a directory's own time says nothing about the files in it): then nothing is cached.
    #[cfg(test)]
    pub fn of(files: &[String]) -> Option<Self> {
        files
            .iter()
            .map(|f| FileStamp::of(&std::fs::metadata(f).ok()?))
            .collect::<Option<Vec<_>>>()
            .map(Self)
    }

    /// True when every file was last modified or changed more than
    /// [`SOURCES_SETTLED`] before `now`, the same wait the read cache
    /// gives the sources before it keeps a graph.
    ///
    /// A file's times are only as fine as the filesystem's clock (a few milliseconds on
    /// Linux). A file read just after it was written can be written again
    /// within the same instant with the same size, and its stamp would not show it. So a
    /// stamp that recent is not kept: the files are read again next time, until they have
    /// been still for a moment.
    pub fn settled(&self, now: std::time::SystemTime) -> bool {
        self.0.iter().all(|file| {
            [file.modified, file.changed].iter().all(|at| {
                now.duration_since(*at)
                    .is_ok_and(|age| age > SOURCES_SETTLED)
            })
        })
    }
}

#[cfg(test)]
mod stamp_tests {
    use super::SourceStamp;
    use std::time::{Duration, SystemTime};

    #[test]
    fn a_stamp_is_kept_only_once_its_files_have_been_still_for_a_moment() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("p.py").display().to_string();
        std::fs::write(&file, "x = 1\n").unwrap();
        let stamp = SourceStamp::of(std::slice::from_ref(&file)).unwrap();
        let now = SystemTime::now();
        assert!(!stamp.settled(now), "just written");
        assert!(!stamp.settled(now + Duration::from_secs(1)));
        assert!(stamp.settled(now + Duration::from_secs(5)));
        // A clock that went backwards proves nothing either.
        assert!(!stamp.settled(now - Duration::from_secs(60)));
        // An edit that keeps the size and puts the old modification time back is another
        // stamp too: the change time moved. (The times are a few milliseconds coarse, so
        // the edit is made a moment later.)
        let before = SourceStamp::of(std::slice::from_ref(&file)).unwrap();
        let modified = std::fs::metadata(&file).unwrap().modified().unwrap();
        std::thread::sleep(Duration::from_millis(30));
        std::fs::write(&file, "x = 2\n").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        let after = SourceStamp::of(std::slice::from_ref(&file)).unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().modified().unwrap(),
            modified
        );
        assert_ne!(
            after, before,
            "same size, same modification time, other content"
        );
        // A change of size or time is another stamp; a directory or a missing file has none.
        std::fs::write(&file, "x = 12\n").unwrap();
        assert_ne!(SourceStamp::of(std::slice::from_ref(&file)).unwrap(), stamp);
        assert!(SourceStamp::of(&[dir.path().display().to_string()]).is_none());
        assert!(SourceStamp::of(&[format!("{file}.missing")]).is_none());
    }
}

/// The single selected graph owner for inspection, schedule and execution.
pub struct LoadedSources {
    revision: serde_json::Value,
    stamp: Vec<Option<SourceStamp>>,
    /// A file the graph was loaded from was not, once loading had ended, in the state loading
    /// first saw it in ([`read_changed`]): the graph answers the request that loaded it and
    /// is never in force.
    changed_during: bool,
    /// When this load began reading the files.
    began: std::time::Instant,
    dag: Arc<barca_service::dag::Dag>,
}

impl LoadedSources {
    /// True while the graph is what loading would give again: the configured files (`stamp`,
    /// read now) are as they were and every file loading read or looked for
    /// (`Dag::files_read`: helper modules, pipeline files read for a node a configured file
    /// names, paths found missing, #1334) is in the state loading saw it in.
    #[cfg(test)]
    fn in_force(&self, stamp: &[Option<SourceStamp>]) -> bool {
        self.in_force_seen(stamp, &Seen::new())
    }

    /// [`LoadedSources::in_force`], given the states `stamp` was made of.
    fn in_force_seen(&self, stamp: &[Option<SourceStamp>], seen: &Seen) -> bool {
        self.stamp == stamp
            && !self.changed_during
            && !Read::of(&self.dag, std::time::SystemTime::now(), seen).changed
    }

    /// True when the graph is in force ([`LoadedSources::in_force`]) and none of its files
    /// was written within the last [`SOURCES_SETTLED`]: a request need not load. Each file
    /// is looked at once for all of it ([`Read::of`]).
    fn kept(&self, stamp: &[Option<SourceStamp>], seen: &Seen) -> bool {
        if self.stamp != stamp || self.changed_during {
            return false;
        }
        let now = std::time::SystemTime::now();
        if !stamp.iter().flatten().all(|stamp| stamp.settled(now)) {
            return false;
        }
        let read = Read::of(&self.dag, now, seen);
        !read.changed && !read.lately
    }
}

/// What one look at each file a graph was loaded from says.
struct Read {
    /// A file is not in the state loading first saw it in (`Dag::files_seen`, taken just
    /// before the file was read or looked for): it was written, replaced or deleted since,
    /// or put where no file was.
    ///
    /// This compares two observations of the file and no clock: a file dated ahead of the
    /// clock is as unchanged as any other, and one loading could not read (not UTF-8, no
    /// permission) that has been there all along is too, however often it is loaded.
    changed: bool,
    /// A file was written within the last [`SOURCES_SETTLED`]: its state may not show a
    /// second write yet ([`SourceStamp::settled`]). A file dated ahead of the clock is not
    /// one: the next write dates it back and shows. Not looked for past the first changed
    /// file.
    lately: bool,
}

impl Read {
    /// One `stat` of each file `dag` was loaded from, up to the first that changed, and none
    /// of a file in `seen`. A request that need not load asked for the state of each file
    /// twice, once for each answer, and for a configured file's a third time (#1362).
    fn of(dag: &barca_service::dag::Dag, now: std::time::SystemTime, seen: &Seen) -> Self {
        let mut lately = false;
        for path in &dag.files_read {
            let state = match seen.get(path) {
                Some(state) => state.clone(),
                None => state_of(path),
            };
            if state.as_ref() != dag.files_seen.get(path) {
                return Self {
                    changed: true,
                    lately,
                };
            }
            lately |= state.is_some_and(|state| state.written_within(now, SOURCES_SETTLED));
        }
        Self {
            changed: false,
            lately,
        }
    }
}

#[cfg(test)]
thread_local! {
    /// How many files this thread has asked the state of.
    static LOOKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn state_of(path: &std::path::Path) -> Option<FileState> {
    #[cfg(test)]
    LOOKS.with(|looks| looks.set(looks.get() + 1));
    FileState::of(path)
}

/// True when a file `dag` was loaded from is not in the state loading first saw it in
/// ([`Read::changed`]).
fn read_changed(dag: &barca_service::dag::Dag) -> bool {
    Read::of(dag, std::time::SystemTime::now(), &Seen::new()).changed
}

/// The loaded graph of one server, and what did not load.
#[derive(Clone)]
pub struct Sources {
    config: Arc<ServeConfig>,
    pub loaded: Arc<tokio::sync::Mutex<Option<LoadedSources>>>,
    pub load_errors: Arc<RwLock<Vec<barca_service::load::LoadError>>>,
    /// Bumped by the `--watch` file watcher and by an accepted submission, so the scheduler
    /// and the read cache see a changed graph without a restart.
    pub generation: Arc<AtomicU64>,
    /// Held while a submission is validated and put in force: one at a time.
    pub(crate) submitting: Arc<tokio::sync::Mutex<()>>,
    /// Counts the graphs loaded. `--watch` follows it to watch the files of a graph a request
    /// loaded ([`crate::watch`]).
    pub(crate) loads: Arc<tokio::sync::watch::Sender<u64>>,
    /// How many directories `--watch` needs to watch and how many of those it does not, as
    /// of its last look ([`crate::watch`]); `None` without a watcher. For `GET /health`.
    pub(crate) watching: Arc<RwLock<Option<barca_service::served::WatchHealth>>>,
}

// Match barca.deploy._sources. Managed generations include every Python helper,
// including modules that graph discovery has not imported yet.
fn deployment_digest(root: &std::path::Path) -> std::io::Result<String> {
    let mut files = std::collections::BTreeMap::new();
    let mut dirs = vec![root.to_owned()];
    if !std::fs::read(root.join("barca.toml"))?.is_empty() {
        return Err(std::io::Error::other("unexpected deployment configuration"));
    }
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') {
                continue;
            }
            let kind = entry.file_type()?;
            let path = entry.path();
            if kind.is_dir() {
                if !matches!(
                    name.as_ref(),
                    "__pycache__" | "node_modules" | "venv" | "target" | "target-local"
                ) {
                    dirs.push(path);
                }
            } else if name.ends_with(".py") {
                if !kind.is_file() {
                    return Err(std::io::Error::other("expected a regular Python file"));
                }
                let relative = path.strip_prefix(root).map_err(std::io::Error::other)?;
                files.insert(relative.to_owned(), std::fs::read_to_string(&path)?);
            }
        }
    }
    Ok(barca_service::hash::sha256_hex(&serde_json::to_vec(
        &files,
    )?))
}

impl Sources {
    fn verify_deployment(&self) -> Result<(), barca_service::BarcaError> {
        let Some(identity) = std::env::var_os("BARCA_DEPLOYMENT") else {
            return Ok(());
        };
        let actual = deployment_digest(&self.config.resolved.project_root).map_err(|e| {
            barca_service::BarcaError::Usage(format!("cannot verify activated snapshot: {e}"))
        })?;
        if identity
            .to_str()
            .and_then(|s| s.split_once(':'))
            .map(|(_, digest)| digest)
            != Some(actual.as_str())
        {
            return Err(barca_service::BarcaError::Usage(
                "deployment files differ from the activated snapshot".into(),
            ));
        }
        Ok(())
    }

    pub fn new(config: Arc<ServeConfig>) -> Self {
        Self {
            config,
            loaded: Arc::new(tokio::sync::Mutex::new(None)),
            load_errors: Arc::new(RwLock::new(Vec::new())),
            generation: Arc::new(AtomicU64::new(0)),
            submitting: Arc::default(),
            loads: Arc::new(tokio::sync::watch::channel(0).0),
            watching: Arc::default(),
        }
    }

    /// What the graph is loaded from: the configured files, the files submitted graphs may
    /// call, and which submissions are in force.
    fn source_stamp(&self) -> Vec<Option<SourceStamp>> {
        self.source_look().0
    }

    /// [`Sources::source_stamp`], with the state of each file it looked at.
    fn source_look(&self) -> (Vec<Option<SourceStamp>>, Seen) {
        let resolved = &self.config.resolved;
        let operations = resolved
            .server_operations
            .iter()
            .map(|file| resolved.project_root.join(file));
        let active = barca_service::submitted::active_path(resolved);
        let mut seen = Seen::new();
        let stamp = self
            .config
            .files
            .iter()
            .map(PathBuf::from)
            .chain(operations.chain([active]))
            .map(|file| {
                #[cfg(test)]
                LOOKS.with(|looks| looks.set(looks.get() + 1));
                let meta = std::fs::metadata(&file).ok();
                let stamp = meta
                    .as_ref()
                    .and_then(FileStamp::of)
                    .map(|file| SourceStamp(vec![file]));
                seen.insert(file, meta.as_ref().and_then(FileState::from_metadata));
                stamp
            })
            .collect();
        (stamp, seen)
    }

    /// The submitted graphs in force now.
    pub(crate) fn active(
        &self,
    ) -> Result<barca_service::submitted::Active, barca_service::BarcaError> {
        barca_service::submitted::read_active(&self.config.resolved)
    }

    /// The graph of `files` with the submissions `active` names, for a run accepted under
    /// them. Not kept: the loaded graph is the one in force.
    pub(crate) async fn dag_with(
        &self,
        files: &[String],
        active: &barca_service::submitted::Active,
        until: barca_service::process::Until<'_>,
    ) -> Result<Arc<barca_service::dag::Dag>, barca_service::BarcaError> {
        self.verify_deployment()?;
        let combined = barca_service::submitted::load(
            &self.config.resolved,
            files,
            active,
            &self.config.python,
            until,
        )
        .await?;
        self.verify_deployment()?;
        Ok(Arc::new(combined.dag))
    }

    pub(crate) fn graph_stale(&self) -> Option<bool> {
        let loaded = self.loaded.try_lock().ok()?;
        loaded.as_ref().map(|current| {
            let (stamp, seen) = self.source_look();
            !current.in_force_seen(&stamp, &seen)
        })
    }

    /// True when the graph last loaded is no longer what loading would give
    /// ([`LoadedSources::in_force`]). Unlike [`Sources::graph_stale`] this waits for whoever
    /// holds the graph, a load in progress included, and then answers for the graph that is
    /// there: `--watch` asks once it watches a graph's directories, and must not be told
    /// nothing because a request was looking at the graph at that moment.
    pub(crate) async fn loaded_is_stale(&self) -> bool {
        let loaded = self.loaded.lock().await;
        loaded.as_ref().is_some_and(|current| {
            let (stamp, seen) = self.source_look();
            !current.in_force_seen(&stamp, &seen)
        })
    }

    /// Observe the selected graph without refreshing sources or waiting for loading.
    pub(crate) fn loaded_node_count(&self) -> Option<usize> {
        self.loaded
            .try_lock()
            .ok()
            .and_then(|loaded| loaded.as_ref().map(|sources| sources.dag.node_count()))
    }

    /// Put `dag` in force as a load that just ended would.
    #[cfg(test)]
    pub(crate) fn put_loaded(&self, dag: barca_service::dag::Dag) {
        *self.loaded.try_lock().unwrap() = Some(LoadedSources {
            revision: serde_json::Value::Null,
            stamp: self.source_stamp(),
            changed_during: false,
            began: std::time::Instant::now(),
            dag: Arc::new(dag),
        });
        self.loads.send_modify(|loads| *loads += 1);
    }

    /// The graph last loaded, in force or not, without loading.
    pub(crate) async fn last_loaded(&self) -> Option<Arc<barca_service::dag::Dag>> {
        let loaded = self.loaded.lock().await;
        loaded.as_ref().map(|sources| sources.dag.clone())
    }

    pub async fn loaded_dag(
        &self,
    ) -> Result<Arc<barca_service::dag::Dag>, barca_service::BarcaError> {
        Ok(self.loaded_graph().await?.dag)
    }

    /// [`Sources::loaded_dag`], with whether the graph may be kept.
    pub(crate) async fn loaded_graph(&self) -> Result<Graph, barca_service::BarcaError> {
        self.refresh_dag(false, barca_service::process::Until::done())
            .await
    }

    /// Execution/status must reread helper cones too; configured-file stamps alone
    /// cannot prove the result hash is unchanged after a helper module edit.
    pub async fn current_dag(
        &self,
    ) -> Result<Arc<barca_service::dag::Dag>, barca_service::BarcaError> {
        Ok(self.current_graph().await?.dag)
    }

    /// [`Sources::current_dag`], with whether the graph may be kept.
    pub(crate) async fn current_graph(&self) -> Result<Graph, barca_service::BarcaError> {
        self.refresh_dag(true, barca_service::process::Until::done())
            .await
    }

    /// Refresh for an accepted run: cancellation also interrupts loading its resolvers.
    pub async fn current_dag_until(
        &self,
        until: barca_service::process::Until<'_>,
    ) -> Result<Arc<barca_service::dag::Dag>, barca_service::BarcaError> {
        Ok(self.refresh_dag(true, until).await?.dag)
    }

    async fn refresh_dag(
        &self,
        force: bool,
        until: barca_service::process::Until<'_>,
    ) -> Result<Graph, barca_service::BarcaError> {
        let asked = std::time::Instant::now();
        let mut loaded = until.admit(self.loaded.lock()).await?;
        self.verify_deployment()?;
        // A load that began after this request was made read the files as they were then or
        // later: its graph is what this request would load. Requests that waited together
        // for a load in progress are answered by the one that follows it.
        if let Some(current) = loaded.as_ref()
            && current.began >= asked
        {
            return Ok(Graph {
                dag: current.dag.clone(),
                revision: current.revision.clone(),
                settled: !current.changed_during,
            });
        }
        let (stamp, seen) = self.source_look();
        if !force
            && let Some(current) = loaded.as_ref()
            && current.kept(&stamp, &seen)
        {
            return Ok(Graph {
                dag: current.dag.clone(),
                revision: current.revision.clone(),
                settled: true,
            });
        }
        // A load during which one of its files changed is done once more, so that an edit
        // made while a request loads is answered with the files as they are. Only once, and
        // not when the load before this one was such a load too: files that keep changing
        // would otherwise multiply what every request costs. Then the request is answered
        // with the graph it has, which nothing keeps.
        let mut again = !loaded.as_ref().is_some_and(|last| last.changed_during);
        for _ in 0..LOAD_ATTEMPTS {
            let before = self.source_stamp();
            let began = std::time::Instant::now();
            let barca_service::submitted::Combined { dag, errors, .. } =
                barca_service::submitted::load(
                    &self.config.resolved,
                    &self.config.files,
                    &self.active()?,
                    &self.config.python,
                    until,
                )
                .await?;
            self.verify_deployment()?;
            if before != self.source_stamp() {
                continue;
            }
            let changed_during = read_changed(&dag);
            if changed_during && again {
                again = false;
                continue;
            }
            // `[server] given` names nodes of this graph: an entry that names none, or one
            // that cannot be given, is said with the sources that did not load.
            let mut errors = errors;
            errors.extend(barca_service::evaluate::given_setting_errors(
                &dag,
                &self.config.resolved.server_given,
            ));
            {
                let mut old_errors = self.load_errors.write().unwrap();
                if *old_errors != errors {
                    for error in &errors {
                        barca_service::errln!(
                            "[barca] not loaded: {}: {}{}",
                            error.file,
                            error.error,
                            if error.affected_nodes.is_empty() {
                                String::new()
                            } else {
                                format!(" ({})", error.affected_nodes.join(", "))
                            }
                        );
                    }
                }
                *old_errors = errors;
            }
            let dag = Arc::new(dag);
            let revision = if changed_during {
                serde_json::Value::Null
            } else {
                let writable = !self.config.read_only;
                let db = self.config.resolved.db_path.clone();
                let snapshot = dag.clone();
                tokio::task::spawn_blocking(move || {
                    crate::revision::snapshot(&db, &snapshot, writable)
                })
                .await
                .map_err(|e| barca_service::BarcaError::Other(e.to_string()))??
            };
            if !changed_during && revision.is_null() {
                continue;
            }
            *loaded = Some(LoadedSources {
                revision: revision.clone(),
                stamp: before,
                changed_during,
                began,
                dag: dag.clone(),
            });
            self.loads.send_modify(|loads| *loads += 1);
            return Ok(Graph {
                dag,
                revision,
                settled: !changed_during,
            });
        }
        Err(barca_service::BarcaError::Usage(
            "source files changed during loading; retry after the edit completes".into(),
        ))
    }
}

/// A loaded graph, and whether it is one to keep.
pub(crate) struct Graph {
    pub(crate) revision: serde_json::Value,
    pub(crate) dag: Arc<barca_service::dag::Dag>,
    /// False when a file the graph was loaded from changed while it was loading: it answers
    /// this request, and the next one loads again. What is derived from it (the read cache's
    /// graph, the scheduler's jobs) must not be kept either.
    pub(crate) settled: bool,
}

#[cfg(test)]
mod followed_tests {
    use super::{LOOKS, LoadedSources, Read, SourceStamp, read_changed};
    use barca_service::file_state::FileState;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    /// A graph loaded from `read`, each seen as it is now.
    fn dag(read: &[&Path]) -> barca_service::dag::Dag {
        let mut dag = barca_service::dag::Dag::from_parts(Default::default()).unwrap();
        dag.files_read = read.iter().map(PathBuf::from).collect();
        dag.files_seen = read
            .iter()
            .filter_map(|path| Some((PathBuf::from(path), FileState::of(path)?)))
            .collect();
        dag
    }

    /// A moment, on a filesystem whose times are a few milliseconds coarse.
    fn tick() {
        std::thread::sleep(Duration::from_millis(30));
    }

    /// A file that was read and then deleted has no state afterwards, the same as one that
    /// was never there. What loading saw tells them apart.
    #[test]
    fn a_file_deleted_while_the_graph_loads_is_a_change_and_one_never_there_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let (b, gone) = (dir.path().join("b.py"), dir.path().join("gone.py"));
        std::fs::write(&b, "x = 1\n").unwrap();
        let loaded = dag(&[&b, &gone]);
        assert!(!read_changed(&loaded));

        std::fs::remove_file(&b).unwrap();
        assert!(read_changed(&loaded), "b.py was read");
        // Had the load found no file at b.py either, nothing changed.
        assert!(!read_changed(&dag(&[&b, &gone])));
    }

    /// The mirror cases: a file written, replaced by another, or put where a module was looked
    /// for and not found. A file loading could not read that has been there all along is not a
    /// change, or every load would be thrown away.
    #[test]
    fn a_file_written_replaced_or_appearing_while_the_graph_loads_is_a_change() {
        let dir = tempfile::tempdir().unwrap();
        let (b, gone, unread) = (
            dir.path().join("b.py"),
            dir.path().join("gone.py"),
            dir.path().join("unread.py"),
        );
        std::fs::write(&b, "x = 1\n").unwrap();
        std::fs::write(&unread, [0xff, 0xfe]).unwrap();
        let loaded = dag(&[&b, &gone, &unread]);
        assert!(!read_changed(&loaded));

        tick();
        std::fs::write(&b, "x = 2\n").unwrap();
        assert!(read_changed(&loaded));
        let loaded = dag(&[&b, &gone, &unread]);
        assert!(!read_changed(&loaded));

        std::fs::write(&gone, "x = 1\n").unwrap();
        assert!(read_changed(&loaded));
        // Moved away and back with its content and modification time.
        let loaded = dag(&[&b, &gone, &unread]);
        tick();
        std::fs::rename(&gone, dir.path().join("moved.py")).unwrap();
        std::fs::rename(dir.path().join("moved.py"), &gone).unwrap();
        assert!(read_changed(&loaded));
    }

    /// The defect: a change during the load was read off the clock (a file time at or after
    /// the time loading began), so a file dated ahead of the clock had changed during every
    /// load, each request loaded three times and no graph was ever in force. Two looks at the
    /// file are compared instead.
    #[test]
    fn a_file_dated_ahead_of_the_clock_did_not_change_while_the_graph_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let b = dir.path().join("b.py");
        std::fs::write(&b, "x = 1\n").unwrap();
        let ahead = SystemTime::now() + Duration::from_secs(3600);
        let file = std::fs::File::options().write(true).open(&b).unwrap();
        file.set_modified(ahead).unwrap();
        drop(file);
        assert_eq!(std::fs::metadata(&b).unwrap().modified().unwrap(), ahead);

        let loaded = dag(&[&b]);
        assert!(!read_changed(&loaded), "nothing wrote it since it was seen");
        let kept = LoadedSources {
            revision: serde_json::Value::Null,
            stamp: Vec::new(),
            changed_during: false,
            began: std::time::Instant::now(),
            dag: Arc::new(loaded),
        };
        assert!(kept.in_force(&[]));
        // A write still shows: it dates the file back.
        tick();
        std::fs::write(&b, "x = 2\n").unwrap();
        assert!(!kept.in_force(&[]));
    }

    /// A kept graph is in force while the configured files and every file it was read from
    /// are as loading saw them.
    #[test]
    fn a_graph_is_in_force_until_a_file_it_was_read_from_changes_appears_or_goes() {
        let dir = tempfile::tempdir().unwrap();
        let (b, gone) = (dir.path().join("b.py"), dir.path().join("gone.py"));
        std::fs::write(&b, "x = 1\n").unwrap();
        let configured = vec![SourceStamp::of(&[b.display().to_string()])];
        let kept = |changed_during: bool| LoadedSources {
            revision: serde_json::Value::Null,
            stamp: configured.clone(),
            changed_during,
            began: std::time::Instant::now(),
            dag: Arc::new(dag(&[&b, &gone])),
        };
        // A graph loaded a moment after its file was written is in force (#1344, review 2):
        // the load a server starts by itself after an edit is the one later requests use.
        let loaded = kept(false);
        assert!(loaded.in_force(&configured));
        assert!(!loaded.in_force(&[None]), "a configured file changed");
        assert!(
            !kept(true).in_force(&configured),
            "a graph whose files changed while it loaded is never in force"
        );
        // Written this recently, a second write may not show yet: a request that need not
        // load waits for that (`refresh_dag`), as it does for the configured files.
        assert!(Read::of(&loaded.dag, SystemTime::now(), &Default::default()).lately);
        assert!(!loaded.kept(&configured, &Default::default()));

        // A looked-for module appears (the issue), and goes again.
        std::fs::write(&gone, "x = 1\n").unwrap();
        assert!(!loaded.in_force(&configured));
        std::fs::remove_file(&gone).unwrap();
        assert!(loaded.in_force(&configured));
        // A file that was read changes, and is deleted.
        tick();
        std::fs::write(&b, "x = 22\n").unwrap();
        assert!(!loaded.in_force(&configured));
        let rewritten = kept(false);
        assert!(rewritten.in_force(&configured));
        std::fs::remove_file(&b).unwrap();
        assert!(!rewritten.in_force(&configured));
    }

    /// The defect (#1362): a request that need not load asked for the state of every file the
    /// graph was read from twice (did one change, was one written a moment ago), and for a
    /// configured file's a third time, for its stamp. Each file is looked at once.
    #[tokio::test]
    async fn a_request_that_need_not_load_looks_at_each_file_once() {
        crate::test_support::leave_source_tree();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (served, helper, absent) = (
            root.join("p.py"),
            root.join("helper.py"),
            root.join("absent.py"),
        );
        std::fs::write(&served, "x = 1\n").unwrap();
        std::fs::write(&helper, "x = 1\n").unwrap();
        let mut resolved = barca_service::config::resolve_in(None, &root).unwrap();
        resolved.db_path = root.join("metadata.db").display().to_string();
        let sources = super::Sources::new(Arc::new(crate::ServeConfig {
            files: vec![served.display().to_string()],
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            watch: false,
            schedule: false,
            timezone: "utc".into(),
            python: "python3".into(),
            resolved,
            read_only: true,
        }));
        // What the stamp looks at besides the configured file, there or not.
        let others = sources.source_stamp().len() - 1;
        sources.put_loaded(dag(&[&served, &helper, &absent]));
        let looks = |what: &mut dyn FnMut()| {
            LOOKS.with(|looks| looks.set(0));
            what();
            LOOKS.with(|looks| looks.get())
        };
        // `GET /health`: the configured file, the helper and the path found missing.
        let mut stale = None;
        assert_eq!(looks(&mut || stale = sources.graph_stale()), 3 + others);
        assert_eq!(stale, Some(false));
        // A request, once the files have been still for long enough to keep the graph.
        std::thread::sleep(super::SOURCES_SETTLED + Duration::from_millis(100));
        let kept = sources.last_loaded().await.unwrap();
        LOOKS.with(|looks| looks.set(0));
        let answered = sources.loaded_dag().await.unwrap();
        assert!(Arc::ptr_eq(&answered, &kept), "the request loaded");
        assert_eq!(LOOKS.with(|looks| looks.get()), 3 + others);
    }
}
