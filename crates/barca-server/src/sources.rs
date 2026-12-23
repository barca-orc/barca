//! The graph this server runs and inspects: the configured source files, loaded once and
//! again when they change on disk.

use crate::config::ServeConfig;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, RwLock};

/// How long source files must have been still before their state is trusted. Source files are
/// written by people and editors, rarely twice in a second.
pub(crate) const SOURCES_SETTLED: std::time::Duration = std::time::Duration::from_secs(2);

/// How often one request loads the graph before it gives up on files that keep changing.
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

impl SourceStamp {
    /// The current state of `files`. `None` when one of them is not a readable regular file
    /// (a directory's own time says nothing about the files in it): then nothing is cached.
    pub fn of(files: &[String]) -> Option<Self> {
        files
            .iter()
            .map(|f| {
                use std::os::unix::fs::MetadataExt;
                let meta = std::fs::metadata(f).ok().filter(|m| m.is_file())?;
                let changed = std::time::UNIX_EPOCH
                    + std::time::Duration::new(
                        u64::try_from(meta.ctime()).ok()?,
                        u32::try_from(meta.ctime_nsec()).ok()?,
                    );
                Some(FileStamp {
                    modified: meta.modified().ok()?,
                    changed,
                    len: meta.len(),
                })
            })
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
    /// True when a file was modified or changed at `then` or later.
    fn since(&self, then: std::time::SystemTime) -> bool {
        self.0
            .iter()
            .any(|file| file.modified >= then || file.changed >= then)
    }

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
    stamp: Vec<Option<SourceStamp>>,
    /// The other project files the graph was loaded from (`Dag::files_read`): helper modules,
    /// pipeline files read for a node a configured file names, and the paths looked at and
    /// found missing. A file whose load failed for one of them loads again when it changes
    /// or appears (#1334).
    read: Vec<Option<SourceStamp>>,
    /// When loading began. The files in `read` are known only once it ended, so one written
    /// since may have been read before the write.
    began: std::time::SystemTime,
    /// One of the files in `read` changed while this graph was being loaded
    /// ([`changed_during`]), in each of the attempts: it is served once and never kept.
    changed_during: bool,
    dag: Arc<barca_service::dag::Dag>,
}

impl LoadedSources {
    /// The state of the files in `read` now.
    fn read_now(&self) -> Vec<Option<SourceStamp>> {
        read_stamp(&self.dag)
    }

    /// True while the graph is what loading would give again: the configured files (`stamp`,
    /// read now) and the files loading read are as they were, and the latter had been still
    /// for a moment when loading began.
    fn in_force(&self, stamp: &[Option<SourceStamp>]) -> bool {
        self.stamp == stamp
            && !self.changed_during
            && self.read == self.read_now()
            && self.read.iter().flatten().all(|s| s.settled(self.began))
    }
}

/// The state of each file `dag` was loaded from besides the configured ones.
fn read_stamp(dag: &barca_service::dag::Dag) -> Vec<Option<SourceStamp>> {
    dag.files_read
        .iter()
        .map(|path| SourceStamp::of(&[path.display().to_string()]))
        .collect()
}

/// True when a file `dag` was loaded from changed after loading `began`: `read` is their state
/// once loading ended. The files are known only then, so there is no state from before to
/// compare with, as there is for the configured files. Instead:
///
/// - a file that loading read and that is not there now was deleted meanwhile. A missing file
///   has no state, so without what loading saw (`Dag::files_missing`) a file deleted during
///   the load would look like one that was never there, and the graph that still holds its
///   nodes would stay in force;
/// - a file that is there and was written or put in place since `began` may have been read
///   before that, or was looked for and not found.
///
/// A file that loading could not read and that has been there all along (not UTF-8, no
/// permission) is neither, however often it is loaded.
fn changed_during(
    dag: &barca_service::dag::Dag,
    read: &[Option<SourceStamp>],
    began: std::time::SystemTime,
) -> bool {
    dag.files_read
        .iter()
        .zip(read)
        .any(|(path, now)| match now {
            None => !dag.files_missing.contains(path),
            Some(now) => now.since(began),
        })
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
}

impl Sources {
    pub fn new(config: Arc<ServeConfig>) -> Self {
        Self {
            config,
            loaded: Arc::new(tokio::sync::Mutex::new(None)),
            load_errors: Arc::new(RwLock::new(Vec::new())),
            generation: Arc::new(AtomicU64::new(0)),
            submitting: Arc::default(),
        }
    }

    /// What the graph is loaded from: the configured files, the files submitted graphs may
    /// call, and which submissions are in force.
    fn source_stamp(&self) -> Vec<Option<SourceStamp>> {
        let resolved = &self.config.resolved;
        let operations = resolved
            .server_operations
            .iter()
            .map(|file| resolved.project_root.join(file));
        let active = barca_service::submitted::active_path(resolved);
        self.config
            .files
            .iter()
            .cloned()
            .chain(
                operations
                    .chain([active])
                    .map(|path| path.display().to_string()),
            )
            .map(|file| SourceStamp::of(std::slice::from_ref(&file)))
            .collect()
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
        let combined = barca_service::submitted::load(
            &self.config.resolved,
            files,
            active,
            &self.config.python,
            until,
        )
        .await?;
        Ok(Arc::new(combined.dag))
    }

    pub(crate) fn graph_stale(&self) -> Option<bool> {
        let loaded = self.loaded.try_lock().ok()?;
        loaded
            .as_ref()
            .map(|current| !current.in_force(&self.source_stamp()))
    }

    /// Observe the selected graph without refreshing sources or waiting for loading.
    pub(crate) fn loaded_node_count(&self) -> Option<usize> {
        self.loaded
            .try_lock()
            .ok()
            .and_then(|loaded| loaded.as_ref().map(|sources| sources.dag.node_count()))
    }

    pub async fn loaded_dag(
        &self,
    ) -> Result<Arc<barca_service::dag::Dag>, barca_service::BarcaError> {
        self.refresh_dag(false, barca_service::process::Until::done())
            .await
    }

    /// Execution/status must reread helper cones too; configured-file stamps alone
    /// cannot prove the result hash is unchanged after a helper module edit.
    pub async fn current_dag(
        &self,
    ) -> Result<Arc<barca_service::dag::Dag>, barca_service::BarcaError> {
        self.refresh_dag(true, barca_service::process::Until::done())
            .await
    }

    /// Refresh for an accepted run: cancellation also interrupts loading its resolvers.
    pub async fn current_dag_until(
        &self,
        until: barca_service::process::Until<'_>,
    ) -> Result<Arc<barca_service::dag::Dag>, barca_service::BarcaError> {
        self.refresh_dag(true, until).await
    }

    async fn refresh_dag(
        &self,
        force: bool,
        until: barca_service::process::Until<'_>,
    ) -> Result<Arc<barca_service::dag::Dag>, barca_service::BarcaError> {
        let mut loaded = until.admit(self.loaded.lock()).await?;
        let stamp = self.source_stamp();
        if !force
            && let Some(current) = loaded.as_ref()
            && current.in_force(&stamp)
            && stamp
                .iter()
                .flatten()
                .all(|stamp| stamp.settled(std::time::SystemTime::now()))
        {
            return Ok(current.dag.clone());
        }
        for attempt in 0..LOAD_ATTEMPTS {
            let before = self.source_stamp();
            let began = std::time::SystemTime::now();
            let barca_service::submitted::Combined { dag, errors, .. } =
                barca_service::submitted::load(
                    &self.config.resolved,
                    &self.config.files,
                    &self.active()?,
                    &self.config.python,
                    until,
                )
                .await?;
            if before != self.source_stamp() {
                continue;
            }
            // The same for the files this load followed to, which it names only now. They
            // are not the files the server was told to serve, so when they do not stay still
            // the last graph is served, and loaded again by the next request.
            let read = read_stamp(&dag);
            let changed_during = changed_during(&dag, &read, began);
            if changed_during && attempt + 1 < LOAD_ATTEMPTS {
                continue;
            }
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
            *loaded = Some(LoadedSources {
                stamp: before,
                read,
                began,
                changed_during,
                dag: dag.clone(),
            });
            return Ok(dag);
        }
        Err(barca_service::BarcaError::Usage(
            "source files changed during loading; retry after the edit completes".into(),
        ))
    }
}

#[cfg(test)]
mod followed_tests {
    use super::{LoadedSources, SourceStamp, changed_during, read_stamp};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    /// A graph loaded from `read`, of which `missing` were not there when it was loaded.
    fn dag(read: &[&Path], missing: &[&Path]) -> barca_service::dag::Dag {
        let mut dag = barca_service::dag::Dag::from_parts(Default::default()).unwrap();
        dag.files_read = read.iter().map(PathBuf::from).collect();
        dag.files_missing = missing.iter().map(PathBuf::from).collect();
        dag
    }

    /// A moment later than every write so far, on a filesystem whose times are a few
    /// milliseconds coarse.
    fn later() -> SystemTime {
        std::thread::sleep(Duration::from_millis(30));
        SystemTime::now()
    }

    /// The defect: a file that was read and then deleted while the load went on has no state
    /// afterwards, the same as one that was never there. What the load saw tells them apart.
    #[test]
    fn a_file_deleted_while_the_graph_loads_is_a_change_and_one_never_there_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let (b, gone) = (dir.path().join("b.py"), dir.path().join("gone.py"));
        std::fs::write(&b, "x = 1\n").unwrap();
        let loaded = dag(&[&b, &gone], &[&gone]);
        let began = later();
        assert!(!changed_during(&loaded, &read_stamp(&loaded), began));

        std::fs::remove_file(&b).unwrap();
        let read = read_stamp(&loaded);
        assert_eq!(read, vec![None, None], "neither has a state now");
        assert!(changed_during(&loaded, &read, began), "b.py was read");
        // Had the load found no file at b.py either, nothing changed.
        let never = dag(&[&b, &gone], &[&b, &gone]);
        assert!(!changed_during(&never, &read, began));
    }

    /// The mirror cases: a file written, or one put where a module was looked for and not
    /// found, after loading began. A file loading could not read that has been there all
    /// along is not a change, or every load would be thrown away.
    #[test]
    fn a_file_written_or_appearing_while_the_graph_loads_is_a_change() {
        let dir = tempfile::tempdir().unwrap();
        let (b, gone, unread) = (
            dir.path().join("b.py"),
            dir.path().join("gone.py"),
            dir.path().join("unread.py"),
        );
        std::fs::write(&b, "x = 1\n").unwrap();
        std::fs::write(&unread, [0xff, 0xfe]).unwrap();
        let loaded = dag(&[&b, &gone, &unread], &[&gone, &unread]);
        let began = later();
        assert!(!changed_during(&loaded, &read_stamp(&loaded), began));

        std::fs::write(&b, "x = 2\n").unwrap();
        assert!(changed_during(&loaded, &read_stamp(&loaded), began));
        let began = later();
        assert!(!changed_during(&loaded, &read_stamp(&loaded), began));

        std::fs::write(&gone, "x = 1\n").unwrap();
        assert!(changed_during(&loaded, &read_stamp(&loaded), began));
        // Moved into place with its old times: the change time still says when.
        let began = later();
        std::fs::rename(&gone, dir.path().join("moved.py")).unwrap();
        std::fs::rename(dir.path().join("moved.py"), &gone).unwrap();
        assert!(changed_during(&loaded, &read_stamp(&loaded), began));
    }

    /// A kept graph is in force while the configured files and every file it was read from
    /// are as they were, and the latter had been still when loading began.
    #[test]
    fn a_graph_is_in_force_until_a_file_it_was_read_from_changes_appears_or_goes() {
        let dir = tempfile::tempdir().unwrap();
        let (b, gone) = (dir.path().join("b.py"), dir.path().join("gone.py"));
        std::fs::write(&b, "x = 1\n").unwrap();
        let configured = vec![SourceStamp::of(&[b.display().to_string()])];
        let kept = |began: SystemTime, changed_during: bool| {
            let dag = Arc::new(dag(&[&b, &gone], &[&gone]));
            LoadedSources {
                stamp: configured.clone(),
                read: read_stamp(&dag),
                began,
                changed_during,
                dag,
            }
        };
        // As if loading began once the files had been still for a while.
        let still = SystemTime::now() + Duration::from_secs(10);
        let loaded = kept(still, false);
        assert!(loaded.in_force(&configured));
        assert!(!loaded.in_force(&[None]), "a configured file changed");
        assert!(
            !kept(SystemTime::now(), false).in_force(&configured),
            "b.py was written a moment before loading began: it may be written again unseen"
        );
        assert!(
            !kept(still, true).in_force(&configured),
            "a graph whose files changed while it loaded is never kept"
        );

        // A looked-for module appears (the issue), and goes again.
        std::fs::write(&gone, "x = 1\n").unwrap();
        assert!(!loaded.in_force(&configured));
        std::fs::remove_file(&gone).unwrap();
        assert!(loaded.in_force(&configured));
        // A file that was read changes, and is deleted.
        std::fs::write(&b, "x = 22\n").unwrap();
        assert!(!loaded.in_force(&configured));
        let rewritten = kept(still, false);
        assert!(rewritten.in_force(&configured));
        std::fs::remove_file(&b).unwrap();
        assert!(!rewritten.in_force(&configured));
    }
}
