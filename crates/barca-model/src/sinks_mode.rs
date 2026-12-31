//! Where a run writes its `@sink`s (#1389): at the paths the code declares, nowhere (`off`),
//! or under one local directory (`local:<dir>`), without editing the code.
//!
//! The mode is one setting of a run: `--sinks`, else `BARCA_SINKS`, else `sinks` under
//! `[env.<name>]` in barca.toml. [`SinksMode::applied`] is the one place it takes effect: the
//! run's graph is rewritten before anything is planned, so every later reader of a node's
//! sinks (the plan, the workers, the publisher, the republishing of cache hits, the pruning of
//! dataset keys, the publication record) sees the paths the run writes, and none sees the
//! declared one. [`NodeDecl::declared_sinks`] preserves the original destinations for
//! publication tracking. Neither declarations nor mode change a computation hash.
//!
//! The Python side does not decide anything: a worker and the sink helpers are told the mode
//! (`BARCA_SINKS`, [`SinksMode::as_setting`]) and refuse a sink write outside it
//! (`barca._sinks._guard`). `barca._sinks.redirected` maps a declared path the same way, for
//! `barca.sink_path`; `sinks_mode_cases.json` beside this file is the table both are tested
//! against.

use crate::BarcaError;
use crate::dag::Dag;
use crate::ir::NodeDecl;
use crate::model::SinkDecl;
use std::path::Path;

/// The environment variable a run reads the mode from, and the one a coordinator sets for its
/// workers and sink helpers.
pub const ENV_VAR: &str = "BARCA_SINKS";

/// Where a run writes its sinks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SinksMode {
    /// At the paths the code declares.
    #[default]
    Declared,
    /// Nowhere.
    Off,
    /// Under this directory (absolute, no trailing slash), at [`local_target`].
    Local(String),
}

/// Which setting a run's mode came from, for the line a run prints and for errors.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SinksSource {
    #[default]
    BuiltIn,
    Flag,
    EnvVar,
    Toml,
}

impl SinksSource {
    pub fn describe(self) -> &'static str {
        match self {
            Self::BuiltIn => "the default",
            Self::Flag => "--sinks",
            Self::EnvVar => ENV_VAR,
            Self::Toml => "sinks in barca.toml",
        }
    }
}

impl SinksMode {
    /// Read `declared`, `off` or `local:<dir>`. A relative `<dir>` is under `root` (the
    /// project root, which is the working directory of every command). `source` names the
    /// setting in the error.
    pub fn parse(raw: &str, source: &str, root: &Path) -> Result<Self, BarcaError> {
        let raw = raw.trim();
        let refuse = |why: &str| {
            Err(BarcaError::Usage(format!(
                "{source}: {why}; expected off, local:<dir> or declared (`barca docs sinks`, \
                 \"Redirecting or disabling sinks for a run\")"
            )))
        };
        match raw {
            "declared" => return Ok(Self::Declared),
            "off" => return Ok(Self::Off),
            _ => {}
        }
        let Some(dir) = raw.strip_prefix("local:") else {
            return refuse(&format!("unknown value '{raw}'"));
        };
        if dir.is_empty() {
            return refuse("local: needs a directory");
        }
        if dir.contains("://") {
            return refuse(&format!(
                "'{dir}' is not a directory on this machine (a redirect is local)"
            ));
        }
        let path = crate::config::normalize_lexically(&root.join(dir));
        let mut dir = path.display().to_string();
        while dir.len() > 1 && dir.ends_with('/') {
            dir.pop();
        }
        Ok(Self::Local(dir))
    }

    pub fn is_declared(&self) -> bool {
        matches!(self, Self::Declared)
    }

    /// The value as `--sinks` and `BARCA_SINKS` take it: what a coordinator gives its workers
    /// and what the run record keeps. `None` when sinks are written as declared.
    pub fn as_setting(&self) -> Option<String> {
        match self {
            Self::Declared => None,
            Self::Off => Some("off".to_string()),
            Self::Local(dir) => Some(format!("local:{dir}")),
        }
    }

    /// The mode a run record's setting names ([`Self::as_setting`]); `Declared` for none or
    /// one this version does not know.
    pub fn of_setting(setting: Option<&str>) -> Self {
        match setting {
            Some("off") => Self::Off,
            Some(other) => match other.strip_prefix("local:") {
                Some(dir) if !dir.is_empty() => Self::Local(dir.to_string()),
                _ => Self::Declared,
            },
            None => Self::Declared,
        }
    }

    /// The mode a report names ([`Self::report`]).
    pub fn of_report(report: &crate::reports::SinksModeReport) -> Self {
        match (report.mode.as_str(), &report.dir) {
            ("off", _) => Self::Off,
            ("local", Some(dir)) => Self::Local(dir.clone()),
            _ => Self::Declared,
        }
    }

    /// The run JSON's `sinks_mode`; `None` when sinks are written as declared.
    pub fn report(&self) -> Option<crate::reports::SinksModeReport> {
        match self {
            Self::Declared => None,
            Self::Off => Some(crate::reports::SinksModeReport {
                mode: "off".to_string(),
                dir: None,
            }),
            Self::Local(dir) => Some(crate::reports::SinksModeReport {
                mode: "local".to_string(),
                dir: Some(dir.clone()),
            }),
        }
    }

    /// In a few words, for a line a person reads: `off`, `redirected to /x`.
    pub fn describe(&self) -> String {
        match self {
            Self::Declared => "as declared".to_string(),
            Self::Off => "off".to_string(),
            Self::Local(dir) => format!("redirected to {dir}/"),
        }
    }

    /// Where a sink declared at `declared` is written: `None` when it is not written.
    pub fn target(&self, declared: &str) -> Option<String> {
        match self {
            Self::Declared => Some(declared.to_string()),
            Self::Off => None,
            Self::Local(dir) => Some(local_target(dir, declared)),
        }
    }

    /// The line a run (and its `--dry-run`) prints once when its sinks are not written as
    /// declared: `None` when they are, or when `dag` declares no sink.
    pub fn run_line(&self, source: SinksSource, dag: &Dag) -> Option<String> {
        if self.is_declared() || !dag.graph.node_weights().any(|n| !n.decl.sinks.is_empty()) {
            return None;
        }
        Some(format!(
            "[barca] sinks: {} for this run ({}); no @sink writes its declared destination",
            self.describe(),
            source.describe()
        ))
    }

    /// Refuse a `local:<dir>` this run cannot write under without touching something else,
    /// before any step runs (a usage error): a `<dir>` that is a file, or below one; and a
    /// `<dir>` at or inside a sink `dag` declares on this machine. Inside a dataset sink it
    /// is an entry barca did not write there, which a later run that writes sinks as
    /// declared removes when it prunes the dataset; at a file sink's path it takes the
    /// place of the file. `root` is the project root declared relative paths are under.
    pub fn check(&self, dag: &Dag, root: &Path) -> Result<(), BarcaError> {
        let declared = dag.graph.node_weights().flat_map(|node| {
            node.decl
                .hashed_sinks()
                .iter()
                .map(|sink| (node.id.as_str(), sink.path.as_str()))
        });
        self.check_against(declared, root)
    }

    /// [`Self::check`] over the declared sinks as (node id, declared path).
    fn check_against<'a>(
        &self,
        declared: impl Iterator<Item = (&'a str, &'a str)>,
        root: &Path,
    ) -> Result<(), BarcaError> {
        let Self::Local(dir) = self else {
            return Ok(());
        };
        let refuse = |why: String| {
            Err(BarcaError::Usage(format!(
                "sinks local:{dir}: {why} (`barca docs sinks`, \"Redirecting or disabling \
                 sinks for a run\")"
            )))
        };
        let dir_path = Path::new(dir);
        if let Some(file) = dir_path
            .ancestors()
            .find(|p| p.symlink_metadata().is_ok())
            .filter(|p| !p.is_dir())
        {
            return refuse(format!(
                "{} exists and is not a directory; name a directory, or one that does not \
                 exist yet",
                file.display()
            ));
        }
        let inside = |outer: &Path| dir_path == outer || dir_path.starts_with(outer);
        let real_dir = resolve_existing(dir_path);
        for (node, sink) in declared {
            let Some(local) = declared_local_path(sink, root) else {
                continue;
            };
            if inside(&local) || real_dir.starts_with(resolve_existing(&local)) {
                let what = if sink.ends_with('/') {
                    "a later run that writes sinks as declared would remove it as an entry it \
                     did not write"
                } else {
                    "it would take the place of that sink's file"
                };
                return refuse(format!(
                    "the directory is at or inside the declared @sink(\"{sink}\") of {node}; \
                     {what}. Name a directory outside every declared sink"
                ));
            }
        }
        Ok(())
    }

    /// Rewrite what one node declares: its sinks become the ones this run writes, and what it
    /// declared is kept for its run hash.
    fn apply(&self, decl: &mut NodeDecl) {
        if self.is_declared() || decl.sinks.is_empty() || decl.declared_sinks.is_some() {
            return;
        }
        let declared = std::mem::take(&mut decl.sinks);
        if let Self::Local(dir) = self {
            decl.sinks = declared
                .iter()
                .map(|sink| SinkDecl {
                    path: local_target(dir, &sink.path),
                    declared: Some(sink.path.as_str().into()),
                    ..sink.clone()
                })
                .collect();
        }
        decl.declared_sinks = Some(declared.into_vec().into_boxed_slice());
    }

    /// The graph a run in this mode executes: `None` when it is the graph as loaded.
    pub fn applied(&self, dag: &Dag) -> Option<Dag> {
        if self.is_declared() || !dag.graph.node_weights().any(|n| !n.decl.sinks.is_empty()) {
            return None;
        }
        let mut dag = dag.clone();
        for node in dag.graph.node_weights_mut() {
            self.apply(&mut node.decl);
        }
        Some(dag)
    }
}

/// A declared sink on this machine's disk (a plain path or `file://`), absolute and without
/// `.`/`..`; `None` for a URI of another scheme.
fn declared_local_path(declared: &str, root: &Path) -> Option<std::path::PathBuf> {
    let body = declared.strip_suffix('/').unwrap_or(declared);
    let path = match body.split_once("://") {
        Some((scheme, rest)) if scheme.eq_ignore_ascii_case("file") => rest,
        Some(_) => return None,
        None => body,
    };
    if path.is_empty() {
        return None;
    }
    Some(crate::config::normalize_lexically(&root.join(path)))
}

/// `path` with the longest part of it that exists resolved through symlinks, and the rest
/// appended: two spellings of one place compare equal whether or not it exists yet.
fn resolve_existing(path: &Path) -> std::path::PathBuf {
    for ancestor in path.ancestors() {
        if let Ok(real) = std::fs::canonicalize(ancestor) {
            return match path.strip_prefix(ancestor) {
                Ok(rest) if !rest.as_os_str().is_empty() => real.join(rest),
                _ => real,
            };
        }
    }
    path.to_path_buf()
}

/// One path segment under the redirect directory. `%` is escaped so that the names made here
/// for a segment a directory cannot hold (`.`, `..`, an empty one) are never a declared name.
fn segment(raw: &str) -> String {
    match raw {
        "" => "%2F".to_string(),
        "." => "%2E".to_string(),
        ".." => "%2E%2E".to_string(),
        _ => raw.replace('%', "%25"),
    }
}

/// Where `local:<dir>` writes a sink declared at `declared`:
///
/// | declared | written |
/// |---|---|
/// | `s3://bucket/a/b/` | `<dir>/s3/bucket/a/b/` |
/// | `gs://bucket/x.parquet` | `<dir>/gs/bucket/x.parquet` |
/// | `abfss://c@account.dfs.core.windows.net/p.csv` | `<dir>/abfss/c@account.dfs.core.windows.net/p.csv` |
/// | `/data/exports/x.json` | `<dir>/_abs/data/exports/x.json` |
/// | `./exports/x.json`, `exports/x.json` | `<dir>/_rel/exports/x.json` |
/// | `../shared/x.json` | `<dir>/_rel/%2E%2E/shared/x.json` |
///
/// The scheme (as written) and the authority are directories of their own, so two URIs that
/// differ anywhere map to different paths; a scheme never starts with `_`, so neither does a
/// local path meet a URI. A trailing `/` (a dataset sink) is kept. Of a local path the empty
/// and `.` segments are dropped: `./a//b` and `a/b` are one file, and one path here.
pub fn local_target(dir: &str, declared: &str) -> String {
    let dataset = declared.ends_with('/');
    let body = declared.strip_suffix('/').unwrap_or(declared);
    let scheme = body.split_once("://").filter(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'))
    });
    let (top, rest, local) = match scheme {
        Some((scheme, rest)) if scheme.eq_ignore_ascii_case("file") => {
            ("file".to_string(), rest, true)
        }
        Some((scheme, rest)) => (scheme.to_string(), rest, false),
        None if body.starts_with('/') => ("_abs".to_string(), body, true),
        None => ("_rel".to_string(), body, true),
    };
    let mut out = format!("{dir}/{top}");
    for raw in rest.split('/') {
        if local && (raw.is_empty() || raw == ".") {
            continue;
        }
        out.push('/');
        out.push_str(&segment(raw));
    }
    if dataset {
        out.push('/');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The table `python/tests/test_sinks_mode.py` checks `barca._sinks.redirected` against.
    const CASES: &str = include_str!("sinks_mode_cases.json");

    fn cases() -> Vec<(String, String)> {
        let rows: Vec<(String, String)> = serde_json::from_str(CASES).unwrap();
        assert!(rows.len() > 10);
        rows
    }

    #[test]
    fn a_declared_target_maps_to_the_documented_path_under_the_directory() {
        for (declared, written) in cases() {
            assert_eq!(local_target("/x", &declared), format!("/x/{written}"));
        }
    }

    #[test]
    fn two_different_targets_never_map_to_one_path() {
        let rows = cases();
        // Rows that name one file on purpose (`./a` and `a`) share a written path.
        let mut by_written: std::collections::BTreeMap<&str, Vec<&str>> = Default::default();
        for (declared, written) in &rows {
            by_written.entry(written).or_default().push(declared);
        }
        for (written, declared) in by_written {
            let locals = declared.iter().all(|d| !d.contains("://"));
            assert!(
                declared.len() == 1 || locals,
                "{declared:?} all map to {written}"
            );
        }
    }

    #[test]
    fn a_written_path_never_leaves_the_directory() {
        for (declared, _) in cases() {
            let written = local_target("/x", &declared);
            let lexical = crate::config::normalize_lexically(Path::new(&written));
            assert!(lexical.starts_with("/x"), "{declared} -> {written}");
            assert!(!written.contains("/../") && !written.ends_with("/.."));
        }
    }

    /// What a node costs a graph that is loaded and never redirected: `declared_sinks` is a
    /// boxed slice (16 bytes, none allocated) and a sink's `declared` a boxed string. It was
    /// 568 bytes before the sinks mode and 872 with both stored inline.
    #[test]
    #[cfg(target_pointer_width = "64")]
    fn a_node_that_is_not_redirected_pays_one_pointer_and_a_length() {
        assert_eq!(std::mem::size_of::<Option<Box<[SinkDecl]>>>(), 16);
        assert_eq!(std::mem::size_of::<Option<Box<str>>>(), 16);
        let size = std::mem::size_of::<NodeDecl>();
        assert!(size <= 616, "NodeDecl is {size} bytes");
    }

    #[test]
    fn a_directory_the_run_cannot_redirect_under_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        std::fs::write(root.join("notes.txt"), "keep").unwrap();
        let sinks = ["exports/ds/", "exports/one.json", "s3://bucket/exports/"];
        let declared = || sinks.iter().map(|sink| ("p.py:a", *sink));
        let mode = |dir: &str| SinksMode::parse(&format!("local:{dir}"), "--sinks", &root).unwrap();
        let check = |mode: SinksMode| mode.check_against(declared(), &root);
        let refused = |dir: &str| check(mode(dir)).unwrap_err().to_string();

        for dir in ["notes.txt", "notes.txt/below"] {
            assert!(refused(dir).contains("is not a directory"), "{dir}");
        }
        for dir in [
            "exports/ds",
            "exports/ds/x",
            "exports/ds/k=1/deep",
            "exports/one.json",
            "exports/one.json/x",
        ] {
            assert!(
                refused(dir).contains("at or inside the declared @sink"),
                "{dir}"
            );
        }
        // A symlink to the dataset is the dataset.
        std::fs::create_dir_all(root.join("exports/ds")).unwrap();
        std::os::unix::fs::symlink(root.join("exports/ds"), root.join("alias")).unwrap();
        assert!(refused("alias/x").contains("at or inside the declared @sink"));
        // Beside the sinks, above them, and under a remote sink's name are other places.
        for dir in [
            "out",
            "exports/other",
            "exports",
            "exports/dsx",
            "s3/bucket/exports",
        ] {
            check(mode(dir)).unwrap_or_else(|e| panic!("{dir}: {e}"));
        }
        // Nothing is asked of a run that writes no sink, or writes them as declared.
        check(SinksMode::Off).unwrap();
        check(SinksMode::Declared).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("notes.txt")).unwrap(),
            "keep"
        );
    }

    #[test]
    fn the_setting_is_read_and_written_back() {
        let root = Path::new("/proj");
        let parse = |raw: &str| SinksMode::parse(raw, "--sinks", root);
        assert_eq!(parse("off").unwrap(), SinksMode::Off);
        assert_eq!(parse("declared").unwrap(), SinksMode::Declared);
        assert_eq!(
            parse("local:out/exp").unwrap(),
            SinksMode::Local("/proj/out/exp".into())
        );
        assert_eq!(
            parse("local:/abs/dir/").unwrap(),
            SinksMode::Local("/abs/dir".into())
        );
        assert_eq!(
            parse("local:../side").unwrap(),
            SinksMode::Local("/side".into())
        );
        for bad in ["", "on", "local:", "local:s3://bucket/x", "LOCAL:x", "none"] {
            let err = parse(bad).unwrap_err().to_string();
            assert!(err.contains("--sinks"), "{bad}: {err}");
        }
        for mode in [SinksMode::Off, SinksMode::Local("/abs/dir".into())] {
            let setting = mode.as_setting().unwrap();
            assert_eq!(SinksMode::of_setting(Some(&setting)), mode);
            assert_eq!(parse(&setting).unwrap(), mode);
        }
        assert_eq!(SinksMode::Declared.as_setting(), None);
        assert_eq!(SinksMode::of_setting(None), SinksMode::Declared);
    }
}
