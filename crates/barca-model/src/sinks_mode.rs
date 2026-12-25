//! Where a run writes its `@sink`s (#1389): at the paths the code declares, nowhere (`off`),
//! or under one local directory (`local:<dir>`), without editing the code.
//!
//! The mode is one setting of a run: `--sinks`, else `BARCA_SINKS`, else `sinks` under
//! `[env.<name>]` in barca.toml. [`SinksMode::applied`] is the one place it takes effect: the
//! run's graph is rewritten before anything is planned, so every later reader of a node's
//! sinks (the plan, the workers, the publisher, the republishing of cache hits, the pruning of
//! dataset keys, the publication record) sees the paths the run writes, and none sees the
//! declared one. A node keeps what it declared in [`NodeDecl::declared_sinks`], which is what
//! its run hash is made of: the mode never changes a run hash.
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
                    declared: Some(sink.path.clone()),
                    ..sink.clone()
                })
                .collect();
        }
        decl.declared_sinks = Some(declared);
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
