//! The model layer of barca (#905): shared vocabulary every other barca crate uses. Values,
//! ids, the graph (`ir`, the node types; `dag`, the validated container), hashes, time, the
//! terminal (`outln!` / `errln!`), the config file and the crate-root error type. It depends on
//! no other barca crate; `barca-service` re-exports what the hosts name.

// Everything barca prints goes through `term` (`outln!` / `errln!`), which cannot panic.
#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

#[doc(hidden)]
pub mod artifact_format;
// The value of `--batch` and its grammar.
#[doc(hidden)]
pub mod batch_override;
pub mod cache_size;
pub mod cache_state;
pub mod config;
// The validated graph: the IR's nodes (`ir`), edges and groups in one container.
pub mod dag;
pub mod dag_error;
#[doc(hidden)]
pub mod envdeps;
#[doc(hidden)]
pub mod events;
pub mod file_state;
pub mod graph_document;
pub mod hash;
pub mod ir;
pub mod jsonlog;
#[doc(hidden)]
pub mod keyed;
pub mod layout;
#[doc(hidden)]
pub mod ledger_post;
pub mod lines;
pub mod model;
// Node names as people write them.
#[doc(hidden)]
pub mod names;
#[doc(hidden)]
pub mod node_estimate;
pub mod packs;
#[doc(hidden)]
pub mod process;
// The Python runtime's payload: its shape, for the Python frontend and the Python worker pool.
#[doc(hidden)]
pub mod python_content;
pub mod reports;
pub mod resolutions;
pub mod run_explain;
pub mod run_scope;
pub mod sinks_mode;
#[doc(hidden)]
pub mod source_observation;
// The lexer the source-scanning guards of every crate share (layering, write boundary, status
// literals). Test support: nothing in a build calls it.
#[doc(hidden)]
pub mod source_scan;
#[doc(hidden)]
pub mod spawn_lock;
pub mod step_result;
pub mod step_status;
pub mod suggest;
pub mod term;
pub mod test_hooks;
pub mod time;
#[doc(hidden)]
pub mod trace_ids;
#[doc(hidden)]
pub mod trigger;
#[doc(hidden)]
pub mod uri;

pub use events::{LogStream, RunEvent};
pub use model::*;
/// Re-exported so callers (CLI, server) share one token type without depending
/// on tokio-util directly.
pub use tokio_util::sync::CancellationToken;

/// A short sample for error messages; callers keep the full list for spelling suggestions.
pub fn bounded_ids(ids: &str) -> String {
    let mut names = ids.split(", ");
    let mut sample = names.by_ref().take(8).collect::<Vec<_>>().join(", ");
    if names.next().is_some() {
        sample.push_str(", …");
    }
    sample
}

/// Top-level error type for barca engine operations.
#[derive(Debug, thiserror::Error)]
pub enum BarcaError {
    /// A read-only lookup has no artifact for one or more selected keys.
    #[error("cached result unavailable for one or more selected keys")]
    CacheMiss(Vec<serde_json::Value>),

    /// Cached value access would invoke executable pickle reconstruction.
    #[error("{0}")]
    CachedValueUnsupported(String),

    #[error("{0}")]
    Io(#[from] std::io::Error),

    #[error("Asset '{0}' not found. Available: {sample}", sample = bounded_ids(.1))]
    AssetNotFound(String, String),

    /// A target name that several nodes have (the same function name in two files). Like
    /// [`BarcaError::AssetNotFound`], a usage error whose remediation is `barca list`.
    #[error("{0}")]
    AmbiguousTarget(String),

    #[error("DAG error: {0}")]
    Dag(#[from] dag_error::DagError),

    #[error("Parse error: {0}")]
    Parse(String),

    /// A user step failed permanently (after its retries).
    #[error("Step '{}' failed: {}", .0.node, .0.message)]
    WorkerFailed(Box<FailedStep>),

    #[error("run cancelled")]
    Cancelled,

    #[error("Database error: {0}")]
    Db(String),

    /// The metadata DB at `path` is there but this barca cannot use it: it is a directory, not
    /// a SQLite file, written by a newer release, or its schema is malformed (an empty file is
    /// initialized instead, `barca_service::db::init_db_as`). Infra (exit 3);
    /// its envelope's `reason` is `metadata_unusable`. A lock or I/O failure stays [`Db`].
    ///
    /// [`Db`]: BarcaError::Db
    #[error("{}", metadata_unusable(path, why))]
    MetadataUnusable { path: String, why: String },

    /// The caller's mistake: the command or its configuration is wrong (task/asset misuse,
    /// unknown `--refresh` name, invalid config). Re-running the same invocation cannot
    /// succeed; the CLI exits 2.
    #[error("{0}")]
    Usage(String),

    /// Anything else: barca or its environment failed (remote state, worker spawn, I/O).
    #[error("{0}")]
    Other(String),
}

fn metadata_unusable(path: &str, why: &str) -> String {
    if path.is_empty() {
        format!("the metadata DB cannot be used: {why}")
    } else {
        format!("the metadata DB {path} cannot be used: {why}")
    }
}

/// A step that failed permanently, as reported by its worker.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FailedStep {
    /// Node id of the failing step (`file.py:name`, with a partition suffix when partitioned).
    pub node: String,
    /// What the worker reported: `ExcType: message`, then the traceback frames (the user's
    /// code's, or every frame for a failure in barca's own code: see `phase`).
    pub message: String,
    /// Where the step failed, when its worker said so (#664). `None` for a worker that died
    /// without reporting, or a step barca failed without running it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<step_result::ErrorPhase>,
    /// Where this step's artifacts are stored (`{artifact_root}/{safe node id}`): a local
    /// directory or a remote URI. It may not exist if the step never succeeded.
    pub artifact_dir: Option<String>,
    /// What the run did before it stopped, so callers can still report it (`None` when the
    /// failure is not from a full run, e.g. in tests).
    pub run: Option<Box<PartialRun>>,
}

/// A run that stopped because a user step failed: what was reached before it stopped.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PartialRun {
    pub run_id: String,
    pub elapsed_seconds: f64,
    pub steps_executed: usize,
    pub phases: usize,
    /// What happened to each step that was reached; the failed step has status `failed`.
    pub steps: Vec<reports::StepReport>,
    /// Plan-time warnings for the steps this run planned (the same list a successful run has).
    pub warnings: Vec<reports::PlanWarning>,
    /// A partitioned target's keys that succeeded before the run stopped (failed keys are
    /// absent); `None` for an unpartitioned target.
    #[serde(default, skip)]
    pub partitions: Option<Vec<(String, step_result::OutputRef)>>,
    /// See `barca_service::results::GetResult::key_summary`.
    #[serde(default, skip)]
    pub key_summary: Option<reports::KeySummary>,
    /// This machine's results still waiting to be uploaded when the run stopped, as a
    /// successful run's `uploads`: the steps that finished before the failure, and an
    /// earlier run's results the failed run did not wait for. `None` when there are none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uploads: Option<reports::UploadsReport>,
}

impl FailedStep {
    /// The exception line(s) without the traceback, e.g. `ZeroDivisionError: division by zero`.
    pub fn summary(&self) -> &str {
        self.split().0
    }

    /// The traceback frames, when the worker reported any.
    pub fn traceback(&self) -> Option<&str> {
        self.split().1
    }

    /// The worker formats a failure as the exception line(s) followed by
    /// `traceback.format_list` frames, each of which starts with `  File "`.
    fn split(&self) -> (&str, Option<&str>) {
        let msg = self.message.as_str();
        let mut offset = 0;
        for line in msg.split_inclusive('\n') {
            if line.starts_with("  File \"") {
                let tb = msg[offset..].trim_end();
                return (msg[..offset].trim_end(), Some(tb));
            }
            offset += line.len();
        }
        (msg.trim_end(), None)
    }
}

/// `node_id` as a single path segment — mirrors `safe_node_id` in python/barca/_artifacts.py,
/// which names each node's artifact directory.
pub fn safe_node_id(node_id: &str) -> String {
    node_id
        .replace('/', "__")
        .replace(':', "--")
        .replace('[', "_")
        .replace(']', "")
        .replace(['=', ',', ' '], "_")
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '_' | '.' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// The directory, relative to the artifact root, that holds every result of `node_id`'s asset:
/// the node id without its partition key, as one path segment. A partition key is part of the
/// run hash, so the partitions of an asset share it (`specs/interfaces/dot-barca-layout.md`).
pub fn artifact_asset_dir(node_id: &str) -> String {
    safe_node_id(node_id.split('[').next().unwrap_or(node_id))
}

/// Where a result with `run_hash` is written, relative to the artifact root:
/// `<asset>/<run_hash[..2]>/<run_hash><ext>` — mirrors `artifact_path` in
/// python/barca/_artifacts.py. `ext` includes its dot.
pub fn artifact_rel_path(node_id: &str, run_hash: &str, ext: &str) -> String {
    let shard: String = run_hash.chars().take(2).collect();
    format!("{}/{shard}/{run_hash}{ext}", artifact_asset_dir(node_id))
}

#[cfg(test)]
mod failed_step_tests;

/// Hand the heap memory that is free back to the operating system. A run of many partition keys
/// allocates and frees hundreds of megabytes; glibc keeps freed memory in each thread's arena,
/// so a long-lived `barca serve` grows by the largest run each arena has served unless it is
/// returned. `barca serve` calls this when a run ends (#623). A no-op off glibc.
pub fn release_free_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: malloc_trim only walks the allocator's own free lists.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(test)]
mod float_roundtrip_tests;
