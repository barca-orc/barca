//! The report values below the command layer: what a step, a target, a dry run and a run's
//! uploads and partition selection report. Data only, like the rest of `barca_service::results`,
//! which re-exports them; they live here so the planner, the engine and the metadata DB can
//! return them.

use crate::step_result::{ErrorPhase, OutputRef};
use crate::step_status::StepStatus;
use serde::{Deserialize, Serialize};

/// The most partition keys a run lists in `final_output` (#623). A partitioned target that
/// returns more, with no `--partition` selecting them, lists only the keys the run computed (at
/// most this many) and counts the others: `{"_barca_partitions": {...}}` (`barca docs
/// partitions`, "Many keys"). `--partition` returns every key it selects, however many.
pub const LISTED_KEYS: usize = 1000;

/// What `final_output` says of a partitioned target that returned more than [`LISTED_KEYS`]
/// keys: how many, how many this run computed, and those keys' artifacts.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct KeySummary {
    /// How many keys the target returned.
    pub keys: usize,
    /// How many of them this run computed; the others were served from cache.
    pub computed: usize,
    /// The computed keys and their artifacts, sorted by key, at most [`LISTED_KEYS`].
    pub listed: Vec<(String, OutputRef)>,
}

impl KeySummary {
    /// The summary of `keys`, the sorted keys `node` returned, when there are more than
    /// [`LISTED_KEYS`] and no selection named them; `cached` holds the step ids (`node[key]`)
    /// served from cache in this run. `None` otherwise: every key is listed.
    pub fn of(
        node: &str,
        keys: &[(String, OutputRef)],
        selected: bool,
        cached: &std::collections::HashSet<String>,
    ) -> Option<Self> {
        if selected || keys.len() <= LISTED_KEYS {
            return None;
        }
        let mut id = String::with_capacity(node.len() + 32);
        let mut computed = 0;
        let mut listed = Vec::new();
        for (key, oref) in keys {
            id.clear();
            id.push_str(node);
            id.push('[');
            id.push_str(key);
            id.push(']');
            if !cached.contains(&id) {
                computed += 1;
                if listed.len() < LISTED_KEYS {
                    listed.push((key.clone(), oref.clone()));
                }
            }
        }
        Some(Self {
            keys: keys.len(),
            computed,
            listed,
        })
    }

    /// The keys to list: the summary's, or every key when there is no summary.
    pub fn listed<'a>(
        summary: Option<&'a KeySummary>,
        keys: Option<&'a [(String, OutputRef)]>,
    ) -> Option<&'a [(String, OutputRef)]> {
        match summary {
            Some(s) => Some(&s.listed),
            None => keys,
        }
    }

    /// The same counts without the listed artifacts (what a printed note needs).
    pub fn counts(&self) -> Self {
        Self {
            keys: self.keys,
            computed: self.computed,
            listed: Vec::new(),
        }
    }
}

/// `partition_selection` in the JSON results of a run, a dry run and `barca plan` under
/// `--partition` (see `barca_compile::selection`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct PartitionSelectionReport {
    /// When present, only these combinations are selected; `selection` summarizes their values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_keys: Option<Vec<std::collections::BTreeMap<String, String>>>,
    /// Dimension → the selected values, sorted.
    pub selection: std::collections::BTreeMap<String, Vec<String>>,
    /// Each narrowed node (a planned partitioned node with a selected dimension), by id.
    pub nodes: Vec<SelectedNode>,
    /// The nodes not run: each reads a narrowed node across keys, or is below one. Each is also
    /// a `steps` entry with status `skipped` and reason `partition_selection`.
    pub skipped_nodes: Vec<String>,
    /// The nodes computed over their whole domain because the selected keys of a target read
    /// them (#1390): a fan-in, what it collects, a node between it and the target that is not
    /// narrowed. Absent when there are none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub upstream_nodes: Option<Vec<String>>,
}

/// One narrowed node of a [`PartitionSelectionReport`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct SelectedNode {
    pub id: String,
    /// The keys kept; `null` while not known (a `partitions_from` list before its source ran).
    pub selected: Option<usize>,
    /// The keys left out; `null` while not known.
    pub skipped: Option<usize>,
}

/// What a run did not publish to the artifact store: the run JSON's `uploads` object, and the
/// dry run's. Every step succeeded; these results are recorded and kept on this machine, and
/// the next command that opens the store uploads them beside its own work.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct UploadsReport {
    /// How many results of this machine are waiting to be uploaded.
    pub pending: usize,
    /// Why: the last upload error, `null` when there is none.
    pub error: Option<String>,
    /// The nodes (partition keys included) whose results are pending, sorted.
    #[serde(default)]
    pub nodes: Vec<String>,
}

/// Where a run's wall time went (#1160): the run JSON's `timings` object. The six spans follow
/// one another and add up to about `elapsed_seconds`; `sensor_seconds` is inside
/// `steps_seconds`. Experimental.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct RunTimings {
    /// On a server (#951): from the moment the server accepted the run to the moment it began,
    /// the time in the server's queue. Before the run, so not part of `elapsed_seconds` or of
    /// the spans below. Absent for a run no server queued.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub queued_seconds: Option<f64>,
    /// On a server: how long the run had a step ready and waiting for the capacity the
    /// server's runs share. Inside `steps_seconds`; steps of the run that already held
    /// capacity may have been running meanwhile. Absent for a run on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub capacity_wait_seconds: Option<f64>,
    /// Reading the files, building the graph and the plan.
    pub plan_seconds: f64,
    /// Starting the run: its row, the artifact store's helper and check, the worker pool.
    pub start_seconds: f64,
    /// Deciding what is cached and running the steps that are not, sensors included.
    pub steps_seconds: f64,
    /// The sensors' own time, summed over the sensors that ran (they may overlap).
    pub sensor_seconds: f64,
    /// How many sensors ran.
    pub sensors: usize,
    /// After the last step: waiting for sinks to be published and artifacts to be uploaded.
    pub publish_seconds: f64,
    /// Recording the run in the metadata database (and exporting telemetry).
    pub record_seconds: f64,
    /// The metadata backup to the artifact store; 0 when none was taken.
    pub backup_seconds: f64,
}

/// What a run did not publish to its `@sink`s: the run JSON's `sinks` object (#1006). Every
/// step's result is recorded; a sink that is owed is published by the next run that reaches
/// its step, from the step's cached artifact.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct SinksReport {
    /// How many sinks of this run's steps are owed (a key of a partitioned asset is a step).
    pub owed: usize,
    /// Why: the first failure, `null` when there is none.
    pub error: Option<String>,
    /// The steps (partition keys included) whose sinks are owed, sorted.
    #[serde(default)]
    pub nodes: Vec<String>,
}

/// Where a run wrote its `@sink`s when not at the declared paths (`--sinks`, #1389): the run
/// JSON's `sinks_mode` object, absent for a run that wrote them as declared. Experimental.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct SinksModeReport {
    /// The directory of a `local` run, absolute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub dir: Option<String>,
    /// `off` (no sink was written) or `local` (every sink was written under `dir`).
    pub mode: String,
}

/// A plan-time warning about one step, found by static analysis (no user code is imported).
///
/// `get`, `run`, their `--dry-run` and `plan` report the same list for the same plan: one line
/// each on stderr and the `warnings` array in JSON output (`barca docs contract`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct PlanWarning {
    /// What was found: `unused_input` or `undeclared_env`.
    pub kind: String,
    /// The step's node id (`file.py:name`).
    pub node: String,
    /// The parameter concerned (`unused_input`), or the environment variable (`undeclared_env`).
    pub param: String,
    /// The warning in words, with what to do about it.
    pub message: String,
}

/// Read target objects directly through serde so their declared order survives a wire round trip.
pub fn deserialize_targets<'de, D, T>(deserializer: D) -> Result<Vec<(String, T)>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct TargetsVisitor<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for TargetsVisitor<T> {
        type Value = Vec<(String, T)>;
        fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            fmt.write_str("an object keyed by target name")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut targets = Vec::new();
            let mut names = std::collections::HashSet::new();
            while let Some((name, value)) = map.next_entry::<String, T>()? {
                if !names.insert(name.clone()) {
                    return Err(serde::de::Error::custom(format!(
                        "duplicate target '{name}'"
                    )));
                }
                targets.push((name, value));
            }
            Ok(targets)
        }
    }
    deserializer.deserialize_map(TargetsVisitor(std::marker::PhantomData))
}

/// How one target of a multi-target run ended.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetOutcome {
    /// `success` or `failed`; under a scheduled tick also `blocked` (it reads a `Manual` node
    /// that has never been computed, so it was not run; not a failure of the tick).
    pub status: String,
    /// The target's output, when it succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_output: Option<OutputRef>,
    /// The error of the step that failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The step that failed: the target itself, or a step upstream of it (`failed_node`, the
    /// same key a failed single-target run uses).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_node: Option<String>,
    /// Where `failed_node` failed, when its worker said so: carried to the run's error
    /// envelope (`phase`), not into the run JSON.
    #[serde(skip)]
    pub failed_phase: Option<ErrorPhase>,
    /// A partitioned target's returned keys and their artifacts (see `barca_service::results::GetResult::partitions`);
    /// on a failed target, the keys that succeeded.
    #[serde(skip)]
    pub partitions: Option<Vec<(String, OutputRef)>>,
    /// See `barca_service::results::GetResult::key_summary`.
    #[serde(skip)]
    pub key_summary: Option<KeySummary>,
}

impl TargetOutcome {
    /// Whether this target failed: neither `success` nor `blocked`.
    pub fn failed(&self) -> bool {
        !matches!(
            StepStatus::parse(&self.status),
            Some(StepStatus::Success | StepStatus::Blocked | StepStatus::Skipped)
        )
    }
}

/// How a step was (or, in a dry run, will be) treated.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct StepReport {
    /// Present only when this task explicitly raised `barca.Skip`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub skip_reason: Option<String>,
    pub id: String,
    /// `asset`, `task` or `sensor`.
    pub kind: String,
    /// Dry run only: `cached`, `run`, `partial` (some partition keys cached) or `unknown`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    /// Real run only: `ran`, `cached`, `partial`, `skipped` or `failed` (in a failed run's
    /// result): a [`StepStatus`] spelling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// Why the step runs: `task`, `sensor`, `refresh`, `refresh_cascade`, `refresh_all`,
    /// `not_materialized`, `artifact_missing`, `evicted`, `partitions_unknown`,
    /// `sensor_output_unknown`, `sensor_failed` (`--poll-sensors`) or `cutoff_pending`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The reason in words.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Dry run, a step with no cached result: what changed in its run hash since its last
    /// successful materialization (`code`, `decorator argument NAME`, `decorator NAME`,
    /// `helper FILE:NAME`, `input ID`, `sensor ID`, `env NAME`, `kind`). Absent when that
    /// materialization recorded no components (before 0.29.0) or there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_hash: Option<String>,
    /// The cached artifact, when the step is served from cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<String>,
    /// Something to know about the step, in words: it was served from cache although an asset
    /// it depends on was refreshed in the same run, or `artifact_mismatch` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    /// `true` when the artifact store's copy of this step's result, or of an input the step
    /// read in this run, does not have the hash recorded for it. The store's copy was used,
    /// and `warning` says which and how to recompute it. Absent otherwise (never `false`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_mismatch: Option<bool>,
    /// Active elapsed seconds across this step's attempts and executed partition keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_seconds: Option<f64>,
    /// Maximum attempts on an executed partition key; absent on cache hits/dry runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u32>,
    /// Slow module imports included in elapsed_seconds, summed across attempts/keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_seconds: Option<f64>,
    /// Seconds spent writing the step's `@sink`s, summed across its executed partition keys
    /// (#1004). Not part of `elapsed_seconds`: sinks are written after the step's own work.
    /// Absent for a step without sinks, a cache hit and a dry run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_seconds: Option<f64>,
    /// This recompute produced different bytes for the same node and run hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_changed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<PartitionSummary>,
    /// Declared env values the step used (`@asset(env=[...])`): name -> value, `null` when unset,
    /// `"<redacted>"` for secret-looking names. Absent when the node declares no env.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<std::collections::BTreeMap<String, Option<String>>>,
    /// Environment variables the step's code reads without declaring them in `env=[...]`
    /// (`barca docs cache`, "Environment variables"), sorted; a name built at run time is a `*`
    /// pattern. Not part of the run hash. Absent when there are none. Experimental (#574).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undeclared_env: Option<Vec<String>>,
    /// Dry run only: the node's `weight=` when it is above 1 (#436). Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<u32>,
    /// Dry run only: the memory a step of the node is expected to take, from the peaks its
    /// earlier runs recorded, and how many it rests on (#1152). Absent when none is recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub memory: Option<crate::node_estimate::MemoryEstimate>,
    /// Dry run of a node with `batch=` (RFC-0013): how the keys that will run are grouped into
    /// calls. Absent for a node without `batch=`, or when no key will run. Experimental.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub batch: Option<BatchPlan>,
    /// A real run of a node whose keys ran in batched calls (RFC-0013): how many calls made how
    /// many keys, and where their time went. Absent otherwise. Experimental.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub batch_execution: Option<BatchExecution>,
}

/// A node's batched calls in one run, summed over the calls that wrote at least one key.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct BatchExecution {
    pub calls: usize,
    /// The keys those calls wrote.
    pub keys: usize,
    pub import_seconds: f64,
    /// Reading input artifacts. A lazy input is read in `compute_seconds` instead.
    pub load_seconds: f64,
    /// The function call. A returned lazy relation is computed in `split_seconds` instead.
    pub compute_seconds: f64,
    /// Dividing the result into keys.
    pub split_seconds: f64,
    /// Of `split_seconds` (#1104), for a table DuckDB split: its partitioned write, in which
    /// a returned relation's own query runs.
    #[serde(default)]
    pub split_copy_seconds: f64,
    /// Of `split_seconds`: rewriting, sorted, the keys the write could not leave in one
    /// sorted file.
    #[serde(default)]
    pub split_reorder_seconds: f64,
    /// How many keys that second pass rewrote.
    #[serde(default)]
    pub split_reordered_keys: u64,
    /// How many keys had no rows: one empty table is encoded per call and copied for them.
    #[serde(default)]
    pub split_empty_keys: u64,
    /// How many calls returned a DuckDB relation (#1183): its own query ran in the split's
    /// copy, so `split_copy_seconds` is that query and the write together for those calls.
    #[serde(default)]
    pub split_query_calls: u64,
    /// The most memory DuckDB held during a split, the largest over the calls: sampled about
    /// ten times a second, so a shorter peak can be missed. Absent when DuckDB split no call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub split_duckdb_peak_bytes: Option<u64>,
    /// DuckDB's `memory_limit` in the worker during those splits (the largest, if they
    /// differ).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub split_duckdb_memory_limit_bytes: Option<u64>,
    /// The largest peak resident memory of a worker over one call, from its start to the end
    /// of its split. Absent where a step's own peak is not known (`max_rss_bytes`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub peak_rss_bytes: Option<u64>,
    /// Writing and hashing each key's artifact and sinks, in the worker.
    pub write_seconds: f64,
    /// Calls that wrote no key (they raised, timed out, or every key failed) and the time
    /// they took (#1181). Their time is in none of the phases above.
    #[serde(default)]
    pub abandoned_calls: usize,
    #[serde(default)]
    pub abandoned_seconds: f64,
    /// How many calls had a key fail and its failed keys run again, in smaller calls when the
    /// call had more than one key.
    #[serde(default)]
    pub retried_calls: usize,
    /// The first 50 of them, in the order they ended.
    #[serde(default)]
    pub retried: Vec<BatchRetry>,
    /// When a call failed and its keys were run again in smaller calls (#1192): what that
    /// division came to by the end of the run. Absent when no call was divided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub divided: Option<BatchDivided>,
}

/// A node's divided calls over one run (#1192): a call that fails with many keys and whose
/// keys pass in smaller calls can be a failure that depends on the size of the call.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct BatchDivided {
    /// Calls of more than one key that had a key fail and whose failed keys ran again in
    /// smaller calls.
    pub calls: usize,
    /// Every call in which a key failed (the divided ones, and those of one key), the
    /// largest and the smallest of them in keys, and their time, which wrote no key or not
    /// every key.
    pub failed_calls: usize,
    pub largest_failed: usize,
    pub smallest_failed: usize,
    pub failed_seconds: f64,
    /// How many of those calls failed with `first_error`.
    pub same_error_calls: usize,
    /// The node's keys written in this run, and those whose last attempt failed.
    pub keys_succeeded: usize,
    pub keys_failed: usize,
    /// The first line of the first failure, at most 300 characters.
    pub first_error: String,
}

/// A batched call whose failed keys ran again (#1181).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct BatchRetry {
    /// The keys the call ran with, how many of them failed and how many ran again.
    pub keys: usize,
    pub failed: usize,
    pub again: usize,
    /// The calls they ran again in, and the most keys in one of them.
    pub next_calls: usize,
    pub next_size: usize,
    /// How long the call took.
    pub seconds: f64,
    /// The first line of the first failure the call reported.
    pub error: String,
}

/// How a dry run groups a batched node's keys into calls (RFC-0013).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct BatchPlan {
    /// The grouping in effect, as written: `batch=all`, `batch=20`, `batch=none`,
    /// `batch=batches(...)`, `batch=batches_by(fn)`.
    pub grouping: String,
    /// The keys that will run.
    pub keys: usize,
    /// How many calls they make; `null` when the dry run cannot tell (`batches(...)` or
    /// `batches_by(...)` over more keys than it lists).
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub calls: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct PartitionSummary {
    pub total: usize,
    pub cached: usize,
    pub will_run: usize,
    /// The keys that will (or did) run, capped at 20.
    pub will_run_keys: Vec<String>,
    /// Dry run: for each key of `will_run_keys` that has an earlier successful
    /// materialization, what changed in its run hash since then (the components `changed` on
    /// the step lists). A key absent from it has no earlier result (a new key), or one
    /// recorded before 0.29.0. Absent when no key has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub changed: Option<std::collections::BTreeMap<String, Vec<String>>>,
}

/// What `--dry-run` reports: the same decisions a real run would make, without making them.
///
/// Serialized with `target` (one target, or null for the whole file) or, when several targets
/// were given, `targets` in its place: an object keyed by target name in the order given, like a
/// real multi-target run, each `{"summary": {...}}` counted over that target's cone.
#[derive(Debug, Clone)]
pub struct ExplainResult {
    pub dry_run: bool,
    pub command: String,
    pub target: Option<String>,
    /// Every target with its predicted summary when more than one was given; empty otherwise.
    pub targets: Vec<(String, TargetPrediction)>,
    pub steps: Vec<StepReport>,
    pub summary: ExplainSummary,
    /// Plan-time warnings for the steps the command would plan: the list the real run reports.
    pub warnings: Vec<PlanWarning>,
    /// Results of an earlier run still waiting to be uploaded; the real run uploads them
    /// beside its own work. Absent when there are none.
    pub uploads: Option<UploadsReport>,
    /// The real run uploads `uploads` before its steps and takes no other pending result
    /// (`get -o url`, which signs objects the store holds). Not serialized: it words the
    /// `--pretty` line of the command that asked.
    pub uploads_before_steps: bool,
    /// The most the `weight=` of the steps running at once may add up to (#436).
    pub capacity: usize,
    /// The run's memory budget in bytes (`[execution] memory_budget`, `BARCA_MEMORY_BUDGET`,
    /// #1152). Absent when there is none.
    pub memory_budget: Option<u64>,
    /// What a step with no memory estimate reserves of a memory budget, in bytes
    /// (`[execution] memory_default`, `BARCA_MEMORY_DEFAULT`, #1152). Absent when not set.
    pub memory_default: Option<u64>,
    /// See `barca_service::results::GetResult::partition_selection`.
    pub partition_selection: Option<PartitionSelectionReport>,
    /// The sensors of the plan and where the value the prediction used for each came from
    /// (#1160). Absent when the plan has no sensor.
    pub sensors: Option<SensorsReport>,
    /// See `barca_service::results::GetResult::sinks_mode`: where the real run would write
    /// its `@sink`s when not at the declared paths (#1389).
    pub sinks_mode: Option<SinksModeReport>,
}

/// Where a dry run took a sensor's value from.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SensorValue {
    /// `--poll-sensors` ran the sensor's function in this dry run. Nothing of it is recorded.
    Evaluated,
    /// The value of its last recorded run is assumed.
    Recorded,
    /// It has no recorded run and was not evaluated: what reads it is `unknown`.
    None,
    /// `--poll-sensors` ran it and it failed: what reads it is `unknown`.
    Failed,
}

/// One sensor of a dry run's plan.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SensorReport {
    pub id: String,
    pub value: SensorValue,
    /// Evaluated only: whether what it returned differs from its last recorded run (`true`
    /// too when it has none). For a partitioned sensor: whether any key's does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed: Option<bool>,
    /// When its last recorded run observed it (UTC, `YYYY-MM-DD HH:MM:SS`), which is how old
    /// a `recorded` value is. Absent when it has no recorded run, and for a partitioned sensor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<String>,
    /// Evaluated or failed: the seconds its function took (summed over a partitioned
    /// sensor's keys).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seconds: Option<f64>,
    /// Failed only: the error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The sensors of a dry run's plan (`sensors` in its JSON).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SensorsReport {
    /// `evaluated` under `--poll-sensors`, else `recorded`: what the prediction was asked to
    /// decide with. Each sensor's own `value` says what it got.
    pub values: SensorValue,
    /// How many were evaluated, how many of those changed, and how many failed.
    pub evaluated: usize,
    pub changed: usize,
    pub failed: usize,
    /// `--poll-sensors` only: the wall-clock seconds evaluating them took, worker start
    /// included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seconds: Option<f64>,
    pub nodes: Vec<SensorReport>,
}

impl SensorsReport {
    /// The first sensor that failed when evaluated: (id, error).
    pub fn first_failure(&self) -> Option<(&str, &str)> {
        self.nodes
            .iter()
            .find(|n| n.value == SensorValue::Failed)
            .map(|n| (n.id.as_str(), n.error.as_deref().unwrap_or("failed")))
    }
}

/// True when none of `steps` (dry-run lines) would compute anything: every asset and task is
/// served from cache and nothing is `unknown`. Sensors do not count: one always runs.
pub fn up_to_date<'a>(steps: impl IntoIterator<Item = &'a StepReport>) -> bool {
    steps.into_iter().filter(|r| r.kind != "sensor").all(|r| {
        match (r.action.as_deref(), &r.partitions) {
            (Some("unknown"), _) => false,
            // A fan-in `--partition` leaves out computes nothing.
            (Some("skipped"), _) => true,
            (_, Some(p)) => p.will_run == 0,
            (action, None) => StepStatus::Cached.is(action),
        }
    })
}

/// One target of a multi-target dry run.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TargetPrediction {
    /// The dry-run summary counted over this target's cone only (shared upstream steps count
    /// for every target that needs them).
    pub summary: ExplainSummary,
    /// [`up_to_date`] over this target's cone. Absent from a server older than 0.59.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub up_to_date: Option<bool>,
}

impl ExplainResult {
    /// The target names in scope: the several given, the one given, or none (whole file).
    pub fn target_names(&self) -> Vec<String> {
        if self.targets.is_empty() {
            self.target.iter().cloned().collect()
        } else {
            self.targets.iter().map(|(n, _)| n.clone()).collect()
        }
    }
}

impl Serialize for ExplainResult {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        struct Targets<'a>(&'a [(String, TargetPrediction)]);
        impl Serialize for Targets<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.collect_map(self.0.iter().map(|(k, v)| (k, v)))
            }
        }
        let mut s = serializer.serialize_struct("ExplainResult", 11)?;
        s.serialize_field("dry_run", &self.dry_run)?;
        s.serialize_field("command", &self.command)?;
        if self.targets.len() > 1 {
            s.serialize_field("targets", &Targets(&self.targets))?;
        } else {
            s.serialize_field("target", &self.target)?;
        }
        s.serialize_field("capacity", &self.capacity)?;
        if let Some(budget) = &self.memory_budget {
            s.serialize_field("memory_budget", budget)?;
        }
        if let Some(default) = &self.memory_default {
            s.serialize_field("memory_default", default)?;
        }
        s.serialize_field("steps", &self.steps)?;
        s.serialize_field("summary", &self.summary)?;
        s.serialize_field("up_to_date", &up_to_date(&self.steps))?;
        if let Some(sensors) = &self.sensors {
            s.serialize_field("sensors", sensors)?;
        }
        s.serialize_field("warnings", &self.warnings)?;
        if let Some(uploads) = &self.uploads {
            s.serialize_field("uploads", uploads)?;
        }
        if let Some(selection) = &self.partition_selection {
            s.serialize_field("partition_selection", selection)?;
        }
        if let Some(mode) = &self.sinks_mode {
            s.serialize_field("sinks_mode", mode)?;
        }
        s.end()
    }
}

impl<'de> Deserialize<'de> for ExplainResult {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct WireExplain {
            dry_run: bool,
            command: String,
            #[serde(default)]
            target: Option<String>,
            #[serde(default, deserialize_with = "deserialize_targets")]
            targets: Vec<(String, TargetPrediction)>,
            steps: Vec<StepReport>,
            summary: ExplainSummary,
            #[serde(default)]
            warnings: Vec<PlanWarning>,
            #[serde(default)]
            uploads: Option<UploadsReport>,
            #[serde(default)]
            capacity: usize,
            #[serde(default)]
            memory_budget: Option<u64>,
            #[serde(default)]
            memory_default: Option<u64>,
            #[serde(default)]
            partition_selection: Option<PartitionSelectionReport>,
            #[serde(default)]
            sensors: Option<SensorsReport>,
            #[serde(default)]
            sinks_mode: Option<SinksModeReport>,
        }
        let wire = WireExplain::deserialize(deserializer)?;
        if !wire.targets.is_empty() && (wire.targets.len() < 2 || wire.target.is_some()) {
            return Err(serde::de::Error::custom(
                "an explanation has one target or multiple targets, never both",
            ));
        }
        Ok(Self {
            dry_run: wire.dry_run,
            command: wire.command,
            target: wire.target,
            targets: wire.targets,
            steps: wire.steps,
            summary: wire.summary,
            warnings: wire.warnings,
            uploads: wire.uploads,
            uploads_before_steps: false,
            capacity: wire.capacity,
            memory_budget: wire.memory_budget,
            memory_default: wire.memory_default,
            partition_selection: wire.partition_selection,
            sensors: wire.sensors,
            sinks_mode: wire.sinks_mode,
        })
    }
}

impl ExplainSummary {
    /// Add one (merged) dry-run step line: a partitioned line counts its keys.
    pub fn add(&mut self, r: &StepReport) {
        match (r.action.as_deref(), &r.partitions) {
            (Some("unknown"), _) => self.unknown += 1,
            (_, Some(p)) => {
                self.cached += p.cached;
                self.will_run += p.will_run;
            }
            (action, None) if StepStatus::Cached.is(action) => self.cached += 1,
            _ => self.will_run += 1,
        }
    }
}

/// Counted in steps: each partition key is one step.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExplainSummary {
    pub will_run: usize,
    pub cached: usize,
    pub unknown: usize,
}
