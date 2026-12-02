//! Cache checking — run_hash computation and partition-aligned lookups.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

#[cfg(test)]
/// Compute the run_hash for a step given its context. `env` is the step's declared env values
/// ([`barca_model::envdeps::hash_input`]); `None` leaves the hash exactly as a node without `env=`.
///
/// `outputs` maps an upstream step (display id) to a content hash of its output. Only the steps
/// whose output is folded ([`folds_output`]) have an entry: a consumer of a sensor depends on
/// what the sensor returned, so the output hash is folded in next to the sensor's run hash
/// (which covers only the sensor's code). Upstreams without an entry contribute their run hash
/// alone, so a pipeline without sensors hashes exactly as it did before sensor outputs were
/// hashed. This form knows no `@asset(cutoff=True)` upstream ([`compute_run_hash_with`]).
pub(crate) fn compute_run_hash(
    def_hash: &str,
    partition_key: Option<&str>,
    upstream_ids: impl Iterator<Item = impl AsRef<str>>,
    cached_run_hashes: &HashMap<String, String>,
    outputs: &HashMap<String, String>,
    env: Option<&str>,
) -> String {
    compute_run_hash_with(
        def_hash,
        partition_key,
        upstream_ids,
        cached_run_hashes,
        outputs,
        env,
        Vec::new(),
        None,
    )
}

/// [`compute_run_hash`] with `extra` upstream tokens (a key's value from a dict
/// `partitions_from` source, [`barca_model::keyed::token`]), and the graph `dag` that says which
/// upstreams are `@asset(cutoff=True)` ([`is_cutoff`]): their output replaces their run hash.
#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_run_hash_with(
    def_hash: &str,
    partition_key: Option<&str>,
    upstream_ids: impl Iterator<Item = impl AsRef<str>>,
    cached_run_hashes: &HashMap<String, String>,
    outputs: &HashMap<String, String>,
    env: Option<&str>,
    extra: Vec<String>,
    dag: Option<&Dag>,
) -> String {
    let mut upstream_hashes: Vec<String> = extra;
    for uid in upstream_ids {
        let uid = uid.as_ref();
        upstream_hashes.extend(upstream_tokens(
            uid,
            partition_key,
            cached_run_hashes,
            outputs,
            dag.is_some_and(|d| is_cutoff(d, uid)),
        ));
    }
    let hash_refs: Vec<&str> = upstream_hashes.iter().map(|s| s.as_str()).collect();
    barca_model::hash::run_hash(def_hash, partition_key, &hash_refs, None, env)
}

/// What upstream `uid` contributes to the run hash of a step with `partition_key`: its run hash
/// (with the output folded in, see [`compute_run_hash`]), the partition-aligned one, or every
/// partition's for a fan-in. Empty when nothing is known for it.
///
/// `cutoff`: `uid` is an `@asset(cutoff=True)` ([`is_cutoff`]). A step of it whose output is
/// known contributes [`cutoff_token`], its output alone, and not its run hash. One whose output
/// is not known (a result recorded before barca hashed outputs) contributes its run hash, as
/// without `cutoff`: a consumer is then never served a result computed from other bytes.
pub(crate) fn upstream_tokens(
    uid: &str,
    partition_key: Option<&str>,
    cached_run_hashes: &HashMap<String, String>,
    outputs: &HashMap<String, String>,
    cutoff: bool,
) -> Vec<String> {
    let token = |key: &str, h: &String| match outputs.get(key) {
        Some(out) if cutoff => cutoff_token(&key[uid.len().min(key.len())..], out),
        Some(out) => format!("{h}+output:{out}"),
        None => h.clone(),
    };
    if let Some(h) = cached_run_hashes.get(uid) {
        return vec![token(uid, h)];
    }
    // Try partition-aligned lookup (same partition as current step).
    if let Some(pk) = partition_key {
        let aligned = format!("{uid}[{pk}]");
        if let Some(h) = cached_run_hashes.get(&aligned) {
            return vec![token(&aligned, h)];
        }
    }
    // Fan-in: collect ALL partition hashes for this base ID (sorted for determinism).
    let prefix = format!("{uid}[");
    let mut partition_hashes: Vec<(&String, &String)> = cached_run_hashes
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .collect();
    // Keys are unique: no clone per comparison (a fan-in over 200k keys made millions).
    partition_hashes.sort_unstable_by(|a, b| a.0.cmp(b.0));
    partition_hashes
        .into_iter()
        .map(|(k, h)| token(k, h))
        .collect()
}

/// What one step of an `@asset(cutoff=True)` contributes to a consumer's run hash (#628): the
/// SHA-256 of the bytes it wrote, and its partition (`[region=emea]`, empty for an
/// unpartitioned asset). Not its run hash: a rerun that writes the same bytes gives the same
/// token, so what reads it is served from cache. The partition is there for a fan-in
/// (`collect`), which reads every key's bytes by key: two keys that swap their bytes are a
/// different input. The `cutoff` prefix keeps the token apart from any run hash.
pub(crate) fn cutoff_token(partition: &str, content_hash: &str) -> String {
    format!("cutoff{partition}:{content_hash}")
}

use barca_compile::planner::Phase;
use barca_compile::targets::{refresh_name_matches, short_name};
use barca_db::db;
use barca_model::dag::Dag;
use barca_model::step_result::OutputRef;
use barca_store::store_sync::StoreSync;
use barca_store::transfer::ArtifactLayout;

// ─── Cache decisions ─────────────────────────────────────────────────────────
//
// One function decides what happens to a step; a real run and `--dry-run` both call it, so the
// dry run cannot drift from what a run would do.

/// Why a step runs instead of being served from cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunReason {
    Task,
    Sensor,
    Refresh,
    /// Downstream of an asset named in `--refresh` (the cascade); `root` is that asset.
    RefreshCascade {
        root: String,
    },
    RefreshAll,
    NotMaterialized,
    /// It has a cached result, but the artifact is gone and something needs to read it
    /// (see [`crate::recover`]).
    ArtifactMissing,
    /// The same, because the cache size limit deleted the file (RFC-0012, see [`barca_store::gc`]).
    Evicted,
}

impl RunReason {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            RunReason::Task => "task",
            RunReason::Sensor => "sensor",
            RunReason::Refresh => "refresh",
            RunReason::RefreshCascade { .. } => "refresh_cascade",
            RunReason::RefreshAll => "refresh_all",
            RunReason::NotMaterialized => "not_materialized",
            RunReason::ArtifactMissing => "artifact_missing",
            RunReason::Evicted => "evicted",
        }
    }

    pub(crate) fn detail(&self) -> String {
        match self {
            RunReason::Task => "tasks always re-run".to_string(),
            RunReason::Sensor => "sensors always re-run".to_string(),
            RunReason::Refresh => "named in --refresh".to_string(),
            RunReason::RefreshCascade { root } => {
                format!("downstream of refreshed '{root}'")
            }
            RunReason::RefreshAll => "--refresh-all".to_string(),
            RunReason::NotMaterialized => {
                "no cached result for this code and these inputs".to_string()
            }
            RunReason::ArtifactMissing => {
                "its cached result is still valid, but the artifact file is missing and \
                 something needs to read it"
                    .to_string()
            }
            RunReason::Evicted => {
                "its cached result was evicted to stay under the cache limit, and something \
                 needs to read it"
                    .to_string()
            }
        }
    }
}

/// The `reason` of a step served from its pin (`barca pin`).
pub(crate) const PINNED_REASON: &str = "pinned";

/// Why a step that is not cached for its run hash is served from an earlier result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// A `Manual` node read as it is (RFC-0008): its latest result, `stale` when its inputs'
    /// latest results or its code differ from the ones it was computed with.
    Manual { stale: bool },
    /// A paused input is read as its latest result without recomputing it.
    Paused,
    /// Under a tick, a task whose last successful run used the current versions of its inputs.
    UpToDate,
    /// A matching cache hit after a refreshed cutoff wrote unchanged bytes.
    CutoffUnchanged,
    /// Pinned with `barca pin`: its pinned materialization, until `barca unpin`.
    Pinned,
    /// This refresh already has a matching result produced after acceptance.
    RefreshedByThisRun,
    /// A sensor the scheduler of this server polled since its last tick was due (#1160): a
    /// run someone asked for reads that observation instead of polling again.
    Polled,
}

impl Held {
    pub fn detail(self) -> &'static str {
        match self {
            Held::Manual { stale: false } => "Manual: its last result is read as it is",
            Held::Manual { stale: true } => {
                "Manual and stale: its last result is read as it is; name it in --refresh to \
                 recompute it"
            }
            Held::Paused => "paused: its last result is read as it is; resume it to recompute",
            Held::CutoffUnchanged => "unchanged cutoff bytes: refresh propagation stopped",
            Held::UpToDate => "up to date: its last successful run used these inputs",
            Held::RefreshedByThisRun => "matching output computed since this refresh was accepted",
            Held::Polled => {
                "polled by the scheduler since its last tick was due: that observation is read \
                 as it is; name it in --refresh to poll it now"
            }
            Held::Pinned => {
                "pinned: its pinned materialization is read as it is and never recomputed; \
                 `barca unpin` it to compute it again"
            }
        }
    }
}

/// A node the status prediction decided on its own, and that a run reads as it is
/// ([`read_as_held`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadAsIs {
    /// Pinned with `barca pin`; otherwise a `Manual` asset or task.
    pub pinned: bool,
    /// The result a run reads is not the one its current code and inputs give.
    pub stale: bool,
}

/// The status prediction ([`crate::freshness::RunRules::status`]), after `step` was decided on
/// its own: when a run would read the node as it is (an asset pinned with `barca pin`, a
/// `Manual` asset or task with a successful result), give what reads it the result a run reads
/// instead of the one the node's current code and inputs predict. `step` is the hashed step
/// [`decide_step`] returned. `None` for any other node, and for a held node with nothing to
/// read (never computed, or a pin whose materialization is gone): a run stops there, and the
/// prediction goes on as if the node were computed.
pub(crate) async fn read_as_held(
    dag: &Dag,
    cache: Option<&CacheReader>,
    state: &mut DecideState,
    step: &barca_compile::planner::StreamStep,
    decision: &Decision,
    user_pins: &[db::AssetPin],
) -> Option<ReadAsIs> {
    if !step.partition_keys.is_empty() || !step.step_id.partition.is_empty() {
        return None;
    }
    let cache = cache?;
    let base = step.step_id.base_id();
    let pin = user_pins.iter().find(|p| p.node_id == base);
    let (run_hash, output) = match pin {
        Some(pin) => (
            pin.run_hash.clone(),
            db::success_at(cache, base, &pin.run_hash).await?,
        ),
        None if crate::freshness::pins_itself(dag, base) => {
            let latest = db::latest_success(cache, base).await?;
            (latest.run_hash, latest.output)
        }
        None => return None,
    };
    let display_id = step.step_id.display();
    let stale = !matches!(decision, Decision::Cached { .. })
        || step.run_hashes.get(&display_id) != Some(&run_hash);
    state.run_hashes.insert(display_id.clone(), run_hash);
    record_output(dag, state, &display_id, output.content_hash.as_ref());
    Some(ReadAsIs {
        pinned: pin.is_some(),
        stale,
    })
}

pub enum Decision {
    Run(RunReason),
    Cached {
        oref: OutputRef,
        /// The refreshed asset this cached step depends on, if any.
        stale_root: Option<String>,
        /// Set when the result is not the cache hit for this step's run hash.
        held: Option<Held>,
    },
    Partitioned {
        /// At least one key satisfied this refresh using an accepted-time success.
        refreshed: bool,
        cached: Vec<(String, OutputRef)>,
        missing: Vec<barca_model::model::PartitionKey>,
        refresh: Option<RunReason>,
        cutoff_stopped: bool,
        stale_root: Option<String>,
    },
}

/// Per-run state the decisions accumulate: run hashes (also used to persist results), assets
/// refreshed in this run, and cached assets downstream of a refreshed one.
#[derive(Default, Clone)]
pub struct DecideState {
    // Monotonic: only this component can insert, and no key is removed during a run.
    run_hashes: HashMap<String, String>,
    /// Why the steps decided to run so far run (#925, [`crate::plan_reasons`]).
    pub plan_tally: crate::plan_reasons::PlanTally,
    expected_steps: BTreeMap<String, BTreeSet<String>>,
    /// Keys a dry run predicts would run, per base id (display ids): every one, not the
    /// report's preview, for a node's key grid (`GET /assets/{name}/partitions/grid`).
    pub(crate) will_run: ExpandedMembership,
    complete_upstreams: HashSet<String>,
    validated_refresh: HashSet<String>,
    /// Refreshed display ids: one entry per actual key, or the base for a global asset.
    pub(crate) refreshed_ids: std::collections::HashSet<String>,
    /// Refreshed display id -> the `--refresh` name it was refreshed for (itself, or the named
    /// upstream it cascaded from).
    pub(crate) cascade_roots: HashMap<String, String>,
    pub(crate) stale_cached: HashMap<String, String>,
    /// Sensor or `Manual` asset step (display id, [`folds_output`]) -> content hash of its
    /// output, folded into each consumer's run hash (#183, #548). A real run fills it as such a
    /// step finishes (it runs in an earlier phase than its consumers) or is served from cache;
    /// a dry run seeds it from each one's last recorded output.
    pub sensor_outputs: HashMap<String, String>,
    pub sensor_previous: HashMap<String, OutputRef>,
    /// On a server whose scheduler is running, for a run it did not start: when a tick that
    /// polls each sensor was last due ([`crate::schedule::last_due`]), by base id.
    pub polled_due: HashMap<String, chrono::DateTime<chrono::Utc>>,
    /// The sensors of this run read as the scheduler last polled them, with that observation,
    /// by display id.
    pub read_sensors: HashMap<String, OutputRef>,
    /// `Manual` nodes read as they are in this run (RFC-0008), by base id.
    pub pinned: HashMap<String, crate::freshness::Pin>,
    partition_pins: Option<BTreeMap<String, db::AssetPin>>,
    /// Under a tick: the scheduled node. Every other task fires only when it is out of date.
    pub tick: Option<String>,
    /// Under a tick: the tasks decided to run in this run (base ids). A task reading one fires.
    pub(crate) firing_tasks: HashSet<String>,
    /// Steps whose keys receive a value from a dict `partitions_from` source (base id ->
    /// (dimension, source id, key -> value hash)), for what changed in a key ([`crate::changes`]).
    pub(crate) keyed: HashMap<String, Vec<KeyedHashes>>,
    /// Artifact paths of cached keys whose `last_read_at` is within [`READ_STAMP_REFRESH`], as
    /// the node's rows read together say ([`db::KeyRows`]): a read of them need not be stamped
    /// again (RFC-0012).
    pub recently_read: HashSet<String>,
}

/// How old a result's `last_read_at` may be before a read of it is stamped again.
pub use barca_db::db::READ_STAMP_REFRESH;

/// One dict source's value hashes, as a step's keys fold them in ([`DecideState::keyed`]).
#[derive(Clone, Debug)]
pub(crate) struct KeyedHashes {
    pub(crate) dim: String,
    pub(crate) source_id: String,
    pub(crate) hashes: std::sync::Arc<HashMap<String, String>>,
    /// The source is an `@asset(cutoff=True)`: a key folds in its value alone, not the
    /// source's run hash (#628).
    pub(crate) cutoff: bool,
}

impl DecideState {
    /// The token a dict source's value adds to the run hash of `partition` (a partition key's
    /// dimensions) of step `base`, by source id. Empty for a step without a dict source.
    pub(crate) fn keyed_tokens(
        &self,
        base: &str,
        partition: &std::collections::BTreeMap<String, String>,
    ) -> Vec<(String, String)> {
        let Some(sources) = self.keyed.get(base) else {
            return Vec::new();
        };
        sources
            .iter()
            .filter_map(|ks| {
                let value = ks.hashes.get(partition.get(&ks.dim)?)?;
                // A cutoff source: the key's value is its output, and replaces its run hash.
                let source_run_hash = if ks.cutoff {
                    "cutoff"
                } else {
                    self.run_hashes
                        .get(&ks.source_id)
                        .map(String::as_str)
                        .unwrap_or("")
                };
                Some((
                    ks.source_id.clone(),
                    barca_model::keyed::token(source_run_hash, value),
                ))
            })
            .collect()
    }
}

pub type ExpandedMembership = BTreeMap<String, BTreeSet<String>>;

impl DecideState {
    pub fn seed_fresh(
        &mut self,
        dag: &Dag,
        step: &barca_compile::planner::StreamStep,
        id: &str,
        hash: String,
        content: Option<&String>,
    ) {
        let phase = Phase {
            reason: barca_compile::planner::PhaseReason::Initial,
            streams: vec![barca_compile::planner::WorkerStream {
                stream_id: "fresh".into(),
                steps: vec![step.clone()],
            }],
        };
        self.register_phase(&phase);
        self.run_hashes.insert(id.to_owned(), hash);
        record_output(dag, self, id, content);
    }
    /// The membership and, per base id, the keys predicted to run ([`Self::will_run`]).
    pub(crate) fn into_key_sets(self) -> (ExpandedMembership, ExpandedMembership) {
        (self.expected_steps, self.will_run)
    }

    pub fn run_hashes(&self) -> &HashMap<String, String> {
        &self.run_hashes
    }

    /// Register the actual expanded plan, including all worker chunks, before deciding it.
    /// Recovery subsets cannot shrink the identities required by a previous phase.
    pub fn register_phase(&mut self, phase: &Phase) {
        for step in phase.streams.iter().flat_map(|stream| &stream.steps) {
            if !step.pending_partitions.is_empty() {
                continue;
            }
            let base = step.step_id.base_id();
            let expected = self.expected_steps.entry(base.to_string()).or_default();
            let mut added = false;
            if step.partition_keys.is_empty() {
                added |= expected.insert(step.step_id.display());
            } else {
                for key in &step.partition_keys {
                    added |= expected.insert(key.display_id(base));
                }
            }
            if added {
                self.complete_upstreams.remove(base);
            }
        }
    }

    fn require_upstream_hashes(
        &mut self,
        step: &barca_compile::planner::StreamStep,
    ) -> Result<(), barca_model::BarcaError> {
        // Planner inputs are resolved canonical base IDs, not partition display IDs.
        // A '[' may be part of a legitimate source filename or directory.
        let upstreams: BTreeSet<&str> = step.inputs.values().map(String::as_str).collect();
        for upstream in upstreams {
            if self.complete_upstreams.contains(upstream) {
                continue;
            }
            let expected = self.expected_steps.get(upstream).ok_or_else(|| {
                barca_model::BarcaError::Other(format!(
                    "cannot decide '{}': upstream '{upstream}' has no registered expanded steps",
                    step.step_id.display()
                ))
            })?;
            if let Some(missing) = expected
                .iter()
                .find(|id| !self.run_hashes.contains_key(*id))
            {
                let detail = if expected.iter().all(|id| !self.run_hashes.contains_key(id)) {
                    "no upstream run hashes are available; first missing"
                } else {
                    "missing upstream run hash"
                };
                return Err(barca_model::BarcaError::Other(format!(
                    "cannot decide '{}': {detail} '{missing}'",
                    step.step_id.display()
                )));
            }
            // Hash keys cannot disappear; check a complete manifest once, shared by consumers.
            self.complete_upstreams.insert(upstream.to_string());
        }
        Ok(())
    }
}

pub use barca_model::dag::folds_output;

/// Whether `id` (a base id) is an `@asset(cutoff=True)` (#628): what reads it folds in the
/// content hash of its output ([`cutoff_token`]) instead of its run hash, so a rerun that
/// writes the same bytes leaves its consumers cached. A `--refresh` cascade stops at it for
/// the same reason: what reads it is decided by the bytes the refresh wrote.
pub fn is_cutoff(dag: &Dag, id: &str) -> bool {
    dag.get_node(id)
        .is_some_and(|n| n.kind() == barca_model::NodeKind::Asset && n.decl.cutoff)
}

/// Whether new bytes under an unchanged run hash mean `node` is not deterministic, so barca
/// warns and reports `bytes_changed` / `last_bytes_change`: only for an asset. A sensor returns
/// a new value under the same run hash whenever the data it watches changes and a task runs
/// every time; a `Manual` asset is pinned and refreshed by hand with the same code and inputs
/// precisely to pick up new data, and what reads it is already stale by its bytes (#548).
///
/// An asset declared `@asset(deterministic=False)` says the same: it may return new bytes for
/// the same code and inputs (#627). Caching is unchanged; only the warning and the
/// `bytes_changed` / `last_bytes_change` reports are left out.
pub fn checks_bytes(node: &barca_model::model::DagNode) -> bool {
    node.checks_bytes()
}

/// Record the output of `display_id` for its consumers' run hashes when its node folds its
/// output ([`folds_output`]). Nothing is recorded without a content hash (a result recorded
/// before barca hashed outputs): its consumers are then hashed against its run hash alone.
pub(crate) fn record_output(
    dag: &Dag,
    state: &mut DecideState,
    display_id: &str,
    content_hash: Option<&String>,
) {
    let base = display_id.split('[').next().unwrap_or(display_id);
    if let Some(h) = content_hash
        && folds_output(dag, base)
    {
        state
            .sensor_outputs
            .insert(display_id.to_string(), h.clone());
    }
}

/// The sensors `step` reads directly (base ids), a dict `partitions_from` source's value
/// included.
pub(crate) fn sensor_inputs<'a>(
    dag: &Dag,
    step: &'a barca_compile::planner::StreamStep,
) -> Vec<&'a str> {
    let mut out: Vec<&str> = step
        .inputs
        .values()
        .map(|up| up.split('[').next().unwrap_or(up))
        .chain(step.keyed.direct().map(|ks| ks.source_id.as_str()))
        .filter(|up| {
            dag.get_node(up)
                .is_some_and(|n| n.kind() == barca_model::NodeKind::Sensor)
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// True when `sensor` (a base id) has an output hash for this run (any partition of it).
pub(crate) fn has_sensor_output(state: &DecideState, sensor: &str) -> bool {
    let prefix = format!("{sensor}[");
    state
        .sensor_outputs
        .keys()
        .any(|k| k == sensor || k.starts_with(&prefix))
}

pub(crate) async fn lookup_in(
    cache: Option<&CacheReader>,
    node_id: &str,
    run_hash: &str,
) -> Option<OutputRef> {
    lookup_cached(cache?, node_id, run_hash).await
}

/// The steps of `phase` with the index of their stream, each after every step of the phase it
/// depends on.
///
/// A phase's streams are how its work is split across workers, which depends on the pool size:
/// a partitioned step is cut into one chunk of keys per worker, and the chunks of an upstream
/// and of its per-key consumer land in streams independently of each other. Decisions are not
/// allowed to depend on that split. [`decide_step`] hashes a step from the run hashes of its
/// upstreams that are already in the state, so every chunk of an upstream has to be decided
/// before any chunk of its consumers (#330); walking stream by stream does not guarantee that.
/// The order here is the DAG's topological order of the nodes; the chunks of one node keep
/// their stream order.
pub fn in_dependency_order<'p>(
    dag: &Dag,
    phase: &'p Phase,
) -> Vec<(usize, &'p barca_compile::planner::StreamStep)> {
    let rank: HashMap<&str, usize> = dag
        .order_for(
            phase
                .streams
                .iter()
                .flat_map(|s| &s.steps)
                .map(|s| s.step_id.base_id()),
        )
        .into_iter()
        .enumerate()
        .map(|(i, id)| (id, i))
        .collect();
    let mut steps: Vec<(usize, &barca_compile::planner::StreamStep)> = phase
        .streams
        .iter()
        .enumerate()
        .flat_map(|(i, stream)| stream.steps.iter().map(move |step| (i, step)))
        .collect();
    // Stable: steps of the same node stay in stream order.
    steps.sort_by_key(|(_, step)| {
        rank.get(step.step_id.base_id())
            .copied()
            .unwrap_or(usize::MAX)
    });
    steps
}

/// Compute `step`'s run hashes (one per partition key) into `state` and onto the returned
/// step. Steps must be visited in dependency order ([`in_dependency_order`]).
pub(crate) fn hash_step(
    dag: &Dag,
    state: &mut DecideState,
    step: &barca_compile::planner::StreamStep,
) -> Result<barca_compile::planner::StreamStep, barca_model::BarcaError> {
    // A `Manual` node read as it is: its latest result's run hash, so what reads it is hashed
    // against the version it reads. Its inputs are not planned.
    if step.partition_keys.is_empty()
        && let Some(pin) = state.pinned.get(step.step_id.base_id())
    {
        let display_id = step.step_id.display();
        let mut step = step.clone();
        let run_hash = pin.run_hash.clone();
        // And its output: a refresh by hand gives the same run hash and maybe new bytes (#548).
        let content_hash = pin.output.content_hash.clone();
        state
            .run_hashes
            .insert(display_id.clone(), run_hash.clone());
        record_output(dag, state, &display_id, content_hash.as_ref());
        step.run_hashes.insert(display_id, run_hash);
        return Ok(step);
    }
    state.require_upstream_hashes(step)?;
    let base_id = step.step_id.base_id();
    let display_id = step.step_id.display();
    let base_node = dag.get_node(base_id);
    let def_hash = base_node
        .map(|n| n.fingerprint.definition_hash.as_str())
        .unwrap_or("");
    // Declared env (`@asset(env=[...])`) is read now, at plan time, and folded into the run hash.
    let env_input = base_node
        .map(|n| barca_model::envdeps::hash_input(&barca_model::envdeps::resolve(&n.decl.env)))
        .unwrap_or(None);

    // Run hashes for EVERY step (sensors, tasks, refreshed and partitioned steps too): they
    // content-address artifacts and key persistence.
    let mut step = step.clone();
    if step.partition_keys.is_empty() {
        let partition_key = if step.step_id.partition.is_empty() {
            None
        } else {
            Some(step.step_id.partition.suffix())
        };
        let run_h = compute_run_hash_with(
            def_hash,
            partition_key.as_deref(),
            step.inputs.values(),
            &state.run_hashes,
            &state.sensor_outputs,
            env_input.as_deref(),
            Vec::new(),
            Some(dag),
        );
        state.run_hashes.insert(display_id.clone(), run_h.clone());
        step.run_hashes.insert(display_id.clone(), run_h);
    } else {
        // A dict `partitions_from` source: each key folds in its own value (`barca_model::keyed`).
        let keyed: Vec<KeyedHashes> = step
            .keyed
            .direct()
            .map(|ks| KeyedHashes {
                dim: ks.dim.clone(),
                source_id: ks.source_id.clone(),
                hashes: ks.hashes.clone(),
                cutoff: is_cutoff(dag, &ks.source_id),
            })
            .collect();
        if !keyed.is_empty() {
            state.keyed.insert(base_id.to_string(), keyed);
        }
        // Each key's hash reads the state only, so many keys are hashed on a few threads.
        let shared: &DecideState = state;
        let hashed = par_map(&step.partition_keys, |pk| {
            let suffix = pk.suffix();
            let extra = shared
                .keyed_tokens(base_id, &pk.0)
                .into_iter()
                .map(|(_, token)| token)
                .collect();
            let run_h = compute_run_hash_with(
                def_hash,
                Some(&suffix),
                step.inputs.values(),
                &shared.run_hashes,
                &shared.sensor_outputs,
                env_input.as_deref(),
                extra,
                Some(dag),
            );
            (format!("{}[{suffix}]", step.step_id.base), run_h)
        });
        state.run_hashes.reserve(hashed.len());
        step.run_hashes.reserve(hashed.len());
        for (pdisplay, mut run_h) in hashed {
            if let Some(pin) = state.pinned.get(&pdisplay) {
                run_h = pin.run_hash.clone();
                let content_hash = pin.output.content_hash.clone();
                record_output(dag, state, &pdisplay, content_hash.as_ref());
            }
            state.run_hashes.insert(pdisplay.clone(), run_h.clone());
            step.run_hashes.insert(pdisplay, run_h);
        }
    }
    Ok(step)
}

/// `f` of every item, in order: in place for a few, on a few threads for many (a partitioned
/// step's keys).
fn par_map<T: Sync, R: Send>(items: &[T], f: impl Fn(&T) -> R + Sync) -> Vec<R> {
    const SERIAL_BELOW: usize = 4096;
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(8));
    if items.len() < SERIAL_BELOW || threads < 2 {
        return items.iter().map(f).collect();
    }
    let chunk = items.len().div_ceil(threads);
    let f = &f;
    std::thread::scope(|scope| {
        let workers: Vec<_> = items
            .chunks(chunk)
            .map(|part| scope.spawn(move || part.iter().map(f).collect::<Vec<R>>()))
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().expect("hashing does not panic"))
            .collect()
    })
}

/// The run hash of every asset step of `phases` that is known before anything runs, as
/// `(node id, run hash)`: what a run against a server asks the ledger in one request
/// (RFC-0007 section 4.1). A sensor or `Manual` asset (its output is folded into its
/// consumers' hashes, [`folds_output`]), a step with partitions read from another step's
/// output, and everything below them are left out; the phase that decides them asks for them
/// ([`phase_keys`]).
pub fn cone_keys(dag: &Dag, phases: &[Phase]) -> Vec<(String, String)> {
    let mut state = DecideState::default();
    let mut unknown: HashSet<String> = HashSet::new();
    let mut keys = Vec::new();
    for phase in phases {
        state.register_phase(phase);
        for (_, step) in in_dependency_order(dag, phase) {
            let base = step.step_id.base_id();
            let kind = dag.get_node(base).map(|n| n.kind());
            let blocked = !step.pending_partitions.is_empty()
                || folds_output(dag, base)
                || step
                    .inputs
                    .values()
                    .any(|up| unknown.contains(up.split('[').next().unwrap_or(up)));
            if blocked {
                unknown.insert(base.to_string());
                continue;
            }
            match hash_step(dag, &mut state, step) {
                Ok(hashed) if kind == Some(barca_model::NodeKind::Asset) => {
                    keys.extend(hashed.run_hashes);
                }
                Ok(_) => {}
                Err(_) => {
                    unknown.insert(base.to_string());
                }
            }
        }
    }
    keys
}

/// The `(node id, run hash)` of every asset step of `phase`, hashed on a copy of `state` (which
/// has the phase registered and every upstream decided). A step that cannot be hashed yet is
/// left out; its decision then finds no answer and runs it.
pub fn phase_keys(dag: &Dag, phase: &Phase, state: &DecideState) -> Vec<(String, String)> {
    let mut scratch = state.clone();
    let mut keys = Vec::new();
    for (_, step) in in_dependency_order(dag, phase) {
        if dag.get_node(step.step_id.base_id()).map(|n| n.kind())
            != Some(barca_model::NodeKind::Asset)
        {
            // Hashed all the same: an asset below it needs its run hash.
            let _ = hash_step(dag, &mut scratch, step);
            continue;
        }
        if let Ok(hashed) = hash_step(dag, &mut scratch, step) {
            keys.extend(hashed.run_hashes);
        }
    }
    keys
}

/// How many keys of one step make [`decide_step`] look them up together
/// ([`db::CacheReader::lookup_many`]) when their rows are not read in one pass.
const KEYS_LOOKED_UP_TOGETHER: usize = 32;

/// How many keys of one step make [`decide_step`] ask for the node's key rows in one pass
/// ([`db::CacheReader::key_rows`]) instead of a lookup per key.
const KEYS_READ_TOGETHER: usize = 256;

/// Decide what happens to `step`. Steps must be visited in dependency order
/// ([`in_dependency_order`]): in-phase upstream run
/// hashes are already in `state` when a consumer is hashed, so check-time and persist-time hashes
/// are identical. `cache` is `None` when there is no metadata DB yet (nothing is cached).
pub async fn decide_step(
    dag: &Dag,
    policy: &CachePolicy,
    cache: Option<&CacheReader>,
    state: &mut DecideState,
    step: &barca_compile::planner::StreamStep,
) -> Result<(barca_compile::planner::StreamStep, Decision), barca_model::BarcaError> {
    // Partition pins are resolved after expansion, only for keys in this step.
    // A missing pinned artifact must never silently fall back to computation.
    if !step.partition_keys.is_empty() {
        if state.partition_pins.is_none() {
            state.partition_pins = Some(match cache {
                Some(cache) => db::pins_on(cache.conn()).await?,
                None => BTreeMap::new(),
            });
        }
        for key in &step.partition_keys {
            let id = key.display_id(step.step_id.base_id());
            if let Some(pin) = state.partition_pins.as_ref().and_then(|pins| pins.get(&id)) {
                let output = match cache {
                    Some(cache) => db::success_at(cache, &id, &pin.run_hash).await,
                    None => None,
                }
                .ok_or_else(|| barca_model::BarcaError::Usage(crate::freshness::pin_lost(&id)))?;
                state.pinned.insert(
                    id,
                    crate::freshness::Pin {
                        run_hash: pin.run_hash.clone(),
                        output,
                        stale: false,
                        paused: false,
                        user: Some(pin.clone()),
                    },
                );
            }
        }
    }
    let step = hash_step(dag, state, step)?;
    // Its `partitions_from` source returned no key: nothing to run, nothing cached.
    if step.keyed.no_keys {
        return Ok((
            step,
            Decision::Partitioned {
                cached: Vec::new(),
                missing: Vec::new(),
                refresh: None,
                cutoff_stopped: false,
                refreshed: false,
                stale_root: None,
            },
        ));
    }
    // A `Manual` node read as it is: its latest result ([`hash_step`] gave it that run hash).
    if step.partition_keys.is_empty()
        && let Some(pin) = state.pinned.get(step.step_id.base_id())
    {
        let decision = Decision::Cached {
            oref: pin.output.clone(),
            stale_root: None,
            held: Some(match pin.user {
                Some(_) => Held::Pinned,
                None if pin.paused => Held::Paused,
                None => Held::Manual { stale: pin.stale },
            }),
        };
        return Ok((step, decision));
    }
    let base_id = step.step_id.base_id();
    let display_id = step.step_id.display();
    let base_node = dag.get_node(base_id);

    if let CachePolicy::RefreshSelective { names, .. } = policy
        && state.validated_refresh.insert(base_id.to_string())
    {
        for name in names
            .iter()
            .filter(|n| n.contains('[') && refresh_name_matches(base_id, n))
        {
            let (_, selected) = barca_model::model::PartitionKey::parse_from_id(name);
            if !state.expected_steps.get(base_id).is_some_and(|ids| {
                ids.iter().any(|id| {
                    let (_, key) = barca_model::model::PartitionKey::parse_from_id(id);
                    selected.0.iter().all(|(d, v)| key.0.get(d) == Some(v))
                })
            }) {
                return Err(barca_model::BarcaError::Usage(format!(
                    "--refresh: selector '{name}' matches no planned partition keys of '{}'.",
                    short_name(base_id)
                )));
            }
        }
    }
    let kind = base_node.map(|n| n.kind());
    // Sensors and tasks always re-run — never cached. Under a tick, a task other than the
    // scheduled one runs only when it is out of date.
    match kind {
        Some(barca_model::NodeKind::Task) => {
            if let Some(oref) = task_up_to_date(dag, cache, state, &step).await {
                let decision = Decision::Cached {
                    oref,
                    stale_root: None,
                    held: Some(Held::UpToDate),
                };
                return Ok((step, decision));
            }
            if state.tick.is_some() {
                state.firing_tasks.insert(base_id.to_string());
            }
            return Ok((step, Decision::Run(RunReason::Task)));
        }
        Some(barca_model::NodeKind::Sensor) => {
            if let Some(oref) = state.read_sensors.get(&display_id) {
                let decision = Decision::Cached {
                    oref: oref.clone(),
                    stale_root: None,
                    held: Some(Held::Polled),
                };
                return Ok((step, decision));
            }
            return Ok((step, Decision::Run(RunReason::Sensor)));
        }
        _ => {}
    }

    // Refresh policy (`barca run`): force-rerun assets named in the refresh set and, when
    // cascading, every asset downstream of one (plan order puts upstream steps first, so a
    // refreshed upstream is already in `cascade_roots` when its consumers are decided).
    let is_asset = kind == Some(barca_model::NodeKind::Asset);
    let refresh = if step.partition_keys.is_empty() {
        refresh_reason(dag, policy, state, &step, &display_id, is_asset)
    } else {
        None
    };
    if let Some(reason) = refresh {
        remember_refresh(state, &display_id, base_id, &reason);
        let hash = &step.run_hashes[&display_id];
        if let Some(oref) = lookup_in(cache, &display_id, hash).await
            && refresh_satisfied(cache, policy, &display_id, hash, &oref.path).await
        {
            record_output(dag, state, &display_id, oref.content_hash.as_ref());
            return Ok((
                step,
                Decision::Cached {
                    oref,
                    stale_root: None,
                    held: Some(Held::RefreshedByThisRun),
                },
            ));
        }
        return Ok((step, Decision::Run(reason)));
    }

    // A consumer of a sensor is only cache-checked against that sensor's output. The planner
    // runs sensors in an earlier phase, and a dry run reports such a step as unknown before it
    // gets here, so this is a safety net: without the output, never serve from cache.
    if sensor_inputs(dag, &step)
        .iter()
        .any(|s| !has_sensor_output(state, s))
    {
        return Ok((step, Decision::Run(RunReason::NotMaterialized)));
    }

    // Partitioned steps are checked per key: each partition has its own run hash, so keys
    // with a successful materialization are served from cache and only the rest execute.
    if !step.partition_keys.is_empty() {
        let mut cached = Vec::new();
        let mut missing = Vec::new();
        let mut refresh = None;
        let mut refreshed = false;
        let mut stale_root = None;
        // Many keys: their rows in one pass, when that is cheaper than a lookup per key.
        let rows = match cache {
            Some(cache) if step.partition_keys.len() >= KEYS_READ_TOGETHER => {
                let keys = state
                    .expected_steps
                    .get(base_id)
                    .map_or(step.partition_keys.len(), |k| k.len());
                cache.key_rows(base_id, keys).await
            }
            _ => None,
        };
        let ids: Vec<String> = step
            .partition_keys
            .iter()
            .map(|pk| pk.display_id(&step.step_id.base))
            .collect();
        // Otherwise many keys are looked up together, a query per thousand.
        let mut looked_up = match (cache, &rows) {
            (Some(cache), None) if ids.len() >= KEYS_LOOKED_UP_TOGETHER => {
                let keys: Vec<(&str, &str)> = ids
                    .iter()
                    .map(|id| {
                        let run_h = step
                            .run_hashes
                            .get(id)
                            .expect("partitioned step has a precomputed run hash per key");
                        (id.as_str(), run_h.as_str())
                    })
                    .collect();
                cache.lookup_many(&keys).await.map(Vec::into_iter)
            }
            _ => None,
        };
        for (i, (pk, pdisplay)) in step.partition_keys.iter().zip(ids).enumerate() {
            // Answered from memory, the keys of a big node never wait: give the other tasks
            // of this thread a turn now and then (a helper's connection is accepted by one).
            if i % 1024 == 1023 {
                tokio::task::yield_now().await;
            }
            let run_h = step
                .run_hashes
                .get(&pdisplay)
                .cloned()
                .expect("partitioned step has a precomputed run hash per key");
            let hit = match (&rows, looked_up.as_mut()) {
                (None, Some(looked_up)) => looked_up.next().flatten(),
                _ => match &rows {
                    Some(rows) => {
                        let hit = rows.get(&pdisplay, &run_h);
                        if let Some(oref) = &hit
                            && rows.recently_read(&pdisplay, &run_h)
                        {
                            state.recently_read.insert(oref.path.clone());
                        }
                        hit
                    }
                    None => lookup_in(cache, &pdisplay, &run_h).await,
                },
            };
            if let Some(pin) = state.pinned.get(&pdisplay) {
                cached.push((pdisplay, pin.output.clone()));
                continue;
            }
            let forced = refresh_reason(dag, policy, state, &step, &pdisplay, is_asset);
            if let Some(reason) = forced {
                remember_refresh(state, &pdisplay, base_id, &reason);
                let satisfied = match &hit {
                    Some(oref) => {
                        refresh_satisfied(cache, policy, &pdisplay, &run_h, &oref.path).await
                    }
                    None => false,
                };
                if !satisfied {
                    refresh.get_or_insert(reason);
                    missing.push(pk.clone());
                    continue;
                }
                refreshed = true;
            }
            match hit {
                Some(oref) => {
                    record_output(dag, state, &pdisplay, oref.content_hash.as_ref());
                    if let Some(root) = stale_refresh_root(dag, state, &step, &pdisplay) {
                        state.stale_cached.insert(pdisplay.clone(), root.clone());
                        stale_root.get_or_insert(root);
                    }
                    cached.push((pdisplay, oref))
                }
                None => missing.push(pk.clone()),
            }
        }
        let cutoff_stopped = missing.is_empty() && reads_refreshed_cutoff(dag, state, &step);
        return Ok((
            step,
            Decision::Partitioned {
                cached,
                missing,
                refresh,
                cutoff_stopped,
                refreshed,
                stale_root,
            },
        ));
    }

    let run_h = step
        .run_hashes
        .get(&display_id)
        .cloned()
        .expect("unpartitioned step has a precomputed run hash");
    Ok(match lookup_in(cache, &display_id, &run_h).await {
        None => (step, Decision::Run(RunReason::NotMaterialized)),
        Some(oref) => {
            record_output(dag, state, &display_id, oref.content_hash.as_ref());
            let stale_root = stale_refresh_root(dag, state, &step, &display_id);
            if let Some(root) = &stale_root {
                state.stale_cached.insert(base_id.to_string(), root.clone());
            }
            let held = reads_refreshed_cutoff(dag, state, &step).then_some(Held::CutoffUnchanged);
            (
                step,
                Decision::Cached {
                    oref,
                    stale_root,
                    held,
                },
            )
        }
    })
}

/// Follow the same aligned inputs as refresh propagation. Keep evidence per key so a
/// cached sibling of a refreshed key does not inherit that key's warning.
fn stale_refresh_root(
    dag: &Dag,
    state: &DecideState,
    step: &barca_compile::planner::StreamStep,
    display: &str,
) -> Option<String> {
    if state.cascade_roots.is_empty() && state.stale_cached.is_empty() {
        return None;
    }
    let (_, key) = barca_model::model::PartitionKey::parse_from_id(display);
    let root_for = |id: &str| {
        state
            .cascade_roots
            .get(id)
            .or_else(|| state.stale_cached.get(id))
            .cloned()
    };
    step.inputs.values().find_map(|up| {
        let up_base = up.split('[').next().unwrap_or(up);
        if is_cutoff(dag, up_base) {
            return None;
        }
        if state.run_hashes.contains_key(up) {
            return root_for(up);
        }
        let aligned = key.display_id(up);
        if state.run_hashes.contains_key(&aligned) {
            return root_for(&aligned);
        }
        let prefix = format!("{up}[");
        state
            .cascade_roots
            .iter()
            .chain(state.stale_cached.iter())
            .filter(|(id, _)| id.starts_with(&prefix))
            .min_by_key(|(id, _)| *id)
            .map(|(_, root)| root.clone())
    })
}

fn reads_refreshed_cutoff(
    dag: &Dag,
    state: &DecideState,
    step: &barca_compile::planner::StreamStep,
) -> bool {
    step.inputs.values().any(|up| {
        if !is_cutoff(dag, up) {
            return false;
        }
        state.refreshed_ids.contains(up)
            || state.refreshed_ids.iter().any(|id| {
                id.strip_prefix(up)
                    .is_some_and(|suffix| suffix.starts_with('['))
            })
    })
}

/// Refresh a key using the same upstream alignment as its run hash. A fan-in reads all
/// upstream keys; an aligned consumer reads just its own key. Cutoffs stop forced cascades.
fn refresh_reason(
    dag: &Dag,
    policy: &CachePolicy,
    state: &DecideState,
    step: &barca_compile::planner::StreamStep,
    display: &str,
    is_asset: bool,
) -> Option<RunReason> {
    if !is_asset {
        return None;
    }
    let base = step.step_id.base_id();
    match policy {
        CachePolicy::CacheAware => None,
        CachePolicy::RefreshAll { .. } => Some(RunReason::RefreshAll),
        CachePolicy::RefreshSelective { names, cascade, .. } => {
            let (_, key) = barca_model::model::PartitionKey::parse_from_id(display);
            let selected = names.iter().any(|name| {
                if !refresh_name_matches(base, name) {
                    return false;
                }
                if !name.contains('[') {
                    return true;
                }
                let (_, selection) = barca_model::model::PartitionKey::parse_from_id(name);
                !selection.is_empty() && selection.0.iter().all(|(d, v)| key.0.get(d) == Some(v))
            });
            if selected {
                return Some(RunReason::Refresh);
            }
            if !cascade {
                return None;
            }
            step.inputs.values().find_map(|up| {
                let up_base = up.split('[').next().unwrap_or(up);
                if is_cutoff(dag, up_base) {
                    return None;
                }
                if let Some(root) = state.cascade_roots.get(up) {
                    return Some(RunReason::RefreshCascade { root: root.clone() });
                }
                let aligned = key.display_id(up);
                if state.run_hashes.contains_key(&aligned) {
                    return state
                        .cascade_roots
                        .get(&aligned)
                        .map(|root| RunReason::RefreshCascade { root: root.clone() });
                }
                let prefix = format!("{up}[");
                state
                    .cascade_roots
                    .iter()
                    .filter(|(id, _)| id.starts_with(&prefix))
                    .min_by_key(|(id, _)| *id)
                    .map(|(_, root)| RunReason::RefreshCascade { root: root.clone() })
            })
        }
    }
}

/// The identities whose old successes a refresh supersedes, including later phases that
/// a failure may prevent from being reached. Use the execution policy's own cascade rules.
pub async fn refresh_scope(
    dag: &Dag,
    policy: &CachePolicy,
    plan: &barca_compile::planner::ExecutionPlan,
    cache: &CacheReader,
    held: &HashMap<String, crate::freshness::Pin>,
    pins: &[db::AssetPin],
    selection: Option<&barca_compile::selection::PartitionSelection>,
) -> Result<Vec<String>, barca_model::BarcaError> {
    if matches!(policy, CachePolicy::CacheAware) {
        return Ok(Vec::new());
    }
    let mut by_base: HashMap<&str, Vec<&barca_compile::planner::StreamStep>> = HashMap::new();
    for step in plan
        .phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
    {
        by_base
            .entry(step.step_id.base_id())
            .or_default()
            .push(step);
    }
    // History pruning may remove an upstream's rows before its consumers' rows. Gather
    // identities first, then carry aligned consumer keys backwards through unresolved
    // steps: absence of upstream history must not erase a refresh's cascade.
    let mut identities: HashMap<&str, BTreeSet<String>> = HashMap::new();
    for (&base, steps) in &by_base {
        let ids = identities.entry(base).or_default();
        for step in steps {
            if !step.pending_partitions.is_empty() {
                ids.extend(cache.recorded_step_ids(base).await?);
                if let CachePolicy::RefreshSelective { names, .. } = policy {
                    for name in names {
                        let (_, key) = barca_model::model::PartitionKey::parse_from_id(name);
                        if refresh_name_matches(base, name) && !key.is_empty() {
                            ids.insert(key.display_id(base));
                        }
                    }
                }
            } else if step.partition_keys.is_empty() {
                ids.insert(step.step_id.display());
            } else {
                ids.extend(step.partition_keys.iter().map(|key| key.display_id(base)));
            }
        }
    }
    for base in dag.topo_order().iter().rev() {
        let Some(steps) = by_base.get(base) else {
            continue;
        };
        let keys: Vec<_> = identities[base]
            .iter()
            .map(|id| barca_model::model::PartitionKey::parse_from_id(id).1)
            .collect();
        for up in steps.iter().flat_map(|step| step.inputs.values()) {
            let Some(up_steps) = by_base.get(up.as_str()) else {
                continue;
            };
            for step in up_steps {
                if step.pending_partitions.is_empty() {
                    continue;
                }
                for key in &keys {
                    if key.0.len() == step.pending_partitions.len()
                        && step
                            .pending_partitions
                            .keys()
                            .all(|dim| key.0.contains_key(dim))
                    {
                        identities.entry(up).or_default().insert(key.display_id(up));
                    }
                }
            }
        }
    }
    let mut state = DecideState::default();
    let mut scope = Vec::new();
    for base in dag.topo_order() {
        let Some(steps) = by_base.get(base) else {
            continue;
        };
        // A new or pruned key can still feed an old fan-in. Carry the upstream's
        // possible aligned identities forward, even when this node has no rows yet.
        for step in steps {
            if step.pending_partitions.is_empty() {
                continue;
            }
            let mut inherited = Vec::new();
            for up in step.inputs.values() {
                for id in identities.get(up.as_str()).into_iter().flatten() {
                    let (_, key) = barca_model::model::PartitionKey::parse_from_id(id);
                    if key.0.len() == step.pending_partitions.len()
                        && step
                            .pending_partitions
                            .keys()
                            .all(|dim| key.0.contains_key(dim))
                    {
                        inherited.push(key.display_id(base));
                    }
                }
            }
            identities.entry(base).or_default().extend(inherited);
        }
        let ids = identities
            .get_mut(base)
            .expect("planned node has identities");
        if ids.is_empty() {
            // An unresolved node without historical keys still carries a whole-node
            // refresh to its consumers. There is no old row for this placeholder itself.
            ids.insert(base.to_string());
        }
        let mut candidates = Vec::new();
        for step in steps.iter().take(1) {
            for id in ids.iter() {
                let (_, key) = barca_model::model::PartitionKey::parse_from_id(id);
                if selection.is_none_or(|selected| selected.matches(&key)) {
                    state.run_hashes.insert(id.clone(), String::new());
                    candidates.push((*step, id.clone()));
                }
            }
        }
        if held.contains_key(base) {
            continue;
        }
        for (step, id) in candidates {
            if pins
                .iter()
                .any(|pin| pin.node_id == base || pin.node_id == id)
            {
                continue;
            }
            if let Some(reason) = refresh_reason(
                dag,
                policy,
                &state,
                step,
                &id,
                step.kind == barca_model::NodeKind::Asset,
            ) {
                remember_refresh(&mut state, &id, base, &reason);
                scope.push(id);
            }
        }
    }
    scope.sort_unstable();
    scope.dedup();
    Ok(scope)
}

fn remember_refresh(state: &mut DecideState, display: &str, base: &str, reason: &RunReason) {
    let root = match reason {
        RunReason::RefreshCascade { root } => root.clone(),
        _ => short_name(base).to_string(),
    };
    state.refreshed_ids.insert(display.to_string());
    state.cascade_roots.insert(display.to_string(), root);
}

/// Under a tick (RFC-0008 rule 3), the result of a task that need not fire: not the scheduled
/// task, with a successful run under its current run hash (so the same code and the same
/// versions of its asset and sensor inputs), and no task it reads has fired in this run or run
/// successfully since. `None` means it fires (also outside a tick, and for a partitioned task).
async fn task_up_to_date(
    dag: &Dag,
    cache: Option<&CacheReader>,
    state: &DecideState,
    step: &barca_compile::planner::StreamStep,
) -> Option<OutputRef> {
    let scheduled = state.tick.as_deref()?;
    let base_id = step.step_id.base_id();
    if base_id == scheduled || !step.partition_keys.is_empty() || !step.step_id.partition.is_empty()
    {
        return None;
    }
    let cache = cache?;
    let display_id = step.step_id.display();
    let last = db::latest_success(cache, &display_id).await?;
    if step.run_hashes.get(&display_id) != Some(&last.run_hash) {
        return None;
    }
    for up in step.inputs.values() {
        let up_base = up.split('[').next().unwrap_or(up);
        if dag.get_node(up_base).map(|n| n.kind()) != Some(barca_model::NodeKind::Task) {
            continue;
        }
        if state.firing_tasks.contains(up_base) {
            return None;
        }
        if db::latest_success_id(cache, up)
            .await
            .is_some_and(|id| id > last.id)
        {
            return None;
        }
    }
    Some(last.output)
}

// The reader a cache decision asks (this machine's history, or a server's ledger) and its one
// lookup are the ledger's: the server answers `POST /ledger/lookup` with the same lookup.
pub use barca_store::ledger::{CacheReader, lookup_cached};

/// How a cache row's artifact is reached on this machine.
pub enum CacheHit {
    /// Use the output as recorded.
    Local(OutputRef),
    /// The row records a location in the artifact store; `local` points at
    /// its local mirror, which is fetched before anything reads it.
    Store { local: OutputRef, store: String },
}

/// Resolve a cache row against this run's artifact store (`layout` is Some
/// when the store is separate from the local artifact dir). This only says
/// where the artifact is read from; whether it is there is checked when
/// something needs to read it (see [`crate::recover`]).
pub fn resolve_cache_hit(oref: OutputRef, layout: Option<&ArtifactLayout>) -> CacheHit {
    match layout.and_then(|l| l.local_for(&oref.path)) {
        Some(local) => {
            let store = oref.path.clone();
            CacheHit::Store {
                local: OutputRef {
                    path: local.to_string_lossy().into_owned(),
                    ..oref
                },
                store,
            }
        }
        None => CacheHit::Local(oref),
    }
}

/// Apply this run's artifact store to a cache row: the output to read, with
/// a store-backed row registered for fetching.
pub fn accept_cache_hit(
    store: &mut Option<StoreSync>,
    node_id: &str,
    oref: OutputRef,
) -> OutputRef {
    match resolve_cache_hit(oref, store.as_ref().map(|s| &s.layout)) {
        CacheHit::Local(o) => o,
        CacheHit::Store { local, store: at } => {
            if let Some(s) = store.as_mut() {
                s.fetchable.insert(
                    local.path.clone(),
                    (node_id.to_string(), at, local.content_hash.clone()),
                );
            }
            local
        }
    }
}

/// Apply this run's artifact store to a cache decision: cached outputs point
/// at their local mirror.
pub fn localize_decision(
    decision: Decision,
    step: &barca_compile::planner::StreamStep,
    store: &mut Option<StoreSync>,
) -> Decision {
    match decision {
        Decision::Cached {
            oref,
            stale_root,
            held,
        } => Decision::Cached {
            oref: accept_cache_hit(store, &step.step_id.display(), oref),
            stale_root,
            held,
        },
        Decision::Partitioned {
            cached,
            missing,
            refresh,
            cutoff_stopped,
            refreshed,
            stale_root,
        } => Decision::Partitioned {
            cached: cached
                .into_iter()
                .map(|(pdisplay, oref)| {
                    let oref = accept_cache_hit(store, &pdisplay, oref);
                    (pdisplay, oref)
                })
                .collect(),
            missing,
            refresh,
            cutoff_stopped,
            refreshed,
            stale_root,
        },
        run => run,
    }
}

/// How the engine treats cached asset materializations for this invocation.
#[derive(Debug, Clone)]
pub enum CachePolicy {
    /// Normal cache-aware behavior — reuse fresh asset artifacts.
    CacheAware,
    /// Refresh every asset in the target's cone unless its matching success is at/after `since`.
    RefreshAll { since: f64 },
    /// Refresh named assets or coordinates unless their matching success is at/after `since`.
    /// `--refresh a[k=v],a[k=w]` selects a set.
    /// A bare asset name matches the node's base id or its trailing `:name` segment. With
    /// `cascade` (the default) every asset downstream of a named one in the target's cone
    /// re-runs too; without it (`--no-cascade`) all other assets stay cache-aware.
    RefreshSelective {
        names: Vec<String>,
        cascade: bool,
        since: f64,
    },
}

pub use barca_store::store_sync::BLOCKED_ARTIFACT_PATH;

mod step_report;
pub use step_report::{
    computed_by_another_run, env_report, merge_partition_reports, report_for, stale_warning,
};

impl CachePolicy {
    /// Bind the refresh to the original durable request, never to an attempt's start.
    pub fn accepted_at(&mut self, accepted_at: f64) {
        match self {
            Self::CacheAware => {}
            Self::RefreshAll { since } | Self::RefreshSelective { since, .. } => {
                *since = accepted_at
            }
        }
    }

    fn since(&self) -> Option<f64> {
        match self {
            Self::CacheAware => None,
            Self::RefreshAll { since } | Self::RefreshSelective { since, .. } => Some(*since),
        }
    }
}

async fn refresh_satisfied(
    cache: Option<&CacheReader>,
    policy: &CachePolicy,
    node: &str,
    hash: &str,
    artifact: &str,
) -> bool {
    let (Some(cache), Some(since)) = (cache, policy.since()) else {
        return false;
    };
    // Remote ledger answers do not carry success times; never use unrelated local evidence.
    cache.ledger().is_none() && cache.refreshed_since(node, hash, artifact, since).await
}

#[cfg(test)]
mod lookup_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use barca_model::PartitionKey;
    use barca_model::StepId;

    #[test]
    fn step_id_parse_unpartitioned() {
        let sid = StepId::parse("test.py:foo");
        assert_eq!(sid.base_id(), "test.py:foo");
        assert!(sid.partition.is_empty());
        assert_eq!(sid.display(), "test.py:foo");
    }

    #[test]
    fn step_id_parse_partitioned() {
        let sid = StepId::parse("test.py:foo[region=us]");
        assert_eq!(sid.base_id(), "test.py:foo");
        assert_eq!(sid.partition.0.get("region").unwrap(), "us");
        assert_eq!(sid.display(), "test.py:foo[region=us]");
    }

    #[test]
    fn step_id_round_trip() {
        let pk = PartitionKey::from(HashMap::from([
            ("a".to_string(), "1".to_string()),
            ("b".to_string(), "2".to_string()),
        ]));
        let sid = StepId::new("f:x", pk);
        let display = sid.display();
        let parsed = StepId::parse(&display);
        assert_eq!(parsed.base_id(), "f:x");
        assert_eq!(parsed.partition, sid.partition);
    }

    #[test]
    fn compute_run_hash_deterministic() {
        let mut hashes = HashMap::new();
        hashes.insert("upstream".to_string(), "h_up".to_string());

        let h1 = compute_run_hash(
            "def_abc",
            None,
            ["upstream".to_string()].iter(),
            &hashes,
            &HashMap::new(),
            None,
        );
        let h2 = compute_run_hash(
            "def_abc",
            None,
            ["upstream".to_string()].iter(),
            &hashes,
            &HashMap::new(),
            None,
        );
        assert_eq!(h1, h2);
    }

    /// Pinned run hashes computed by barca <= 0.9.0 (before declared env existed). A node that
    /// declares no env must keep exactly these hashes, or every existing cache is invalidated.
    #[test]
    fn run_hash_unchanged_for_nodes_without_env() {
        let mut hashes = HashMap::new();
        hashes.insert("upstream".to_string(), "h_up".to_string());
        assert_eq!(
            compute_run_hash(
                "def_abc",
                None,
                ["upstream".to_string()].iter(),
                &hashes,
                &HashMap::new(),
                None
            ),
            "bc7c6531d8fe3452c9a9ac36fef43665103624231e112b5d87bf20376e2e9288"
        );
        assert_eq!(
            compute_run_hash(
                "def_abc",
                Some("t=X"),
                std::iter::empty::<&String>(),
                &HashMap::new(),
                &HashMap::new(),
                None
            ),
            "7a4d6ec23915f304b5520de445fd04343119f46d664c9737a7edb7ae11babc5d"
        );
    }

    /// Run hashes of whole pipelines. Pinned from barca 0.10.0 (before #178 taught the cone
    /// analysis about bare filenames and `import module` + `module.attr`) up to 0.18, and again
    /// from 0.19.0, which changed what the definition hash covers of the decorator (#283) and
    /// so, once, every run hash. Both sets are checked below: the first shows that nothing but
    /// the decorator's part moved, the second pins what users' caches are keyed by now.
    #[test]
    fn run_hash_unchanged_for_pipelines_without_module_attribute_helpers() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(
            root.join("p.py"),
            r#"import json
from barca import asset
from helpers import compute
from utils.maths import double

RATE = 2


def local_helper(x):
    return x * RATE


@asset()
def plain() -> dict:
    return {"v": 1}


@asset()
def uses_local() -> int:
    return local_helper(3)


@asset()
def uses_from() -> int:
    return compute()


@asset()
def uses_subdir() -> int:
    return double(2)


@asset()
def uses_stdlib_module() -> str:
    return json.dumps({"a": 1})


@asset(inputs={"x": uses_from})
def downstream(x: int) -> int:
    return x + 1
"#,
        )
        .unwrap();
        std::fs::write(
            root.join("helpers.py"),
            "def compute():\n    return 1\n\n\ndef unrelated():\n    return 0\n",
        )
        .unwrap();
        std::fs::create_dir(root.join("utils")).unwrap();
        std::fs::write(
            root.join("utils/maths.py"),
            "def double(x):\n    return x * 2\n",
        )
        .unwrap();

        let file = root.join("p.py").to_string_lossy().to_string();
        let (dag, extracted) = barca_python::load::build_dag_and_extracted_blocking(
            std::slice::from_ref(&file),
            &std::path::PathBuf::from("python3"),
        )
        .unwrap();
        let source = std::fs::read_to_string(&file).unwrap();
        // The definition hash as 0.10 to 0.18 computed it: over the function's text starting
        // at its decorator, as written, with the freshness, the input parameter names, the
        // sinks and the serializer added as JSON.
        let definition_hash_before_0_19 = |node: &barca_model::model::DagNode| {
            let n = extracted
                .iter()
                .find(|n| n.continuity_key() == node.id)
                .unwrap();
            let from_def = &n.source_text[n.source_text.find("def ").unwrap()..];
            let def_at = n.byte_offset + source[n.byte_offset..].find("def ").unwrap();
            let as_written = &source[n.byte_offset..def_at + from_def.len()];
            let metadata = serde_json::json!({
                "kind": n.kind,
                "freshness": n.freshness,
                "inputs": n.inputs.iter().map(|i| &i.param_name).collect::<Vec<_>>(),
                "sinks": n.sinks,
                "serializer": n.artifact_serializer,
            })
            .to_string();
            barca_model::hash::definition_hash(as_written, &n.cone_hash, &metadata)
        };
        let run_hashes = |definition_hash: &dyn Fn(&barca_model::model::DagNode) -> String| {
            let mut hashes: HashMap<String, String> = HashMap::new();
            let mut by_name: Vec<(String, String)> = Vec::new();
            for id in dag.topo_order() {
                let node = dag.get_node(id).unwrap();
                let h = compute_run_hash(
                    &definition_hash(node),
                    None,
                    dag.upstream(id).into_iter(),
                    &hashes,
                    &HashMap::new(),
                    None,
                );
                hashes.insert(id.to_string(), h.clone());
                by_name.push((node.invoke.python().function_name.clone(), h));
            }
            by_name.sort();
            by_name
                .iter()
                .map(|(n, h)| format!("{n} {h}"))
                .collect::<Vec<String>>()
        };

        // 1. The values pinned from 0.10.0. They are still what comes out when the decorator
        //    is hashed as text, so the function text from `def`, the dependency cone and the
        //    run hash itself have not changed.
        assert_eq!(
            run_hashes(&definition_hash_before_0_19),
            [
                "downstream 1c56f2327b95052d761eb9f938de94d7bf6ceb4963f94c5ae7269d8bb70c56e0",
                "plain 951e243083668324e552a72ac14fdaa7a44643e4e3ef612bae42ca99a012f4cd",
                "uses_from 3cfd70e1f1c429d785cbca598dd6c658c516419b1db74fedd6da1f98f5f91b3c",
                "uses_local 20c98bdcb5158223e28ad33f1eb2374383b20e07b6241c31bb6c0d93d90191d9",
                "uses_stdlib_module 38349c33e82697699115193940df0487e7ee4a242b747e20f7b2ddbc153052f4",
                "uses_subdir 6ef456461f6549fe2b0b99a8cacd7ac5eb069530470b5574aac096cfb6b013de",
            ]
        );

        // 2. The values from 0.19.0 on. Every one differs from its 0.10.0 value above for the
        //    same single reason (#283): the definition hash no longer covers the decorator as
        //    text (`@asset()`, `@asset(inputs={"x": uses_from})`) and the freshness, but the
        //    decorator arguments that count, in canonical form (`barca_model::definition`).
        //    `downstream` also differs because its upstream's run hash does. If one of these
        //    moves, every cache entry is recomputed after upgrading: change them only on
        //    purpose, with a release note.
        let got = run_hashes(&|node| node.fingerprint.definition_hash.clone());
        assert_eq!(
            got,
            [
                "downstream 2739276cb72e94eeda531d3f2ffb89928270d6a2e0c3e39d0005196da140ef5e",
                "plain 684e90afadfdefdce36277677510e35283f8593745acddca845bb7fb195fa333",
                "uses_from b2c5f127fa312c98225a8c8ded3932aa22b1843bab930181956d294a60626baf",
                "uses_local 04cb4b3a97b9ce588545f5e148c23504df582d91af40362d885b003f5275b31c",
                "uses_stdlib_module a7487267e78586c6a8f3ffb45f56873a9e320e5d62307dbaff50933145f80012",
                "uses_subdir 3da349ac7a54d3c29b091ac8ee2b1231de4f3678cf9123157da0e8448718ad8f",
            ]
        );
    }

    #[test]
    fn declared_env_changes_the_run_hash() {
        use barca_model::envdeps::{hash_input, resolve_with};
        let names = vec!["SOURCE_CSV".to_string()];
        let hashes = HashMap::new();
        let h = |v: Option<&str>| {
            let vals = resolve_with(&names, |_| v.map(String::from));
            compute_run_hash(
                "def_abc",
                None,
                std::iter::empty::<&String>(),
                &hashes,
                &HashMap::new(),
                hash_input(&vals).as_deref(),
            )
        };
        let none = compute_run_hash(
            "def_abc",
            None,
            std::iter::empty::<&String>(),
            &hashes,
            &HashMap::new(),
            None,
        );
        assert_ne!(h(Some("/a.csv")), h(Some("/b.csv")));
        assert_ne!(h(None), h(Some("")));
        assert_ne!(
            h(None),
            none,
            "declaring a variable (even unset) is part of the identity"
        );
        assert_eq!(h(Some("/a.csv")), h(Some("/a.csv")));
    }

    #[test]
    fn compute_run_hash_changes_with_partition() {
        let hashes = HashMap::new();
        let h1 = compute_run_hash(
            "def_abc",
            None,
            std::iter::empty::<&String>(),
            &hashes,
            &HashMap::new(),
            None,
        );
        let h2 = compute_run_hash(
            "def_abc",
            Some("t=X"),
            std::iter::empty::<&String>(),
            &hashes,
            &HashMap::new(),
            None,
        );
        assert_ne!(h1, h2);
    }

    /// A sensor's output hash is folded into its consumer's run hash; an upstream without an
    /// output entry (every non-sensor) contributes exactly what it did before (#183).
    #[test]
    fn sensor_output_is_folded_into_the_consumer_run_hash() {
        let mut hashes = HashMap::new();
        hashes.insert("upstream".to_string(), "h_up".to_string());
        let with = |out: Option<&str>| {
            let outputs: HashMap<String, String> = out
                .map(|o| HashMap::from([("upstream".to_string(), o.to_string())]))
                .unwrap_or_default();
            compute_run_hash(
                "def_abc",
                None,
                ["upstream".to_string()].iter(),
                &hashes,
                &outputs,
                None,
            )
        };
        // No output entry: the pinned pre-#183 hash.
        assert_eq!(
            with(None),
            "bc7c6531d8fe3452c9a9ac36fef43665103624231e112b5d87bf20376e2e9288"
        );
        assert_ne!(with(Some("etag_v1")), with(None));
        assert_ne!(with(Some("etag_v1")), with(Some("etag_v2")));
        assert_eq!(with(Some("etag_v1")), with(Some("etag_v1")));
    }

    #[test]
    fn sensor_output_reaches_partitioned_consumers_and_fan_ins() {
        let mut hashes = HashMap::new();
        hashes.insert("s".to_string(), "h_s".to_string());
        hashes.insert("p[k=a]".to_string(), "h_pa".to_string());
        let out = |key: &str, v: &str| HashMap::from([(key.to_string(), v.to_string())]);
        // A partitioned consumer of an unpartitioned sensor.
        let keyed = |o: &HashMap<String, String>| {
            compute_run_hash("d", Some("k=a"), ["s"].iter(), &hashes, o, None)
        };
        assert_ne!(keyed(&out("s", "1")), keyed(&out("s", "2")));
        // Partition-aligned and fan-in lookups use the partition's own entry.
        let aligned = |o: &HashMap<String, String>| {
            compute_run_hash("d", Some("k=a"), ["p"].iter(), &hashes, o, None)
        };
        assert_ne!(aligned(&out("p[k=a]", "1")), aligned(&out("p[k=a]", "2")));
        let fan_in = |o: &HashMap<String, String>| {
            compute_run_hash("d", None, ["p"].iter(), &hashes, o, None)
        };
        assert_ne!(fan_in(&out("p[k=a]", "1")), fan_in(&HashMap::new()));
    }
}

#[cfg(test)]
mod dependency_order_tests {
    use super::*;
    use barca_compile::planner::ResourceConfig;

    const CHAINED: &str = r#"
from barca import asset, collect, partitions_from


@asset()
def keys() -> list:
    return ["a", "b", "c"]


@asset(partitions={"region": partitions_from(keys)})
def sales(region: str) -> dict:
    return {"region": region}


@asset(partitions={"region": partitions_from(sales)})
def margin(region: str, sales: dict) -> dict:
    return sales


@asset(inputs={"m": collect(margin)})
def report(m: list) -> int:
    return len(m)
"#;

    /// The phase of `sales` and `margin`, expanded over `keys` for a pool of `pool_size`.
    fn expanded(dag: &Dag, keys: &[&str], pool_size: usize) -> Phase {
        let dir = tempfile::tempdir().unwrap();
        let artifact = dir.path().join("keys.json");
        std::fs::write(&artifact, serde_json::to_string(keys).unwrap()).unwrap();
        let outputs = HashMap::from([(
            "t.py:keys".to_string(),
            OutputRef {
                path: artifact.to_string_lossy().to_string(),
                format: "json".to_string(),
                size_bytes: 0,
                elapsed_seconds: None,
                content_hash: None,
            },
        )]);
        let config = ResourceConfig {
            pool_size,
            concurrency_groups: HashMap::new(),
        };
        let plan = barca_compile::planner::plan_from_dag(dag, &config);
        let phase = plan
            .phases
            .iter()
            .find(|p| {
                let mut steps = p.streams.iter().flat_map(|s| &s.steps);
                steps.any(|st| st.step_id.base_id() == "t.py:margin")
            })
            .expect("a phase with margin");
        barca_compile::dispatch::expand_pending_partitions(dag, phase, &outputs, pool_size)
            .phase
            .expect("expanded")
    }

    /// Run hashes of every key of `sales` and `margin`, hashed in the order `order` gives.
    fn run_hashes<'p>(
        dag: &Dag,
        order: impl Iterator<Item = &'p barca_compile::planner::StreamStep>,
    ) -> Vec<(String, String)> {
        let mut state: HashMap<String, String> =
            HashMap::from([("t.py:keys".to_string(), "h_keys".to_string())]);
        for step in order {
            let def_hash = &dag
                .get_node(step.step_id.base_id())
                .unwrap()
                .fingerprint
                .definition_hash;
            for pk in &step.partition_keys {
                let hash = compute_run_hash(
                    def_hash,
                    Some(&pk.suffix()),
                    step.inputs.values(),
                    &state,
                    &HashMap::new(),
                    None,
                );
                state.insert(pk.display_id(&step.step_id.base), hash);
            }
        }
        let mut hashes: Vec<(String, String)> = state.into_iter().collect();
        hashes.sort();
        hashes
    }

    /// #330: the chunks of `sales` and of `margin` are placed in streams independently, so
    /// stream by stream a key of `margin` can come before the same key of `sales`. In
    /// dependency order it never does, and the run hashes are the same at every pool size.
    #[test]
    fn every_key_of_an_upstream_is_decided_before_any_key_of_its_consumer() {
        let nodes = barca_python::parse::extract_nodes(CHAINED, "t.py").unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        let keys = ["a", "b", "c", "d", "e"];

        let reference = {
            let phase = expanded(&dag, &keys, 64);
            run_hashes(
                &dag,
                in_dependency_order(&dag, &phase)
                    .into_iter()
                    .map(|(_, s)| s),
            )
        };
        assert_eq!(reference.len(), 1 + 2 * keys.len());

        let mut stream_order_differs_somewhere = false;
        for pool_size in 1..=8 {
            let phase = expanded(&dag, &keys, pool_size);
            let ordered = in_dependency_order(&dag, &phase);

            // Every step of the phase, once, with the stream it came from.
            assert_eq!(
                ordered.len(),
                phase.streams.iter().map(|s| s.steps.len()).sum::<usize>()
            );
            for (stream, step) in &ordered {
                assert!(
                    phase.streams[*stream]
                        .steps
                        .iter()
                        .any(|st| std::ptr::eq(st, *step))
                );
            }
            let bases: Vec<&str> = ordered.iter().map(|(_, s)| s.step_id.base_id()).collect();
            let last_sales = bases.iter().rposition(|b| *b == "t.py:sales").unwrap();
            let first_margin = bases.iter().position(|b| *b == "t.py:margin").unwrap();
            assert!(last_sales < first_margin, "pool of {pool_size}: {bases:?}");

            assert_eq!(
                run_hashes(&dag, ordered.into_iter().map(|(_, s)| s)),
                reference,
                "pool of {pool_size}"
            );

            // What the run loop used to do: stream by stream.
            let by_stream = phase.streams.iter().flat_map(|s| &s.steps);
            if run_hashes(&dag, by_stream) != reference {
                stream_order_differs_somewhere = true;
            }
        }
        assert!(
            stream_order_differs_somewhere,
            "stream order gave the reference hashes at every pool size: this test no longer \
             covers #330"
        );
    }
}

#[cfg(test)]
mod upstream_boundary_tests {
    use super::*;
    use barca_compile::planner::{ResourceConfig, StreamStep};

    const STATIC: &str = r#"
from barca import asset, collect, partitions
@asset(partitions={"k": partitions(["a", "b", "c"])})
def part(k: str) -> str:
    return k
@asset(inputs={"values": collect(part)})
def report(values: list) -> int:
    return len(values)
"#;

    fn planned(pool: usize) -> (Dag, Vec<Phase>) {
        let nodes = barca_python::parse::extract_nodes(STATIC, "t.py").unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        let plan = barca_compile::planner::plan_from_dag(
            &dag,
            &ResourceConfig {
                pool_size: pool,
                concurrency_groups: HashMap::new(),
            },
        );
        (dag, plan.phases)
    }
    fn step(phases: &[Phase], base: &str) -> StreamStep {
        phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .find(|s| s.step_id.base_id() == base)
            .unwrap()
            .clone()
    }
    fn partial_hashes() -> HashMap<String, String> {
        HashMap::from([
            ("t.py:part[k=a]".into(), "hash-a".into()),
            ("t.py:part[k=c]".into(), "hash-c".into()),
        ])
    }

    #[tokio::test]
    async fn partial_upstream_cannot_hit_a_persisted_partial_cache_row() {
        let (dag, phases) = planned(2);
        let consumer = step(&phases, "t.py:report");
        let mut state = DecideState {
            run_hashes: partial_hashes(),
            ..Default::default()
        };
        for phase in &phases {
            state.register_phase(phase);
        }
        let missing = "t.py:part[k=b]";
        assert!(!state.run_hashes.contains_key(missing));
        let definition = &dag
            .get_node("t.py:report")
            .unwrap()
            .fingerprint
            .definition_hash;
        let partial = compute_run_hash(
            definition,
            None,
            consumer.inputs.values(),
            &state.run_hashes,
            &HashMap::new(),
            None,
        );
        let mut complete = state.run_hashes.clone();
        complete.insert(missing.into(), "hash-b".into());
        let full = compute_run_hash(
            definition,
            None,
            consumer.inputs.values(),
            &complete,
            &HashMap::new(),
            None,
        );
        assert_ne!(partial, full);
        let dir = tempfile::tempdir().unwrap();
        let artifact = dir.path().join("incomplete.json");
        std::fs::write(&artifact, "2").unwrap();
        let output = OutputRef {
            path: artifact.display().to_string(),
            format: "json".into(),
            size_bytes: 1,
            elapsed_seconds: None,
            content_hash: None,
        };
        let db_path = dir.path().join("metadata.db").display().to_string();
        db::init_db(&db_path).await.unwrap();
        db::persist_outputs(
            &db_path,
            &HashMap::from([("t.py:report".into(), output.clone())]),
            &HashMap::from([("t.py:report".into(), partial.clone())]),
        )
        .await
        .unwrap();
        let cache = CacheReader::open(&db_path).await.unwrap();
        let result = decide_step(
            &dag,
            &CachePolicy::CacheAware,
            Some(&cache),
            &mut state,
            &consumer,
        )
        .await;
        let error = match result {
            Err(error) => error.to_string(),
            Ok(_) => panic!("partial upstream hashes must not reach the cache"),
        };
        assert!(
            error.contains("missing upstream run hash 't.py:part[k=b]'"),
            "{error}"
        );
        assert!(!state.run_hashes.contains_key("t.py:report"));
        assert!(!state.run_hashes.contains_key(missing));
        // The tempting row exists; refusal happens before a consumer hash/cache decision.
        assert_eq!(
            lookup_in(Some(&cache), "t.py:report", &partial)
                .await
                .unwrap()
                .path,
            output.path
        );
    }
    fn registered(phases: &[Phase]) -> DecideState {
        let mut state = DecideState::default();
        for phase in phases {
            state.register_phase(phase);
        }
        state
    }

    #[test]
    fn missing_registration_and_wholly_absent_hashes_are_distinct() {
        let (_, phases) = planned(2);
        let consumer = step(&phases, "t.py:report");
        let error = DecideState::default()
            .require_upstream_hashes(&consumer)
            .unwrap_err()
            .to_string();
        assert!(error.contains("no registered expanded steps"), "{error}");
        let mut state = registered(&phases);
        let error = state
            .require_upstream_hashes(&consumer)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("no upstream run hashes are available; first missing 't.py:part[k=a]'"),
            "{error}"
        );
        state.run_hashes.insert("t.py:part[k=c]".into(), "c".into());
        let error = state
            .require_upstream_hashes(&consumer)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("missing upstream run hash 't.py:part[k=a]'"),
            "{error}"
        );
    }

    #[test]
    fn recovery_subsets_cannot_shrink_manifest_and_new_keys_invalidate_completeness() {
        let (_, phases) = planned(1);
        let consumer = step(&phases, "t.py:report");
        let mut subset = phases.clone();
        for st in subset
            .iter_mut()
            .flat_map(|p| &mut p.streams)
            .flat_map(|s| &mut s.steps)
        {
            st.partition_keys.retain(|key| key.suffix() != "k=b");
        }
        // A legitimately selected subset defines its own complete manifest.
        let mut selected = registered(&subset);
        selected.run_hashes = partial_hashes();
        selected.require_upstream_hashes(&consumer).unwrap();
        assert!(selected.complete_upstreams.contains("t.py:part"));
        // Additional expanded identities invalidate that memo; subset registration cannot undo it.
        for phase in &phases {
            selected.register_phase(phase);
        }
        for phase in &subset {
            selected.register_phase(phase);
        }
        let error = selected
            .require_upstream_hashes(&consumer)
            .unwrap_err()
            .to_string();
        assert!(error.contains("t.py:part[k=b]"), "{error}");
        selected
            .run_hashes
            .insert("t.py:part[k=b]".into(), "b".into());
        selected.require_upstream_hashes(&consumer).unwrap();
    }

    #[tokio::test]
    async fn complete_decisions_retain_hashes_across_worker_chunks() {
        let mut reference = None;
        for pool in [1, 2, 64] {
            let (dag, phases) = planned(pool);
            let mut state = DecideState::default();
            for phase in &phases {
                state.register_phase(phase);
                for (_, st) in in_dependency_order(&dag, phase) {
                    decide_step(&dag, &CachePolicy::CacheAware, None, &mut state, st)
                        .await
                        .unwrap();
                }
            }
            let consumer = step(&phases, "t.py:report");
            let expected = compute_run_hash(
                &dag.get_node("t.py:report")
                    .unwrap()
                    .fingerprint
                    .definition_hash,
                None,
                consumer.inputs.values(),
                state.run_hashes(),
                &HashMap::new(),
                None,
            );
            assert_eq!(state.run_hashes["t.py:report"], expected);
            let mut hashes: Vec<_> = state.run_hashes.into_iter().collect();
            hashes.sort();
            if let Some(previous) = &reference {
                assert_eq!(&hashes, previous);
            } else {
                reference = Some(hashes);
            }
        }
    }

    const DERIVED: &str = r#"
from barca import asset, collect, partitions_from
@asset()
def keys() -> list:
    return ["a", "b", "c"]
@asset(partitions={"k": partitions_from(keys)})
def part(k: str) -> str:
    return k
@asset(partitions={"k": partitions_from(keys)}, inputs={"part": part})
def aligned(k: str, part: str) -> str:
    return part
@asset(inputs={"values": collect(aligned)})
def report(values: list) -> int:
    return len(values)
"#;

    fn derived(keys: &[&str], pool: usize) -> (Dag, Vec<Phase>) {
        let dag = barca_python::link::build(
            &barca_python::parse::extract_nodes(DERIVED, "t.py").unwrap(),
        )
        .unwrap();
        let plan = barca_compile::planner::plan_from_dag(
            &dag,
            &ResourceConfig {
                pool_size: pool,
                concurrency_groups: HashMap::new(),
            },
        );
        let dir = tempfile::tempdir().unwrap();
        let artifact = dir.path().join("keys.json");
        std::fs::write(&artifact, serde_json::to_string(keys).unwrap()).unwrap();
        let outputs = HashMap::from([(
            "t.py:keys".into(),
            OutputRef {
                path: artifact.display().to_string(),
                format: "json".into(),
                size_bytes: 0,
                elapsed_seconds: None,
                content_hash: None,
            },
        )]);
        let phases = plan
            .phases
            .iter()
            .map(|phase| {
                barca_compile::dispatch::expand_pending_partitions(&dag, phase, &outputs, pool)
                    .phase
                    .unwrap_or_else(|| phase.clone())
            })
            .collect();
        (dag, phases)
    }

    #[tokio::test]
    async fn aligned_key_present_does_not_allow_another_expanded_chunk_to_be_missing() {
        for pool in [1, 2, 64] {
            let (dag, phases) = derived(&["a", "b", "c"], pool);
            let mut state = registered(&phases);
            state.run_hashes = partial_hashes();
            state.run_hashes.insert("t.py:keys".into(), "keys".into());
            let consumer = step(&phases, "t.py:aligned");
            let error = match decide_step(
                &dag,
                &CachePolicy::RefreshAll {
                    since: barca_model::time::now_secs_f64(),
                },
                None,
                &mut state,
                &consumer,
            )
            .await
            {
                Err(error) => error.to_string(),
                Ok(_) => panic!("partial chunk accepted"),
            };
            assert!(error.contains("t.py:part[k=b]"), "{error}");
            assert!(
                !state
                    .run_hashes
                    .keys()
                    .any(|id| id.starts_with("t.py:aligned"))
            );
        }
    }

    #[tokio::test]
    async fn expanded_previous_phases_and_zero_keys_preserve_actual_identities() {
        for keys in [vec!["a", "b", "c"], vec![]] {
            let mut reference = None;
            for pool in [1, 2, 64] {
                let (dag, phases) = derived(&keys, pool);
                let mut state = DecideState::default();
                for phase in &phases {
                    state.register_phase(phase);
                    for (_, st) in in_dependency_order(&dag, phase) {
                        decide_step(&dag, &CachePolicy::CacheAware, None, &mut state, st)
                            .await
                            .unwrap();
                    }
                }
                if keys.is_empty() {
                    assert_eq!(
                        state.expected_steps["t.py:part"],
                        BTreeSet::from(["t.py:part".into()])
                    );
                    assert!(state.run_hashes.contains_key("t.py:part"));
                }
                let mut hashes: Vec<_> = state.run_hashes.into_iter().collect();
                hashes.sort();
                if let Some(previous) = &reference {
                    assert_eq!(&hashes, previous);
                } else {
                    reference = Some(hashes);
                }
            }
        }
    }
    #[tokio::test]
    async fn bracketed_canonical_paths_register_complete_partition_identities() {
        for file in [
            "pipeline[old].py",
            "folder[old]/pipeline.py",
            "folder[old]/pipeline[old].py",
        ] {
            let nodes = barca_python::parse::extract_nodes(STATIC, file).unwrap();
            let dag = barca_python::link::build(&nodes).unwrap();
            let plan = barca_compile::planner::plan_from_dag(
                &dag,
                &ResourceConfig {
                    pool_size: 2,
                    concurrency_groups: HashMap::new(),
                },
            );
            let upstream = format!("{file}:part");
            let consumer_id = format!("{file}:report");
            let consumer = step(&plan.phases, &consumer_id);
            assert_eq!(consumer.inputs["values"], upstream);
            let mut state = registered(&plan.phases);
            for key in ["a", "c"] {
                state
                    .run_hashes
                    .insert(format!("{upstream}[k={key}]"), format!("hash-{key}"));
            }
            let error = state
                .require_upstream_hashes(&consumer)
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(&format!("missing upstream run hash '{upstream}[k=b]'")),
                "{error}"
            );
            state
                .run_hashes
                .insert(format!("{upstream}[k=b]"), "hash-b".into());
            let expected = compute_run_hash(
                &dag.get_node(&consumer_id)
                    .unwrap()
                    .fingerprint
                    .definition_hash,
                None,
                consumer.inputs.values(),
                state.run_hashes(),
                &HashMap::new(),
                None,
            );
            let (decided, _) =
                decide_step(&dag, &CachePolicy::CacheAware, None, &mut state, &consumer)
                    .await
                    .unwrap();
            assert_eq!(decided.run_hashes[&consumer_id], expected);
            assert!(state.complete_upstreams.contains(&upstream));
        }
    }

    const LEDGER: &str = r#"
from barca import asset, sensor
@asset()
def a() -> int:
    return 1
@asset(inputs={"a": a})
def b(a: int) -> int:
    return a + 1
@sensor()
def s() -> int:
    return 1
@asset(inputs={"s": s})
def c(s: int) -> int:
    return s
@asset(inputs={"c": c})
def d(c: int) -> int:
    return c
"#;

    #[test]
    fn cone_keys_are_the_run_hashes_a_run_computes_except_below_a_sensor() {
        let nodes = barca_python::parse::extract_nodes(LEDGER, "t.py").unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        let phases = barca_compile::planner::plan_from_dag(
            &dag,
            &ResourceConfig {
                pool_size: 2,
                concurrency_groups: HashMap::new(),
            },
        )
        .phases;
        let keys: HashMap<String, String> = cone_keys(&dag, &phases).into_iter().collect();
        let mut ids: Vec<&str> = keys.keys().map(String::as_str).collect();
        ids.sort();
        // `s` is a sensor (never a cache hit) and its output is part of `c`'s and `d`'s hashes.
        assert_eq!(ids, ["t.py:a", "t.py:b"]);

        // The decisions of a run compute the same hashes.
        let mut state = DecideState::default();
        for phase in &phases {
            state.register_phase(phase);
            for (_, step) in in_dependency_order(&dag, phase) {
                if step.step_id.base_id() == "t.py:s" {
                    state.sensor_outputs.insert("t.py:s".into(), "out".into());
                }
                hash_step(&dag, &mut state, step).unwrap();
            }
        }
        assert_eq!(keys["t.py:a"], state.run_hashes()["t.py:a"]);
        assert_eq!(keys["t.py:b"], state.run_hashes()["t.py:b"]);

        // Once the sensor has run, the phase that decides `c` asks for it.
        let mut state = DecideState::default();
        state.sensor_outputs.insert("t.py:s".into(), "out".into());
        let mut asked = Vec::new();
        for phase in &phases {
            state.register_phase(phase);
            asked.extend(phase_keys(&dag, phase, &state));
            for (_, step) in in_dependency_order(&dag, phase) {
                hash_step(&dag, &mut state, step).unwrap();
            }
        }
        let asked: HashMap<String, String> = asked.into_iter().collect();
        assert!(
            !asked.contains_key("t.py:s"),
            "sensors are never asked about"
        );
        for id in ["t.py:a", "t.py:b", "t.py:c", "t.py:d"] {
            assert_eq!(asked[id], state.run_hashes()[id], "{id}");
        }
    }
}

/// `@asset(cutoff=True)` (#628): what its consumers' run hashes fold in.
#[cfg(test)]
mod cutoff_tests {
    use super::*;
    use barca_compile::planner::ResourceConfig;

    const PIPELINE: &str = r#"
from barca import asset, collect, partitions

@asset(cutoff=True)
def dims() -> dict:
    return {"a": 1}

@asset(inputs={"dims": dims}, partitions={"c": partitions(["x", "y"])})
def per_key(c: str, dims: dict) -> dict:
    return {"c": c}

@asset(partitions={"c": partitions(["x", "y"])}, cutoff=True)
def keyed(c: str) -> str:
    return c

@asset(inputs={"k": keyed}, partitions={"c": partitions(["x", "y"])})
def aligned(c: str, k: str) -> str:
    return k

@asset(inputs={"ks": collect(keyed)})
def fan_in(ks: dict) -> int:
    return len(ks)

@asset()
def plain() -> int:
    return 1

@asset(inputs={"p": plain})
def below_plain(p: int) -> int:
    return p
"#;

    fn dag() -> Dag {
        let nodes = barca_python::parse::extract_nodes(PIPELINE, "t.py").unwrap();
        barca_python::link::build(&nodes).unwrap()
    }

    fn step(phases: &[Phase], base: &str) -> barca_compile::planner::StreamStep {
        phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .find(|s| s.step_id.base_id() == base)
            .unwrap()
            .clone()
    }

    fn phase_of(phases: &[Phase], base: &str) -> usize {
        phases
            .iter()
            .position(|p| {
                p.streams
                    .iter()
                    .flat_map(|s| &s.steps)
                    .any(|s| s.step_id.base_id() == base)
            })
            .unwrap()
    }

    fn planned() -> (Dag, Vec<Phase>) {
        let dag = dag();
        let plan = barca_compile::planner::plan_from_dag(
            &dag,
            &ResourceConfig {
                pool_size: 1,
                concurrency_groups: HashMap::new(),
            },
        );
        (dag, plan.phases)
    }

    /// The run hash of `base` (unpartitioned) or of its key `c=x`, given `dims` and each key of
    /// `keyed` hashed under `upstream` run hashes and with `outputs` recorded for them.
    fn hash_of(
        base: &str,
        upstream: &HashMap<String, String>,
        outputs: &HashMap<String, String>,
    ) -> String {
        let (dag, phases) = planned();
        let mut state = DecideState::default();
        for phase in &phases {
            state.register_phase(phase);
        }
        state.run_hashes = upstream.clone();
        state.complete_upstreams = upstream
            .keys()
            .map(|k| k.split('[').next().unwrap().to_string())
            .collect();
        state.sensor_outputs = outputs.clone();
        let hashed = hash_step(&dag, &mut state, &step(&phases, base)).unwrap();
        let id = if hashed.partition_keys.is_empty() {
            base.to_string()
        } else {
            format!("{base}[c=x]")
        };
        hashed
            .run_hashes
            .get(&id)
            .unwrap_or_else(|| panic!("{id} not in {:?}", hashed.run_hashes.keys()))
            .clone()
    }

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn upstreams(dims: &str, kx: &str, ky: &str) -> HashMap<String, String> {
        map(&[
            ("t.py:dims", dims),
            ("t.py:keyed[c=x]", kx),
            ("t.py:keyed[c=y]", ky),
        ])
    }

    #[test]
    fn the_cutoff_argument_is_read_and_only_true_or_false_is_accepted() {
        let dag = dag();
        assert!(is_cutoff(&dag, "t.py:dims"));
        assert!(is_cutoff(&dag, "t.py:keyed"));
        assert!(!is_cutoff(&dag, "t.py:plain"));
        assert!(folds_output(&dag, "t.py:dims"));
        assert!(!folds_output(&dag, "t.py:plain"));
        // A cutoff asset is still checked for new bytes under the same run hash.
        assert!(checks_bytes(dag.get_node("t.py:dims").unwrap()));
        for bad in ["1", "\"yes\"", "None", "FLAG"] {
            let source = format!(
                "from barca import asset\n@asset(cutoff={bad})\ndef a() -> int:\n    return 1\n"
            );
            let err = barca_python::parse::extract_nodes(&source, "t.py").unwrap_err();
            assert!(
                err.to_string().contains("cutoff= must be True or False"),
                "{bad}: {err}"
            );
        }
        // Not an argument of @sensor or @task.
        let source = "from barca import task\n@task(cutoff=True)\ndef t() -> None:\n    pass\n";
        assert!(barca_python::parse::extract_nodes(source, "t.py").is_err());
    }

    #[test]
    fn cutoff_does_not_change_the_assets_own_definition_hash() {
        let with = dag()
            .get_node("t.py:dims")
            .unwrap()
            .fingerprint
            .definition_hash
            .clone();
        let source = PIPELINE.replacen("@asset(cutoff=True)\ndef dims", "@asset()\ndef dims", 1);
        let nodes = barca_python::parse::extract_nodes(&source, "t.py").unwrap();
        let without = barca_python::link::build(&nodes).unwrap();
        let without = without.get_node("t.py:dims").unwrap();
        assert!(!without.decl.cutoff);
        assert_eq!(with, without.fingerprint.definition_hash);
    }

    #[test]
    fn a_consumer_folds_in_the_cutoff_output_instead_of_its_run_hash() {
        let out = map(&[("t.py:dims", "bytes1")]);
        // A rerun of `dims` under a new run hash that writes the same bytes: the same hash.
        let before = hash_of("t.py:per_key", &upstreams("h1", "kx", "ky"), &out);
        let rerun = hash_of("t.py:per_key", &upstreams("h2", "kx", "ky"), &out);
        assert_eq!(before, rerun);
        // New bytes: a new hash.
        let changed = hash_of(
            "t.py:per_key",
            &upstreams("h1", "kx", "ky"),
            &map(&[("t.py:dims", "bytes2")]),
        );
        assert_ne!(before, changed);
        // Without a recorded output (a result from before barca hashed outputs), the run hash
        // counts, as without cutoff: a new run hash is a new input.
        let none = HashMap::new();
        assert_ne!(
            hash_of("t.py:per_key", &upstreams("h1", "kx", "ky"), &none),
            hash_of("t.py:per_key", &upstreams("h2", "kx", "ky"), &none)
        );
        assert_ne!(
            hash_of("t.py:per_key", &upstreams("h1", "kx", "ky"), &none),
            before
        );
    }

    #[test]
    fn an_upstream_without_cutoff_still_counts_by_its_run_hash() {
        let hashes = map(&[("t.py:plain", "h1")]);
        let other = map(&[("t.py:plain", "h2")]);
        assert_ne!(
            hash_of("t.py:below_plain", &hashes, &HashMap::new()),
            hash_of("t.py:below_plain", &other, &HashMap::new())
        );
    }

    #[test]
    fn a_partitioned_cutoff_asset_cuts_off_per_key() {
        let out = |x: &str, y: &str| map(&[("t.py:keyed[c=x]", x), ("t.py:keyed[c=y]", y)]);
        // `aligned[c=x]` reads `keyed[c=x]` only: its run hash and `c=y`'s bytes do not count.
        let base = hash_of(
            "t.py:aligned",
            &upstreams("d", "kx1", "ky1"),
            &out("bx", "by"),
        );
        assert_eq!(
            base,
            hash_of(
                "t.py:aligned",
                &upstreams("d", "kx2", "ky2"),
                &out("bx", "by2")
            )
        );
        assert_ne!(
            base,
            hash_of(
                "t.py:aligned",
                &upstreams("d", "kx1", "ky1"),
                &out("bx2", "by")
            )
        );
    }

    #[test]
    fn a_fan_in_of_a_cutoff_asset_sees_which_key_wrote_which_bytes() {
        let out = |x: &str, y: &str| map(&[("t.py:keyed[c=x]", x), ("t.py:keyed[c=y]", y)]);
        let base = hash_of("t.py:fan_in", &upstreams("d", "kx", "ky"), &out("b1", "b2"));
        // Every key reran with the same bytes: cached.
        assert_eq!(
            base,
            hash_of(
                "t.py:fan_in",
                &upstreams("d", "kx2", "ky2"),
                &out("b1", "b2")
            )
        );
        // The keys swapped their bytes: `collect` hands a different dict.
        assert_ne!(
            base,
            hash_of("t.py:fan_in", &upstreams("d", "kx", "ky"), &out("b2", "b1"))
        );
        // One key changed.
        assert_ne!(
            base,
            hash_of("t.py:fan_in", &upstreams("d", "kx", "ky"), &out("b1", "b3"))
        );
    }

    #[test]
    fn the_cutoff_token_cannot_be_mistaken_for_a_run_hash_or_another_key() {
        assert_eq!(cutoff_token("", "abc"), "cutoff:abc");
        assert_eq!(cutoff_token("[c=x]", "abc"), "cutoff[c=x]:abc");
        assert_ne!(cutoff_token("[c=x]", "abc"), cutoff_token("[c=y]", "abc"));
        let tokens = upstream_tokens(
            "t.py:dims",
            None,
            &map(&[("t.py:dims", "h")]),
            &map(&[("t.py:dims", "abc")]),
            true,
        );
        assert_eq!(tokens, vec!["cutoff:abc".to_string()]);
        // The same output folded by a sensor or a `Manual` asset keeps its run hash.
        let tokens = upstream_tokens(
            "t.py:dims",
            None,
            &map(&[("t.py:dims", "h")]),
            &map(&[("t.py:dims", "abc")]),
            false,
        );
        assert_eq!(tokens, vec!["h+output:abc".to_string()]);
    }

    #[test]
    fn consumers_of_a_cutoff_asset_are_planned_after_it() {
        let (dag, phases) = planned();
        assert!(phase_of(&phases, "t.py:per_key") > phase_of(&phases, "t.py:dims"));
        assert!(phase_of(&phases, "t.py:aligned") > phase_of(&phases, "t.py:keyed"));
        assert!(phase_of(&phases, "t.py:fan_in") > phase_of(&phases, "t.py:keyed"));
        // And the ledger is asked for them in their own phase, not before anything runs.
        let keys = cone_keys(&dag, &phases);
        assert!(keys.iter().any(|(id, _)| id == "t.py:plain"));
        assert!(
            !keys
                .iter()
                .any(|(id, _)| id.starts_with("t.py:per_key") || id.starts_with("t.py:dims"))
        );
    }

    #[tokio::test]
    async fn a_refresh_cascade_stops_at_a_cutoff_asset() {
        let (dag, phases) = planned();
        let mut state = DecideState::default();
        for phase in &phases {
            state.register_phase(phase);
        }
        let policy = CachePolicy::RefreshSelective {
            since: barca_model::time::now_secs_f64(),
            names: vec!["dims".to_string()],
            cascade: true,
        };
        let (_, d) = decide_step(&dag, &policy, None, &mut state, &step(&phases, "t.py:dims"))
            .await
            .unwrap();
        assert!(matches!(d, Decision::Run(RunReason::Refresh)));
        state
            .sensor_outputs
            .insert("t.py:dims".into(), "bytes".into());
        let (_, d) = decide_step(
            &dag,
            &policy,
            None,
            &mut state,
            &step(&phases, "t.py:per_key"),
        )
        .await
        .unwrap();
        // Decided by the bytes `dims` wrote: no cache here, so it runs as not materialized,
        // not as part of the cascade.
        assert!(
            matches!(&d, Decision::Partitioned { cached, missing, .. } if cached.is_empty() && missing.len() == 2)
        );
        assert!(!state.refreshed_ids.contains("t.py:per_key"));
    }
}
