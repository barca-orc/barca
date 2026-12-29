//! Cache checking — run_hash computation and partition-aligned lookups.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

mod sorted_inputs;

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
    compute_run_hash_reading(
        def_hash,
        partition_key,
        upstream_ids.map(|uid| (uid, false)),
        cached_run_hashes,
        outputs,
        env,
        extra,
        dag,
    )
}

/// [`compute_run_hash_with`] where each upstream says whether the step reads it whole (a
/// `collect()`, `StreamStep::reads`): such an upstream contributes every key's token, also
/// when it has the step's own key, so that a change of any of its keys changes the hash of
/// every key that collects it (#1411). An upstream not read whole contributes its own key
/// where it has it, as [`upstream_tokens`] says.
#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_run_hash_reading(
    def_hash: &str,
    partition_key: Option<&str>,
    upstreams: impl Iterator<Item = (impl AsRef<str>, bool)>,
    cached_run_hashes: &HashMap<String, String>,
    outputs: &HashMap<String, String>,
    env: Option<&str>,
    extra: Vec<String>,
    dag: Option<&Dag>,
) -> String {
    let mut upstream_hashes: Vec<String> = extra;
    for (uid, whole) in upstreams {
        let uid = uid.as_ref();
        upstream_hashes.extend(upstream_tokens(
            uid,
            if whole { None } else { partition_key },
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
/// partition's for a fan-in. Empty when nothing is known for it. A `collect()` is asked for
/// with no `partition_key`: it reads every key, also of an upstream that has the step's own.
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
use barca_model::BarcaError;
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
    /// Given a value for this request (`barca evaluate`): the supplied value is read.
    Given,
    /// An input outside what `barca evaluate` computes: the result the project recorded.
    Recorded,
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
            Held::Given => "given: the value supplied with this request is read in its place",
            Held::Recorded => {
                "read as recorded: an input outside what is evaluated is never computed; \
                 `barca get` it to bring it up to date"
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
    pins: &barca_store::pins::Snapshot,
) -> Result<Option<ReadAsIs>, barca_model::BarcaError> {
    if !step.partition_keys.is_empty() || !step.step_id.partition.is_empty() {
        return Ok(None);
    }
    let Some(cache) = cache else {
        return Ok(None);
    };
    let base = step.step_id.base_id();
    let pin = pins.get(base)?;
    let found = match pin.as_ref() {
        Some(pin) => crate::pin::materialization(Some(cache), pins, pin)
            .await?
            .map(|output| (pin.run_hash.clone(), output)),
        None if crate::pin::pins_itself(dag, base) => db::latest_success(cache, base)
            .await
            .map(|latest| (latest.run_hash, latest.output)),
        None => None,
    };
    let Some((run_hash, output)) = found else {
        return Ok(None);
    };
    let display_id = step.step_id.display();
    let stale = !matches!(decision, Decision::Cached { .. })
        || step.run_hashes.get(&display_id) != Some(&run_hash);
    state.run_hashes.insert(display_id.clone(), run_hash);
    record_output(dag, state, &display_id, output.content_hash.as_ref());
    Ok(Some(ReadAsIs {
        pinned: pin.is_some(),
        stale,
    }))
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
    // Ordinary execution keeps hashes monotonically. A streamed prediction holds and
    // releases only the hashes needed by its current window.
    run_hashes: HashMap<String, String>,
    /// Completed streamed domains read whole in this phase, with bounded disk cursors.
    fan_in: HashMap<String, std::sync::Arc<barca_store::sorted_tokens::SortedTokens>>,
    /// Why the steps decided to run so far run (#925, [`crate::plan_reasons`]).
    pub plan_tally: crate::plan_tally::PlanTally,
    expected_steps: BTreeMap<String, BTreeSet<String>>,
    /// Keys a dry run predicts would run, per base id (display ids): every one, not the
    /// report's preview, for a node's key grid (`GET /assets/{name}/partitions/grid`).
    pub(crate) will_run: ExpandedMembership,
    complete_upstreams: HashSet<String>,
    /// Nodes whose complete domain was registered before per-key decisions begin.
    keywise: HashSet<String>,
    validated_refresh: HashSet<String>,
    /// Whole-asset-only refreshes share roots by base; coordinate refreshes spill per key.
    pub(crate) uniform_refresh: bool,
    /// Refreshed display ids, or one base for a uniform whole-asset streamed refresh.
    pub(crate) refreshed_ids: std::collections::HashSet<String>,
    /// Refreshed display id -> the `--refresh` name it was refreshed for (itself, or the named
    /// upstream it cascaded from). Streamed whole-asset refreshes keep one root per base.
    pub(crate) cascade_roots: HashMap<String, String>,
    pub(crate) stale_cached: HashMap<String, String>,
    /// First refresh/stale contributor of each streamed whole input held for this phase.
    pub(crate) whole_stale: HashMap<String, String>,
    pub(crate) whole_refresh: HashMap<String, String>,
    /// Sensor or `Manual` asset step (display id, [`folds_output`]) -> content hash of its
    /// output, folded into each consumer's run hash (#183, #548). A real run fills it as such a
    /// step finishes (it runs in an earlier phase than its consumers) or is served from cache;
    /// a dry run seeds it from each one's last recorded output.
    pub sensor_outputs: HashMap<String, String>,
    /// Streamed sensor bases with output evidence retained on disposable storage.
    pub(crate) sensor_output_bases: HashSet<String>,
    pub sensor_previous: HashMap<String, OutputRef>,
    /// On a server whose scheduler is running, for a run it did not start: when a tick that
    /// polls each sensor was last due ([`crate::schedule::last_due`]), by base id.
    pub polled_due: HashMap<String, chrono::DateTime<chrono::Utc>>,
    /// The sensors of this run read as the scheduler last polled them, with that observation,
    /// by display id.
    pub read_sensors: HashMap<String, OutputRef>,
    /// `Manual` nodes read as they are in this run (RFC-0008), by base id.
    pub pinned: HashMap<String, crate::pin::Pin>,
    partition_pins: Option<std::sync::Arc<barca_store::pins::Snapshot>>,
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
    /// Nodes a prediction decides a window of keys at a time ([`crate::stream`], #656), by
    /// base id. Their keys are not registered and their run hashes are in `run_hashes` only
    /// while something is hashed against them: the prediction puts there what a step reads
    /// before it is decided ([`Self::hold_hash`]) and takes it away after.
    pub(crate) streamed: HashSet<String>,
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
    /// Use the request's immutable pin policy for every expanded window.
    pub fn use_pin_snapshot(&mut self, pins: std::sync::Arc<barca_store::pins::Snapshot>) {
        self.partition_pins = Some(pins);
    }

    /// The token a dict source's value adds to the run hash of `partition` (a partition key's
    /// dimensions) of step `base`, by source id. Empty for a step without a dict source.
    pub(crate) fn keyed_tokens(
        &self,
        base: &str,
        partition: &barca_model::model::PartitionKey,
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

/// The run hash a prediction gives each step, for a caller that reads results by it.
#[derive(Default)]
pub struct KeyHashes {
    /// The nodes (base ids) whose hashes are wanted; every node when `None`.
    pub of: Option<std::collections::HashSet<String>>,
    /// Hand back the hash of a step only when a run would take its result from the cache.
    /// The caller reads results by these hashes: a step predicted to run has no hash, whether
    /// nothing is recorded at its hash or what is recorded is gone (evicted, its file
    /// deleted), and the results of the nodes `of` names are looked for as those a command
    /// returns are ([`crate::recover`]). With every node (`of` is `None`) a result is looked
    /// for only where the prediction already does.
    pub cached: bool,
    /// Display id -> run hash, once the prediction is made.
    pub hashes: HashMap<String, String>,
}

impl KeyHashes {
    pub(crate) fn wants(&self, base: &str) -> bool {
        self.of.as_ref().is_none_or(|of| of.contains(base))
    }
}

impl DecideState {
    pub fn seed_fresh(
        &mut self,
        dag: &Dag,
        step: &barca_compile::planner::StreamStep,
        id: &str,
        hash: String,
        content: Option<&String>,
    ) {
        self.register_steps(std::iter::once(step));
        self.run_hashes.insert(id.to_owned(), hash);
        record_output(dag, self, id, content);
    }
    /// The membership and, per base id, the keys predicted to run ([`Self::will_run`]).
    pub(crate) fn into_key_sets(self) -> (ExpandedMembership, ExpandedMembership) {
        (self.expected_steps, self.will_run)
    }

    /// Drop the expanded membership and refresh propagation evidence after the last
    /// execution decision. Terminal recording still reads hashes and input components.
    pub fn finish_decisions(&mut self) {
        self.expected_steps.clear();
        self.refreshed_ids = Default::default();
        self.cascade_roots = Default::default();
        self.stale_cached = Default::default();
        self.pinned = Default::default();
        self.partition_pins = None;
        self.sensor_previous = Default::default();
        self.read_sensors = Default::default();
    }

    /// Consume a finished run's decisions, keeping only the hashes protected during GC.
    pub fn into_run_hashes(self) -> HashMap<String, String> {
        self.run_hashes
    }

    pub fn run_hashes(&self) -> &HashMap<String, String> {
        &self.run_hashes
    }

    /// Put the run hash of `id`, a step of a [`Self::streamed`] node, where what reads it is
    /// hashed against it.
    pub(crate) fn hold_hash(&mut self, id: String, hash: String) {
        self.run_hashes.insert(id, hash);
    }

    /// Take away the run hash of a step of a [`Self::streamed`] node once nothing more is
    /// hashed against it in this window.
    pub(crate) fn release_hash(&mut self, id: &str) {
        self.run_hashes.remove(id);
    }

    pub(crate) fn hold_fan_in(
        &mut self,
        base: String,
        tokens: std::sync::Arc<barca_store::sorted_tokens::SortedTokens>,
    ) {
        self.fan_in.insert(base, tokens);
    }

    pub(crate) fn release_fan_in(&mut self, base: &str) {
        self.fan_in.remove(base);
    }

    /// A disk-backed whole input applies only when the ordinary direct/aligned lookup
    /// does not supply the input; this preserves upstream_tokens' precedence.
    pub(crate) fn whole_input(
        &self,
        uid: &str,
        partition: Option<&str>,
    ) -> Option<&std::sync::Arc<barca_store::sorted_tokens::SortedTokens>> {
        if self.run_hashes.contains_key(uid)
            || partition.is_some_and(|p| self.run_hashes.contains_key(&format!("{uid}[{p}]")))
        {
            return None;
        }
        self.fan_in.get(uid)
    }

    /// Aligned streamed inputs must already be held for the current window.
    fn compute_hash(
        &self,
        def: &str,
        partition: Option<&str>,
        inputs: impl Iterator<Item = (impl AsRef<str>, bool)>,
        env: Option<&str>,
        mut extra: Vec<String>,
        dag: &Dag,
    ) -> Result<String, barca_model::BarcaError> {
        if self.fan_in.is_empty() {
            return Ok(compute_run_hash_reading(
                def,
                partition,
                inputs,
                &self.run_hashes,
                &self.sensor_outputs,
                env,
                extra,
                Some(dag),
            ));
        }
        let mut cursors: Vec<sorted_inputs::Cursor> = Vec::new();
        for (uid, whole) in inputs {
            let uid = uid.as_ref();
            // A `collect()` reads every key, also of an input that has this key (#1411).
            let own_key = if whole { None } else { partition };
            if let Some(index) = self.whole_input(uid, own_key) {
                cursors.push(Box::new(index.iter()));
            } else {
                extra.extend(upstream_tokens(
                    uid,
                    own_key,
                    &self.run_hashes,
                    &self.sensor_outputs,
                    is_cutoff(dag, uid),
                ));
            }
        }
        extra.sort();
        cursors.push(Box::new(extra.into_iter().map(Ok)));
        barca_model::hash::run_hash_sorted(
            def,
            partition,
            sorted_inputs::merge(cursors)?,
            None,
            env,
        )
    }

    /// How many steps are registered by key: what a prediction holds for every key (#656).
    pub(crate) fn registered_steps(&self) -> usize {
        self.expected_steps.values().map(BTreeSet::len).sum()
    }

    /// Register the actual expanded plan, including all worker chunks, before deciding it.
    /// Recovery subsets cannot shrink the identities required by a previous phase.
    /// Register the full expanded domain before deciding subsets as their folded inputs
    /// settle. Ordinary phase decisions retain their whole-upstream completeness proof.
    pub fn register_keywise_phase(&mut self, phase: &Phase) {
        self.register_phase(phase);
        self.keywise.extend(
            phase
                .streams
                .iter()
                .flat_map(|s| &s.steps)
                .map(|step| step.step_id.base_id().to_owned()),
        );
    }

    pub fn register_phase(&mut self, phase: &Phase) {
        self.register_steps(phase.streams.iter().flat_map(|stream| &stream.steps));
    }

    pub(crate) fn register_steps<'a>(
        &mut self,
        steps: impl Iterator<Item = &'a barca_compile::planner::StreamStep>,
    ) {
        for step in steps {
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

    #[cfg(test)]
    fn require_upstream_hashes(
        &mut self,
        step: &barca_compile::planner::StreamStep,
    ) -> Result<(), barca_model::BarcaError> {
        self.require_upstream_hashes_for(step, None)
    }

    fn require_upstream_hashes_for(
        &mut self,
        step: &barca_compile::planner::StreamStep,
        dag: Option<&Dag>,
    ) -> Result<(), barca_model::BarcaError> {
        // Planner inputs are resolved canonical base IDs, not partition display IDs.
        // A '[' may be part of a legitimate source filename or directory.
        let upstreams: BTreeSet<&str> = step.inputs.values().map(String::as_str).collect();
        for upstream in upstreams {
            // A streamed node's keys are not registered: the prediction holds the hashes this
            // step reads of it, and checks that it has one for each.
            if self.complete_upstreams.contains(upstream) || self.streamed.contains(upstream) {
                continue;
            }
            let expected = self.expected_steps.get(upstream).ok_or_else(|| {
                barca_model::BarcaError::Other(format!(
                    "cannot decide '{}': upstream '{upstream}' has no registered expanded steps",
                    step.step_id.display()
                ))
            })?;
            // An aligned key reads that key, not the rest of the domain. A collect(), an
            // ordering-only parameter, or an absent aligned key still needs the full proof.
            let eligible = !step.partition_keys.is_empty()
                && dag
                    .and_then(|dag| dag.get_node(step.step_id.base_id()))
                    .is_some_and(|node| {
                        !node.resolved_collected.values().any(|id| id == upstream)
                            && node
                                .resolved_inputs
                                .iter()
                                .any(|(param, id)| id == upstream && !param.starts_with('_'))
                    });
            let mut missing = None;
            let keywise = eligible
                && step.partition_keys.iter().all(|key| {
                    let id = key.display_id(upstream);
                    if !expected.contains(&id) {
                        return false;
                    }
                    if missing.is_none() && !self.run_hashes.contains_key(&id) {
                        missing = Some(id);
                    }
                    true
                });
            if !keywise {
                missing = expected
                    .iter()
                    .find(|id| !self.run_hashes.contains_key(*id))
                    .cloned();
            }
            if let Some(missing) = missing {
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
            if !keywise
                || (step.partition_keys.len() >= expected.len()
                    && expected.iter().all(|id| self.run_hashes.contains_key(id)))
            {
                self.complete_upstreams.insert(upstream.to_string());
            }
        }
        Ok(())
    }
}

pub use barca_model::dag::folds_output;

/// Whether `node` is partitioned and collects a node partitioned on the same dimensions: the
/// one shape where a `collect()` could find the reader's own key in what it collects. Up to
/// 0.63.9 it did, and each such key was computed from that key alone (#1411).
pub(crate) fn collects_alike(dag: &Dag, node: &barca_model::model::DagNode) -> bool {
    !node.decl.partitions.is_empty()
        && node.resolved_collected.values().any(|up| {
            dag.get_node(up).is_some_and(|up| {
                up.decl.partitions.len() == node.decl.partitions.len()
                    && up
                        .decl
                        .partitions
                        .keys()
                        .all(|dim| node.decl.partitions.contains_key(dim))
            })
        })
}

/// What every key of a node that [`collects_alike`] adds to its run hash. Without it a key
/// that 0.63.9 computed from its own key of an upstream with that one key would keep its run
/// hash (one key's token is the whole list's), and its result, a value where a list of one
/// is due, would be served from cache. The prefix keeps it apart from any run hash, as
/// [`cutoff_token`]'s does. No other node has it: their run hashes are what they were.
pub(crate) const COLLECTS_ALIKE_TOKEN: &str = "collect:every-key";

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
    state.sensor_output_bases.contains(sensor)
        || state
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
    let keywise = state.keywise.contains(step.step_id.base_id());
    state.require_upstream_hashes_for(step, keywise.then_some(dag))?;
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

    // A key of a node that collects a node with its own dimensions (#1411).
    let alike = base_node.is_some_and(|n| collects_alike(dag, n));

    // Run hashes for EVERY step (sensors, tasks, refreshed and partitioned steps too): they
    // content-address artifacts and key persistence.
    let mut step = step.clone();
    if step.partition_keys.is_empty() {
        let partition_key = if step.step_id.partition.is_empty() {
            None
        } else {
            Some(step.step_id.partition.suffix())
        };
        let extra = if alike && partition_key.is_some() {
            vec![COLLECTS_ALIKE_TOKEN.to_string()]
        } else {
            Vec::new()
        };
        let run_h = state.compute_hash(
            def_hash,
            partition_key.as_deref(),
            step.reads(),
            env_input.as_deref(),
            extra,
            dag,
        )?;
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
            let mut extra: Vec<String> = shared
                .keyed_tokens(base_id, pk)
                .into_iter()
                .map(|(_, token)| token)
                .collect();
            if alike {
                extra.push(COLLECTS_ALIKE_TOKEN.to_string());
            }
            let run_h = shared.compute_hash(
                def_hash,
                Some(&suffix),
                step.reads(),
                env_input.as_deref(),
                extra,
                dag,
            )?;
            Ok::<_, barca_model::BarcaError>((format!("{}[{suffix}]", step.step_id.base), run_h))
        });
        state.run_hashes.reserve(hashed.len());
        step.run_hashes.reserve(hashed.len());
        for result in hashed {
            let (pdisplay, mut run_h) = result?;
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

fn validate_refresh_keys(
    base: &str,
    names: &[String],
    mut matches: impl FnMut(&barca_model::PartitionKey) -> Result<bool, BarcaError>,
) -> Result<(), BarcaError> {
    for name in names
        .iter()
        .filter(|name| name.contains('[') && refresh_name_matches(base, name))
    {
        let (_, selected) = barca_model::PartitionKey::parse_from_id(name);
        if !matches(&selected)? {
            return Err(BarcaError::Usage(format!(
                "--refresh: selector '{name}' matches no planned partition keys of '{}'.",
                short_name(base)
            )));
        }
    }
    Ok(())
}

impl DecideState {
    /// Validate against the indexed complete domain, not just its first decision window.
    pub(crate) fn validate_indexed_refresh(
        &mut self,
        base: &str,
        policy: &CachePolicy,
        matches: impl FnMut(&barca_model::PartitionKey) -> Result<bool, BarcaError>,
    ) -> Result<(), BarcaError> {
        if let CachePolicy::RefreshSelective { names, .. } = policy
            && self.validated_refresh.insert(base.to_string())
        {
            validate_refresh_keys(base, names, matches)?;
        }
        Ok(())
    }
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
            state.partition_pins = Some(std::sync::Arc::new(match cache {
                Some(cache) => barca_store::pins::Snapshot::read(cache.conn()).await?,
                None => barca_store::pins::Snapshot::default(),
            }));
        }
        for key in &step.partition_keys {
            let id = key.display_id(step.step_id.base_id());
            if let Some(pin) = state
                .partition_pins
                .as_ref()
                .expect("initialized above")
                .get(&id)?
            {
                let pins = state.partition_pins.as_ref().expect("initialized above");
                let output = crate::pin::materialization(cache, pins, &pin)
                    .await?
                    .ok_or_else(|| barca_model::BarcaError::Usage(crate::pin::pin_lost(&id)))?;
                state.pinned.insert(
                    id,
                    crate::pin::Pin {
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
    if let Some(ledger) = cache
        .and_then(|cache| cache.ledger())
        .filter(|ledger| ledger.is_windowed())
    {
        ledger
            .prefetch(
                step.run_hashes
                    .iter()
                    .map(|(id, hash)| (id.clone(), hash.clone()))
                    .collect(),
            )
            .await?;
    }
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
                Some(_) => match state
                    .partition_pins
                    .as_ref()
                    .and_then(|pins| pins.seeded(step.step_id.base_id()))
                {
                    Some(barca_store::pins::Seeded::Given) => Held::Given,
                    Some(barca_store::pins::Seeded::Recorded) => Held::Recorded,
                    None => Held::Pinned,
                },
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
        validate_refresh_keys(base_id, names, |selected| {
            Ok(state.expected_steps.get(base_id).is_some_and(|ids| {
                ids.iter().any(|id| {
                    let (_, key) = barca_model::model::PartitionKey::parse_from_id(id);
                    selected.iter().all(|(d, v)| key.get(d) == Some(v))
                })
            }))
        })?;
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
            // Not for a window of a streamed node: the rows of all its keys are what a
            // window is there not to hold.
            Some(cache)
                if step.partition_keys.len() >= KEYS_READ_TOGETHER
                    && !state.streamed.contains(base_id)
                    && !state.keywise.contains(base_id) =>
            {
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
                cache
                    .lookup_many_with_read_stamps(&keys, |path| {
                        if !state.streamed.contains(base_id) {
                            state.recently_read.insert(path.to_owned());
                        }
                    })
                    .await
                    .map(Vec::into_iter)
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
    if state.cascade_roots.is_empty()
        && state.stale_cached.is_empty()
        && state.whole_stale.is_empty()
    {
        return None;
    }
    let (_, key) = barca_model::model::PartitionKey::parse_from_id(display);
    let root_for = |id: &str| {
        let base = id.split('[').next().unwrap_or(id);
        state
            .cascade_roots
            .get(id)
            .or_else(|| {
                state
                    .streamed
                    .contains(base)
                    .then(|| state.cascade_roots.get(base))
                    .flatten()
            })
            .or_else(|| state.stale_cached.get(id))
            .cloned()
    };
    step.reads().find_map(|(up, whole)| {
        let up_base = up.split('[').next().unwrap_or(up);
        if is_cutoff(dag, up_base) {
            return None;
        }
        if state.run_hashes.contains_key(up) {
            return root_for(up);
        }
        // A `collect()` reads every key, not its own alone (#1411).
        let aligned = key.display_id(up);
        if !whole && state.run_hashes.contains_key(&aligned) {
            return root_for(&aligned);
        }
        if state.streamed.contains(up) {
            return state
                .cascade_roots
                .get(up)
                .or_else(|| state.whole_stale.get(up))
                .cloned();
        }
        let prefix = format!("{up}[");
        state
            .cascade_roots
            .iter()
            .chain(state.stale_cached.iter())
            .filter(|(id, _)| id.as_str() == up || id.starts_with(&prefix))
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
                !selection.is_empty() && selection.iter().all(|(d, v)| key.get(d) == Some(v))
            });
            if selected {
                return Some(RunReason::Refresh);
            }
            if !cascade {
                return None;
            }
            step.reads().find_map(|(up, whole)| {
                let up_base = up.split('[').next().unwrap_or(up);
                if is_cutoff(dag, up_base) {
                    return None;
                }
                if let Some(root) = state.cascade_roots.get(up) {
                    return Some(RunReason::RefreshCascade { root: root.clone() });
                }
                // A `collect()` is refreshed by any key of what it collects (#1411).
                let aligned = key.display_id(up);
                if !whole && state.run_hashes.contains_key(&aligned) {
                    return state
                        .cascade_roots
                        .get(&aligned)
                        .map(|root| RunReason::RefreshCascade { root: root.clone() });
                }
                if state.streamed.contains(up) {
                    return state
                        .whole_refresh
                        .get(up)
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
    held: &HashMap<String, crate::pin::Pin>,
    pins: &barca_store::pins::Snapshot,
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
                    if key.len() == step.pending_partitions.len()
                        && step
                            .pending_partitions
                            .keys()
                            .all(|dim| key.contains_key(dim))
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
                    if key.len() == step.pending_partitions.len()
                        && step
                            .pending_partitions
                            .keys()
                            .all(|dim| key.contains_key(dim))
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
            if pins.get(base)?.is_some() || pins.get(&id)?.is_some() {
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
    // Uniform whole-asset refreshes need only one root. Coordinate evidence is kept
    // by display id for this window, then saved in the shared scratch arena.
    let id = if state.uniform_refresh && state.streamed.contains(base) {
        base
    } else {
        display
    };
    state.refreshed_ids.insert(id.to_string());
    state.cascade_roots.insert(id.to_string(), root);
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
/// a store-backed row registered for fetching, unless this machine holds its packed copy.
pub fn accept_cache_hit(
    store: &mut Option<StoreSync>,
    node_id: &str,
    oref: OutputRef,
) -> OutputRef {
    match resolve_cache_hit(oref, store.as_ref().map(|s| &s.layout)) {
        CacheHit::Local(o) => o,
        CacheHit::Store { local, store: at } => {
            if let Some(s) = store.as_mut() {
                // Packed on this machine with the recorded digest (`barca gc`, `[cache]
                // pack_small`): read from its pack. It is the recorded bytes, so there is
                // nothing to check against the store and nothing to fetch.
                if let Some(place) = s.packed.place(&at, local.content_hash.as_deref()) {
                    return OutputRef {
                        path: place,
                        ..local
                    };
                }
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
pub(crate) use step_report::{PartitionCounts, report_for_keys};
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
mod tests;

#[cfg(test)]
mod dependency_order_tests;

#[cfg(test)]
mod upstream_boundary_tests;

/// `@asset(cutoff=True)` (#628): what its consumers' run hashes fold in.
#[cfg(test)]
mod cutoff_tests;
