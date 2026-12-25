//! Execution planner — transforms a DAG into a phased, multi-stream execution plan.
//!
//! Flow: Dag → decompose() → Topology → plan() → ExecutionPlan
//!
//! 1. decompose: identify chains, fan-out points, fan-in points
//! 2. plan: assign chains to phases and streams based on topology + resource config

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use barca_model::dag::Dag;
use barca_model::model::{PartitionKey, StepId};

/// Resource configuration — the knobs the user controls.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceConfig {
    /// Max concurrent workers (default: cpu_count).
    pub pool_size: usize,
    /// Per-group concurrency limits from `tags={"concurrency_group": "..."}`.
    pub concurrency_groups: HashMap<String, usize>,
}

// ═══════════════════════════════════════════════════════════════════════════════
// Output types
// ═══════════════════════════════════════════════════════════════════════════════

/// A complete execution plan — phased, with worker stream assignments.
#[derive(Debug, Clone)]
pub struct ExecutionPlan {
    pub phases: Vec<Phase>,
    pub total_steps: usize,
}

impl ExecutionPlan {
    /// The node id of every planned step, in plan order (a partitioned step once per stream).
    pub fn step_ids(&self) -> impl Iterator<Item = &str> {
        self.phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .map(|step| step.step_id.base_id())
    }
}

/// A phase — all streams execute concurrently; all must complete before next phase. Within a
/// phase a step waits only for its own upstreams in the phase (the coordinator's ready queue).
#[derive(Debug, Clone)]
pub struct Phase {
    pub reason: PhaseReason,
    pub streams: Vec<WorkerStream>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PhaseReason {
    Initial,
    FanIn { node_id: String },
}

/// A worker stream — ordered steps for one Python process.
#[derive(Debug, Clone)]
pub struct WorkerStream {
    pub stream_id: String,
    pub steps: Vec<StreamStep>,
}

/// A step within a stream.
#[derive(Debug, Clone)]
pub struct StreamStep {
    /// Step identity: base node ID (unpartitioned — workers expand partition_keys).
    pub step_id: StepId,
    /// The kind of node (asset, sensor, task).
    pub kind: barca_model::model::NodeKind,
    /// What the step does: the runtime that executes it and that runtime's payload, carried
    /// from the graph to the runtime. Planning reads nothing in it.
    pub invoke: Arc<barca_model::ir::Invocation>,
    pub inputs: HashMap<String, String>,
    /// Pending partition resolution: dimension → source_node_id.
    /// The dispatch loop reads the source output and expands into N steps.
    pub pending_partitions: HashMap<String, String>,
    /// Explicit artifact serializer from `@asset(serializer="parquet")`.
    pub serializer: Option<Arc<str>>,
    /// Sink outputs from stacked `@sink(...)` decorators.
    pub sinks: Vec<barca_model::model::SinkDecl>,
    /// Pre-dispatch run hashes: display node id → run_hash (one entry for
    /// unpartitioned steps, one per partition otherwise). Populated by the
    /// executor's cache pass; empty in freshly planned steps.
    pub run_hashes: HashMap<String, String>,
    /// Timeout in seconds for this step's execution.
    pub timeout_seconds: u32,
    /// Total number of attempts on failure (1 = no retry). Rust-side only.
    pub retries: u32,
    /// `weight=`: how much of the pool's capacity the step takes while it runs (#436).
    pub weight: u32,
    /// Base backoff in seconds between attempts; delay = `retry_backoff_seconds * attempt`.
    pub retry_backoff_seconds: f64,
    /// Late-expanded partition keys: workers loop over these internally.
    /// Empty for unpartitioned nodes. Enables 1M+ partitions without 1M structs.
    pub partition_keys: Vec<PartitionKey>,
    /// Static key ordinals for the windowed predictor. Ordinary execution plans leave this
    /// empty; the range planner preserves chunk layout without materializing product keys.
    pub partition_range: Option<std::ops::Range<usize>>,
    /// The inputs (by parameter) the step's reader reads from a remote store by range, so
    /// their artifacts need not be fetched whole first (`barca_model::ir::LazyInput::ranged`).
    pub ranged_inputs: Arc<[String]>,
    /// The inputs (by parameter) written `collect(upstream)`: read whole, as the list of
    /// every key's value of the upstream, whatever the step's own keys are. An input not
    /// named here reads its own key of an upstream that has it (#1411: `inputs` alone does
    /// not say which, and a step partitioned like what it collects was handed its own key).
    pub collected_inputs: Arc<[String]>,
    /// Keyed `partitions_from` sources (`barca_model::keyed`): the dict sources the keys were
    /// expanded from, and whether this step is itself a source a `partitions_from` reads.
    pub keyed: barca_model::keyed::StepKeyed,
}

impl StreamStep {
    /// Whether the input `param` is a `collect()` ([`Self::collected_inputs`]).
    pub fn collects(&self, param: &str) -> bool {
        self.collected_inputs.iter().any(|p| p == param)
    }

    /// Each input's upstream id, with whether the step reads it whole ([`Self::collects`]).
    /// An upstream read both ways (`inputs={"own": up, "all": collect(up)}`) is there twice.
    pub fn reads(&self) -> impl Iterator<Item = (&String, bool)> {
        self.inputs
            .iter()
            .map(|(param, up)| (up, self.collects(param)))
    }

    /// Whether a `collect()` of the step reads `upstream` (a base id).
    pub fn collects_from(&self, upstream: &str) -> bool {
        self.inputs
            .iter()
            .any(|(param, up)| up == upstream && self.collects(param))
    }

    /// Known key count without expanding an ordinal static chunk. Unpartitioned and
    /// unresolved source steps have no keys yet; their work-unit weight is at least one.
    pub fn partition_count(&self) -> usize {
        self.partition_range
            .as_ref()
            .map_or(self.partition_keys.len(), |range| range.len())
    }

    /// This step with `keys` in place of its partition keys, without copying its own (a
    /// partitioned step can hold 200k keys).
    pub fn with_keys(&self, keys: Vec<PartitionKey>) -> StreamStep {
        StreamStep {
            step_id: self.step_id.clone(),
            kind: self.kind,
            invoke: self.invoke.clone(),
            inputs: self.inputs.clone(),
            pending_partitions: self.pending_partitions.clone(),
            serializer: self.serializer.clone(),
            sinks: self.sinks.clone(),
            run_hashes: HashMap::new(),
            timeout_seconds: self.timeout_seconds,
            retries: self.retries,
            weight: self.weight,
            retry_backoff_seconds: self.retry_backoff_seconds,
            partition_range: None,
            partition_keys: keys,
            ranged_inputs: self.ranged_inputs.clone(),
            collected_inputs: self.collected_inputs.clone(),
            keyed: self.keyed.clone(),
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Intermediate representation: Topology
// ═══════════════════════════════════════════════════════════════════════════════

/// The decomposed structure of a DAG — chains and their relationships.
/// This is the intermediate between raw DAG and execution plan.
#[derive(Debug, Clone)]
pub struct Topology {
    /// All chains (maximal sequential paths). Every node is in exactly one chain.
    pub chains: Vec<Chain>,
    /// Which chains each chain depends on.
    pub chain_deps: HashMap<usize, HashSet<usize>>,
}

/// A chain: maximal path where each internal node has single predecessor and successor.
#[derive(Debug, Clone)]
pub struct Chain {
    /// Ordered node IDs (head to tail).
    pub nodes: Vec<String>,
}

// ═══════════════════════════════════════════════════════════════════════════════
// Step 1: Decompose DAG → Topology
// ═══════════════════════════════════════════════════════════════════════════════

/// Decompose a DAG into its topological structure (chains + relationships).
pub fn decompose(dag: &Dag) -> Topology {
    decompose_ordered(dag, dag.topo_order())
}

fn decompose_ordered(dag: &Dag, order: Vec<&str>) -> Topology {
    let chains = detect_chains(dag, &order);
    topology_of(dag, chains)
}

/// The topology of `chains`, which together hold every node of the DAG being planned once.
///
/// Phases are assigned in dependency order of the chains, and a chain in a cycle is never
/// reached: every step of it and of what reads it would be left out of the plan, with no error
/// (#1404). `detect_chains` fuses no step into a chain that the step also reads from below
/// (`reads_below`), which looks at one chain. Two chains can still read each other: `a(k)`
/// then `b(k)`, and `x(d)` then `y(d)`, where `b` collects `x` and `y` collects `a`. The chains
/// that the dependency order does not reach (those of a cycle, and those that read them) are
/// planned node by node. The chains it does reach read only each other, so they stay as they
/// are, and the DAG's own order keeps the single nodes acyclic.
fn topology_of(dag: &Dag, chains: Vec<Chain>) -> Topology {
    let chain_deps = chain_dependencies(dag, &chains);
    let reached = topo_sort_indices(chains.len(), &chain_deps);
    if reached.len() == chains.len() {
        return Topology { chains, chain_deps };
    }
    let mut keep = vec![false; chains.len()];
    for idx in reached {
        keep[idx] = true;
    }
    let mut split = Vec::with_capacity(chains.len());
    for (chain, keep) in chains.into_iter().zip(keep) {
        if keep || chain.nodes.len() == 1 {
            split.push(chain);
        } else {
            split.extend(chain.nodes.into_iter().map(|id| Chain { nodes: vec![id] }));
        }
    }
    let chain_deps = chain_dependencies(dag, &split);
    Topology {
        chains: split,
        chain_deps,
    }
}

/// Which chains each chain reads, by any edge.
fn chain_dependencies(dag: &Dag, chains: &[Chain]) -> HashMap<usize, HashSet<usize>> {
    // Build node → chain lookup.
    let mut node_to_chain: HashMap<String, usize> = HashMap::new();
    for (idx, chain) in chains.iter().enumerate() {
        for node_id in &chain.nodes {
            node_to_chain.insert(node_id.clone(), idx);
        }
    }

    // Compute inter-chain dependencies.
    let mut chain_deps: HashMap<usize, HashSet<usize>> = HashMap::new();
    for (idx, chain) in chains.iter().enumerate() {
        let mut deps = HashSet::new();
        for node_id in &chain.nodes {
            for upstream_id in dag.upstream(node_id) {
                let Some(&upstream_chain) = node_to_chain.get(upstream_id) else {
                    continue;
                };
                if upstream_chain != idx {
                    deps.insert(upstream_chain);
                }
            }
        }
        chain_deps.insert(idx, deps);
    }
    chain_deps
}

/// True when `next` reads, by an edge a chain does not follow (a `collect()` or a
/// `partitions_from` source), something outside `chain` that is computed from a node of
/// `chain`. Fused into the chain, `next` would make the chain depend on what depends on it
/// (#1404): `base(k)`, a fan-in over it, and `out(k)` reading both `base` and something below
/// that fan-in.
///
/// A node of the chain read that way is not counted, and nothing above it is looked at:
/// `score(k)` reading `clean` and `collect(raw)` joins `raw(k)` then `clean(k)`, since the
/// chain then reads no other chain for it. Every path from a node of the chain up to an
/// earlier one stays inside the chain, because each node joined under this same rule.
fn reads_below(dag: &Dag, allowed: &HashSet<&str>, chain: &[String], next: &str) -> bool {
    let in_chain = |id: &str| chain.iter().any(|node| node == id);
    let followed = dag.execution_upstream(next);
    let mut pending: Vec<&str> = dag
        .upstream(next)
        .into_iter()
        .filter(|up| allowed.contains(up) && !followed.contains(up) && !in_chain(up))
        .collect();
    if pending.is_empty() {
        return false;
    }
    let mut seen: HashSet<&str> = pending.iter().copied().collect();
    while let Some(id) = pending.pop() {
        for up in dag.upstream(id) {
            if !allowed.contains(up) {
                continue;
            }
            if in_chain(up) {
                return true;
            }
            if seen.insert(up) {
                pending.push(up);
            }
        }
    }
    false
}

/// True if the node declares partitions, static or dynamic (`partitions_from`).
fn is_partitioned(dag: &Dag, id: &str) -> bool {
    dag.get_node(id)
        .is_some_and(|n| !n.decl.partitions.is_empty())
}

/// Detect all maximal chains. Every node belongs to exactly one chain.
fn detect_chains(dag: &Dag, topo: &[&str]) -> Vec<Chain> {
    let allowed: HashSet<&str> = topo.iter().copied().collect();
    let mut successors: HashMap<&str, Vec<&str>> = HashMap::new();
    let mut predecessors: HashMap<&str, usize> = HashMap::new();
    for &id in topo {
        for up in dag
            .execution_upstream(id)
            .into_iter()
            .filter(|up| allowed.contains(up))
        {
            successors.entry(up).or_default().push(id);
            *predecessors.entry(id).or_default() += 1;
        }
    }
    let mut visited: HashSet<String> = HashSet::new();
    let mut chains = Vec::new();
    for &node_id in topo {
        if visited.contains(node_id) {
            continue;
        }

        let mut nodes = vec![node_id.to_string()];
        visited.insert(node_id.to_string());

        // Extend forward: follow single-succ + single-pred execution edges.
        // PartitionSource edges are excluded — they force phase breaks.
        let mut current = node_id.to_string();
        loop {
            let succs = successors
                .get(current.as_str())
                .map(Vec::as_slice)
                .unwrap_or_default();
            if succs.len() != 1 {
                break;
            }
            let next = succs[0];
            if predecessors.get(next).copied().unwrap_or(0) != 1 {
                break;
            }
            if visited.contains(next) {
                break;
            }
            // Never fuse across a partitioned/unpartitioned boundary (#170). `build_phases`
            // splits a partitioned step into per-chunk work units, so an unpartitioned
            // neighbour fused into the same chain either lands in a sibling work unit of the
            // same phase (decided, hashed and dispatched with no ordering against the keys
            // that read it) or is copied into every chunk (run once per chunk). As its own
            // chain it gets a phase of its own, before its consumers.
            if is_partitioned(dag, &current) != is_partitioned(dag, next) {
                break;
            }
            // A sensor or a `Manual` asset ends its chain (#183, #548): its consumers' run
            // hashes include its output, so they are decided in a later phase, after it ran.
            if barca_model::dag::folds_output(dag, &current) {
                break;
            }
            // Nor into a node that also reads, through a fan-in, what the chain produces: it
            // runs after that fan-in, which runs after the chain (#1404).
            if reads_below(dag, &allowed, &nodes, next) {
                break;
            }
            nodes.push(next.to_string());
            visited.insert(next.to_string());
            current = next.to_string();
        }

        chains.push(Chain { nodes });
    }

    chains
}

// ═══════════════════════════════════════════════════════════════════════════════
// Step 2: Plan — Topology × ResourceConfig → ExecutionPlan
// ═══════════════════════════════════════════════════════════════════════════════

/// Generate an execution plan from a topology and resource config. For tests (here and in
/// `barca-service`, which a `cfg(test)` item would not reach).
#[doc(hidden)]
pub fn plan(dag: &Dag, topology: &Topology, config: &ResourceConfig) -> ExecutionPlan {
    plan_narrowed(dag, topology, config, None)
}

/// [`plan`], expanding only the selected keys of a static dimension that `selection` names
/// (`--partition`), so a few keys out of many are never all built. A pre-filter only:
/// [`crate::selection::PartitionSelection::apply`] narrows the plan and decides what is skipped.
pub fn plan_narrowed(
    dag: &Dag,
    topology: &Topology,
    config: &ResourceConfig,
    selection: Option<&crate::partition_selection::PartitionSelection>,
) -> ExecutionPlan {
    plan_keys(dag, topology, config, selection, false)
}

fn plan_keys(
    dag: &Dag,
    topology: &Topology,
    config: &ResourceConfig,
    selection: Option<&crate::partition_selection::PartitionSelection>,
    ranges: bool,
) -> ExecutionPlan {
    let phase_assignment = assign_phases(dag, topology);
    let phases = build_phases(dag, topology, &phase_assignment, config, selection, ranges);
    let phases = merge_single_stream_phases(dag, phases);

    let total_steps: usize = phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
        .map(|st| st.partition_count().max(1))
        .fold(0usize, usize::saturating_add);

    ExecutionPlan {
        phases,
        total_steps,
    }
}

/// Merge consecutive phases that each have exactly 1 stream into a single phase.
/// This avoids spawning a new process for each sequential phase when there's
/// no parallelism opportunity.
/// True if any step in the phase has an unresolved dynamic partition source
/// (`partitions_from`) — its real step count/keys are only known once
/// `dispatch::expand_pending_partitions` runs at dispatch time.
fn phase_has_pending(phase: &Phase) -> bool {
    phase
        .streams
        .iter()
        .any(|s| s.steps.iter().any(|st| !st.pending_partitions.is_empty()))
}

/// True if a step in `phase` reads a sensor or a `Manual` asset that runs in `prev`. Such a
/// step's run hash includes that output (#183, #548), so it must stay in a later phase: cache
/// decisions for a phase are made before any of its steps execute.
fn reads_sensor_of(dag: &Dag, phase: &Phase, prev: &Phase) -> bool {
    let sensors: HashSet<&str> = prev
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .filter(|st| barca_model::dag::folds_output(dag, st.step_id.base_id()))
        .map(|st| st.step_id.base_id())
        .collect();
    !sensors.is_empty()
        && phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .flat_map(|st| st.inputs.values())
            .any(|up| sensors.contains(up.split('[').next().unwrap_or(up)))
}

/// True if a step in `phase` collects (`collect(upstream)`) a node that runs in `prev`. A
/// fan-in is handed the outputs of every partition of its upstream when its phase starts, so
/// the upstream's phase has to be over by then: fused into it, the fan-in would start with no
/// collected input at all (#331, #325).
fn collects_from(dag: &Dag, phase: &Phase, prev: &Phase) -> bool {
    let produced: HashSet<&str> = prev
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .map(|st| st.step_id.base_id())
        .collect();
    phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .filter_map(|st| dag.get_node(st.step_id.base_id()))
        .flat_map(|node| node.resolved_collected.values())
        .any(|up| produced.contains(up.as_str()))
}

fn merge_single_stream_phases(dag: &Dag, phases: Vec<Phase>) -> Vec<Phase> {
    let mut merged: Vec<Phase> = Vec::new();

    for phase in phases {
        // Don't merge if this phase has steps with pending partition resolution,
        // and don't merge INTO a phase that does either — a step fused into a
        // still-pending phase would ride along in the same dispatch phase as
        // partitions that don't exist yet at plan time (see #97: this bit the
        // same collect()-fan-in bug via a second path, `partitions_from`).
        let has_pending = phase_has_pending(&phase);
        let can_merge = !has_pending
            && phase.streams.len() == 1
            && merged.last().is_some_and(|prev: &Phase| {
                prev.streams.len() == 1
                    && !phase_has_pending(prev)
                    && !reads_sensor_of(dag, &phase, prev)
                    && !collects_from(dag, &phase, prev)
            });

        if can_merge {
            // Append this phase's single stream's steps to the previous phase's single stream.
            let prev = merged.last_mut().unwrap();
            let new_steps = phase.streams.into_iter().next().unwrap().steps;
            prev.streams[0].steps.extend(new_steps);
        } else {
            merged.push(phase);
        }
    }

    merged
}

/// Assign each chain to a phase number based on inter-chain dependencies.
/// chain_idx → phase_number
///
/// A chain goes in the earliest phase its inputs allow. An input that the run can hand over
/// while both steps are in one phase ([`needs_barrier`] is false) puts the consumer in its
/// upstream's phase: the coordinator starts it, key for key, as soon as that upstream is done,
/// instead of after every step of the upstream's phase (#1192). Any other input puts it in a
/// later phase than its upstream.
fn assign_phases(dag: &Dag, topology: &Topology) -> HashMap<usize, usize> {
    let chain_order = topo_sort_indices(topology.chains.len(), &topology.chain_deps);
    let node_to_chain: HashMap<&str, usize> = topology
        .chains
        .iter()
        .enumerate()
        .flat_map(|(idx, chain)| chain.nodes.iter().map(move |n| (n.as_str(), idx)))
        .collect();
    let mut chain_phase: HashMap<usize, usize> = HashMap::new();

    for &chain_idx in &chain_order {
        let mut phase = 0;
        for node_id in &topology.chains[chain_idx].nodes {
            for upstream_id in dag.upstream(node_id) {
                let Some(&upstream_chain) = node_to_chain.get(upstream_id) else {
                    continue;
                };
                if upstream_chain == chain_idx {
                    continue;
                }
                let upstream_phase = chain_phase.get(&upstream_chain).copied().unwrap_or(0);
                let barrier = usize::from(needs_barrier(dag, upstream_id, node_id));
                phase = phase.max(upstream_phase + barrier);
            }
        }
        chain_phase.insert(chain_idx, phase);
    }

    chain_phase
}

/// True when `down` must be planned in a later phase than `up`, its upstream in another chain,
/// rather than in the same one. Within a phase the coordinator orders a step after its
/// upstream (an unpartitioned input, or the same key of an input partitioned like it), and the
/// cache decides the steps of a phase in dependency order. A phase boundary is needed only
/// where something is read from the upstream's *result* before the consumer is decided or
/// loaded:
///
/// - a `partitions_from` source: its keys are read when the consumer's phase is expanded;
/// - a `collect()` fan-in: it is handed every key of its upstream when its phase starts (#97);
/// - a sensor, a `Manual` or a `cutoff=True` asset: its output is part of its consumers' run
///   hashes (#183, #548, #628);
/// - an input whose partitions differ from the consumer's (an unpartitioned producer of a
///   partitioned consumer included, #170), or whose `partitions_from` sources are other nodes:
///   no key for key ordering exists between them;
/// - a partitioned consumer's `_`-prefixed parameter, which the coordinator does not resolve key
///   for key;
/// - a batched consumer (`batch=`, RFC-0013): its keys are grouped into calls from the keys that
///   run when its phase starts, after the failures before it are known, and a call waits for
///   every key's inputs anyway.
fn needs_barrier(dag: &Dag, up: &str, down: &str) -> bool {
    !reads_in_step(dag, up, down) || dag.get_node(down).is_some_and(|n| n.decl.batch.is_some())
}

/// True when the coordinator alone can order `down` after `up`: both unpartitioned, or both
/// partitioned alike and read key for key, with nothing of `up`'s result needed to prepare
/// `down` (every case of [`needs_barrier`] but the batched consumer). The run starts such a
/// reader while `up` is still running, each key after its own key of `up` (#1192); whether a
/// batched reader can be started that way depends on how its calls are grouped, which the run
/// knows (`--batch`).
pub fn reads_in_step(dag: &Dag, up: &str, down: &str) -> bool {
    let (Some(upstream), Some(node)) = (dag.get_node(up), dag.get_node(down)) else {
        return false;
    };
    reads_loaded_in_step(dag, up, down)
        && upstream.decl.partitions == node.decl.partitions
        && sorted(dag.partition_sources(up)) == sorted(dag.partition_sources(down))
}

/// Whether a reader can be prepared beside an already loaded upstream. Their partition
/// declarations may differ: the upstream's domain is known once it is loaded, and the
/// reader's own partition sources must have completed before preparation. Matching dimension
/// names let the coordinator order each key against the exact upstream key it reads.
/// Folded outputs, collected inputs and partition-source edges still require completion.
pub fn reads_loaded_in_step(dag: &Dag, up: &str, down: &str) -> bool {
    !barca_model::dag::folds_output(dag, up) && reads_key_shape(dag, up, down)
}

/// A partitioned data read that can be resolved by its exact key once its ordinary input
/// is held or its folded value settles. This does not permit hashing an unsettled observation.
pub fn reads_settled_key(dag: &Dag, up: &str, down: &str) -> bool {
    dag.get_node(down)
        .is_some_and(|n| !n.decl.partitions.is_empty())
        && reads_key_shape(dag, up, down)
}

fn reads_key_shape(dag: &Dag, up: &str, down: &str) -> bool {
    let (Some(upstream), Some(node)) = (dag.get_node(up), dag.get_node(down)) else {
        return false;
    };
    !(dag.partition_sources(down).contains(&up)
        || node.resolved_collected.values().any(|id| id == up)
        || !node.resolved_inputs.values().any(|id| id == up)
        || upstream.decl.partitions.len() != node.decl.partitions.len()
        || !upstream
            .decl
            .partitions
            .keys()
            .all(|dimension| node.decl.partitions.contains_key(dimension))
        || (!node.decl.partitions.is_empty()
            && node
                .resolved_inputs
                .iter()
                .any(|(param, id)| id == up && param.starts_with('_'))))
}

fn sorted(mut ids: Vec<&str>) -> Vec<&str> {
    ids.sort_unstable();
    ids
}

/// Build Phase structs with stream assignments.
fn build_phases(
    dag: &Dag,
    topology: &Topology,
    phase_assignment: &HashMap<usize, usize>,
    config: &ResourceConfig,
    selection: Option<&crate::partition_selection::PartitionSelection>,
    ranges: bool,
) -> Vec<Phase> {
    let max_phase = phase_assignment.values().copied().max().unwrap_or(0);

    let mut phases = Vec::new();
    for phase_num in 0..=max_phase {
        // Chains in this phase.
        let mut chains_in_phase: Vec<usize> = phase_assignment
            .iter()
            .filter(|&(_, &p)| p == phase_num)
            .map(|(&c, _)| c)
            .collect();
        chains_in_phase.sort(); // determinism

        let reason = if phase_num == 0 {
            PhaseReason::Initial
        } else {
            let first_chain = chains_in_phase.first().copied().unwrap_or(0);
            PhaseReason::FanIn {
                node_id: topology.chains[first_chain].nodes[0].clone(),
            }
        };

        // Convert chains to step lists. With late partition expansion, a partitioned
        // node is ONE StreamStep with N partition_keys. We split the partition_keys
        // across streams so each worker process handles a subset.
        let mut work_units: Vec<Vec<StreamStep>> = Vec::new();
        for &chain_idx in &chains_in_phase {
            let steps = chain_to_steps(dag, &topology.chains[chain_idx], selection, ranges);
            let has_partitioned = steps.iter().any(|s| s.partition_count() > 0);

            if !has_partitioned {
                // No partitions — keep chain as one work unit.
                work_units.push(steps);
            } else {
                // Split partitioned steps across streams while preserving chain order.
                // When a chain has multiple partitioned nodes (e.g., fetch→transform),
                // we must keep them together so each stream executes the full chain
                // for its partition slice.
                let mut unpartitioned: Vec<StreamStep> = Vec::new();
                let partitioned: Vec<&StreamStep> =
                    steps.iter().filter(|s| s.partition_count() > 0).collect();

                if partitioned.len() <= 1 {
                    // Single partitioned node — split its partition_keys across streams.
                    for step in steps {
                        if step.partition_count() == 0 {
                            unpartitioned.push(step);
                        } else {
                            let total_pks = step.partition_count();
                            let chunk_size = total_pks.div_ceil(config.pool_size);
                            for start in (0..total_pks).step_by(chunk_size) {
                                work_units.push(vec![partition_chunk(
                                    &step,
                                    start..start.saturating_add(chunk_size).min(total_pks),
                                )]);
                            }
                        }
                    }
                } else {
                    // Multiple partitioned nodes in the same chain — split by partition
                    // chunk but keep the chain together per chunk. Every node's keys are
                    // cut into the same number of chunks, each node by its own count, so
                    // nodes with the same keys stay together chunk for chunk and a key is
                    // in exactly one chunk whatever the counts are. A node whose count
                    // differs (more dimensions than the node it reads, or the one node of
                    // the chain `--partition` narrowed) used to be copied whole into every
                    // chunk, and each of its keys ran once per chunk (#1391).
                    let most = partitioned
                        .iter()
                        .map(|s| s.partition_count())
                        .max()
                        .unwrap_or(0);
                    let chunks = most.div_ceil(most.div_ceil(config.pool_size).max(1));

                    for chunk in 0..chunks {
                        let mut chain_chunk: Vec<StreamStep> = Vec::new();
                        for step in &steps {
                            let count = step.partition_count();
                            if count == 0 {
                                // A step without keys is one item: in one chunk only.
                                if chunk == 0 {
                                    chain_chunk.push(step.clone());
                                }
                                continue;
                            }
                            let size = count.div_ceil(chunks);
                            let start = chunk.saturating_mul(size).min(count);
                            let end = start.saturating_add(size).min(count);
                            if start < end {
                                chain_chunk.push(partition_chunk(step, start..end));
                            }
                        }
                        if !chain_chunk.is_empty() {
                            work_units.push(chain_chunk);
                        }
                    }
                }

                if !unpartitioned.is_empty() {
                    work_units.push(unpartitioned);
                }
            }
        }

        // Assign to streams via greedy bin-packing.
        let num_streams = work_units.len().min(config.pool_size).max(1);
        let streams = bin_pack_to_streams(work_units, num_streams, phase_num);

        phases.push(Phase { reason, streams });
    }

    phases
}

/// Convert a chain's nodes into StreamSteps, expanding static partitions.
fn chain_to_steps(
    dag: &Dag,
    chain: &Chain,
    selection: Option<&crate::partition_selection::PartitionSelection>,
    ranges: bool,
) -> Vec<StreamStep> {
    let mut steps = Vec::new();

    for node_id in &chain.nodes {
        let node = dag.get_node(node_id).unwrap();
        let mut inputs = node.resolved_inputs.clone();
        for (k, v) in &node.resolved_collected {
            inputs.insert(k.clone(), v.clone());
        }

        // Check for static partitions — expand into N steps.
        let mut static_sizes: Vec<usize> = node
            .decl
            .partitions
            .values()
            .filter_map(|spec| match spec {
                barca_model::PartitionSpec::Static { values } if !values.is_empty() => {
                    Some(values.len())
                }
                _ => None,
            })
            .collect();
        // A node the selected keys read whole keeps every key.
        let selection = selection.and_then(|s| s.for_node(node_id));
        if ranges && let Some(selection) = selection {
            static_sizes = selection
                .static_axis_sizes(&node.decl.partitions)
                .into_values()
                .collect();
        }
        let mut static_partitions = if ranges {
            HashMap::new()
        } else {
            collect_static_partitions(&node.decl.partitions)
        };
        if let Some(selection) = selection {
            selection.prefilter(&mut static_partitions);
        }
        // Check for derived partitions — mark for resolution at dispatch time.
        let derived_partitions = collect_derived_partitions(&node.decl.partitions);
        let serializer: Option<Arc<str>> = node
            .decl
            .artifact_serializer
            .map(|s| Arc::from(format!("{s:?}").to_lowercase().as_str()));
        let sinks: Vec<barca_model::model::SinkDecl> = node.decl.sinks.to_vec();
        let timeout_seconds = node.decl.timeout_seconds;
        let retries = node.decl.retries;
        let weight = node.decl.weight;
        let retry_backoff_seconds = node.decl.retry_backoff_seconds;
        let invoke = Arc::new(node.invoke.clone());
        let mut collected: Vec<String> = node.resolved_collected.keys().cloned().collect();
        collected.sort();
        let collected_inputs: Arc<[String]> = collected.into();
        let ranged_inputs: Arc<[String]> = node
            .lazy_inputs
            .iter()
            .filter(|(_, lazy)| lazy.ranged)
            .map(|(param, _)| param.clone())
            .collect();
        // An unpartitioned node a `partitions_from(...)` reads: the worker checks what it
        // returns can be read for keys (a list, or a dict with JSON values).
        let mut keyed = barca_model::keyed::StepKeyed {
            order: None,
            sources: None,
            is_source: node.decl.partitions.is_empty() && dag.feeds_partitions(node_id),
            no_keys: false,
        };

        if if ranges {
            !static_sizes.is_empty()
        } else {
            !static_partitions.is_empty()
        } {
            let count = if ranges {
                static_sizes
                    .iter()
                    .fold(1usize, |count, size| count.saturating_mul(*size))
            } else {
                static_partitions
                    .values()
                    .fold(1usize, |count, values| count.saturating_mul(values.len()))
            };
            let pks: Vec<PartitionKey> = if ranges {
                Vec::new()
            } else {
                expand_partition_combos(&static_partitions)
                    .into_iter()
                    .map(PartitionKey::from)
                    .collect()
            };
            if !ranges && node.decl.batch.is_some() {
                keyed.remember_order(&pks);
            }
            steps.push(StreamStep {
                step_id: StepId::unpartitioned(node_id.as_str()),
                kind: node.kind(),
                invoke,
                inputs,
                pending_partitions: HashMap::new(),
                serializer,
                sinks,
                run_hashes: HashMap::new(),
                timeout_seconds,
                retries,
                weight,
                retry_backoff_seconds,
                partition_range: ranges.then_some(0..count),
                partition_keys: pks,
                ranged_inputs,
                collected_inputs: collected_inputs.clone(),
                keyed: keyed.clone(),
            });
        } else if !derived_partitions.is_empty() {
            steps.push(StreamStep {
                step_id: StepId::unpartitioned(node_id.as_str()),
                kind: node.kind(),
                invoke,
                inputs,
                pending_partitions: derived_partitions,
                serializer: serializer.clone(),
                sinks,
                run_hashes: HashMap::new(),
                timeout_seconds,
                retries,
                weight,
                retry_backoff_seconds,
                partition_range: None,
                partition_keys: Vec::new(),
                ranged_inputs,
                collected_inputs: collected_inputs.clone(),
                keyed: keyed.clone(),
            });
        } else {
            steps.push(StreamStep {
                step_id: StepId::unpartitioned(node_id.as_str()),
                kind: node.kind(),
                invoke,
                inputs,
                pending_partitions: HashMap::new(),
                serializer,
                sinks,
                run_hashes: HashMap::new(),
                timeout_seconds,
                retries,
                weight,
                retry_backoff_seconds,
                partition_range: None,
                partition_keys: Vec::new(),
                ranged_inputs,
                collected_inputs: collected_inputs.clone(),
                keyed: keyed.clone(),
            });
        }
    }

    steps
}

/// Collect DerivedFrom partition specs: dimension → source_node_id.
fn collect_derived_partitions(
    specs: &HashMap<String, barca_model::model::PartitionSpec>,
) -> HashMap<String, String> {
    let mut result = HashMap::new();
    for (dim, spec) in specs {
        if let barca_model::model::PartitionSpec::DerivedFrom { source_ref } = spec {
            result.insert(dim.clone(), source_ref.resolution_name().to_string());
        }
    }
    result
}

/// Collect only static partition specs (already resolved values).
/// Dynamic and DerivedFrom specs are handled at dispatch time.
fn collect_static_partitions(
    specs: &HashMap<String, barca_model::model::PartitionSpec>,
) -> HashMap<String, Vec<String>> {
    let mut result = HashMap::new();
    for (dim, spec) in specs {
        if let barca_model::model::PartitionSpec::Static { values } = spec {
            let vals: Vec<String> = values
                .iter()
                .map(|v| match v {
                    barca_model::model::PartitionValue::Str(s) => s.clone(),
                    barca_model::model::PartitionValue::Int(i) => i.to_string(),
                })
                .collect();
            if !vals.is_empty() {
                result.insert(dim.clone(), vals);
            }
        }
    }
    result
}

/// Expand partition dimensions into all combinations.
/// For single dimension {"ticker": ["A","B","C"]} → [{"ticker":"A"}, {"ticker":"B"}, {"ticker":"C"}]
/// For multiple dimensions, produces the cartesian product.
pub fn expand_partition_combos(
    dims: &HashMap<String, Vec<String>>,
) -> Vec<HashMap<String, String>> {
    let mut combos = vec![HashMap::new()];
    let mut ordered: Vec<_> = dims.iter().collect();
    ordered.sort_by_key(|(dim, _)| *dim);
    for (dim, values) in ordered {
        let mut new_combos = Vec::new();
        for combo in &combos {
            for val in values {
                let mut c = combo.clone();
                c.insert(dim.clone(), val.clone());
                new_combos.push(c);
            }
        }
        combos = new_combos;
    }
    combos
}

fn partition_chunk(step: &StreamStep, range: std::ops::Range<usize>) -> StreamStep {
    if let Some(original) = &step.partition_range {
        let mut chunk = step.with_keys(Vec::new());
        chunk.partition_range = Some(original.start + range.start..original.start + range.end);
        chunk
    } else {
        step.with_keys(step.partition_keys[range].to_vec())
    }
}

/// Weight of a work unit: sum of max(1, partition_keys.len()) for each step.
fn work_unit_weight(steps: &[StreamStep]) -> usize {
    steps
        .iter()
        .map(|st| st.partition_count().max(1))
        .fold(0usize, usize::saturating_add)
}

/// Distribute chains across N streams using greedy bin-packing (heaviest-first).
fn bin_pack_to_streams(
    mut chain_steps: Vec<Vec<StreamStep>>,
    num_streams: usize,
    phase_idx: usize,
) -> Vec<WorkerStream> {
    // Sort work units by weight, heaviest first.
    chain_steps.sort_by_key(|s| std::cmp::Reverse(work_unit_weight(s)));

    let mut streams: Vec<Vec<StreamStep>> = vec![Vec::new(); num_streams];
    let mut stream_sizes: Vec<usize> = vec![0; num_streams];

    for steps in chain_steps {
        // Assign to stream with least weight.
        let weight = work_unit_weight(&steps);
        let target = stream_sizes
            .iter()
            .enumerate()
            .min_by_key(|&(_, &size)| size)
            .map(|(idx, _)| idx)
            .unwrap_or(0);
        stream_sizes[target] = stream_sizes[target].saturating_add(weight);
        streams[target].extend(steps);
    }

    streams
        .into_iter()
        .enumerate()
        .filter(|(_, s)| !s.is_empty())
        .map(|(idx, steps)| WorkerStream {
            stream_id: format!("p{phase_idx}-w{idx}"),
            steps,
        })
        .collect()
}

/// Topological sort of indices by dependency map.
fn topo_sort_indices(count: usize, deps: &HashMap<usize, HashSet<usize>>) -> Vec<usize> {
    let mut in_degree = vec![0usize; count];
    let mut successors = vec![Vec::new(); count];

    for (&node, node_deps) in deps {
        in_degree[node] = node_deps.len();
        for &dep in node_deps {
            successors[dep].push(node);
        }
    }

    let mut queue: VecDeque<usize> = (0..count).filter(|&i| in_degree[i] == 0).collect();
    let mut order = Vec::with_capacity(count);

    while let Some(node) = queue.pop_front() {
        order.push(node);
        for &succ in &successors[node] {
            in_degree[succ] -= 1;
            if in_degree[succ] == 0 {
                queue.push_back(succ);
            }
        }
    }

    order
}

// ═══════════════════════════════════════════════════════════════════════════════
// Convenience: full pipeline
// ═══════════════════════════════════════════════════════════════════════════════

/// Full pipeline: DAG → decompose → plan. For tests (here and in `barca-service`, which a
/// `cfg(test)` item would not reach).
#[doc(hidden)]
pub fn plan_from_dag(dag: &Dag, config: &ResourceConfig) -> ExecutionPlan {
    plan_from_dag_narrowed(dag, config, None)
}

/// [`plan_from_dag`] with the [`plan_narrowed`] pre-filter.
pub fn plan_from_dag_narrowed(
    dag: &Dag,
    config: &ResourceConfig,
    selection: Option<&crate::partition_selection::PartitionSelection>,
) -> ExecutionPlan {
    let topology = decompose(dag);
    plan_narrowed(dag, &topology, config, selection)
}

/// Plan only a dependency-closed set of nodes; unrelated partition sets are never expanded.
pub fn plan_for_nodes(
    dag: &Dag,
    nodes: &[&str],
    config: &ResourceConfig,
    selection: Option<&crate::partition_selection::PartitionSelection>,
) -> ExecutionPlan {
    let topology = decompose_ordered(dag, dag.order_for(nodes.iter().copied()));
    plan_narrowed(dag, &topology, config, selection)
}

/// Schema plan for windowed prediction. Static steps hold only ordinal chunks; its
/// consumer must resolve them against the graph before making per-key decisions.
pub fn plan_from_dag_ranges(dag: &Dag, config: &ResourceConfig) -> ExecutionPlan {
    plan_from_dag_ranges_narrowed(dag, config, None)
}

/// Ordinal planning over the selection's rectangular envelope. Consumers must resolve
/// ordinal keys against that same pre-filter and apply sparse tuple correlation afterwards.
pub fn plan_from_dag_ranges_narrowed(
    dag: &Dag,
    config: &ResourceConfig,
    selection: Option<&crate::partition_selection::PartitionSelection>,
) -> ExecutionPlan {
    plan_keys(dag, &decompose(dag), config, selection, true)
}

/// The dependency-closed counterpart of [`plan_from_dag_ranges`].
pub fn plan_for_nodes_ranges(
    dag: &Dag,
    nodes: &[&str],
    config: &ResourceConfig,
    selection: Option<&crate::partition_selection::PartitionSelection>,
) -> ExecutionPlan {
    let topology = decompose_ordered(dag, dag.order_for(nodes.iter().copied()));
    plan_keys(dag, &topology, config, selection, true)
}

/// The step whose value a run with no target returns as `final_output`: the last planned asset
/// (a sensor or task only when the plan has no asset).
pub fn returned_step(plan: &ExecutionPlan) -> Option<&StreamStep> {
    let steps = || {
        plan.phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
    };
    steps()
        .rev()
        .find(|st| st.kind == barca_model::model::NodeKind::Asset)
        .or_else(|| steps().next_back())
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod opaque_tests;
#[cfg(test)]
mod tests;
