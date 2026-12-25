//! A partitioned node predicted a window of keys at a time (#656).
//!
//! The prediction ([`crate::predict`]) used to expand every key of every `partitions_from`
//! node and hold, for each, its key, its id, its run hash twice, its cached output and the
//! step that produced it: about 3.4 KB a key for as long as the prediction ran. What it
//! reports of such a node is counts and at most twenty keys, so none of that has to outlive
//! the keys' decision. Here a node's keys are decided [`WINDOW`] at a time and folded into
//! the counts. Run-hash digests ([`Node::digests`]) live in one anonymous scratch file,
//! with a shared read cache capped at 4,096 digests. Membership markers, including missing
//! artifacts ([`Node::lost`]), share a sparse scratch file and an 8 KiB page cache.
//! Source keys and value digests
//! are indexed on disposable disk storage, with at most one window cached per source
//! ([`barca_store::source_index::SourceIndex`]), shared by the nodes that read it.
//!
//! Which nodes: [`plan`]. What a step computed again would read ([`crate::recover`]'s rule)
//! is followed for these nodes by key position: [`recompute`].
//!
//! The decisions are the predictor's own ([`crate::cache::decide_step`] of a step holding one
//! window's keys); only what is held between them differs.
//! `python/tests/test_predict_windows.py` compares the two on the same projects.

use crate::cache::{CacheReader, DecideState};
use crate::recover::{self, CachedSteps, base_of};
use barca_compile::dispatch;
use barca_compile::planner::{ExecutionPlan, Phase, StreamStep};
use barca_model::dag::Dag;
use barca_model::keyed::{KeyedSource, StepKeyed};
use barca_model::step_result::OutputRef;
use barca_model::{BarcaError, NodeKind, PartitionKey};
use barca_store::results::{ExplainSummary, StepReport};
use barca_store::transfer::ArtifactLayout;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// How many keys of a node are decided together. One window's keys, ids, run hashes and
/// cached outputs are held at a time: about 6 MB for one dimension at this size.
pub const WINDOW: usize = 4096;

/// Mutable membership is private until frozen behind Arc for recovery readers.
pub(crate) type Bits = barca_store::bit_positions::BitPositions;

/// One streamed node, once its keys are known.
pub(crate) struct Node {
    /// The expanded step without its keys: its inputs as an expansion leaves them (a dict
    /// source that passes each key its value is no longer an input).
    template: StreamStep,
    /// Sorted dimensions and source snapshots; product keys are read by ordinal.
    keys: Arc<barca_store::source_domain::SourceDomain>,
    selected: Arc<barca_store::source_domain::SourceDomain>,
    original_count: usize,
    bindings: Vec<Option<Binding>>,
    literal: bool,
    /// Digests committed across windows; complete indexes never read unwritten slots.
    written: usize,
    written_positions: Bits,
    /// Each key's run hash, once decided.
    digests: barca_store::digest_slots::DigestSlice,
    outputs: Option<barca_store::text_slots::TextSlice>,
    cutoff: bool,
    outputs_valid: bool,
    /// The keys whose cached result a run would compute again: their artifact is gone and
    /// something reads it.
    lost: Bits,
    /// Keys already predicted to run cannot be recovered again from their old cache hit.
    will_run: Bits,
    /// Per-key evidence lives beside hashes in the shared scratch arena.
    stale: RootSlots,
    refreshed: RootSlots,
    /// Every cached artifact of the node was looked for: what is gone is in `lost`.
    checked: bool,
}

/// The value binding for one dimension, in the domain's sorted dimension order.
struct Binding {
    source_id: String,
    path: String,
    param: Option<String>,
}

/// Zero is absent; other codes index roots from this node's fixed upstream graph.
/// Only a window of codes is held in memory. Both kinds share the hash arena's cache.
#[derive(Default)]
struct RootSlots {
    slots: Option<barca_store::digest_slots::DigestSlice>,
    names: Vec<String>,
    first: Option<(String, String)>,
}

impl RootSlots {
    fn get(&self, i: usize) -> Result<Option<String>, BarcaError> {
        let Some(stale) = &self.slots else {
            return Ok(None);
        };
        let code = u64::from_le_bytes(stale.get(i)?[..8].try_into().expect("eight bytes"));
        if code == 0 {
            return Ok(None);
        }
        let index = usize::try_from(code - 1)
            .map_err(|_| BarcaError::Other("prediction root index overflow".into()))?;
        self.names
            .get(index)
            .cloned()
            .map(Some)
            .ok_or_else(|| BarcaError::Other("prediction root index absent".into()))
    }

    fn save(
        &mut self,
        arena: &barca_store::digest_slots::DigestSlots,
        capacity: usize,
        start: usize,
        ids: &[String],
        roots: Vec<Option<String>>,
    ) -> Result<(), BarcaError> {
        if roots.iter().all(Option::is_none) {
            return Ok(());
        }
        if self.slots.is_none() {
            self.slots = Some(arena.allocate(capacity)?);
        }
        let mut codes = Vec::with_capacity(roots.len());
        for (offset, root) in roots.into_iter().enumerate() {
            let mut code = [0; 32];
            if let Some(root) = root {
                let index = match self.names.iter().position(|known| *known == root) {
                    Some(index) => index,
                    None => {
                        self.names.push(root.clone());
                        self.names.len() - 1
                    }
                };
                code[..8].copy_from_slice(&(index as u64 + 1).to_le_bytes());
                let id = &ids[offset];
                if self.first.as_ref().is_none_or(|(first, _)| id < first) {
                    self.first = Some((id.clone(), root));
                }
            }
            codes.push(code);
        }
        self.slots
            .as_ref()
            .expect("allocated above")
            .write(start, &codes)?;
        Ok(())
    }
}

impl Node {
    fn hold_output(&self, state: &mut DecideState, id: &str, at: usize) -> Result<(), BarcaError> {
        if self.outputs_valid
            && let Some(outputs) = &self.outputs
            && let Some(value) = outputs.get(at)?
        {
            state.sensor_outputs.insert(id.to_owned(), value);
        }
        Ok(())
    }

    fn token_index(&self) -> Result<Arc<barca_store::sorted_tokens::SortedTokens>, BarcaError> {
        if let Some(outputs) = &self.outputs {
            barca_store::sorted_tokens::SortedTokens::build_tokens((0..self.len()).map(|at| {
                let hash = self.hash(at)?;
                let token = match if self.outputs_valid {
                    outputs.get(at)?
                } else {
                    None
                } {
                    Some(output) if self.cutoff => crate::cache::cutoff_token(
                        &self.id(at)?[self.template.step_id.base.len()..],
                        &output,
                    ),
                    Some(output) => format!("{hash}+output:{output}"),
                    None => hash,
                };
                Ok((self.id(at)?, token))
            }))
        } else {
            barca_store::sorted_tokens::SortedTokens::build(
                (0..self.len()).map(|at| Ok((self.id(at)?, self.digests.get(at)?))),
            )
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    /// `dim=key` of position `i`: what a report lists.
    pub(crate) fn suffix(&self, i: usize) -> Result<String, BarcaError> {
        Ok(self.keys.key(i)?.suffix())
    }

    pub(crate) fn id(&self, i: usize) -> Result<String, BarcaError> {
        Ok(self.keys.key(i)?.display_id(&self.template.step_id.base))
    }

    /// Match the same parsed display ids as full-domain refresh validation, one at a time.
    pub(crate) fn matches_selection(&self, selected: &PartitionKey) -> Result<bool, BarcaError> {
        for i in 0..self.len() {
            let id = barca_model::StepId::parse(&self.id(i)?);
            if selected
                .iter()
                .all(|(dim, value)| id.partition.get(dim) == Some(value))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The node's step holding the keys at `range`, as an expansion makes it.
    pub(crate) fn window_step(
        &self,
        range: std::ops::Range<usize>,
    ) -> Result<StreamStep, BarcaError> {
        let mut hashes = vec![HashMap::new(); self.bindings.len()];
        let mut keys = Vec::with_capacity(range.len());
        for position in range {
            let mut values = Vec::with_capacity(self.bindings.len());
            for (at, (dim, _)) in self.keys.dimensions().enumerate() {
                let entry = self.keys.entry(at, position)?;
                if self.bindings[at]
                    .as_ref()
                    .is_some_and(|binding| binding.param.is_some())
                    && let Some(digest) = entry.digest
                {
                    hashes[at].insert(entry.key.clone(), barca_model::hash::hex(&digest));
                }
                values.push((dim.to_string(), entry.key));
            }
            keys.push(PartitionKey::from_iter(values));
        }
        let sources: Vec<KeyedSource> = self
            .keys
            .dimensions()
            .enumerate()
            .filter(|(_, (_, source))| source.is_keyed())
            .map(|(at, (dim, _))| {
                let binding = self.bindings[at]
                    .as_ref()
                    .expect("dict source has a binding");
                KeyedSource {
                    dim: dim.to_string(),
                    source_id: binding.source_id.clone(),
                    path: binding.path.clone(),
                    param: binding.param.clone(),
                    hashes: Arc::new(std::mem::take(&mut hashes[at])),
                }
            })
            .collect();
        let mut step = self.template.with_keys(keys);
        step.keyed = StepKeyed {
            order: None,
            sources: (!sources.is_empty()).then(|| Arc::new(sources)),
            is_source: self.template.keyed.is_source,
            no_keys: self.keys.is_empty(),
        };
        Ok(step)
    }

    /// The run hash of position `i`, as it was decided.
    fn hash(&self, i: usize) -> Result<String, BarcaError> {
        Ok(barca_model::hash::hex(&self.digests.get(i)?))
    }
}

fn digest_of(hash: &str) -> Option<[u8; 32]> {
    let bytes = hash.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let nibble = |b: u8| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; 32];
    for (i, pair) in bytes.chunks(2).enumerate() {
        out[i] = nibble(pair[0])? << 4 | nibble(pair[1])?;
    }
    Some(out)
}

#[derive(Clone, PartialEq, Eq)]
enum AxisShape {
    Literal([u8; 32]),
    Source(String),
}

fn literal_axes<'a>(
    dag: &'a Dag,
    base: &str,
) -> Vec<(&'a String, &'a Vec<barca_model::PartitionValue>)> {
    let Some(node) = dag.get_node(base) else {
        return Vec::new();
    };
    let mut axes: Vec<_> = node
        .decl
        .partitions
        .iter()
        .filter_map(|(dim, spec)| match spec {
            barca_model::PartitionSpec::Static { values } if !values.is_empty() => {
                Some((dim, values))
            }
            _ => None,
        })
        .collect();
    axes.sort_by(|a, b| a.0.cmp(b.0));
    axes
}

fn literal_keys(values: &[barca_model::PartitionValue]) -> impl Iterator<Item = String> + '_ {
    values.iter().map(|value| match value {
        barca_model::PartitionValue::Str(value) => value.clone(),
        barca_model::PartitionValue::Int(value) => value.to_string(),
    })
}

/// The nodes of `plan` a prediction decides a window at a time: every node whose keys come
/// from literal axes or `partitions_from` sources, when each of them
///
/// - has literal axes or dimensions from sources;
/// - reads only unpartitioned nodes or other windowed nodes; exact display ids take
///   precedence over whole-input tokens, including across different domains;
/// - is read only by such nodes and by unpartitioned ones (a `collect()`, which is hashed
///   against every key: [`Streamed::hold_all`]).
///
/// `None` when the plan has no such node or one of them is not so: the prediction then holds
/// every key, as it did before.
pub(crate) fn plan(dag: &Dag, plan: &ExecutionPlan) -> Option<HashSet<String>> {
    let steps = || {
        plan.phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
    };
    let mut class: HashMap<&str, Vec<(String, AxisShape)>> = HashMap::new();
    let mut plain: HashSet<&str> = HashSet::new();
    let mut keyed: HashSet<&str> = HashSet::new();
    for step in steps() {
        let base = step.step_id.base_id();
        if step.pending_partitions.is_empty() && step.partition_range.is_none() {
            if step.partition_keys.is_empty() && step.step_id.partition.is_empty() {
                plain.insert(base);
            } else {
                keyed.insert(base);
            }
            continue;
        }
        let node = dag.get_node(base)?;
        let mut dims: Vec<(String, AxisShape)> = if step.partition_range.is_some() {
            if let Some(shape) = class.get(base).filter(|shape| {
                shape
                    .iter()
                    .all(|(_, axis)| matches!(axis, AxisShape::Literal(_)))
            }) {
                shape.clone()
            } else {
                literal_axes(dag, base)
                    .into_iter()
                    .map(|(dim, values)| {
                        (
                            dim.clone(),
                            AxisShape::Literal(
                                barca_store::source_index::SourceIndex::keys_digest(literal_keys(
                                    values,
                                )),
                            ),
                        )
                    })
                    .collect()
            }
        } else {
            step.pending_partitions
                .iter()
                .map(|(dim, source)| (dim.clone(), AxisShape::Source(source.clone())))
                .collect()
        };
        dims.sort_by(|a, b| a.0.cmp(&b.0));
        if (step.partition_range.is_none() && node.decl.partitions.len() != dims.len())
            || !step.partition_keys.is_empty()
            || !step.step_id.partition.is_empty()
        {
            return None;
        }
        if class.get(base).is_some_and(|other| other != &dims) {
            return None;
        }
        class.insert(base, dims);
    }
    if class.is_empty()
        || class
            .keys()
            .any(|base| plain.contains(base) || keyed.contains(base))
    {
        return None;
    }
    for step in steps() {
        let base = step.step_id.base_id();
        let own = class.get(base);
        for up in step.inputs.values().map(|up| base_of(up)) {
            match (own, class.get(up)) {
                (Some(_), Some(_)) => {}
                // A streamed node reads an unpartitioned one whole.
                (Some(_), None) if plain.contains(up) && !keyed.contains(up) => {}
                (Some(_), None) => return None,
                // A streamed node is read whole by an unpartitioned step only.
                (None, Some(_)) if plain.contains(base) && !keyed.contains(base) => {}
                (None, Some(_)) => return None,
                (None, None) => {}
            }
        }
    }
    Some(class.keys().map(|base| base.to_string()).collect())
}

/// One entry of a phase's order of decision: a step as planned, or a chunk of a streamed
/// node's keys (what an expansion hands one worker).
pub(crate) enum Item<'p> {
    Step(&'p StreamStep),
    Chunk {
        base: String,
        range: std::ops::Range<usize>,
        pinned: bool,
    },
}

impl Item<'_> {
    fn base(&self) -> &str {
        match self {
            Item::Step(step) => step.step_id.base_id(),
            Item::Chunk { base, .. } => base,
        }
    }
}

/// The positions a running step reads of another streamed node, mapped by exact ids.
pub(crate) struct Want {
    /// The node read.
    pub(crate) input: String,
    /// The positions read.
    pub(crate) keys: Arc<Bits>,
    /// Whether a key of the step is no key of the node: that key reads every key of it
    /// (`dispatch::provided_from` decides the whole-result fallback for each key, #1386).
    pub(crate) whole: bool,
}

/// What a set of steps about to run (or to be computed again) reads.
#[derive(Default)]
pub(crate) struct Needs {
    /// Artifacts of nodes held whole.
    pub(crate) paths: Vec<String>,
    /// Keys of streamed nodes, one entry for each step that reads them.
    pub(crate) wants: Vec<Want>,
    /// Streamed nodes read whole (a `collect()`, the output a command returns).
    pub(crate) all_of: Vec<String>,
    /// The nodes with steps in the same set: a reader of one gets its keys from the run, not
    /// a fan-in of what is cached ([`dispatch::build_provided_inputs`]).
    pub(crate) in_phase: HashSet<String>,
}

/// The keys of a node found lost in one call of [`recompute`].
#[derive(Default)]
struct Marks {
    count: usize,
    /// The least of them, as many as a report lists.
    keys: Vec<String>,
    /// The first in the order the predictor marks them: by layer, then id. With its path.
    first: Option<(usize, String, String)>,
}

/// Static selected domains are resolved before plan narrowing, so empty chunks/phases and
/// usage errors keep the ordinary planner's timing and shape.
#[derive(Default)]
pub(crate) struct StaticDomains {
    pub(crate) domains: HashMap<String, Arc<barca_store::source_domain::SourceDomain>>,
}
impl StaticDomains {
    pub(crate) fn build(
        dag: &Dag,
        plan: &ExecutionPlan,
        selection: &barca_compile::selection::PartitionSelection,
    ) -> Result<Self, BarcaError> {
        let mut result = Self::default();
        let mut axes = HashMap::new();
        for step in plan
            .phases
            .iter()
            .flat_map(|phase| &phase.streams)
            .flat_map(|stream| &stream.steps)
        {
            let base = step.step_id.base_id();
            if step.partition_range.is_none() || result.domains.contains_key(base) {
                continue;
            }
            let node = dag.get_node(base).expect("planned node");
            let sizes = selection.static_axis_sizes(&node.decl.partitions);
            let filter = literal_axes(dag, base)
                .iter()
                .any(|(dim, values)| sizes[dim.as_str()] != values.len());
            let mut sources = Vec::new();
            for (dim, values) in literal_axes(dag, base) {
                let digest =
                    barca_store::source_index::SourceIndex::keys_digest(literal_keys(values));
                let key = (digest, if filter { dim.clone() } else { String::new() });
                let source = match axes.get(&key) {
                    Some(source) => Arc::clone(source),
                    None => {
                        let source = barca_store::source_index::SourceIndex::from_keys(
                            literal_keys(values),
                        )?;
                        let source = if filter && let Some(selected) = selection.dimensions.get(dim)
                        {
                            source.project_keys(selected)?
                        } else {
                            source
                        };
                        let source = Arc::new(source);
                        axes.insert(key, source.clone());
                        source
                    }
                };
                sources.push((dim.clone(), source));
            }
            let domain = barca_store::source_domain::SourceDomain::new(sources)?;
            let no_match = literal_axes(dag, base).iter().any(|(dim, values)| {
                selection.dimensions.get(*dim).is_some_and(|selected| {
                    !literal_keys(values).any(|value| selected.contains(&value))
                })
            });
            let domain = if no_match {
                domain.select_none()?
            } else if selection.exact_keys().is_some()
                && domain
                    .dimensions()
                    .any(|(dim, _)| selection.dimensions.contains_key(dim))
            {
                domain.select(|key| selection.matches(key))?
            } else {
                domain
            };
            result.domains.insert(base.to_string(), Arc::new(domain));
        }
        Ok(result)
    }
    pub(crate) fn range(
        &self,
        base: &str,
        range: std::ops::Range<usize>,
    ) -> Result<std::ops::Range<usize>, BarcaError> {
        self.domains[base].projected_range(range)
    }
}

struct ProjectedAxis {
    source: Arc<barca_store::source_index::SourceIndex>,
    dimension: String,
    selected: Arc<barca_store::source_index::SourceIndex>,
    original_count: usize,
}

/// The streamed nodes of one prediction.
pub(crate) struct Streamed {
    window: usize,
    selection: Option<barca_compile::selection::PartitionSelection>,
    static_domains: StaticDomains,
    pruning: Option<(Vec<String>, Arc<barca_store::pins::Snapshot>)>,
    projected: Vec<ProjectedAxis>,
    bases: HashSet<String>,
    nodes: HashMap<String, Node>,
    digests: barca_store::digest_slots::DigestSlots,
    texts: barca_store::text_slots::TextSlots,
    polls: Vec<String>,
    positions: barca_store::bit_positions::PositionArena,
    /// A source's keys by its artifact's path.
    sources: HashMap<String, Arc<barca_store::source_index::SourceIndex>>,
    literals: HashMap<[u8; 32], Arc<barca_store::source_index::SourceIndex>>,
    /// Lazy exact-id token/position indexes for parsed keys, released each phase.
    indexed_inputs: HashMap<String, Arc<barca_store::sorted_tokens::SortedTokens>>,
    /// Additional parsed identities and whole-input roots held only for the current window.
    extra_inputs: Vec<String>,
    extra_roots: Vec<String>,
    /// Set when the prediction cannot go on a window at a time: the caller predicts again,
    /// holding every key.
    stopped: Arc<AtomicBool>,
    /// What the running steps of the phase being decided read.
    needs: Needs,
    /// The nodes held whole that those steps read.
    reads: std::collections::BTreeSet<String>,
    /// The nodes whose every run hash is in the state for the phase being decided.
    held: Vec<String>,
    /// The nodes whose every key was decided, in a phase before the one being decided.
    complete: HashSet<String>,
    /// Windows decided, for the trace.
    pub(crate) windows: usize,
    /// The most run hashes the prediction held once a window was decided and released.
    pub(crate) hashes: usize,
}

impl Streamed {
    pub(crate) fn new(bases: HashSet<String>, window: usize, stopped: Arc<AtomicBool>) -> Self {
        Self {
            window: window.max(1),
            selection: None,
            static_domains: StaticDomains::default(),
            pruning: None,
            projected: Vec::new(),
            bases,
            nodes: HashMap::new(),
            digests: Default::default(),
            texts: Default::default(),
            polls: Vec::new(),
            positions: Default::default(),
            sources: HashMap::new(),
            literals: HashMap::new(),
            indexed_inputs: HashMap::new(),
            extra_inputs: Vec::new(),
            extra_roots: Vec::new(),
            stopped,
            needs: Needs::default(),
            reads: Default::default(),
            held: Vec::new(),
            complete: HashSet::new(),
            windows: 0,
            hashes: 0,
        }
    }

    pub(crate) fn select(
        &mut self,
        selection: Option<&barca_compile::selection::PartitionSelection>,
        domains: StaticDomains,
    ) {
        self.selection = selection.cloned();
        self.static_domains = domains;
    }

    pub(crate) fn prune_pins(&mut self, targets: &[&str], pins: Arc<barca_store::pins::Snapshot>) {
        if !targets.is_empty() && !pins.is_empty() {
            self.pruning = Some((targets.iter().map(|id| id.to_string()).collect(), pins));
        }
    }

    fn pinned_chunk(&self, base: &str, range: std::ops::Range<usize>) -> Result<bool, BarcaError> {
        if range.is_empty() {
            return Ok(false);
        }
        let Some((_, pins)) = &self.pruning else {
            return Ok(false);
        };
        for at in range {
            if pins.get(&self.nodes[base].id(at)?)?.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Sparse filtering removes nonempty chunks entirely; an originally empty source
    /// instead retains the ordinary no-keys placeholder. Only the former loses registration.
    pub(crate) fn omit_empty_selection(&mut self, base: &str) -> bool {
        if self
            .nodes
            .get(base)
            .is_some_and(|node| node.len() == 0 && node.keys.envelope_len() > 0)
        {
            self.bases.remove(base);
            true
        } else {
            false
        }
    }

    pub(crate) fn counts(&self, base: &str) -> Option<(usize, usize)> {
        self.nodes
            .get(base)
            .filter(|node| !node.literal)
            .map(|node| (node.selected.len(), node.original_count))
    }

    pub(crate) fn positions(&self, capacity: usize) -> Result<Bits, BarcaError> {
        Ok(self.positions.allocate(capacity)?)
    }

    pub(crate) fn window(&self) -> usize {
        self.window
    }

    pub(crate) fn take_polls(&mut self) -> Vec<String> {
        std::mem::take(&mut self.polls)
    }

    pub(crate) fn poll_step(
        &self,
        base: &str,
        range: std::ops::Range<usize>,
    ) -> Result<Option<StreamStep>, BarcaError> {
        let node = &self.nodes[base];
        let mut keys = Vec::new();
        let mut hashes = HashMap::new();
        for at in range.clone() {
            if node.will_run.get(at)? {
                let key = node.keys.key(at)?;
                hashes.insert(key.display_id(base), node.hash(at)?);
                keys.push(key);
            }
        }
        if keys.is_empty() {
            return Ok(None);
        }
        let mut step = node.window_step(range)?.with_keys(keys);
        step.run_hashes = hashes;
        Ok(Some(step))
    }

    pub(crate) fn save_polled(
        &mut self,
        state: &mut DecideState,
        base: &str,
        range: std::ops::Range<usize>,
        failed: bool,
    ) -> Result<(), BarcaError> {
        let node = self.nodes.get_mut(base).expect("polled node");
        if failed {
            node.outputs_valid = false;
            state.sensor_output_bases.remove(base);
        }
        for at in range.clone() {
            if node.will_run.get(at)? {
                let id = node.id(at)?;
                if let Some(outputs) = &node.outputs {
                    outputs.set(at, state.sensor_outputs.get(&id).map(String::as_str))?;
                }
                if node.outputs_valid
                    && state.sensor_outputs.contains_key(&id)
                    && !state.sensor_output_bases.contains(base)
                {
                    state.sensor_output_bases.insert(base.to_owned());
                }
            }
        }
        // Remove after all duplicate positions have saved the shared value.
        for at in range {
            if node.will_run.get(at)? {
                state.sensor_outputs.remove(&node.id(at)?);
            }
        }
        Ok(())
    }

    pub(crate) fn is_streamed(&self, base: &str) -> bool {
        self.bases.contains(base)
    }

    pub(crate) fn bases(&self) -> &HashSet<String> {
        &self.bases
    }

    /// A chunk of the node of `probe` (its step with no key) has the keys `runs` to run:
    /// what they read is needed when the phase is decided ([`Self::take_needs`]).
    pub(crate) fn runs(&mut self, probe: &StreamStep, runs: Bits) -> Result<(), BarcaError> {
        if probe.kind == NodeKind::Sensor
            && !self
                .polls
                .iter()
                .any(|base| base == probe.step_id.base_id())
        {
            self.polls.push(probe.step_id.base_id().to_owned());
        }
        if let Some(node) = self.nodes.get_mut(probe.step_id.base_id()) {
            for position in runs.iter() {
                node.will_run.set(position?)?;
            }
        }
        self.needs
            .in_phase
            .insert(probe.step_id.base_id().to_string());
        let mut inputs: Vec<&str> = probe.inputs.values().map(|up| base_of(up)).collect();
        inputs.sort();
        inputs.dedup();
        let runs = Arc::new(runs);
        for up in inputs {
            if self.bases.contains(up) {
                let (keys, whole) =
                    self.input_positions(probe.step_id.base_id(), up, runs.clone())?;
                // A `collect()` reads every key of it, whatever keys the two share (#1411).
                let whole = whole || probe.collects_from(up);
                self.needs.wants.push(Want {
                    input: up.to_string(),
                    keys,
                    whole,
                });
            } else {
                self.reads.insert(up.to_string());
            }
        }
        Ok(())
    }

    /// Keep the ordinal shortcut for shared domains; other domains use exact display ids.
    /// Also whether one of `keys` is no key of `up`, and so reads the whole of it.
    fn input_positions(
        &mut self,
        base: &str,
        up: &str,
        keys: Arc<Bits>,
    ) -> Result<(Arc<Bits>, bool), BarcaError> {
        let (Some(node), Some(input)) = (self.nodes.get(base), self.nodes.get(up)) else {
            return Ok((keys, false));
        };
        if node.keys.same_as(&input.keys) {
            return Ok((keys, false));
        }
        let total = input.len();
        let index = self.input_index(up)?;
        let mut mapped = self.positions.allocate(total)?;
        let mut whole = false;
        for position in keys.iter() {
            let id = self.nodes[base].keys.key(position?)?.display_id(up);
            match index.position(&id)? {
                Some(at) => {
                    mapped.set(at)?;
                }
                None => whole = true,
            }
        }
        Ok((Arc::new(mapped), whole))
    }

    fn input_index(
        &mut self,
        up: &str,
    ) -> Result<Arc<barca_store::sorted_tokens::SortedTokens>, BarcaError> {
        if let Some(index) = self.indexed_inputs.get(up) {
            return Ok(index.clone());
        }
        let Some(input) = self.nodes.get(up) else {
            return Err(self.stop("an indexed input has no domain"));
        };
        if input.written != input.len() {
            return Err(self.stop("an indexed input is unfinished"));
        }
        let index = input.token_index()?;
        self.indexed_inputs.insert(up.to_string(), index.clone());
        Ok(index)
    }

    fn hold_different_input(
        &mut self,
        state: &mut DecideState,
        base: &str,
        up: &str,
        range: std::ops::Range<usize>,
    ) -> Result<(), BarcaError> {
        let index = self.input_index(up)?;
        state.hold_fan_in(up.to_string(), index.clone());
        let input = &self.nodes[up];
        if let Some((_, root)) = &input.refreshed.first {
            state.whole_refresh.insert(up.to_string(), root.clone());
        }
        let first = match (&input.refreshed.first, &input.stale.first) {
            (Some(refresh), Some(stale)) if refresh.0 <= stale.0 => Some(refresh),
            (_, Some(stale)) => Some(stale),
            (refresh, None) => refresh.as_ref(),
        };
        if let Some((_, root)) = first {
            state.whole_stale.insert(up.to_string(), root.clone());
        }
        self.extra_roots.push(up.to_string());
        for at in range {
            let key = self.nodes[base].keys.key(at)?;
            let parsed = barca_model::StepId::parse(&key.display_id(base));
            for id in [key.display_id(up), parsed.partition.display_id(up)] {
                if let Some(position) = index.position(&id)? {
                    state.hold_hash(id.clone(), input.hash(position)?);
                    input.hold_output(state, &id, position)?;
                    if let Some(root) = input.stale.get(position)? {
                        state.stale_cached.insert(id.clone(), root);
                    }
                    if let Some(root) = input.refreshed.get(position)? {
                        state.refreshed_ids.insert(id.clone());
                        state.cascade_roots.insert(id.clone(), root);
                    }
                    self.extra_inputs.push(id);
                }
            }
        }
        Ok(())
    }

    /// What the chunks decided to run in the phase read, now that every step of the phase is
    /// decided: `all_outputs` has the cached outputs of the nodes held whole.
    pub(crate) fn take_needs(&mut self, all_outputs: &HashMap<String, OutputRef>) -> Needs {
        let mut needs = std::mem::take(&mut self.needs);
        for up in std::mem::take(&mut self.reads) {
            if let Some(oref) = all_outputs.get(&up) {
                needs.paths.push(oref.path.clone());
            }
        }
        needs
    }

    pub(crate) fn node(&self, base: &str) -> Option<&Node> {
        self.nodes.get(base)
    }

    /// The keys of every node decided by window, once all are decided: each node's display
    /// ids into `members` and those of the keys predicted to run into `will_run`, as a
    /// prediction holding every key registers them ([`DecideState::register_steps`], and
    /// [`crate::predict`] where a step is decided to run). A node whose keys were not read
    /// has no entry in either, and a node none of whose keys runs has none in `will_run`.
    /// What this holds is the ids, twice at most: about 0.1 KB a key.
    pub(crate) fn list_keys(
        &self,
        members: &mut crate::cache::ExpandedMembership,
        will_run: &mut crate::cache::ExpandedMembership,
    ) -> Result<(), BarcaError> {
        for (base, node) in &self.nodes {
            let all = members.entry(base.clone()).or_default();
            for at in 0..node.len() {
                all.insert(node.id(at)?);
            }
            if node.will_run.is_empty() {
                continue;
            }
            let runs = will_run.entry(base.clone()).or_default();
            for at in node.will_run.iter() {
                runs.insert(node.id(at?)?);
            }
        }
        Ok(())
    }

    /// The run hash of each decided key of the windowed nodes `wanted` names, by display id,
    /// as a prediction holding every key keeps them ([`DecideState::run_hashes`]): without
    /// the keys predicted to run, or to run again because their result is gone, when it wants
    /// the cached ones only.
    pub(crate) fn list_hashes(
        &self,
        wanted: &mut crate::cache::KeyHashes,
    ) -> Result<(), BarcaError> {
        for (base, node) in &self.nodes {
            if !wanted.wants(base) {
                continue;
            }
            for at in 0..node.len() {
                let runs = wanted.cached && (node.will_run.get(at)? || node.lost.get(at)?);
                if node.written_positions.get(at)? && !runs {
                    wanted.hashes.insert(node.id(at)?, node.hash(at)?);
                }
            }
        }
        Ok(())
    }

    /// Stop predicting a window at a time: `why` is not something this module decides.
    pub(crate) fn stop(&self, why: &str) -> BarcaError {
        self.stopped.store(true, Ordering::Relaxed);
        BarcaError::Other(format!("prediction by window stopped: {why}"))
    }

    /// Read the keys of `step` (a step of a streamed node, as planned) from its source, as an
    /// expansion does ([`dispatch::expand_pending_partitions_filtered`]). `Err` inside is the
    /// expansion's failure, with its message.
    pub(crate) fn expand(
        &mut self,
        dag: &Dag,
        step: &StreamStep,
        all_outputs: &HashMap<String, OutputRef>,
    ) -> Result<Result<(), String>, BarcaError> {
        let base = step.step_id.base_id().to_string();
        let literal = step.partition_range.is_some();
        if !literal && step.pending_partitions.is_empty() {
            return Err(self.stop("a step with no pending dimension"));
        }
        let mut dims: Vec<_> = step.pending_partitions.iter().collect();
        dims.sort();
        let mut sources = Vec::new();
        let mut bindings = Vec::new();
        let mut inputs = step.inputs.clone();
        let prebuilt = self.static_domains.domains.get(&base).cloned();
        let mut original_count = 1usize;
        if literal && prebuilt.is_none() {
            for (dim, values) in literal_axes(dag, &base) {
                let digest =
                    barca_store::source_index::SourceIndex::keys_digest(literal_keys(values));
                let keys = match self.literals.get(&digest) {
                    Some(keys) => keys.clone(),
                    None => {
                        let keys = Arc::new(barca_store::source_index::SourceIndex::from_keys(
                            literal_keys(values),
                        )?);
                        self.literals.insert(digest, keys.clone());
                        keys
                    }
                };
                sources.push((dim.clone(), keys));
                bindings.push(None);
            }
            // Static dimensions take precedence in the existing planner, including when
            // a declaration also contains derived dimensions. Preserve that behavior.
            dims.clear();
        }
        if literal {
            dims.clear();
        }
        for (dim, source_name) in dims {
            let Some(source_id) =
                dispatch::partition_source_id(dag, all_outputs, &base, source_name)
            else {
                return Ok(Err(dispatch::no_source_output(source_name)));
            };
            let oref = match dispatch::source_output(all_outputs, &source_id, source_name) {
                Ok(oref) => oref,
                Err(why) => return Ok(Err(why)),
            };
            let keys = match self.sources.get(&oref.path) {
                Some(keys) => keys.clone(),
                None => {
                    let reader = match barca_model::packs::open(&oref.path) {
                        Ok(reader) => reader,
                        Err(error) => {
                            return Ok(Err(format!(
                                "partitions_from source '{source_name}': cannot read {}: {error}",
                                oref.path
                            )));
                        }
                    };
                    let keys = match barca_store::source_index::SourceIndex::read(reader)? {
                        Ok(keys) => Arc::new(keys),
                        Err(why) => return Ok(Err(dispatch::source_unreadable(source_name, &why))),
                    };
                    self.sources.insert(oref.path.clone(), keys.clone());
                    keys
                }
            };
            let mut count = keys.len();
            let keys = if let Some(selected) = self
                .selection
                .as_ref()
                .and_then(|selection| selection.dimensions.get(dim))
            {
                if let Some(projected) = self.projected.iter().find(|projected| {
                    projected.dimension == *dim && Arc::ptr_eq(&projected.source, &keys)
                }) {
                    count = projected.original_count;
                    projected.selected.clone()
                } else {
                    let projected = if keys.is_keyed() && keys.has_repeated_key() {
                        match barca_store::source_index::SourceIndex::read_projected(
                            barca_model::packs::open(&oref.path)?,
                            selected,
                        )? {
                            Ok((original, projected)) => {
                                count = original;
                                projected
                            }
                            Err(why) => {
                                return Ok(Err(dispatch::source_unreadable(source_name, &why)));
                            }
                        }
                    } else {
                        keys.project_keys(selected)?
                    };
                    let projected = Arc::new(projected);
                    self.projected.push(ProjectedAxis {
                        source: keys,
                        dimension: dim.clone(),
                        selected: projected.clone(),
                        original_count: count,
                    });
                    projected
                }
            } else {
                keys
            };
            original_count = original_count.saturating_mul(count);
            let inherited = dag
                .get_node(&base)
                .is_some_and(|n| n.decl.inherited_partitions.contains(dim));
            let param = if !keys.is_keyed() || inherited {
                None
            } else {
                let named = inputs
                    .iter()
                    .find(|(_, up)| **up == source_id)
                    .map(|(param, _)| param.clone());
                match named {
                    Some(param) => {
                        inputs.remove(&param);
                        Some(param)
                    }
                    None => Some(source_name.clone()),
                }
            };
            sources.push((dim.clone(), keys));
            bindings.push(Some(Binding {
                source_id,
                path: oref.path.clone(),
                param,
            }));
        }
        let keys = match prebuilt {
            Some(keys) => keys,
            None => {
                let domain = barca_store::source_domain::SourceDomain::new(sources)?;
                let domain = if self.selection.as_ref().is_some_and(|selection| {
                    selection.exact_keys().is_some()
                        && domain
                            .dimensions()
                            .any(|(dim, _)| selection.dimensions.contains_key(dim))
                }) {
                    domain.select(|key| self.selection.as_ref().unwrap().matches(key))?
                } else {
                    domain
                };
                Arc::new(domain)
            }
        };
        let selected = keys;
        let keys = if let Some((targets, pins)) = &self.pruning {
            let targets: Vec<&str> = targets.iter().map(String::as_str).collect();
            let mut demand = barca_store::pins::Demand::new(dag, &targets, pins);
            Arc::new(selected.select_result(|key| demand.needed(&base, key))?)
        } else {
            selected.clone()
        };
        if literal {
            bindings = (0..keys.dimensions().count()).map(|_| None).collect();
        }

        let mut template = step.with_keys(Vec::new());
        template.inputs = inputs;
        template.pending_partitions = HashMap::new();
        template.run_hashes = step.run_hashes.clone();
        let outputs = if crate::cache::folds_output(dag, &base) {
            Some(self.texts.allocate(&self.digests, keys.len())?)
        } else {
            None
        };
        self.nodes.insert(
            base,
            Node {
                template,
                bindings,
                literal,
                written: 0,
                written_positions: self.positions.allocate(keys.len())?,
                outputs,
                cutoff: crate::cache::is_cutoff(dag, step.step_id.base_id()),
                outputs_valid: true,
                digests: self.digests.allocate(keys.len())?,
                lost: self.positions.allocate(keys.len())?,
                will_run: self.positions.allocate(keys.len())?,
                keys,
                selected,
                original_count,
                checked: false,
                stale: RootSlots::default(),
                refreshed: RootSlots::default(),
            },
        );
        Ok(Ok(()))
    }

    /// The order a phase's steps are decided in once the nodes of `expanded` (streamed nodes
    /// whose keys were read, in the order the phase names them) are cut into chunks for
    /// `pool_size` workers: the order of [`crate::cache::in_dependency_order`] over the phase
    /// an expansion builds ([`dispatch::expand_pending_partitions_filtered`]).
    pub(crate) fn order<'p>(
        &self,
        dag: &Dag,
        phase: &'p Phase,
        expanded: &[String],
        pool_size: usize,
    ) -> Result<Vec<Item<'p>>, BarcaError> {
        let mut units: Vec<(Vec<Item<'p>>, usize)> = Vec::new();
        let passthrough: Vec<Item<'p>> = phase
            .streams
            .iter()
            .flat_map(|stream| &stream.steps)
            .filter(|step| step.pending_partitions.is_empty())
            .map(|step| match &step.partition_range {
                Some(range) => {
                    let base = step.step_id.base_id();
                    let node = &self.nodes[base];
                    let range = node.keys.projected_from(&node.selected, range.clone())?;
                    if range.is_empty() && !node.selected.is_empty() {
                        return Ok(None);
                    }
                    let pinned = self.pinned_chunk(base, range.clone())?;
                    Ok(Some(Item::Chunk {
                        base: base.to_string(),
                        range,
                        pinned,
                    }))
                }
                None => Ok(Some(Item::Step(step))),
            })
            .collect::<Result<Vec<_>, BarcaError>>()?
            .into_iter()
            .flatten()
            .collect();
        if !passthrough.is_empty() {
            let weight = passthrough
                .iter()
                .map(|item| match item {
                    Item::Step(step) => step.partition_keys.len().max(1),
                    Item::Chunk { range, .. } => range.len().max(1),
                })
                .fold(0usize, usize::saturating_add);
            units.push((passthrough, weight));
        }
        for base in expanded {
            if self.nodes.get(base).is_some_and(|node| node.literal) {
                continue;
            }
            let total = self
                .nodes
                .get(base)
                .map_or(0, |node| node.keys.envelope_len());
            if total == 0 {
                let chunk = Item::Chunk {
                    base: base.clone(),
                    range: 0..0,
                    pinned: false,
                };
                units.push((vec![chunk], 1));
                continue;
            }
            let mut start = 0;
            for size in dispatch::chunk_sizes(total, pool_size) {
                let node = &self.nodes[base];
                let selected = node.selected.projected_range(start..start + size)?;
                let range = node.keys.projected_range(start..start + size)?;
                if !selected.is_empty() {
                    let items = if range.is_empty() {
                        Vec::new()
                    } else {
                        vec![Item::Chunk {
                            base: base.clone(),
                            pinned: self.pinned_chunk(base, range.clone())?,
                            range,
                        }]
                    };
                    // Ordinary expansion packs before pin pruning. Empty pruned units still
                    // participate in that layout, then disappear when items are flattened.
                    units.push((items, selected.len()));
                }
                start += size;
            }
        }
        let weights: Vec<usize> = units.iter().map(|(_, weight)| *weight).collect();
        let (targets, streams) = dispatch::pack_units(&weights, pool_size);
        let mut by_stream: Vec<Vec<Item<'p>>> = (0..streams).map(|_| Vec::new()).collect();
        for ((items, _), target) in units.into_iter().zip(targets) {
            by_stream[target].extend(items);
        }
        let mut items: Vec<Item<'p>> = by_stream.into_iter().flatten().collect();
        let rank: HashMap<&str, usize> = dag
            .order_for(items.iter().map(Item::base))
            .into_iter()
            .enumerate()
            .map(|(i, id)| (id, i))
            .collect();
        let ranks: Vec<usize> = items
            .iter()
            .map(|item| rank.get(item.base()).copied().unwrap_or(usize::MAX))
            .collect();
        let mut order: Vec<usize> = (0..items.len()).collect();
        // Stable: the chunks of one node stay in stream order.
        order.sort_by_key(|&i| ranks[i]);
        let mut slots: Vec<Option<Item<'p>>> = items.drain(..).map(Some).collect();
        Ok(order.into_iter().filter_map(|i| slots[i].take()).collect())
    }

    /// The ordinary explanation parses display ids. Preserve its direct/aligned/whole
    /// input precedence even when parsing changes the key, using complete disk indexes.
    pub(crate) fn explanation_components(
        &mut self,
        dag: &Dag,
        state: &DecideState,
        base: &str,
        id: &str,
    ) -> Result<Option<BTreeMap<String, String>>, BarcaError> {
        let Some(mut current) = crate::changes::step_components(dag, state, id) else {
            return Ok(None);
        };
        let parsed = barca_model::StepId::parse(id);
        if parsed.base_id() != base {
            return Ok(Some(current));
        }
        let definition = dag.get_node(base).expect("planned node");
        for up in definition
            .resolved_inputs
            .values()
            .chain(definition.resolved_collected.values())
        {
            let Some(input) = self.nodes.get(up) else {
                continue;
            };
            if state.run_hashes().contains_key(up) {
                continue;
            }
            if !self.indexed_inputs.contains_key(up) {
                if input.written != input.len() {
                    return Err(self.stop("an explanation reads an unfinished input"));
                }
                let index = input.token_index()?;
                self.indexed_inputs.insert(up.clone(), index);
            }
            // A `collect()` is explained by every key of its input, never by its own (#1411).
            let aligned = (!parsed.partition.is_empty()
                && !definition.resolved_collected.values().any(|c| c == up))
            .then(|| parsed.partition.display_id(up));
            let label = crate::changes::upstream_label(dag, up);
            current.remove(&label);
            if let Some(component) = self.indexed_inputs[up].component_for(aligned.as_deref())? {
                current.insert(label, component);
            }
        }
        if let Some(node) = self.nodes.get(base) {
            let mut cleared = HashSet::new();
            for (at, (dim, source)) in node.keys.dimensions().enumerate() {
                let Some(binding) = node.bindings[at]
                    .as_ref()
                    .filter(|binding| binding.param.is_some())
                else {
                    continue;
                };
                let label = format!("value {}", binding.source_id);
                if cleared.insert(&binding.source_id) {
                    current.remove(&label);
                }
                let Some(key) = parsed.partition.get(dim) else {
                    continue;
                };
                let Some(digest) = source.digest_for(key)? else {
                    continue;
                };
                let run_hash = if crate::cache::is_cutoff(dag, &binding.source_id) {
                    "cutoff"
                } else {
                    state
                        .run_hashes()
                        .get(&binding.source_id)
                        .map(String::as_str)
                        .unwrap_or("")
                };
                let token = barca_model::keyed::token(run_hash, &barca_model::hash::hex(&digest));
                current.insert(label, barca_model::hash::short_digest(token.as_bytes()));
            }
        }
        Ok(Some(current))
    }

    /// Before a window is decided: hold its exact input identities and use bounded disk
    /// cursors for any whole-input fallback. Shared domains keep their ordinal shortcut.
    pub(crate) fn hold_inputs(
        &mut self,
        state: &mut DecideState,
        base: &str,
        range: std::ops::Range<usize>,
    ) -> Result<(), BarcaError> {
        let template = &self
            .nodes
            .get(base)
            .ok_or_else(|| self.stop("a node decided before its keys were read"))?
            .template;
        // Each input once, with whether a `collect()` of the node reads it: every key of it
        // is then part of each key's hash, also when the two have the same keys (#1411).
        let mut inputs: Vec<(String, bool)> = template
            .inputs
            .values()
            .map(|up| (base_of(up).to_string(), template.collects_from(up)))
            .collect();
        inputs.sort();
        inputs.dedup();
        for (up, collected) in inputs
            .iter()
            .map(|(up, collected)| (up.as_str(), *collected))
        {
            if !self.bases.contains(up) {
                continue;
            }
            // Not expanded (its source could not be read): this node is not decided either.
            let Some(input) = self.nodes.get(up) else {
                return Err(self.stop("a node reads one whose keys were not read"));
            };
            if collected || !input.keys.same_as(&self.nodes[base].keys) {
                self.hold_different_input(state, base, up, range.clone())?;
                continue;
            }
            for i in range.clone() {
                let id = input.id(i)?;
                let parsed = barca_model::StepId::parse(&id);
                if parsed.partition.display_id(up) != id {
                    if !self.indexed_inputs.contains_key(up) {
                        if input.written != input.len() {
                            return Err(self.stop("a parsed key reads an unfinished input"));
                        }
                        let index = input.token_index()?;
                        self.indexed_inputs.insert(up.to_string(), index);
                    }
                    let aligned = parsed.partition.display_id(up);
                    if let Some(at) = self.indexed_inputs[up].position(&aligned)? {
                        state.hold_hash(aligned.clone(), input.hash(at)?);
                        input.hold_output(state, &aligned, at)?;
                        if let Some(root) = input.stale.get(at)? {
                            state.stale_cached.insert(aligned.clone(), root);
                        }
                        if let Some(root) = input.refreshed.get(at)? {
                            state.refreshed_ids.insert(aligned.clone());
                            state.cascade_roots.insert(aligned.clone(), root);
                        }
                        self.extra_inputs.push(aligned);
                    }
                    if !self.extra_roots.iter().any(|known| known == up) {
                        if let Some((_, root)) = &input.refreshed.first {
                            state.whole_refresh.insert(up.to_string(), root.clone());
                        }
                        let first = match (&input.refreshed.first, &input.stale.first) {
                            (Some(refresh), Some(stale)) if refresh.0 <= stale.0 => Some(refresh),
                            (_, Some(stale)) => Some(stale),
                            (refresh, None) => refresh.as_ref(),
                        };
                        if let Some((_, root)) = first {
                            state.whole_stale.insert(up.to_string(), root.clone());
                        }
                        self.extra_roots.push(up.to_string());
                    }
                }
                state.hold_hash(id.clone(), input.hash(i)?);
                input.hold_output(state, &id, i)?;
                if let Some(root) = input.stale.get(i)? {
                    state.stale_cached.insert(id.clone(), root);
                }
                if let Some(root) = input.refreshed.get(i)? {
                    state.refreshed_ids.insert(id.clone());
                    state.cascade_roots.insert(id, root);
                }
            }
        }
        Ok(())
    }

    /// After `step` (the keys at `range` of `base`, hashed) was decided: keep each key's run
    /// hash and take the window's hashes out of `state`.
    pub(crate) fn release(
        &mut self,
        state: &mut DecideState,
        base: &str,
        range: std::ops::Range<usize>,
        step: &StreamStep,
    ) -> Result<(), BarcaError> {
        let mut digests = Vec::with_capacity(range.len());
        let mut stale = Vec::with_capacity(range.len());
        let mut refreshed = Vec::with_capacity(range.len());
        let mut ids = Vec::with_capacity(range.len());
        {
            let Some(node) = self.nodes.get(base) else {
                return Err(self.stop("a node decided before its keys were read"));
            };
            for i in range.clone() {
                let id = node.id(i)?;
                let Some(digest) = step.run_hashes.get(&id).and_then(|h| digest_of(h)) else {
                    return Err(self.stop("a run hash that is not a SHA-256"));
                };
                if let Some(outputs) = &node.outputs {
                    outputs.set(i, state.sensor_outputs.get(&id).map(String::as_str))?;
                    if node.template.kind == NodeKind::Sensor
                        && state.sensor_outputs.contains_key(&id)
                        && !state.sensor_output_bases.contains(base)
                    {
                        state.sensor_output_bases.insert(base.to_owned());
                    }
                }
                digests.push(digest);
                state.release_hash(&id);
                state.pinned.remove(&id);
                stale.push(state.stale_cached.get(&id).cloned());
                refreshed.push(state.cascade_roots.get(&id).cloned());
                ids.push(id);
            }
            for id in &ids {
                state.sensor_outputs.remove(id);
                state.stale_cached.remove(id);
                state.cascade_roots.remove(id);
                state.refreshed_ids.remove(id);
            }
            for up in node.template.inputs.values().map(|up| base_of(up)) {
                if let Some(input) = self.nodes.get(up) {
                    if !input.keys.same_as(&node.keys) {
                        continue;
                    }
                    for i in range.clone() {
                        let id = input.id(i)?;
                        state.release_hash(&id);
                        state.sensor_outputs.remove(&id);
                        state.stale_cached.remove(&id);
                        state.cascade_roots.remove(&id);
                        state.refreshed_ids.remove(&id);
                    }
                }
            }
        }
        for id in std::mem::take(&mut self.extra_inputs) {
            state.release_hash(&id);
            state.sensor_outputs.remove(&id);
            state.stale_cached.remove(&id);
            state.cascade_roots.remove(&id);
            state.refreshed_ids.remove(&id);
        }
        for up in std::mem::take(&mut self.extra_roots) {
            if !self.held.contains(&up) {
                state.whole_stale.remove(&up);
                state.whole_refresh.remove(&up);
                state.release_fan_in(&up);
            }
        }
        let node = self.nodes.get_mut(base).expect("found above");
        node.digests.write(range.start, &digests)?;
        // Unequal static chains can repeat a chunk in the ordinary planner. Count
        // covered positions, so repeats neither hide gaps nor make a complete input look
        // unfinished. Coverage shares the globally bounded bitmap page cache.
        for at in range.clone() {
            if !node.written_positions.get(at)? {
                node.written_positions.set(at)?;
                node.written += 1;
            }
        }
        node.stale
            .save(&self.digests, node.len(), range.start, &ids, stale)?;
        node.refreshed
            .save(&self.digests, node.len(), range.start, &ids, refreshed)?;
        self.windows += 1;
        self.hashes = self.hashes.max(state.run_hashes().len());
        Ok(())
    }

    /// Before a phase: index the completed streamed domains its whole readers need.
    /// Hashing consumes their tokens through bounded sorted cursors; explanation components
    /// retain the display-id ordering. Release the indexes when the phase is decided.
    pub(crate) fn hold_all<'a>(
        &mut self,
        state: &mut DecideState,
        steps: impl Iterator<Item = &'a StreamStep>,
    ) -> Result<(), BarcaError> {
        for step in steps {
            for up in step.inputs.values().map(|up| base_of(up)) {
                if !self.bases.contains(up) || self.held.iter().any(|held| held == up) {
                    continue;
                }
                // Its keys were not read (its source could not be): the reader is reported
                // unknown before it is hashed.
                let Some(node) = self.nodes.get(up) else {
                    continue;
                };
                // A reader in the phase of what it reads would be hashed against the keys
                // decided so far.
                if !self.complete.contains(up) {
                    return Err(self.stop("a node is read whole in the phase that decides it"));
                }
                let index = node.token_index()?;
                state.hold_fan_in(up.to_string(), index);
                if let Some((_, root)) = &node.refreshed.first {
                    state.whole_refresh.insert(up.to_string(), root.clone());
                }
                // Full-held lookup chooses the first display id across refresh and stale
                // maps, preferring refresh evidence when both name the same key.
                let first = match (&node.refreshed.first, &node.stale.first) {
                    (Some(refresh), Some(stale)) if refresh.0 <= stale.0 => Some(refresh),
                    (_, Some(stale)) => Some(stale),
                    (refresh, None) => refresh.as_ref(),
                };
                if let Some((_, root)) = first {
                    state.whole_stale.insert(up.to_string(), root.clone());
                }
                self.held.push(up.to_string());
            }
        }
        Ok(())
    }

    /// The phase that decided `bases` is over.
    pub(crate) fn decided(&mut self, bases: impl IntoIterator<Item = String>) {
        self.complete.extend(bases);
    }

    pub(crate) fn release_all(&mut self, state: &mut DecideState) {
        self.indexed_inputs.clear();
        for base in std::mem::take(&mut self.held) {
            state.release_fan_in(&base);
            state.whole_stale.remove(&base);
            state.whole_refresh.remove(&base);
        }
    }

    /// The cached results of the keys `at` of `base` that are not lost, as a decision finds
    /// them, with their positions.
    async fn cached(
        &self,
        cache: Option<&CacheReader>,
        base: &str,
        at: &[usize],
        pins: &barca_store::pins::Snapshot,
    ) -> Result<Vec<(usize, OutputRef)>, BarcaError> {
        let (Some(cache), Some(node)) = (cache, self.nodes.get(base)) else {
            return Ok(Vec::new());
        };
        let mut available = Vec::with_capacity(at.len());
        for &i in at {
            if !node.lost.get(i)? && !node.will_run.get(i)? {
                available.push(i);
            }
        }
        let at = available;
        let ids: Vec<(String, String)> = at
            .iter()
            .map(|&i| Ok((node.id(i)?, node.hash(i)?)))
            .collect::<Result<_, BarcaError>>()?;
        let pairs: Vec<(&str, &str)> = ids
            .iter()
            .map(|(id, hash)| (id.as_str(), hash.as_str()))
            .collect();
        if let Some(ledger) = cache.ledger().filter(|ledger| ledger.is_windowed()) {
            ledger.prefetch(ids.clone()).await?;
        }
        let found = match cache.lookup_many(&pairs).await {
            Some(found) => found,
            None => {
                let mut found = Vec::with_capacity(pairs.len());
                for (id, hash) in &pairs {
                    found.push(crate::cache::lookup_cached(cache, id, hash).await);
                }
                found
            }
        };
        let mut outputs = Vec::with_capacity(at.len());
        for ((position, (id, _)), ordinary) in at.into_iter().zip(&ids).zip(found) {
            let output = match pins.get(id)? {
                Some(pin) => Some(pins.materialization(&pin)?.ok_or_else(|| {
                    BarcaError::Other(format!("prediction pin evidence missing for {id}"))
                })?),
                None => ordinary,
            };
            if let Some(output) = output {
                outputs.push((position, output));
            }
        }
        Ok(outputs)
    }
}

/// [`recover::predict_recomputes`] of a prediction with streamed nodes: the cached steps a
/// run would compute again because it reads an artifact that is gone, followed through what
/// each such step reads in turn. For the nodes held whole this is that function, layer by
/// layer; a streamed node's keys are looked up by position, a window at a time, and marked on
/// its report lines when the call is over ([`recover::mark_recomputed`] for the first of a
/// node in the predictor's order, [`recover::mark_recomputed_keys`] for the rest).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn recompute(
    streamed: &mut Streamed,
    mut needs: Needs,
    cached_steps: &mut CachedSteps,
    all_outputs: &mut HashMap<String, OutputRef>,
    layout: Option<&ArtifactLayout>,
    cache: Option<&CacheReader>,
    steps: &mut [StepReport],
    summary: &mut ExplainSummary,
    pins: &HashMap<String, crate::freshness::Pin>,
    user_pins: &barca_store::pins::Snapshot,
    decided: &HashMap<String, String>,
) -> Result<(), BarcaError> {
    let gone = |oref: &&OutputRef| recover::predicted_gone(oref, layout);
    // The lost outputs of nodes held whole, in the order found, and of streamed nodes.
    let mut lost: Vec<(String, String)> = Vec::new();
    let mut marks: BTreeMap<String, Marks> = BTreeMap::new();
    let mut layer_no = 0;
    loop {
        // Nodes held whole: one layer of `recover`'s loop.
        let needed: HashSet<&str> = needs.paths.iter().map(String::as_str).collect();
        let layer = if needed.is_empty() {
            Vec::new()
        } else {
            let read: Vec<&OutputRef> = all_outputs
                .values()
                .filter(|o| needed.contains(o.path.as_str()))
                .collect();
            let gone_paths: HashSet<&str> = read
                .iter()
                .zip(recover::flags(&read, gone))
                .filter(|(_, gone)| *gone)
                .map(|(o, _)| o.path.as_str())
                .collect();
            recover::outputs_at(&gone_paths, all_outputs, |_| true)
        };

        // Streamed nodes: the keys each step reads, and the nodes read whole. A step with a
        // key the node does not have, or that finds none of the keys it reads cached, is
        // handed every cached key of the node (the fan-in of `build_provided_inputs`),
        // unless the node has steps in the same set.
        let mut found_gone: BTreeMap<String, Bits> = BTreeMap::new();
        let window = streamed.window.max(WINDOW);
        let mut whole: Vec<String> = std::mem::take(&mut needs.all_of);
        for want in std::mem::take(&mut needs.wants) {
            if streamed.nodes.get(&want.input).is_none_or(|n| n.checked) {
                continue;
            }
            let mut positions = want.keys.iter();
            let mut any = false;
            loop {
                let part = positions
                    .by_ref()
                    .take(window)
                    .collect::<std::io::Result<Vec<_>>>()?;
                if part.is_empty() {
                    break;
                }
                let found = streamed
                    .cached(cache, &want.input, &part, user_pins)
                    .await?;
                any |= !found.is_empty();
                note_gone(
                    streamed,
                    &mut marks,
                    &mut found_gone,
                    &want.input,
                    &found,
                    gone,
                    layer_no,
                )?;
            }
            if (!any || want.whole) && !needs.in_phase.contains(&want.input) {
                whole.push(want.input);
            }
        }
        whole.sort();
        whole.dedup();
        for base in whole {
            let Some(total) = streamed
                .nodes
                .get(&base)
                .filter(|n| !n.checked)
                .map(Node::len)
            else {
                continue;
            };
            let mut start = 0;
            while start < total {
                let at: Vec<usize> = (start..(start + window).min(total)).collect();
                start += window;
                let found = streamed.cached(cache, &base, &at, user_pins).await?;
                note_gone(
                    streamed,
                    &mut marks,
                    &mut found_gone,
                    &base,
                    &found,
                    gone,
                    layer_no,
                )?;
            }
            if let Some(node) = streamed.nodes.get_mut(&base) {
                node.checked = true;
            }
        }
        found_gone.retain(|_, bits| !bits.is_empty());
        for (base, bits) in &found_gone {
            if let Some(node) = streamed.nodes.get_mut(base) {
                for i in bits.iter() {
                    let at = i?;
                    let id = node.id(at)?;
                    if user_pins.get(&id)?.is_some() {
                        return Err(BarcaError::Usage(crate::freshness::pin_lost(&id)));
                    }
                    node.lost.set(at)?;
                }
            }
        }
        if layer.is_empty() && found_gone.is_empty() {
            break;
        }

        // What the steps now due to run read is needed in turn.
        let mut removed = Vec::with_capacity(layer.len());
        for id in &layer {
            let path = all_outputs.remove(id).map(|o| o.path).unwrap_or_default();
            removed.push((id.clone(), path));
        }
        let again = cached_steps.phase_for(&layer);
        let mut next = Needs {
            in_phase: layer
                .iter()
                .map(|id| base_of(id).to_string())
                .chain(found_gone.keys().cloned())
                .collect(),
            ..Needs::default()
        };
        if let Some(phase) = &again {
            next.paths = recover::input_paths(&dispatch::build_provided_inputs_known(
                phase,
                all_outputs,
                &|id| decided.contains_key(id),
            ));
            for step in phase.streams.iter().flat_map(|s| &s.steps) {
                for up in step.inputs.values().map(|up| base_of(up)) {
                    if streamed.is_streamed(up) && !next.in_phase.contains(up) {
                        next.all_of.push(up.to_string());
                    }
                }
            }
        }
        for (base, bits) in found_gone {
            let bits = Arc::new(bits);
            let Some(node) = streamed.nodes.get(&base) else {
                continue;
            };
            let mut inputs: Vec<String> = node
                .template
                .inputs
                .values()
                .map(|up| base_of(up).to_string())
                .collect();
            inputs.sort();
            inputs.dedup();
            for up in inputs {
                if streamed.is_streamed(&up) {
                    let (keys, whole) = streamed.input_positions(&base, &up, bits.clone())?;
                    next.wants.push(Want {
                        input: up,
                        keys,
                        whole,
                    });
                } else if let Some(oref) = all_outputs.get(&up) {
                    next.paths.push(oref.path.clone());
                }
            }
        }
        lost.extend(removed);
        needs = next;
        layer_no += 1;
    }

    if let Some((id, _)) = lost
        .iter()
        .find(|(id, _)| pins.get(id).is_some_and(|pin| pin.user.is_some()))
    {
        return Err(BarcaError::Usage(crate::freshness::pin_lost(id)));
    }
    let evicted = match cache {
        Some(cache) if !lost.is_empty() || !marks.is_empty() => {
            let paths: Vec<&str> = lost
                .iter()
                .map(|(_, path)| path.as_str())
                .chain(
                    marks
                        .values()
                        .filter_map(|m| m.first.as_ref().map(|(_, _, path)| path.as_str())),
                )
                .collect();
            barca_db::db::evicted_among_on(cache.conn(), &paths).await
        }
        _ => HashSet::new(),
    };
    for (id, path) in lost {
        if recover::mark_recomputed(steps, &id, true, evicted.contains(&path)) {
            summary.cached = summary.cached.saturating_sub(1);
            summary.will_run += 1;
        }
    }
    for (base, mark) in marks {
        let Some((_, first, path)) = mark.first else {
            continue;
        };
        let was_evicted = evicted.contains(&path);
        let mut applied = usize::from(recover::mark_recomputed(steps, &first, true, was_evicted));
        let suffix = first
            .split_once('[')
            .map(|(_, rest)| rest.strip_suffix(']').unwrap_or(rest))
            .unwrap_or_default();
        let keys: Vec<String> = mark.keys.into_iter().filter(|k| k != suffix).collect();
        applied += recover::mark_recomputed_keys(steps, &base, mark.count - 1, &keys, was_evicted);
        summary.cached = summary.cached.saturating_sub(applied);
        summary.will_run += applied;
    }
    Ok(())
}

/// Look for the artifacts of `found` (cached keys of `base`, by position): the ones that are
/// gone join `found_gone` and the node's marks.
fn note_gone(
    streamed: &Streamed,
    marks: &mut BTreeMap<String, Marks>,
    found_gone: &mut BTreeMap<String, Bits>,
    base: &str,
    found: &[(usize, OutputRef)],
    gone: impl Fn(&&OutputRef) -> bool + Sync,
    layer: usize,
) -> Result<(), BarcaError> {
    let Some(node) = streamed.nodes.get(base) else {
        return Ok(());
    };
    let refs: Vec<&OutputRef> = found.iter().map(|(_, o)| o).collect();
    for ((i, oref), gone) in found.iter().zip(recover::flags(&refs, gone)) {
        // Found gone once in a layer: two steps of it may read the same key.
        if !gone {
            continue;
        }
        let bits = match found_gone.entry(base.to_string()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(streamed.positions(node.len())?)
            }
        };
        if !bits.set(*i)? {
            continue;
        }
        let mark = marks.entry(base.to_string()).or_default();
        mark.count += 1;
        mark.keys = barca_store::results::key_preview(
            std::mem::take(&mut mark.keys)
                .into_iter()
                .chain([node.suffix(*i)?]),
        );
        let id = node.id(*i)?;
        if mark
            .first
            .as_ref()
            .is_none_or(|(at, first, _)| (layer, &id) < (*at, first))
        {
            mark.first = Some((layer, id, oref.path.clone()));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    /// The source repeats `a`: the node has three keys, each once (#1342).
    #[test]
    fn released_sensor_presence_is_graph_sized_and_a_poll_failure_invalidates_old_tokens() {
        let nodes = barca_python::parse::extract_nodes(
            r#"
from barca import asset, sensor, partitions_from
@asset
def source(): return ["a", "b", "a", "c"]
@sensor(partitions={"k": partitions_from(source)})
def feed(k: str): return k
"#,
            "t.py",
        )
        .unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        let plan = barca_compile::planner::plan_from_dag(
            &dag,
            &barca_compile::planner::ResourceConfig {
                pool_size: 1,
                concurrency_groups: HashMap::new(),
            },
        );
        let step = plan
            .phases
            .iter()
            .flat_map(|phase| &phase.streams)
            .flat_map(|stream| &stream.steps)
            .find(|step| step.step_id.base_id() == "t.py:feed")
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.json");
        std::fs::write(&path, r#"["a","b","a","c"]"#).unwrap();
        let outputs = HashMap::from([(
            "t.py:source".to_owned(),
            OutputRef {
                path: path.display().to_string(),
                format: "json".into(),
                size_bytes: 17,
                elapsed_seconds: None,
                content_hash: None,
            },
        )]);
        let mut streamed = Streamed::new(
            super::plan(&dag, &plan).unwrap(),
            2,
            Arc::new(AtomicBool::new(false)),
        );
        streamed.expand(&dag, step, &outputs).unwrap().unwrap();
        let base = "t.py:feed";
        let mut state = DecideState::default();
        let mut step = streamed.node(base).unwrap().window_step(0..3).unwrap();
        let hash = "a".repeat(64);
        for key in &step.partition_keys {
            let id = key.display_id(base);
            step.run_hashes.insert(id.clone(), hash.clone());
            state.hold_hash(id.clone(), hash.clone());
            state.sensor_outputs.insert(id, "old-revision".into());
        }
        streamed.release(&mut state, base, 0..3, &step).unwrap();
        assert!(state.sensor_outputs.is_empty());
        assert_eq!(state.sensor_output_bases.len(), 1);
        assert!(crate::cache::has_sensor_output(&state, base));
        let tokens = streamed.node(base).unwrap().token_index().unwrap();
        assert_eq!(
            tokens.iter().collect::<Result<Vec<_>, _>>().unwrap(),
            vec![format!("{hash}+output:old-revision"); 3]
        );
        drop(tokens);
        let mut runs = streamed.positions(3).unwrap();
        for at in 0..3 {
            runs.set(at).unwrap();
        }
        streamed.runs(&step.with_keys(Vec::new()), runs).unwrap();
        assert_eq!(streamed.take_polls(), vec![base]);
        state
            .sensor_outputs
            .insert(format!("{base}[k=a]"), "new-revision".into());
        streamed.save_polled(&mut state, base, 0..2, false).unwrap();
        // The poller clears all in-memory values after one failure. Old slots on disk
        // must stop contributing too, even if a later window returns a successful value.
        state.sensor_outputs.clear();
        state
            .sensor_outputs
            .insert(format!("{base}[k=c]"), "late-revision".into());
        streamed.save_polled(&mut state, base, 2..3, true).unwrap();
        assert!(!crate::cache::has_sensor_output(&state, base));
        assert!(state.sensor_outputs.is_empty());
        let tokens = streamed.node(base).unwrap().token_index().unwrap();
        assert_eq!(
            tokens.iter().collect::<Result<Vec<_>, _>>().unwrap(),
            vec![hash; 3]
        );
    }

    use super::*;

    #[test]
    fn bits_hold_positions_in_order() {
        let mut bits = Bits::default();
        assert!(bits.is_empty());
        for i in [70, 3, 64, 3, 0, 200] {
            bits.set(i).unwrap();
        }
        assert_eq!(
            bits.iter().collect::<std::io::Result<Vec<_>>>().unwrap(),
            [0, 3, 64, 70, 200]
        );
        assert!(bits.get(64).unwrap() && !bits.get(65).unwrap() && !bits.get(5000).unwrap());
        assert!(!bits.is_empty());
    }

    #[test]
    fn stale_roots_survive_window_release_without_marking_fresh_siblings() {
        let nodes = barca_python::parse::extract_nodes(
            r#"
from barca import asset, sensor, partitions_from, collect
@sensor()
def source(): return True, {"z": 1, "a": 1, "m": 1}
@asset(partitions={"k": partitions_from(source)})
def part(k: str, source: int): return source
@asset(partitions={"k": partitions_from(part)})
def aligned(k: str, part: int): return part
@asset(inputs={"values": collect(part)})
def total(values: list): return len(values)
"#,
            "t.py",
        )
        .unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        let plan = barca_compile::planner::plan_from_dag(
            &dag,
            &barca_compile::planner::ResourceConfig {
                pool_size: 1,
                concurrency_groups: HashMap::new(),
            },
        );
        let step = |base: &str| {
            plan.phases
                .iter()
                .flat_map(|phase| &phase.streams)
                .flat_map(|stream| &stream.steps)
                .find(|step| step.step_id.base_id() == base)
                .unwrap()
                .clone()
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.json");
        std::fs::write(&path, r#"{"z":1,"a":1,"m":1}"#).unwrap();
        let outputs = HashMap::from([(
            "t.py:source".to_string(),
            OutputRef {
                path: path.to_str().unwrap().into(),
                format: "json".into(),
                size_bytes: 19,
                elapsed_seconds: None,
                content_hash: None,
            },
        )]);
        let mut streamed = Streamed::new(
            super::plan(&dag, &plan).unwrap(),
            2,
            Arc::new(AtomicBool::new(false)),
        );
        for base in ["t.py:part", "t.py:aligned"] {
            streamed
                .expand(&dag, &step(base), &outputs)
                .unwrap()
                .unwrap();
        }
        let mut state = DecideState::default();
        let mut part = streamed
            .node("t.py:part")
            .unwrap()
            .window_step(0..3)
            .unwrap();
        for i in 0..3 {
            let id = streamed.node("t.py:part").unwrap().id(i).unwrap();
            part.run_hashes.insert(id.clone(), "a".repeat(64));
            state.hold_hash(id.clone(), "a".repeat(64));
            state.pinned.insert(
                id.clone(),
                crate::pin::Pin {
                    run_hash: "a".repeat(64),
                    output: outputs["t.py:source"].clone(),
                    stale: false,
                    paused: false,
                    user: Some(barca_db::db::AssetPin {
                        node_id: id.clone(),
                        run_hash: "a".repeat(64),
                        pinned_at: "when".into(),
                        pinned_by: None,
                        reason: None,
                        run_id: None,
                        upload: None,
                    }),
                },
            );
            if i == 0 {
                state
                    .cascade_roots
                    .insert(id.clone(), "refresh-root".into());
                state.refreshed_ids.insert(id.clone());
            }
            if i != 1 {
                state.stale_cached.insert(id, format!("root-{i}"));
            }
        }
        streamed
            .release(&mut state, "t.py:part", 0..3, &part)
            .unwrap();
        assert!(
            state.pinned.is_empty(),
            "decided pin outputs must leave with their window"
        );
        assert!(state.stale_cached.is_empty());
        assert!(state.cascade_roots.is_empty());
        assert!(state.refreshed_ids.is_empty());
        assert_eq!(streamed.node("t.py:part").unwrap().stale.names.len(), 2);
        streamed
            .hold_inputs(&mut state, "t.py:aligned", 0..3)
            .unwrap();
        assert_eq!(
            state.run_hashes().get("t.py:part[k=z]"),
            Some(&"a".repeat(64))
        );
        assert_eq!(
            state.stale_cached.get("t.py:part[k=z]").map(String::as_str),
            Some("root-0")
        );
        assert_eq!(
            state.stale_cached.get("t.py:part[k=m]").map(String::as_str),
            Some("root-2")
        );
        assert!(!state.stale_cached.contains_key("t.py:part[k=a]"));
        assert_eq!(
            state
                .cascade_roots
                .get("t.py:part[k=z]")
                .map(String::as_str),
            Some("refresh-root")
        );
        assert!(state.refreshed_ids.contains("t.py:part[k=z]"));
        assert!(!state.refreshed_ids.contains("t.py:part[k=a]"));
        assert!(!state.refreshed_ids.contains("t.py:part[k=m]"));
        // A fan-in uses the first display id across both evidence maps, not source order.
        streamed.decided(["t.py:part".to_string()]);
        let total = step("t.py:total");
        streamed.hold_all(&mut state, [&total].into_iter()).unwrap();
        assert_eq!(
            state.whole_stale.get("t.py:part").map(String::as_str),
            Some("root-2")
        );
        assert_eq!(
            state.whole_refresh.get("t.py:part").map(String::as_str),
            Some("refresh-root")
        );
        streamed.release_all(&mut state);
        assert!(state.whole_stale.is_empty());
        assert!(state.whole_refresh.is_empty());
    }

    #[test]
    fn root_codes_keep_only_interned_names_across_many_windows() {
        let arena = barca_store::digest_slots::DigestSlots::default();
        let mut roots = RootSlots::default();
        let total = 100_000;
        for start in (0..total).step_by(127) {
            let end = (start + 127).min(total);
            let ids = (start..end)
                .map(|i| format!("part[k={:06}]", total - i))
                .collect::<Vec<_>>();
            let window = (start..end)
                .map(|i| (i % 5 != 0).then(|| format!("root-{}", i % 3)))
                .collect();
            roots.save(&arena, total, start, &ids, window).unwrap();
        }
        assert_eq!(roots.names.len(), 3);
        assert_eq!(
            roots.first,
            Some(("part[k=000001]".into(), "root-0".into()))
        );
        for i in [0, 1, 4096, 65537, 99999] {
            assert_eq!(
                roots.get(i).unwrap(),
                (i % 5 != 0).then(|| format!("root-{}", i % 3))
            );
        }
        // An unknown code is an infrastructure failure, not a missing root.
        roots
            .slots
            .as_ref()
            .unwrap()
            .write(0, &[[255; 32]])
            .unwrap();
        assert!(roots.get(0).is_err());
    }

    #[test]
    fn a_run_hash_round_trips_through_its_digest() {
        let hash = barca_model::hash::run_hash("d", Some("k=a"), &[], None, None);
        let digest = digest_of(&hash).unwrap();
        assert_eq!(barca_model::hash::hex(&digest), hash);
        assert_eq!(digest_of("abc"), None);
        assert_eq!(digest_of(&"g".repeat(64)), None);
    }
}

#[cfg(test)]
mod pin_tests;
