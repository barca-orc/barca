//! Persisted evidence of freshness. A proof is valid while no row written after the
//! generation it was published at belongs to its node or to anything upstream of it.
//! The executor still decides and executes affected work through the normal cache path.
mod publication;
use publication::{Cone, publish_proofs, rows_since, touched};

use barca_compile::dispatch::OutputRef;
use barca_compile::planner::{ExecutionPlan, Phase, StreamStep};
use barca_db::db;
use barca_decide::cache::CachePolicy;
use barca_model::BarcaError;
use barca_model::dag::Dag;
use barca_model::model::{Freshness, NodeKind, PartitionKey, PartitionSpec};
use barca_store::results::{KeySummary, LISTED_KEYS, PartitionSummary, StepReport};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use barca_db::db::BY_NODE_RUN;
use barca_decide::evidence::Proof;
use barca_model::source_observation::Source;
use barca_model::step_status::StepStatus;
#[derive(Default, PartialEq, Serialize, Deserialize)]
struct Snapshot {
    nodes: HashMap<String, Proof>,
}
#[derive(Clone, Debug)]
enum Change {
    All,
    Fresh,
    Keys(String, Arc<HashSet<String>>),
}

pub(crate) struct Incremental {
    key: String,
    /// The metadata generation (highest `materializations.id`) when the run opened. Rows
    /// after it that are not this run's are another run's, checked again at publication.
    generation: i64,
    /// The proofs on record still usable at `generation`.
    previous: Snapshot,
    /// The generation each proof in `previous` was published at.
    proved_at: HashMap<String, i64>,
    /// The planned nodes and everything upstream of them: which rows a proof depends on.
    cone: Cone,
    next: Snapshot,
    signatures: HashMap<String, String>,
    changes: HashMap<String, Change>,
    templates: HashMap<String, StreamStep>,
    /// Fresh logical steps represented by counts, rather than per-key objects.
    pub(crate) cached: HashMap<String, usize>,
    /// The sum of `cached`, kept as it changes: the run asks for it for every node that ends
    /// (`unseeded_cached`), and summing 50,000 counts each time is the walk #1237 removed.
    cached_total: usize,
    pub(crate) filters: HashMap<String, (String, Arc<HashSet<String>>)>,
    /// Complete selected counts for nodes prepared through disjoint key fragments.
    /// The proof keeps this count while cache counters accumulate fragment-local counts.
    keywise_domains: HashMap<String, usize>,
    seeded: HashSet<String>,
    /// Nodes this run reads as they are because of a pin (`barca pin`) or, under a tick, a
    /// pause. What holds one is outside the proof's signature and can be lifted without a
    /// new materialization, so a held node is never proven fresh and no proof of it is
    /// published: the run that follows `barca resume` decides it through the cache, against
    /// its inputs as they are then (#988).
    held: HashSet<String>,
    /// The cached steps this run decided whose newest result is at another run hash than the
    /// one the run took, once `crate::resolutions` has looked them up: [`Self::save`] needs
    /// the same answer for the same steps, and asks once.
    older: std::sync::OnceLock<HashSet<String>>,
}

/// Whether the partitioned nodes `reader` and `up` have the same keys by declaration, so that
/// each key of `reader` reads its own key of `up` and no other: `reader` takes its keys from
/// `up`, both take them from one source, or both declare the same list. Decided on the
/// resolved graph: `partitions_from(src)` in two files can name two nodes. Any other pair is
/// compared key by key, since a key `up` does not have reads the whole of it (#1386).
pub(crate) fn key_for_key(dag: &Dag, reader: &str, up: &str) -> bool {
    if dag.partition_sources(reader).contains(&up) {
        return true;
    }
    // The node a chain of `partitions_from` ends at: the source whose output holds the keys,
    // or a node that declares them.
    fn origin<'d>(dag: &'d Dag, id: &'d str) -> &'d str {
        let mut current = id;
        while let [source] = dag.partition_sources(current).as_slice() {
            current = source;
        }
        current
    }
    let (ours, theirs) = (origin(dag, reader), origin(dag, up));
    if ours == theirs {
        return true;
    }
    // Two declared lists (`origin` is then a node with keys of its own) with the same keys.
    match (dag.get_node(ours), dag.get_node(theirs)) {
        (Some(ours), Some(theirs)) => {
            !ours.decl.partitions.is_empty()
                && ours.decl.partitions == theirs.decl.partitions
                && ours
                    .decl
                    .partitions
                    .values()
                    .all(|spec| matches!(spec, PartitionSpec::Static { .. }))
        }
        _ => false,
    }
}

impl Incremental {
    pub(crate) async fn open(
        dag: &Dag,
        plan: &ExecutionPlan,
        cfg: &barca_model::config::ResolvedConfig,
        policy: &CachePolicy,
        selected: bool,
        held: HashSet<String>,
    ) -> Result<Option<Self>, BarcaError> {
        // A proof says a node's sinks are where a run that writes them as declared puts them.
        // A run with sinks off or redirected (#1389) neither trusts one (its own directory
        // may lack the file) nor publishes one (the declared path lacks what it computes).
        if selected
            || !matches!(policy, CachePolicy::CacheAware)
            || cfg.ledger.is_some()
            || !cfg.sinks.is_declared()
            || dag
                .graph
                .node_weights()
                .any(|n| n.decl.declared_sinks.is_some())
        {
            return Ok(None);
        }
        let mut templates = HashMap::new();
        for step in plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
        {
            let id = step.step_id.base_id();
            templates
                .entry(id.to_owned())
                .or_insert_with(|| step.with_keys(Vec::new()));
        }
        let mut ids: Vec<_> = templates.keys().cloned().collect();
        ids.sort();
        let cache = barca_decide::cache::CacheReader::for_config(cfg).await?;
        let revision = db::freshness_proofs::revision(cache.conn())
            .await
            .map_err(db_error)?;
        let key = barca_decide::evidence::key(cfg, revision);
        let generation = generation(cache.conn()).await?;
        let mut previous = Snapshot::default();
        let mut proved_at = HashMap::new();
        let mut lookup = db::prepare(
            cache.conn(),
            "SELECT snapshot, generation FROM freshness_proofs WHERE id = ?1 AND generation <= ?2",
        )
        .await
        .map_err(db_error)?;
        for id in ids {
            let mut rows = lookup
                .query((format!("{key}:{id}"), generation))
                .await
                .map_err(db_error)?;
            if let Some(row) = rows.next().await.map_err(db_error)?
                && let Ok(proved) = row.get::<i64>(1)
                && let Ok(text) = row.get::<String>(0)
                && let Ok(proof) = serde_json::from_str::<Proof>(&text)
                && proof.source.as_ref().is_none_or(|s| {
                    s.valid()
                        && proof
                            .output
                            .as_ref()
                            .is_some_and(|o| s.matches(&o.path, proof.output_hash.as_deref()))
                })
            {
                proved_at.insert(id.clone(), proved);
                previous.nodes.insert(id, proof);
            }
        }
        let planned: Vec<&str> = templates.keys().map(String::as_str).collect();
        let cone: Cone = dag
            .subgraph_many(&planned)
            .into_iter()
            .map(|id| {
                let upstream = dag.upstream(id).into_iter().map(str::to_owned).collect();
                (id.to_owned(), upstream)
            })
            .collect();
        // A proof published before `generation` is usable only if no row since belongs to its
        // node or to anything upstream of it, whoever wrote it.
        if let Some(oldest) = proved_at.values().min().copied()
            && oldest < generation
        {
            let reach = touched(&cone, &rows_since(cache.conn(), oldest, None).await?);
            proved_at.retain(|id, proved| reach.get(id).is_none_or(|last| last <= proved));
            previous.nodes.retain(|id, _| proved_at.contains_key(id));
        }
        let signatures =
            barca_decide::evidence::signatures(dag, &templates.keys().cloned().collect());
        Ok(Some(Self {
            key,
            generation,
            previous,
            proved_at,
            cone,
            next: Snapshot::default(),
            signatures,
            changes: HashMap::new(),
            templates,
            cached: HashMap::new(),
            cached_total: 0,
            filters: HashMap::new(),
            keywise_domains: HashMap::new(),
            seeded: HashSet::new(),
            held,
            older: std::sync::OnceLock::new(),
        }))
    }

    fn source_for<'a>(&'a self, dag: &Dag, base: &str) -> Option<(&'a str, &'a Source)> {
        self.key_source(dag, base)
            .map(|(id, source)| (id, source.as_ref()))
    }

    /// The node whose output `base` takes its keys from, with what this run observed of it.
    pub(crate) fn key_source<'a>(
        &'a self,
        dag: &Dag,
        base: &str,
    ) -> Option<(&'a str, &'a Arc<Source>)> {
        let mut current = base.to_owned();
        loop {
            let proof = self.next.nodes.get(&current)?;
            if let Some(source) = &proof.source {
                return Some((self.next.nodes.get_key_value(&current)?.0, source));
            }
            let sources = dag.partition_sources(&current);
            let [source] = sources.as_slice() else {
                return None;
            };
            current = (*source).to_owned();
        }
    }

    fn count(&self, dag: &Dag, id: &str, original: &Phase) -> usize {
        match dag.get_node(id) {
            Some(node) if node.decl.partitions.is_empty() => return 1,
            Some(_) => {
                if let Some((_, source)) = self.source_for(dag, id) {
                    return source.count;
                }
            }
            // Not in the DAG: what the phase planned for it.
            None => {}
        }
        original
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .filter(|s| s.step_id.base_id() == id)
            .map(|s| s.partition_keys.len())
            .sum()
    }

    fn change(&self, dag: &Dag, id: &str) -> Change {
        // A node without a proof, or one the DAG no longer has, is not cached.
        let (Some(n), Some(old)) = (dag.get_node(id), self.previous.nodes.get(id)) else {
            return Change::All;
        };
        if old.signature != self.signatures[id]
            || n.kind() != NodeKind::Asset
            || matches!(n.decl.freshness, Freshness::Manual)
            || n.decl.partitions.len() > 1
            || self.held.contains(id)
            // A partitioned node that had no key at all (its `partitions_from` source returned
            // none) has no result to keep. It is decided again, which costs nothing, so that
            // what reads it is decided as in the run that first found it empty: with the same
            // run hash, where a proof would leave the reader nothing of it to hash (#1386).
            || (old.count == 0 && !n.decl.partitions.is_empty())
        {
            return Change::All;
        }
        let dim = n.decl.partitions.keys().next();
        let mut changed = HashSet::new();
        for up in dag.upstream(id) {
            // Inherited partitions carry membership, not the whole source value. The
            // aligned data edge already carries the key's version through its chain.
            // A `collect()` of the node its keys come from reads every value of it (#1411).
            let collected = n.resolved_collected.values().any(|input| input == up);
            if !n.decl.inherited_partitions.is_empty()
                && dag.partition_sources(id).contains(&up)
                && !n.resolved_inputs.values().any(|input| input == up)
                && !collected
            {
                continue;
            }
            let keyed_source = dim
                .filter(|dim| {
                    !n.decl.inherited_partitions.contains(*dim)
                        && matches!(
                            n.decl.partitions.get(*dim),
                            Some(PartitionSpec::DerivedFrom { .. })
                        )
                        && dag.partition_sources(id).contains(&up)
                })
                .and_then(|_| {
                    let source = self.next.nodes.get(up)?.source.as_ref()?;
                    let previous = self.previous.nodes.get(up)?.source.as_ref()?;
                    Some((source, previous))
                });
            if let Some((source, previous)) = keyed_source
                && let Some(keys) = source.changes(previous)
            {
                changed.extend(keys);
                continue;
            }
            // A `collect()` reads every key of `up`: a change of any of them is a change of
            // every key of this node, also when the two have the same keys (#1411: the keys
            // that changed were taken for this node's own, so the others stayed proven fresh
            // with a list that had changed).
            match self.changes.get(up) {
                Some(Change::Fresh) => {}
                Some(Change::Keys(up_dim, values)) if !collected && Some(up_dim) == dim => {
                    if key_for_key(dag, id, up) {
                        changed.extend(values.iter().cloned());
                        continue;
                    }
                    // The two nodes do not have the same keys. A key of this node that `up`
                    // does not have reads every key of `up` (`dispatch::provided_from`), so
                    // it is decided again whichever key of `up` changed, was added or was
                    // removed: `values` names keys this node may not have at all (#1410).
                    // A key `up` has reads that key alone. Keys that cannot be listed are
                    // all decided.
                    let (Some(dim), Some(theirs)) = (dim, self.target_keys(dag, up)) else {
                        return Change::All;
                    };
                    let Some(ours) = self.declared_keys(dag, id) else {
                        return Change::All;
                    };
                    let theirs: HashSet<&str> = theirs
                        .iter()
                        .filter_map(|key| key.get(dim).map(String::as_str))
                        .collect();
                    changed.extend(
                        ours.into_iter()
                            .filter(|key| values.contains(key) || !theirs.contains(key.as_str())),
                    );
                }
                _ => return Change::All,
            }
        }
        match dim {
            Some(dim) if !changed.is_empty() => Change::Keys(dim.clone(), Arc::new(changed)),
            _ => Change::Fresh,
        }
    }

    /// The keys of the partitioned node `id`, as text, before a proof of this run stands for
    /// it: the declared list, or the keys of the source its `partitions_from` leads to, as
    /// this run observed it. `None` when they cannot be listed here.
    fn declared_keys(&self, dag: &Dag, id: &str) -> Option<Vec<String>> {
        let n = dag.get_node(id)?;
        match n.decl.partitions.values().next()? {
            PartitionSpec::Static { values } => {
                Some(values.iter().map(|value| value.text()).collect())
            }
            PartitionSpec::DerivedFrom { .. } => {
                let sources = dag.partition_sources(id);
                let [source] = sources.as_slice() else {
                    return None;
                };
                self.source_for(dag, source)?.1.keys().ok()
            }
            PartitionSpec::Dynamic { .. } => None,
        }
    }

    /// A known proof keeps the sparse/fresh path ahead of domain expansion. New or
    /// changed definitions and always-run nodes need full decisions, made in windows.
    pub(crate) fn needs_full_preparation(&self, dag: &Dag, id: &str) -> bool {
        self.previous
            .nodes
            .get(id)
            .is_none_or(|old| old.signature != self.signatures[id])
            || self.held.contains(id)
            || dag.get_node(id).is_some_and(|node| {
                node.kind() != NodeKind::Asset || matches!(node.decl.freshness, Freshness::Manual)
            })
    }

    /// Register the complete selected domain once, before disjoint preparation fragments.
    /// Proof counts describe that domain; cached accounting accumulates only each fragment.
    pub(crate) fn register_keywise_phase(&mut self, phase: &Phase) {
        let mut counts = HashMap::new();
        for step in phase.streams.iter().flat_map(|s| &s.steps) {
            *counts.entry(step.step_id.base_id().to_owned()).or_default() +=
                step.partition_keys.len();
        }
        self.keywise_domains.extend(counts);
    }

    /// Remove proven fresh steps before partition expansion and cache lookup.
    pub(crate) fn prune(&mut self, dag: &Dag, original: &Phase) -> (Phase, Vec<StepReport>, usize) {
        let planned: HashSet<_> = original
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|s| s.step_id.base_id())
            .collect();
        let mut reports = Vec::new();
        let mut omitted = 0;
        for id in dag.order_for(planned.iter().copied()) {
            let domain_count = self.keywise_domains.get(id).copied();
            if domain_count.is_none()
                && let Some(was) = self.cached.remove(id)
            {
                self.cached_total -= was;
            }
            self.filters.remove(id);
            let change = self.change(dag, id);

            self.changes.insert(id.to_owned(), change.clone());
            let old = self.previous.nodes.get(id).cloned().unwrap_or_default();
            self.next.nodes.insert(
                id.to_owned(),
                Proof {
                    signature: self.signatures[id].clone(),
                    ..old
                },
            );
            let count = if domain_count.is_some() {
                original
                    .streams
                    .iter()
                    .flat_map(|s| &s.steps)
                    .filter(|s| s.step_id.base_id() == id)
                    .map(|s| s.partition_keys.len())
                    .sum()
            } else {
                self.count(dag, id, original)
            };
            self.next.nodes.get_mut(id).unwrap().count = domain_count.unwrap_or(count);
            let kept = match &change {
                Change::Fresh => 0,
                Change::Keys(dim, values) => {
                    let active = self.source_for(dag, id).map_or_else(
                        || values.clone(),
                        |(_, source)| {
                            Arc::new(
                                source
                                    .active(values)
                                    .unwrap_or_else(|_| values.as_ref().clone()),
                            )
                        },
                    );
                    let kept = if domain_count.is_some() {
                        original
                            .streams
                            .iter()
                            .flat_map(|s| &s.steps)
                            .filter(|s| s.step_id.base_id() == id)
                            .flat_map(|s| &s.partition_keys)
                            .filter(|key| key.get(dim).is_some_and(|v| active.contains(v)))
                            .count()
                    } else {
                        active.len().min(count)
                    };
                    self.filters.insert(id.to_owned(), (dim.clone(), active));
                    kept
                }
                Change::All => count,
            };
            let cached = count.saturating_sub(kept);
            if cached > 0 || (count == 0 && matches!(change, Change::Fresh)) {
                self.cached_total += cached;
                if domain_count.is_some() {
                    *self.cached.entry(id.to_owned()).or_default() += cached;
                } else if let Some(was) = self.cached.insert(id.to_owned(), cached) {
                    self.cached_total -= was;
                }
                omitted += cached;
                let node = dag.get_node(id);
                let partitioned = node.is_some_and(|n| !n.decl.partitions.is_empty());
                reports.push(StepReport {
                    id: id.to_owned(),
                    kind: barca_model::model::kind_str(node.map(|n| n.kind())),
                    status: Some(StepStatus::Cached.to_string()),
                    run_hash: if partitioned {
                        None
                    } else {
                        self.next.nodes[id].run_hash.clone()
                    },
                    artifact: if partitioned {
                        None
                    } else {
                        self.next.nodes[id].output.as_ref().map(|o| o.path.clone())
                    },
                    env: barca_decide::cache::env_report(dag, id),
                    undeclared_env: node.map(|n| n.undeclared_env()).filter(|v| !v.is_empty()),
                    partitions: partitioned.then_some(PartitionSummary {
                        total: cached,
                        cached,
                        ..Default::default()
                    }),
                    ..Default::default()
                });
            }
        }
        let mut phase = original.clone();
        for stream in &mut phase.streams {
            stream.steps.retain_mut(|step| {
                let id = step.step_id.base_id();
                if matches!(self.changes.get(id), Some(Change::Fresh)) {
                    return false;
                }
                if let Some((dim, values)) = self.filters.get(id) {
                    // Every changed key was removed from the node's source: it has keys, and
                    // none to decide. Left in the phase, its keys would expand to none and it
                    // would be decided as a node with no key at all, whose one run hash then
                    // stands for the whole node in what reads it whole: a `collect()` or a
                    // key the node lacks would be hashed, and later served from cache, as if
                    // the node were empty (#1410).
                    if values.is_empty() && self.next.nodes.get(id).is_some_and(|p| p.count > 0) {
                        return false;
                    }
                    let had_keys = !step.partition_keys.is_empty();
                    step.partition_keys
                        .retain(|k| k.get(dim).is_some_and(|v| values.contains(v)));
                    if had_keys && step.partition_keys.is_empty() {
                        return false;
                    }
                }
                true
            });
        }
        phase.streams.retain(|s| !s.steps.is_empty());
        (phase, reports, omitted)
    }

    pub(crate) fn observe(
        &mut self,
        dag: &Dag,
        phase: &Phase,
        outputs: &HashMap<String, OutputRef>,
        hashes: &HashMap<String, String>,
        observations: &HashMap<String, String>,
    ) {
        let bases: HashSet<_> = phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|s| s.step_id.base_id())
            .collect();
        self.observe_nodes(dag, bases, outputs, hashes, observations, &HashMap::new());
    }

    /// [`Self::observe`] for the nodes `bases`: a node is observed when it is over, whatever
    /// else of its phase still runs (#1192).
    pub(crate) fn observe_nodes<'b>(
        &mut self,
        dag: &Dag,
        bases: impl IntoIterator<Item = &'b str>,
        outputs: &HashMap<String, OutputRef>,
        hashes: &HashMap<String, String>,
        observations: &HashMap<String, String>,
        source_observations: &HashMap<String, &serde_json::Value>,
    ) {
        for id in bases {
            let Some(proof) = self.next.nodes.get_mut(id) else {
                continue;
            };
            if let Some(output) = outputs.get(id) {
                let same_source = proof.source.as_ref().is_some_and(|source| {
                    source.matches(&output.path, output.content_hash.as_deref())
                });
                proof.output_hash = output.content_hash.clone();
                proof.observation_hash = observations.get(id).cloned();
                proof.output = Some(output.clone());
                proof.run_hash = hashes.get(id).cloned();
                if !same_source && dag.feeds_partitions(id) {
                    proof.source = output
                        .content_hash
                        .as_deref()
                        .and_then(|content_hash| {
                            source_observations
                                .get(id)
                                .and_then(|wire| {
                                    Source::observed(&output.path, content_hash, wire).ok()
                                })
                                .or_else(|| Source::read(&output.path, content_hash).ok())
                        })
                        .map(Arc::new);
                }
                // A sensor runs every time, but consumers depend on what it observed.
                if dag
                    .get_node(id)
                    .is_some_and(|n| barca_decide::cache::folds_output(dag, &n.id))
                    && proof.output_hash.is_some()
                    && self.previous.nodes.get(id).is_some_and(|old| {
                        (barca_decide::cache::is_cutoff(dag, id)
                            || (old.signature == proof.signature && old.run_hash == proof.run_hash))
                            && old.observation_hash.as_ref().or(old.output_hash.as_ref())
                                == proof
                                    .observation_hash
                                    .as_ref()
                                    .or(proof.output_hash.as_ref())
                    })
                {
                    self.changes.insert(id.to_owned(), Change::Fresh);
                }
            }
        }
    }

    pub(crate) fn expanded_source(
        &self,
        base: &str,
        source: &str,
    ) -> Option<(usize, barca_model::keyed::SourceKeys)> {
        let (_, selected) = self.filters.get(base)?;
        let source = self.next.nodes.get(source)?.source.as_ref()?;
        Some((source.count, source.project(selected).ok()?))
    }

    pub(crate) fn filter(&self, base: &str, dims: &mut HashMap<String, Vec<String>>) {
        if let Some((dim, keys)) = self.filters.get(base)
            && let Some(values) = dims.get_mut(dim)
        {
            values.retain(|v| keys.contains(v));
        }
    }

    /// Whether this base has a prior proof with any reusable outputs.
    pub(crate) fn can_seed_base(&self, base: &str) -> bool {
        self.previous.nodes.contains_key(base)
            && matches!(
                self.changes.get(base),
                Some(Change::Fresh | Change::Keys(_, _))
            )
    }

    pub(crate) fn can_seed(&self, base: &str, key: Option<&PartitionKey>) -> bool {
        match self.changes.get(base) {
            Some(Change::Fresh) => true,
            Some(Change::Keys(dim, values)) => key
                .and_then(|k| k.get(dim))
                .is_some_and(|v| !values.contains(v)),
            _ => false,
        }
    }
    /// The metadata generation the run opened at.
    pub(crate) fn generation(&self) -> i64 {
        self.generation
    }
    /// For `crate::resolutions`: each planned node with its number of keys and, when its
    /// earlier proof kept keys of it fresh, the keys that proof selected at an older result
    /// than their newest. `None` when not every planned node was reached.
    #[allow(clippy::type_complexity)]
    pub(crate) fn resolved(
        &self,
    ) -> Option<impl Iterator<Item = (&str, usize, Option<&HashMap<String, String>>)>> {
        (self.next.nodes.len() == self.templates.len()).then(|| {
            self.next.nodes.iter().map(|(id, proof)| {
                (
                    id.as_str(),
                    proof.count,
                    self.can_seed_base(id)
                        .then(|| self.previous.nodes.get(id).map(|old| &old.selected))
                        .flatten(),
                )
            })
        })
    }
    /// See the field: set once, by `crate::resolutions`.
    pub(crate) fn hold_older(&self, older: HashSet<String>) {
        let _ = self.older.set(older);
    }
    pub(crate) fn unseeded_fresh(&self, id: &str) -> bool {
        self.cached.contains_key(id) && !self.seeded.contains(id)
    }
    pub(crate) fn count_for(&self, id: &str) -> usize {
        self.next.nodes.get(id).map_or(0, |p| p.count)
    }
    pub(crate) fn unseeded_cached(&self) -> usize {
        debug_assert_eq!(self.cached_total, self.cached.values().sum::<usize>());
        self.cached_total.saturating_sub(self.seeded.len())
    }

    pub(crate) fn target_keys(&self, dag: &Dag, id: &str) -> Option<Vec<PartitionKey>> {
        let n = dag.get_node(id)?;
        let dim = n.decl.partitions.keys().next()?;
        if let Some((_, source)) = self.source_for(dag, id) {
            return Some(
                source
                    .keys()
                    .ok()?
                    .into_iter()
                    .map(|v| PartitionKey::single(dim.clone(), v))
                    .collect(),
            );
        }
        match n.decl.partitions.get(dim)? {
            PartitionSpec::Static { values } => Some(
                values
                    .iter()
                    .map(|v| {
                        PartitionKey::single(
                            dim.clone(),
                            match v {
                                barca_model::model::PartitionValue::Str(v) => v.clone(),
                                barca_model::model::PartitionValue::Int(v) => v.to_string(),
                            },
                        )
                    })
                    .collect(),
            ),
            _ => None,
        }
    }

    /// Only dependencies that will be read enter the executor's cache/recovery state.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn seed(
        &mut self,
        dag: &Dag,
        cfg: &barca_model::config::ResolvedConfig,
        ids: Vec<(String, Option<PartitionKey>)>,
        state: &mut barca_decide::cache::DecideState,
        outputs: &mut HashMap<String, OutputRef>,
        cached_ids: &mut HashSet<String>,
        cached_steps: &mut barca_decide::recover::CachedSteps,
        pin: Option<&barca_store::gc::Pin>,
        store: &mut Option<barca_store::store_sync::StoreSync>,
    ) -> Result<(), BarcaError> {
        if self.previous.nodes.is_empty() {
            return Ok(());
        }
        let ids: Vec<_> = ids
            .into_iter()
            .filter(|(base, key)| {
                let display = key
                    .as_ref()
                    .map_or_else(|| base.clone(), |k| k.display_id(base));
                !outputs.contains_key(&display)
                    && !self.seeded.contains(&display)
                    && self.can_seed(base, key.as_ref())
            })
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let needs_rows = cfg.remote_artifacts() || ids.iter().any(|(_, key)| key.is_some());
        let cache = if needs_rows {
            Some(barca_decide::cache::CacheReader::for_config(cfg).await?)
        } else {
            None
        };
        // Recovery needs source fingerprints only for direct keyed inputs. Project all
        // requested values once per source; a per-key scan makes returned refs quadratic.
        let mut selected: HashMap<String, HashSet<String>> = HashMap::new();
        for (base, key) in &ids {
            let Some(key) = key else {
                continue;
            };
            let Some((source_id, source)) = self.source_for(dag, base) else {
                continue;
            };
            let Some(node) = dag.get_node(base).filter(|_| source.is_keyed()) else {
                continue;
            };
            for dim in self.templates[base].pending_partitions.keys() {
                if !node.decl.inherited_partitions.contains(dim)
                    && let Some(value) = key.get(dim)
                {
                    selected
                        .entry(source_id.to_owned())
                        .or_default()
                        .insert(value.clone());
                }
            }
        }
        let fingerprints: HashMap<_, _> = selected
            .into_iter()
            .filter_map(|(id, selected)| {
                let source = self.next.nodes.get(&id)?.source.as_ref()?;
                let barca_model::keyed::SourceKeys::Keyed(_, hashes) =
                    source.project(&selected).ok()?
                else {
                    return None;
                };
                Some((id, Arc::new(hashes)))
            })
            .collect();
        let mut remaining = ids.into_iter();
        loop {
            let window: Vec<_> = remaining.by_ref().take(LOOKUP_WINDOW).collect();
            if window.is_empty() {
                break;
            }
            let mut rows = match &cache {
                Some(cache) => {
                    let needed: Vec<_> = window
                        .iter()
                        .filter(|(_, key)| cfg.remote_artifacts() || key.is_some())
                        .map(|(base, key)| {
                            key.as_ref()
                                .map_or_else(|| base.clone(), |key| key.display_id(base))
                        })
                        .collect();
                    latest_many(
                        cache,
                        &needed,
                        self.generation,
                        &needed
                            .iter()
                            .filter_map(|id| {
                                let step = barca_model::model::StepId::parse(id);
                                self.previous
                                    .nodes
                                    .get(step.base_id())?
                                    .selected
                                    .get(id)
                                    .map(|hash| (id.clone(), hash.clone()))
                            })
                            .collect(),
                        &mut state.recently_read,
                    )
                    .await?
                }
                None => HashMap::new(),
            };
            // With a store: where this machine packed its copies of these results.
            if let (Some(s), Some(cache)) = (store.as_mut(), &cache) {
                s.prepare_packed(cache.conn(), rows.values().map(|(_, o)| o.path.as_str()))
                    .await;
            }
            for (base, key) in window {
                let display = key
                    .as_ref()
                    .map_or_else(|| base.clone(), |k| k.display_id(&base));
                if outputs.contains_key(&display)
                    || self.seeded.contains(&display)
                    || !self.can_seed(&base, key.as_ref())
                {
                    continue;
                }
                if !self.previous.nodes.contains_key(&base) {
                    continue;
                }
                let known = (key.is_none() && !cfg.remote_artifacts())
                    .then(|| self.previous.nodes.get(&base))
                    .flatten()
                    .and_then(|p| {
                        Some((p.run_hash.clone()?, {
                            let mut output = p.output.clone()?;
                            output.content_hash = p.output_hash.clone();
                            output
                        }))
                    });
                let Some((run_hash, output)) = (match known {
                    Some(v) => Some(v),
                    None => rows.remove(&display),
                }) else {
                    continue;
                };
                let output = barca_decide::cache::accept_cache_hit(store, &display, output);
                self.seeded.insert(display.clone());
                let template = &self.templates[&base];
                let mut step = template.with_keys(key.into_iter().collect());
                step.run_hashes.insert(display.clone(), run_hash.clone());
                if !step.pending_partitions.is_empty()
                    && !step.partition_keys.is_empty()
                    && let Some(node) = dag.get_node(&base)
                {
                    let mut sources = Vec::new();
                    for dim in step.pending_partitions.keys() {
                        if let Some((source_id, source)) = self.source_for(dag, &base) {
                            if !source.is_keyed() {
                                continue;
                            }
                            let inherited = node.decl.inherited_partitions.contains(dim);
                            let named = step
                                .inputs
                                .iter()
                                .find(|(_, up)| *up == source_id)
                                .map(|(p, _)| p.clone());
                            let param = if inherited {
                                None
                            } else {
                                Some(named.unwrap_or_else(|| {
                                    barca_compile::targets::short_name(source_id).to_owned()
                                }))
                            };
                            if let Some(param) = &param {
                                step.inputs.remove(param);
                            }
                            sources.push(barca_model::keyed::KeyedSource {
                                dim: dim.clone(),
                                source_id: source_id.to_owned(),
                                path: self.next.nodes[source_id]
                                    .output
                                    .as_ref()
                                    .unwrap()
                                    .path
                                    .clone(),
                                param,
                                hashes: if inherited {
                                    Arc::default()
                                } else {
                                    fingerprints.get(source_id).cloned().unwrap_or_default()
                                },
                            });
                        }
                    }
                    step.keyed.sources = (!sources.is_empty()).then(|| Arc::new(sources));
                    step.pending_partitions.clear();
                }
                if let Some(pin) = pin {
                    pin.run_hashes(std::iter::once(&run_hash));
                }
                state.seed_fresh(dag, &step, &display, run_hash, output.content_hash.as_ref());
                outputs.insert(display.clone(), output);
                cached_ids.insert(display);
                cached_steps.remember(step);
            }
        }
        Ok(())
    }

    pub(crate) fn membership_changed(&self, dag: &Dag, id: &str) -> bool {
        let Some((source_id, source)) = self.source_for(dag, id) else {
            return false;
        };
        self.previous
            .nodes
            .get(source_id)
            .and_then(|p| p.source.as_ref())
            .is_none_or(|old| old.membership_hash != source.membership_hash)
    }

    /// `keys` are the keys the run returned of `id`, or, when they were summarized already
    /// (`summarized`: more than [`LISTED_KEYS`] of them were read), the ones that summary
    /// lists.
    pub(crate) fn summary(
        &self,
        id: &str,
        keys: Option<&[(String, OutputRef)]>,
        summarized: Option<&KeySummary>,
        cached: &HashSet<String>,
    ) -> Option<KeySummary> {
        let total = self.next.nodes.get(id)?.count;
        if total <= LISTED_KEYS
            || self.templates.get(id)?.keyed.is_source
            || !self.cached.contains_key(id)
        {
            return None;
        }
        if let Some(read) = summarized {
            // Its computed keys are this node's: the first of them in key order, and their
            // count.
            return Some(KeySummary {
                keys: total,
                computed: read.computed,
                listed: read.listed.clone(),
            });
        }
        let mut computed: Vec<_> = keys
            .unwrap_or_default()
            .iter()
            .filter(|(key, _)| !cached.contains(&format!("{id}[{key}]")))
            .cloned()
            .collect();
        computed.sort_by(|a, b| a.0.cmp(&b.0));
        let count = computed.len();
        computed.truncate(LISTED_KEYS);
        Some(KeySummary {
            keys: total,
            computed: count,
            listed: computed,
        })
    }

    /// A node proven cached without one report per fresh key is still one cached step of the
    /// run's report (a cached step sends no trace; the run span counts it).
    pub(crate) fn telemetry(&self, dag: &Dag, report: &mut crate::telemetry::RunReport) {
        use crate::telemetry::{StepOutcome, StepReport};
        let contexts = crate::telemetry::node_contexts(dag);
        for (base, count) in &self.cached {
            let present = report
                .steps
                .iter()
                .filter(|s| s.node.base_id == *base && self.seeded.contains(&s.node_id))
                .count();
            if *count <= present {
                continue;
            }
            let partitioned = dag
                .get_node(base)
                .is_some_and(|n| !n.decl.partitions.is_empty());
            if !report.steps.iter().any(|s| s.node.base_id == *base) {
                report.steps.push(StepReport {
                    node_id: base.clone(),
                    node: Arc::new(contexts[base].clone()),
                    partition: partitioned.then(String::new),
                    outcome: StepOutcome::Cached,
                    start_unix_ns: report.start_unix_ns,
                    duration_ns: 0,
                    attempts: None,
                    run_hash: None,
                    upstream: dag.upstream(base).into_iter().map(str::to_owned).collect(),
                    size_bytes: None,
                    digest: None,
                    cpu_seconds: None,
                    max_rss_bytes: None,
                    sink_seconds: None,
                    error_type: None,
                    error_message: None,
                    error_traceback: None,
                });
            }
        }
    }

    pub(crate) async fn save(
        &self,
        cfg: &barca_model::config::ResolvedConfig,
        run_id: &str,
        materialized: bool,
        hashes: &HashMap<String, String>,
        cached: &HashSet<String>,
    ) -> Result<(), BarcaError> {
        // A held node with a proof on record (from before it was held) is a change to publish.
        let unpublished = self
            .held
            .iter()
            .any(|id| self.previous.nodes.contains_key(id));
        // A proof kept across rows written elsewhere is published again at the current
        // generation, so the next run reads only the rows after it.
        let current = self.proved_at.values().all(|g| *g == self.generation);
        if (!materialized && !unpublished && current && self.next == self.previous)
            || self.next.nodes.len() != self.templates.len()
        {
            return Ok(());
        }
        let cache = barca_decide::cache::CacheReader::for_config(cfg).await?;
        let generation = generation(cache.conn()).await?;
        let mut proofs = self.next.nodes.clone();
        // A held node's result was read, not decided: its proof is deleted (`discarded`).
        proofs.retain(|id, _| !self.held.contains(id));
        // A cache hit can select an older successful result. MAX(materialization.id)
        // is then history, not the current result. Keep only these exceptions, bounded
        // per logical node; a larger set falls back to normal cache validation.
        // A wholly computed run with no prior selections already names the latest rows.
        if !cached.is_empty() || proofs.values().any(|proof| !proof.selected.is_empty()) {
            let entry_size = |id: &String, hash: &String| {
                serde_json::to_vec(&(id, hash)).map_or(usize::MAX, |bytes| bytes.len())
            };
            let mut selection_bytes: HashMap<_, _> = proofs
                .iter()
                .map(|(base, proof)| {
                    (
                        base.clone(),
                        proof
                            .selected
                            .iter()
                            .map(|(id, hash)| entry_size(id, hash))
                            .sum::<usize>(),
                    )
                })
                .collect();
            let mut decisions = hashes.iter().filter(|(id, _)| !self.seeded.contains(*id));
            loop {
                let window: Vec<_> = decisions.by_ref().take(LOOKUP_WINDOW).collect();
                if window.is_empty() {
                    break;
                }
                // `crate::resolutions` asked the same of the same steps a moment ago, when
                // the run recorded what it resolved to.
                let latest = match self.older.get() {
                    Some(_) => HashMap::new(),
                    None => {
                        let candidates: Vec<_> = window
                            .iter()
                            .filter(|(id, _)| cached.contains(*id))
                            .map(|(id, _)| (*id).clone())
                            .collect();
                        latest_many(
                            &cache,
                            &candidates,
                            generation,
                            &HashMap::new(),
                            &mut HashSet::new(),
                        )
                        .await?
                    }
                };
                let older = |id: &String, hash: &String| match self.older.get() {
                    Some(older) => older.contains(id),
                    None => latest.get(id).is_some_and(|(last, _)| last != hash),
                };
                for (id, hash) in window {
                    let base = barca_model::model::StepId::parse(id).base_id().to_owned();
                    let Some(proof) = proofs.get_mut(&base) else {
                        continue;
                    };
                    let bytes = selection_bytes.get_mut(&base).unwrap();
                    if let Some(previous) = proof.selected.remove(id) {
                        *bytes = bytes.saturating_sub(entry_size(id, &previous));
                    }
                    if cached.contains(id) && older(id, hash) {
                        *bytes = bytes.saturating_add(entry_size(id, hash));
                        proof.selected.insert(id.clone(), hash.clone());
                    }
                    if *bytes > 256 * 1024 - 2 {
                        proofs.remove(&base);
                    }
                }
            }
        }
        let discarded: Vec<_> = self
            .next
            .nodes
            .keys()
            .filter(|id| !proofs.contains_key(*id))
            .cloned()
            .collect();
        publish_proofs(
            cache.conn(),
            &self.key,
            self.generation,
            run_id,
            &self.cone,
            &proofs,
            &discarded,
        )
        .await?;
        Ok(())
    }
}
fn db_error(e: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("freshness proof: {e}"))
}
async fn generation(conn: &libsql::Connection) -> Result<i64, BarcaError> {
    let mut rows = conn
        .query(
            "SELECT COALESCE((SELECT id FROM materializations ORDER BY id DESC LIMIT 1),0)",
            (),
        )
        .await
        .map_err(db_error)?;
    rows.next()
        .await
        .map_err(db_error)?
        .unwrap()
        .get::<i64>(0)
        .map_err(db_error)
}
/// The metadata generation now, for a run without proofs (`crate::resolutions`).
pub(crate) async fn opened_at(
    cfg: &barca_model::config::ResolvedConfig,
) -> Result<i64, BarcaError> {
    let cache = barca_decide::cache::CacheReader::for_config(cfg).await?;
    generation(cache.conn()).await
}
pub(crate) const LOOKUP_WINDOW: usize = 500;

/// Fetch only needed identities, in bounded SQL calls rather than one call per returned key.
async fn latest_many(
    cache: &barca_decide::cache::CacheReader,
    ids: &[String],
    through: i64,
    selected: &HashMap<String, String>,
    recently_read: &mut HashSet<String>,
) -> Result<HashMap<String, (String, OutputRef)>, BarcaError> {
    Ok(latest_rows(cache, ids, through, selected, recently_read)
        .await?
        .into_iter()
        .map(|(id, (_, hash, output))| (id, (hash, output)))
        .collect())
}

/// [`latest_many`] with each result's row id: the newest successful result of each of `ids`
/// at or below `through` that no refresh set aside (at the run hash `selected` names for it,
/// when it names one), with its run hash.
pub(crate) async fn latest_rows(
    cache: &barca_decide::cache::CacheReader,
    ids: &[String],
    through: i64,
    selected: &HashMap<String, String>,
    recently_read: &mut HashSet<String>,
) -> Result<HashMap<String, (i64, String, OutputRef)>, BarcaError> {
    let mut found = HashMap::new();
    for chunk in ids.chunks(LOOKUP_WINDOW) {
        let wanted = (0..chunk.len())
            .map(|i| format!("(?{}, ?{})", 2 * i + 2, 2 * i + 3))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "WITH wanted(node_id, run_hash) AS (VALUES {wanted}) SELECT node_id, run_hash, artifact_path, artifact_format, artifact_size_bytes, output_hash, last_read_at >= datetime('now', '{}'), id FROM materializations WHERE id IN (SELECT MAX(m.id) FROM wanted w JOIN materializations m {BY_NODE_RUN} ON m.node_id = w.node_id WHERE m.id <= ?1 AND m.status = 'success' AND m.refresh_invalidated_by IS NULL AND m.artifact_path IS NOT NULL AND (w.run_hash IS NULL OR m.run_hash = w.run_hash) GROUP BY m.node_id)",
            barca_decide::cache::READ_STAMP_REFRESH
        );
        let params = std::iter::once(libsql::Value::Integer(through))
            .chain(chunk.iter().flat_map(|id| {
                [
                    libsql::Value::Text(id.clone()),
                    selected
                        .get(id)
                        .cloned()
                        .map_or(libsql::Value::Null, libsql::Value::Text),
                ]
            }))
            .collect::<Vec<_>>();
        let mut rows = cache.conn().query(&sql, params).await.map_err(db_error)?;
        while let Some(row) = rows.next().await.map_err(db_error)? {
            let path = row.get::<String>(2).map_err(db_error)?;
            if !cache.allows_artifact(&path) {
                continue;
            }
            if row.get::<i64>(6).ok() == Some(1) {
                recently_read.insert(path.clone());
            }
            found.insert(
                row.get::<String>(0).map_err(db_error)?,
                (
                    row.get::<i64>(7).map_err(db_error)?,
                    row.get::<String>(1).map_err(db_error)?,
                    OutputRef {
                        path,
                        format: row.get::<String>(3).map_err(db_error)?,
                        size_bytes: row.get::<i64>(4).map_err(db_error)? as u64,
                        elapsed_seconds: None,
                        content_hash: row.get::<String>(5).ok(),
                    },
                ),
            );
        }
    }
    Ok(found)
}

#[cfg(test)]
pub(crate) mod tests;
