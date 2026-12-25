//! `--partition`: which keys a run computes, across the whole planned cone.
//!
//! A selection names one or more dimensions and, for each, the values to keep:
//! `region=emea,amer` or, for compound keys, a JSON object
//! `{"region": "emea", "day": ["2026-10-13", "2026-10-14"]}`.
//! An array of objects selects exact combinations instead of their cross-product.
//!
//! [`PartitionSelection::apply`] narrows the plan of one run:
//!
//! - every planned partitioned node that has a named dimension keeps only the selected keys
//!   (it is *narrowed*), upstream and downstream of the targets alike;
//! - a node that reads a narrowed node across keys (a `collect()` fan-in, or an input whose
//!   keys do not line up with its own) is *skipped*, and so is everything below it: computed
//!   over some keys only it would be a different result;
//! - every other node is planned as without the flag.
//!
//! A target with a named dimension is never skipped. When its selected keys are below such a
//! reader, [`PartitionSelection::scoped_to`] finds what they read (#1390): a node they read
//! across keys keeps every key and so does everything above it (the *upstream*,
//! [`Narrowing::upstream`]), the reader runs on all of them, and the nodes partitioned like
//! the target that it reads key for key are narrowed as before. Nothing is ever computed from
//! some of the keys it reads: the upstream is the full run's, with the full run's run hashes.
//! "Key for key" is decided from the keys, not the dimension names: an input that lacks a
//! selected key of its reader is read whole by that key
//! ([`PartitionSelection::reads_key_for_key`], #1403).
//!
//! A narrowed key is computed exactly as a full run computes it, so it has the same run hash
//! and a later full run serves it from cache.

pub use crate::partition_selection::PartitionSelection;
use crate::planner::{ExecutionPlan, Phase};
use barca_model::BarcaError;
use barca_model::dag::Dag;
use barca_model::ir::DagNode;
use barca_model::model::PartitionSpec;
use barca_model::names::short_name;
use barca_model::step_result::OutputRef;
use barca_model::step_status::StepStatus;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

impl PartitionSelection {
    /// The selection scoped to a run's `targets`, before the run is planned: which nodes the
    /// selected keys of the targets read ([`Self::needed`]) and which of them keep every key
    /// ([`Self::whole`]). Only a target with a named dimension has selected keys; with none
    /// (no target, or targets the selection does not narrow) the scope is empty and
    /// [`Self::apply`] narrows and skips as it always did.
    ///
    /// A needed node reads a node partitioned like it key for key, so its selected keys need
    /// the same keys of that node. It reads anything else whole: what it `collect()`s, an
    /// input with other dimensions, an input with the same dimensions that lacks one of its
    /// selected keys ([`Self::reads_key_for_key`], #1403) and, once it is itself read whole,
    /// everything above it.
    pub fn scoped_to(&self, dag: &Dag, targets: &[&str]) -> Self {
        let mut scoped = self.clone();
        scoped.needed.clear();
        scoped.whole.clear();
        // Needed node -> whether every key of it is needed.
        let mut every_key: HashMap<&str, bool> = HashMap::new();
        for target in targets {
            if let Some(node) = dag.get_node(target)
                && self.narrows(&node.decl.partitions)
            {
                every_key.insert(node.id.as_str(), false);
            }
        }
        if every_key.is_empty() {
            return scoped;
        }
        // Readers before what they read.
        for id in dag.topo_order().into_iter().rev() {
            let (Some(&whole), Some(node)) = (every_key.get(id), dag.get_node(id)) else {
                continue;
            };
            for up in dag.upstream(id) {
                let key_for_key = !whole
                    && !node.resolved_collected.values().any(|c| c == up)
                    && dag
                        .get_node(up)
                        .is_some_and(|u| self.reads_key_for_key(dag, node, u));
                *every_key.entry(up).or_insert(false) |= !key_for_key;
            }
        }
        for (id, whole) in every_key {
            scoped.needed.insert(id.to_string());
            if whole
                && dag
                    .get_node(id)
                    .is_some_and(|n| self.narrows(&n.decl.partitions))
            {
                scoped.whole.insert(id.to_string());
            }
        }
        scoped
    }

    /// Narrow `plan` (the plan of one run, for `targets`) to the selection; see the module
    /// documentation. A usage error, before anything runs, when no planned node has a named
    /// dimension, when a selected value is a key of no planned node with that dimension (when
    /// those keys are known now), or when a target is a node the selection skips.
    pub fn apply(
        &self,
        dag: &Dag,
        plan: &mut ExecutionPlan,
        targets: &[&str],
    ) -> Result<Narrowing, BarcaError> {
        self.apply_ranges(dag, plan, targets, |_, _| {
            Err(BarcaError::Other(
                "ordinal selection requires a range resolver".into(),
            ))
        })
    }

    /// Apply selection to an ordinal plan, resolving each static chunk into its selected
    /// ordinal range without expanding its keys. Ordinary plans use `apply`.
    pub fn apply_ranges(
        &self,
        dag: &Dag,
        plan: &mut ExecutionPlan,
        targets: &[&str],
        mut resolve: impl FnMut(
            &str,
            std::ops::Range<usize>,
        ) -> Result<std::ops::Range<usize>, BarcaError>,
    ) -> Result<Narrowing, BarcaError> {
        let planned_set: HashSet<&str> = plan.step_ids().collect();
        let planned: Vec<&str> = dag
            .topo_order()
            .into_iter()
            .filter(|id| planned_set.contains(id))
            .collect();
        let dims_of = |id: &str| dag.get_node(id).map(|n| &n.decl.partitions);

        // Every named dimension must be a dimension of something this run plans.
        let cone_dims: BTreeSet<&str> = planned
            .iter()
            .filter_map(|id| dims_of(id))
            .flat_map(|d| d.keys().map(String::as_str))
            .collect();
        if let Some(dim) = self
            .dimensions
            .keys()
            .find(|d| !cone_dims.contains(d.as_str()))
        {
            let scope = match targets {
                [] => "this run".to_string(),
                [one] => format!("the cone of '{}'", short_name(one)),
                _ => "the cones of these targets".to_string(),
            };
            return Err(BarcaError::Usage(if cone_dims.is_empty() {
                format!(
                    "--partition: nothing in {scope} is partitioned, so there are no keys to \
                     select.\nDrop --partition."
                )
            } else {
                format!(
                    "--partition: no node in {scope} has dimension '{dim}'. Dimensions: {}",
                    cone_dims.iter().copied().collect::<Vec<_>>().join(", ")
                )
            }));
        }

        let narrowed: HashSet<&str> = planned
            .iter()
            .copied()
            .filter(|id| dims_of(id).is_some_and(|d| self.narrows(d)) && !self.whole(id))
            .collect();

        // Skipped: a node reading a narrowed node across keys, and everything below one.
        // A node the selected keys of a target need is not: what it reads across keys keeps
        // every key (`scoped_to`). `upstream` lists those that would have been skipped and
        // are not narrowed either, and the nodes kept whole.
        let mut skipped: Vec<SkippedNode> = Vec::new();
        let mut skipped_ids: HashSet<&str> = HashSet::new();
        // The needed nodes among `skipped_ids`: they run, for the selected keys of a target.
        let mut kept: HashSet<&str> = HashSet::new();
        let mut upstream: Vec<String> = Vec::new();
        for id in &planned {
            let Some(node) = dag.get_node(id) else {
                continue;
            };
            let reads = node
                .resolved_inputs
                .values()
                .map(|u| (u.as_str(), false))
                .chain(node.resolved_collected.values().map(|u| (u.as_str(), true)));
            let mut fan_in: Option<&str> = None;
            let mut below: Option<&str> = None;
            for (up, collected) in reads {
                if skipped_ids.contains(up) {
                    below.get_or_insert(up);
                } else if narrowed.contains(up) || self.whole(up) {
                    let aligned = !collected
                        && dag
                            .get_node(up)
                            .is_some_and(|u| self.reads_key_for_key(dag, node, u));
                    if !aligned {
                        fan_in = Some(match fan_in {
                            Some(prev) if prev < up => prev,
                            _ => up,
                        });
                    }
                }
            }
            let short = short_name(id);
            let entry = match (fan_in, below) {
                (Some(up), _) => SkippedNode {
                    id: id.to_string(),
                    fan_in: true,
                    detail: if same_dimensions(dag, node, up) {
                        // Not a fan-in as declared: one for the keys selected here (#1403).
                        format!(
                            "{FAN_IN_DETAIL} '{0}' for a selected key that '{0}' does not have, \
                             and --partition selects only some; get '{short}' as the target, or \
                             run without --partition, to update it",
                            short_name(up)
                        )
                    } else {
                        format!(
                            "{FAN_IN_DETAIL} '{}', and --partition selects only some; run \
                             without --partition to update it",
                            short_name(up)
                        )
                    },
                },
                (None, Some(up)) => SkippedNode {
                    id: id.to_string(),
                    fan_in: false,
                    detail: if kept.contains(up) {
                        format!(
                            "depends on '{}', which this run computes only for the selected \
                             keys of a target; run without --partition to update it",
                            short_name(up)
                        )
                    } else {
                        format!(
                            "depends on '{}', which --partition skips; run without --partition \
                             to update it",
                            short_name(up)
                        )
                    },
                },
                (None, None) => {
                    if self.whole(id) {
                        upstream.push(id.to_string());
                    }
                    continue;
                }
            };
            if self.needed.contains(*id) {
                // Counted as skipped for what is below it, which is needed too.
                skipped_ids.insert(id);
                kept.insert(id);
                if !narrowed.contains(id) {
                    upstream.push(id.to_string());
                }
                continue;
            }
            if targets.contains(id) {
                let why = match (fan_in, below) {
                    (Some(up), _) => format!("reads every key of '{}'", short_name(up)),
                    // `up` runs: a target with selected keys reads it. This target has
                    // no selected keys of its own, so the selection says nothing about it.
                    (None, Some(up)) if kept.contains(up) => format!(
                        "has no selected keys and depends on '{}', which this run computes \
                         only for the selected keys of another target",
                        short_name(up)
                    ),
                    (None, Some(up)) => {
                        format!("depends on '{}', which --partition skips", short_name(up))
                    }
                    (None, None) => unreachable!("a skipped node has a reason"),
                };
                return Err(BarcaError::Usage(format!(
                    "--partition: '{short}' {why}, so it cannot be computed for a selection of \
                     keys.\nGet '{short}' without --partition."
                )));
            }
            skipped_ids.insert(id);
            skipped.push(entry);
        }
        let skipped_ids: HashSet<&str> = skipped.iter().map(|s| s.id.as_str()).collect();

        self.check_values(dag, plan, &narrowed)?;

        let mut resolved = HashMap::new();
        for phase in &plan.phases {
            for stream in &phase.streams {
                for step in &stream.steps {
                    let base = step.step_id.base_id();
                    if narrowed.contains(base)
                        && !skipped_ids.contains(base)
                        && let Some(range) = &step.partition_range
                    {
                        resolved.insert(
                            (base.to_string(), range.start, range.end),
                            resolve(base, range.clone())?,
                        );
                    }
                }
            }
        }

        // Narrow: drop the keys that are not selected and the skipped nodes' steps.
        let mut counts: BTreeMap<String, Option<KeyCounts>> = narrowed
            .iter()
            .filter(|id| !skipped_ids.contains(*id))
            .map(|id| (id.to_string(), None))
            .collect();
        for phase in &mut plan.phases {
            for stream in &mut phase.streams {
                stream.steps.retain_mut(|step| {
                    let base = step.step_id.base_id();
                    if skipped_ids.contains(base) {
                        return false;
                    }
                    if narrowed.contains(base)
                        && let Some(range) = &mut step.partition_range
                    {
                        *range = resolved[&(base.to_string(), range.start, range.end)].clone();
                        let entry = counts
                            .entry(base.to_string())
                            .or_default()
                            .get_or_insert_with(KeyCounts::default);
                        entry.selected += range.len();
                        return range.start < range.end;
                    }
                    if !narrowed.contains(base) || step.partition_keys.is_empty() {
                        return true; // not narrowed, or keys known only once its source ran
                    }
                    step.partition_keys.retain(|k| self.matches(k));
                    let entry = counts
                        .entry(base.to_string())
                        .or_default()
                        .get_or_insert_with(KeyCounts::default);
                    entry.selected += step.partition_keys.len();
                    !step.partition_keys.is_empty()
                });
            }
            phase.streams.retain(|s| !s.steps.is_empty());
        }
        plan.phases.retain(|p| !p.streams.is_empty());
        // The planner built only the selected keys: what was left out is counted from the
        // declared keys.
        for (id, c) in counts.iter_mut() {
            if let Some(c) = c {
                c.skipped = static_key_count(dag, id).saturating_sub(c.selected);
            }
        }
        plan.total_steps = plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .map(|st| st.partition_count().max(1))
            .sum();
        Ok(Narrowing {
            selection: self.clone(),
            nodes: counts,
            skipped,
            upstream,
        })
    }

    /// Whether every selected key of `reader` reads its own key of its input `up`, so that
    /// the selected keys of `reader` need the same keys of `up` and no other.
    ///
    /// The two must have the same dimension names, and `up` must have each selected key of
    /// `reader`: a key `up` lacks is handed every key of `up` (`dispatch::provided_from`), so
    /// it reads `up` whole, as a `collect()` does (#1403). `up` has them all when both take
    /// their keys from one place (declared alike, or one `partitions_from` chain); otherwise
    /// the declared keys of `up` say, for the keys selected here. Keys known only once a
    /// `partitions_from` list ran cannot be compared before the run: when they are those of
    /// `up` it is not read key for key, and when they are those of `reader` it is only if
    /// `up` declares every selected value.
    pub(crate) fn reads_key_for_key(&self, dag: &Dag, reader: &DagNode, up: &DagNode) -> bool {
        let (mine, theirs) = (&reader.decl.partitions, &up.decl.partitions);
        if mine.is_empty()
            || mine.len() != theirs.len()
            || !mine.keys().all(|dim| theirs.contains_key(dim))
        {
            return false;
        }
        // Declared alike: the same lists, or the same `partitions_from` sources by dimension.
        if mine == theirs {
            return true;
        }
        let (mine, theirs) = (key_origin(dag, &reader.id), key_origin(dag, &up.id));
        match (&mine, &theirs) {
            (KeyOrigin::Declared(mine), KeyOrigin::Declared(theirs)) if mine == theirs => {
                return true;
            }
            // One list: one dimension, so the same keys. Several lists are the same keys
            // only dimension by dimension, which the declarations above did not show.
            (KeyOrigin::Late(mine), KeyOrigin::Late(theirs))
                if mine == theirs && mine.len() == 1 =>
            {
                return true;
            }
            _ => {}
        }
        let KeyOrigin::Declared(theirs) = theirs else {
            return false;
        };
        let Some(theirs) = dag.get_node(theirs).map(|node| &node.decl.partitions) else {
            return false;
        };
        // The reader's declared keys, or its `partitions_from` dimension when they are late.
        let mine = match mine {
            KeyOrigin::Declared(mine) => dag.get_node(mine).map(|node| &node.decl.partitions),
            KeyOrigin::Late(_) => Some(&reader.decl.partitions),
        };
        mine.is_some_and(|mine| mine == theirs || self.selected_keys_within(mine, theirs))
    }

    /// Whether each key this selection keeps of a node declared with `mine` is a key of a node
    /// declared with `theirs` (the same dimension names, other values). Both are products of
    /// their dimensions, so a key is one of `theirs` when each of its values is. A node the
    /// selection leaves no key of reads nothing. A dimension of `mine` whose values are not
    /// declared may hold any selected value, and any value at all when it is not named.
    ///
    /// Each declared list is walked once and only selected values are kept, so a selection
    /// of a few keys of two long lists costs no set of either.
    fn selected_keys_within(&self, mine: &Dimensions, theirs: &Dimensions) -> bool {
        // A named dimension: the selected values the reader has, and those the upstream has.
        let mut named: Vec<(&str, HashSet<&str>, HashSet<&str>)> = Vec::new();
        let mut within = true;
        for (dim, spec) in mine {
            let Some(PartitionSpec::Static { values: have }) = theirs.get(dim) else {
                return false; // not declared keys: not known before the run
            };
            let own = match spec {
                PartitionSpec::Static { values } => Some(values),
                _ => None,
            };
            match (self.dimensions.get(dim), own) {
                (Some(selected), own) => {
                    let among = |values: &[barca_model::model::PartitionValue]| {
                        values
                            .iter()
                            .filter_map(|v| selected.get(value_text(v).as_ref()))
                            .map(String::as_str)
                            .collect::<HashSet<&str>>()
                    };
                    let own = match own {
                        Some(own) => among(own),
                        None => selected.iter().map(String::as_str).collect(),
                    };
                    named.push((dim, own, among(have)));
                }
                // A dimension the selection does not name keeps every value.
                (None, Some(own)) => {
                    let have: HashSet<_> = have.iter().map(value_text).collect();
                    within &= own.iter().all(|v| have.contains(&value_text(v)));
                }
                (None, None) => return false,
            }
        }
        match &self.exact_keys {
            Some(tuples) if !named.is_empty() => {
                let mut any = false;
                for tuple in tuples {
                    let value = |dim: &str| tuple[dim].as_str();
                    if named.iter().all(|(dim, own, _)| own.contains(value(dim))) {
                        any = true;
                        within &= named.iter().all(|(dim, _, have)| have.contains(value(dim)));
                    }
                }
                !any || within
            }
            // No key of the reader is selected, or each selected value is the upstream's.
            _ => {
                named.iter().any(|(_, own, _)| own.is_empty())
                    || within && named.iter().all(|(_, own, have)| own.is_subset(have))
            }
        }
    }

    /// Every selected value must be a key of some narrowed node with its dimension. Checked
    /// only when all those nodes' keys are known now: a `partitions_from` list's keys are
    /// filtered once its source ran ([`Narrowing::narrow_expanded`]).
    fn check_values(
        &self,
        dag: &Dag,
        plan: &ExecutionPlan,
        narrowed: &HashSet<&str>,
    ) -> Result<(), BarcaError> {
        let steps: Vec<&crate::planner::StreamStep> = plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .filter(|st| narrowed.contains(st.step_id.base_id()))
            .collect();
        for (dim, values) in &self.dimensions {
            let carriers = || {
                steps
                    .iter()
                    .filter(|st| st.partition_keys.iter().any(|k| k.contains_key(dim)))
            };
            let late = steps
                .iter()
                .any(|st| st.pending_partitions.contains_key(dim));
            if late {
                continue;
            }
            let mut found: HashSet<String> = HashSet::new();
            for key in carriers().flat_map(|st| &st.partition_keys) {
                if let Some(v) = key.get(dim)
                    && values.contains(v)
                {
                    found.insert(v.clone());
                }
            }
            for step in &steps {
                if step
                    .partition_range
                    .as_ref()
                    .is_some_and(|range| !range.is_empty())
                    && let Some(node) = dag.get_node(step.step_id.base_id())
                    && let Some(barca_model::PartitionSpec::Static { values: declared }) =
                        node.decl.partitions.get(dim)
                {
                    found.extend(
                        declared
                            .iter()
                            .map(value_string)
                            .filter(|value| values.contains(value)),
                    );
                }
            }
            let missing: Vec<&str> = values
                .iter()
                .map(String::as_str)
                .filter(|v| !found.contains(*v))
                .collect();
            if missing.is_empty() {
                continue;
            }
            // The declared keys: the planner built only the selected ones.
            let have: BTreeSet<String> = narrowed
                .iter()
                .filter_map(|id| dag.get_node(id))
                .filter_map(|n| match n.decl.partitions.get(dim) {
                    Some(barca_model::model::PartitionSpec::Static { values }) => Some(values),
                    _ => None,
                })
                .flatten()
                .map(value_string)
                .collect();
            let preview: Vec<&str> = have.iter().take(20).map(String::as_str).collect();
            return Err(BarcaError::Usage(format!(
                "--partition: no node in this run has the key {dim}={}{}. Its {dim} values: {}{}",
                missing[0],
                match missing.len() {
                    1 => String::new(),
                    n => format!(
                        " (nor {} other selected value{})",
                        n - 1,
                        if n == 2 { "" } else { "s" }
                    ),
                },
                preview.join(", "),
                if have.len() > preview.len() {
                    format!(" (and {} more)", have.len() - preview.len())
                } else {
                    String::new()
                }
            )));
        }
        Ok(())
    }
}

/// The dimensions a node declares, by name.
type Dimensions = HashMap<String, PartitionSpec>;

/// Where the keys of a partitioned node come from: the node that declares them
/// (`partitions([...])`, followed up a `partitions_from` chain of partitioned nodes), or the
/// unpartitioned nodes whose lists its `partitions_from` dimensions read, known only once
/// they ran.
#[derive(PartialEq, Eq)]
enum KeyOrigin<'d> {
    Declared(&'d str),
    Late(Vec<&'d str>),
}

fn key_origin<'d>(dag: &'d Dag, id: &'d str) -> KeyOrigin<'d> {
    let mut id = id;
    loop {
        let derived = dag.get_node(id).is_some_and(|node| {
            node.decl
                .partitions
                .values()
                .any(|spec| matches!(spec, PartitionSpec::DerivedFrom { .. }))
        });
        if !derived {
            return KeyOrigin::Declared(id);
        }
        let mut sources = dag.partition_sources(id);
        match sources.as_slice() {
            [source]
                if dag
                    .get_node(source)
                    .is_some_and(|node| !node.decl.partitions.is_empty()) =>
            {
                id = source;
            }
            // A list for each dimension: the same keys as a node that reads the same lists
            // for the same dimensions (the declarations are compared before this).
            _ => {
                sources.sort_unstable();
                return KeyOrigin::Late(sources);
            }
        }
    }
}

/// Whether `node` and its input `up` have the same dimension names, and at least one.
fn same_dimensions(dag: &Dag, node: &DagNode, up: &str) -> bool {
    dag.get_node(up).is_some_and(|up| {
        let (mine, theirs) = (&node.decl.partitions, &up.decl.partitions);
        !mine.is_empty()
            && mine.len() == theirs.len()
            && mine.keys().all(|d| theirs.contains_key(d))
    })
}

/// The note [`Narrowing::note`] prints, from the skipped fan-ins (node ids) and how many nodes
/// are skipped in all.
fn note_of(fan_ins: &[&str], skipped: usize) -> Option<String> {
    if fan_ins.is_empty() {
        return None;
    }
    let names: Vec<&str> = fan_ins.iter().map(|id| short_name(id)).collect();
    let below = skipped.saturating_sub(fan_ins.len());
    Some(format!(
        "[barca] note: --partition skips {} that read{} every key: {}{}. Run without \
         --partition to update {}.",
        if names.len() == 1 {
            "a fan-in"
        } else {
            "fan-ins"
        },
        if names.len() == 1 { "s" } else { "" },
        names.join(", "),
        match (below, names.len()) {
            (0, _) => String::new(),
            (1, 1) => ", and 1 node below it".to_string(),
            (1, _) => ", and 1 node below them".to_string(),
            (n, 1) => format!(", and {n} nodes below it"),
            (n, _) => format!(", and {n} nodes below them"),
        },
        if skipped == 1 { "it" } else { "them" },
    ))
}

/// The note [`Narrowing::upstream_note`] prints, from the upstream nodes (node ids).
fn upstream_note_of(upstream: &[String]) -> Option<String> {
    if upstream.is_empty() {
        return None;
    }
    let names: Vec<&str> = upstream.iter().map(|id| short_name(id)).collect();
    Some(format!(
        "[barca] note: --partition: the selected keys read {} whole: {} brought up to date over \
         every key, from cache where fresh.",
        names.join(", "),
        if names.len() == 1 {
            "it is"
        } else {
            "they are"
        },
    ))
}

/// The upstream note of a dry run, rebuilt from its result as [`explain_note`] is.
pub fn explain_upstream_note(result: &barca_model::reports::ExplainResult) -> Option<String> {
    upstream_note_of(
        result
            .partition_selection
            .as_ref()?
            .upstream_nodes
            .as_deref()?,
    )
}

/// The note of a dry run, rebuilt from its result (a dry run on a server prints it on the
/// client): the skipped nodes whose step reads a narrowed node itself are the fan-ins.
pub fn explain_note(result: &barca_model::reports::ExplainResult) -> Option<String> {
    let selection = result.partition_selection.as_ref()?;
    let fan_ins: Vec<&str> = selection
        .skipped_nodes
        .iter()
        .map(String::as_str)
        .filter(|id| {
            result.steps.iter().any(|st| {
                st.id == *id
                    && st
                        .detail
                        .as_deref()
                        .is_some_and(|d| d.starts_with(FAN_IN_DETAIL))
            })
        })
        .collect();
    note_of(&fan_ins, selection.skipped_nodes.len())
}

/// How a skipped fan-in's step detail begins.
const FAN_IN_DETAIL: &str = "reads every key of";

/// A declared partition value as it appears in a key, copied only when it is a number.
fn value_text(v: &barca_model::model::PartitionValue) -> std::borrow::Cow<'_, str> {
    match v {
        barca_model::model::PartitionValue::Str(s) => std::borrow::Cow::Borrowed(s),
        barca_model::model::PartitionValue::Int(i) => std::borrow::Cow::Owned(i.to_string()),
    }
}

/// A declared partition value as it appears in a key.
fn value_string(v: &barca_model::model::PartitionValue) -> String {
    match v {
        barca_model::model::PartitionValue::Str(s) => s.clone(),
        barca_model::model::PartitionValue::Int(i) => i.to_string(),
    }
}

/// How many keys a node with only static dimensions declares (the product of their sizes).
fn static_key_count(dag: &Dag, id: &str) -> usize {
    dag.get_node(id).map_or(0, |n| {
        n.decl
            .partitions
            .values()
            .map(|spec| match spec {
                barca_model::model::PartitionSpec::Static { values } => values.len(),
                _ => 0,
            })
            .product()
    })
}

/// How many keys of one narrowed node a selection kept, and how many it left out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct KeyCounts {
    pub selected: usize,
    pub skipped: usize,
}

/// A node a selection does not run, and why (a step report's `detail`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedNode {
    pub id: String,
    /// It reads a narrowed node across keys itself (a fan-in), rather than being below one.
    pub fan_in: bool,
    pub detail: String,
}

/// What [`PartitionSelection::apply`] did to one run's plan.
#[derive(Debug, Clone, Default)]
pub struct Narrowing {
    pub selection: PartitionSelection,
    /// The narrowed nodes, by id: the keys kept and left out, `None` while they are not known
    /// (the keys of a `partitions_from` list, before its source ran).
    pub nodes: BTreeMap<String, Option<KeyCounts>>,
    /// The nodes not run, in plan order.
    pub skipped: Vec<SkippedNode>,
    /// The nodes planned over their whole domain because the selected keys of a target read
    /// them, in plan order (#1390): a partitioned node with a selected dimension that keeps
    /// every key, and a node the selection would otherwise skip (a fan-in, what is below
    /// it). A node that is narrowed is not one, nor is one planned whole in any case.
    pub upstream: Vec<String>,
}

impl Narrowing {
    /// Narrow a phase whose `partitions_from` keys were just expanded. A narrowed node whose
    /// expanded keys include none of the selected ones gets a warning: its keys were not known
    /// when the command started, so this is the first point to say so.
    pub fn narrow_expanded(&mut self, phase: &mut Phase) {
        let mut seen: BTreeMap<String, KeyCounts> = BTreeMap::new();
        for stream in &mut phase.streams {
            stream.steps.retain_mut(|step| {
                let base = step.step_id.base_id();
                // Only steps whose keys are not counted yet: those just expanded.
                if step.partition_keys.is_empty() || !matches!(self.nodes.get(base), Some(None)) {
                    return true;
                }
                let total = step.partition_keys.len();
                step.partition_keys.retain(|k| self.selection.matches(k));
                let entry = seen.entry(base.to_string()).or_default();
                entry.selected += step.partition_keys.len();
                entry.skipped += total - step.partition_keys.len();
                !step.partition_keys.is_empty()
            });
        }
        phase.streams.retain(|s| !s.steps.is_empty());
        for (id, counts) in seen {
            if counts.selected == 0 {
                barca_model::run_line!(
                    Always,
                    "[barca] warning: --partition: '{}' has none of the selected keys; nothing \
                     of it is computed",
                    short_name(&id)
                );
            }
            self.nodes.insert(id, Some(counts));
        }
    }

    /// Finish narrowing when source projection already discarded unselected keys.
    pub fn narrow_projected(&mut self, phase: &mut Phase, totals: &HashMap<String, usize>) {
        self.narrow_expanded(phase);
        for (id, total) in totals {
            if let Some(counts) = self.nodes.get_mut(id) {
                if counts.is_none() && *total > 0 {
                    barca_model::run_line!(
                        Always,
                        "[barca] warning: --partition: '{}' has none of the selected keys; nothing of it is computed",
                        short_name(id)
                    );
                }
                let counts = counts.get_or_insert_with(KeyCounts::default);
                counts.skipped = total.saturating_sub(counts.selected);
            }
        }
    }

    /// Publish a source domain counted without retaining its expanded phase.
    pub fn counted_domain(&mut self, id: &str, selected: usize, total: usize) {
        if let Some(counts) = self.nodes.get_mut(id) {
            if counts.is_none() && selected == 0 && total > 0 {
                barca_model::run_line!(
                    Always,
                    "[barca] warning: --partition: '{}' has none of the selected keys; nothing of it is computed",
                    short_name(id)
                );
            }
            *counts = Some(KeyCounts {
                selected,
                skipped: total.saturating_sub(selected),
            });
        }
    }

    /// The step reports of the skipped nodes: status `skipped` (action `skipped` in a dry run,
    /// whose steps have an action), reason `partition_selection`.
    pub fn skipped_reports(
        &self,
        dag: &Dag,
        dry_run: bool,
    ) -> Vec<barca_model::reports::StepReport> {
        self.skipped
            .iter()
            .map(|s| barca_model::reports::StepReport {
                id: s.id.clone(),
                kind: barca_model::model::kind_str(dag.get_node(&s.id).map(|n| n.kind())),
                status: (!dry_run).then(|| StepStatus::Skipped.to_string()),
                action: dry_run.then(|| StepStatus::Skipped.to_string()),
                reason: Some("partition_selection".to_string()),
                detail: Some(s.detail.clone()),
                ..Default::default()
            })
            .collect()
    }

    /// Whether `step_id` is a step outside the selection that the run plans because the
    /// selected keys of a target need it: a step of an [`Self::upstream`] node, other than
    /// the selected keys of one that has a selected dimension.
    pub fn outside_selection(&self, step_id: &str) -> bool {
        let step = barca_model::StepId::parse(step_id);
        let base = step.base_id();
        self.upstream.iter().any(|id| id == base)
            && !(self.selection.whole(base) && self.selection.matches(&step.partition))
    }

    /// The stderr note naming the upstream nodes, or `None` when there are none.
    pub fn upstream_note(&self) -> Option<String> {
        upstream_note_of(&self.upstream)
    }

    /// The one stderr note naming the skipped fan-ins, or `None` when nothing is skipped.
    pub fn note(&self) -> Option<String> {
        let fan_ins: Vec<&str> = self
            .skipped
            .iter()
            .filter(|s| s.fan_in)
            .map(|s| s.id.as_str())
            .collect();
        note_of(&fan_ins, self.skipped.len())
    }

    /// The `partition_selection` object of the JSON results.
    pub fn report(&self) -> barca_model::reports::PartitionSelectionReport {
        barca_model::reports::PartitionSelectionReport {
            exact_keys: self.selection.exact_keys.clone(),
            selection: self
                .selection
                .dimensions
                .iter()
                .map(|(d, vs)| (d.clone(), vs.iter().cloned().collect()))
                .collect(),
            nodes: self
                .nodes
                .iter()
                .map(|(id, c)| barca_model::reports::SelectedNode {
                    id: id.clone(),
                    selected: c.map(|c| c.selected),
                    skipped: c.map(|c| c.skipped),
                })
                .collect(),
            skipped_nodes: self.skipped.iter().map(|s| s.id.clone()).collect(),
            upstream_nodes: (!self.upstream.is_empty()).then(|| self.upstream.clone()),
        }
    }

    /// A usage error when `--refresh` names a node the selection skips.
    pub fn check_refresh(&self, names: &[String]) -> Result<(), BarcaError> {
        for name in names {
            if let Some(s) = self
                .skipped
                .iter()
                .find(|s| barca_model::names::refresh_name_matches(&s.id, name))
            {
                return Err(BarcaError::Usage(format!(
                    "--refresh {name}: --partition skips '{}': it {}.",
                    short_name(&s.id),
                    s.detail
                )));
            }
        }
        Ok(())
    }
}

/// The keys of a partitioned node that a run returns, with their artifacts, in no order:
/// (the key as `dim=value,...`, the step id, the artifact). `None` when the node is not
/// partitioned. Keys outside `selection` are left out, and so are keys with no output (a
/// failed or skipped key). Nothing is copied but a selected key's text, so a caller that
/// wants one path of each of 400,000 keys holds none of them (#655).
pub fn partition_refs<'a>(
    dag: &Dag,
    node_id: &str,
    all_outputs: &'a HashMap<String, OutputRef>,
    selection: Option<&'a PartitionSelection>,
) -> Option<impl Iterator<Item = (std::borrow::Cow<'a, str>, &'a str, &'a OutputRef)> + 'a> {
    let node = dag.get_node(node_id)?;
    if node.decl.partitions.is_empty() {
        return None;
    }
    let prefix = format!("{node_id}[");
    let key_at = prefix.len();
    Some(
        all_outputs
            .iter()
            .filter(move |(id, _)| id.starts_with(&prefix))
            .filter_map(move |(id, oref)| {
                let key = returned_key(id, key_at, selection)?;
                Some((key, id.as_str(), oref))
            }),
    )
}

fn returned_key<'a>(
    id: &'a str,
    key_at: usize,
    selection: Option<&PartitionSelection>,
) -> Option<std::borrow::Cow<'a, str>> {
    if let Some(selection) = selection {
        let step = barca_model::StepId::parse(id);
        return (!step.partition.contains_key("_branch") && selection.matches(&step.partition))
            .then(|| std::borrow::Cow::Owned(step.partition.suffix()));
    }
    let suffix = id.get(key_at..)?.strip_suffix(']')?;
    (!suffix.starts_with("_branch=") && !suffix.contains(",_branch="))
        .then_some(std::borrow::Cow::Borrowed(suffix))
}

/// The keys of a partitioned node that a run returns, sorted by key (`dim=value,...`), with
/// their artifacts. `None` when the node is not partitioned. Keys outside `selection` are
/// left out, and so are keys with no output (a failed or skipped key).
pub fn partition_outputs(
    dag: &Dag,
    node_id: &str,
    all_outputs: &HashMap<String, OutputRef>,
    selection: Option<&PartitionSelection>,
) -> Option<Vec<(String, OutputRef)>> {
    let mut keyed: Vec<(String, OutputRef)> = partition_refs(dag, node_id, all_outputs, selection)?
        .map(|(key, _, oref)| (key.into_owned(), oref.clone()))
        .collect();
    keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    Some(keyed)
}

/// What a run returns of a partitioned node ([`returned_keys`]).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReturnedKeys {
    /// The artifact of the first key in key order, whether or not the run computed it.
    pub first: Option<OutputRef>,
    /// Every returned key and its artifact, sorted by key; with `summary`, the keys it lists
    /// and no other.
    pub keys: Vec<(String, OutputRef)>,
    /// Set when the node returned more than [`barca_model::reports::LISTED_KEYS`] keys and no
    /// selection named them.
    pub summary: Option<barca_model::reports::KeySummary>,
}

/// The keys of the partitioned node `node_id` that a run returns: every one of them
/// ([`partition_outputs`]) while they are listed in full, and otherwise their count, how many
/// the run computed and the first [`barca_model::reports::LISTED_KEYS`] of those
/// ([`barca_model::reports::KeySummary`]). `cached` holds the step ids served from cache.
///
/// The summary is made without listing the keys: a target of 400,000 keys was copied whole,
/// key and artifact, to report a thousand of them, once for the run and once for each target
/// that named it (#655). What is held here is the thousand.
pub fn returned_keys(
    dag: &Dag,
    node_id: &str,
    all_outputs: &HashMap<String, OutputRef>,
    selection: Option<&PartitionSelection>,
    cached: &HashSet<String>,
) -> Option<ReturnedKeys> {
    match returned_keys_from(dag, node_id, all_outputs, selection, cached) {
        Ok(keys) => keys,
        Err(never) => match never {},
    }
}

/// Summarize partition outputs while the reader visits them. Each borrowed row can be
/// released as soon as the callback returns.
pub fn returned_keys_from<R: crate::output_reader::OutputReader>(
    dag: &Dag,
    node_id: &str,
    outputs: &R,
    selection: Option<&PartitionSelection>,
    cached: &HashSet<String>,
) -> Result<Option<ReturnedKeys>, R::Error> {
    use barca_model::reports::{KeySummary, LISTED_KEYS};
    if dag
        .get_node(node_id)
        .is_none_or(|node| node.decl.partitions.is_empty())
    {
        return Ok(None);
    }
    let mut total = 0;
    let mut computed = 0;
    // Non-computed rows are needed only for a full listing. Computed rows live in kept.
    let mut full_only = Some(Vec::new());
    let mut first: Option<ByKey> = None;
    let mut kept = std::collections::BinaryHeap::<ByKey>::new();
    outputs.visit_partitions(node_id, |id, output| {
        let Some(key) = returned_key(id, node_id.len() + 1, selection) else {
            return;
        };
        total += 1;
        if selection.is_none() && total > LISTED_KEYS {
            full_only = None;
        }
        if first
            .as_ref()
            .is_none_or(|least| key.as_ref() < least.0.as_str())
        {
            first = Some(ByKey(key.to_string(), output.clone()));
        }
        if selection.is_some() || cached.contains(id) {
            if let Some(keys) = &mut full_only {
                keys.push((key.into_owned(), output.clone()));
            }
            return;
        }
        computed += 1;
        if kept.len() < LISTED_KEYS {
            kept.push(ByKey(key.into_owned(), output.clone()));
        } else if kept.peek().is_some_and(|top| key.as_ref() < top.0.as_str()) {
            *kept.peek_mut().unwrap() = ByKey(key.into_owned(), output.clone());
        }
    })?;
    if let Some(mut keys) = full_only {
        keys.extend(kept.into_iter().map(|ByKey(k, o)| (k, o)));
        keys.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        return Ok(Some(ReturnedKeys {
            first: keys.first().map(|(_, o)| o.clone()),
            keys,
            summary: None,
        }));
    }
    let listed: Vec<_> = kept
        .into_sorted_vec()
        .into_iter()
        .map(|ByKey(k, o)| (k, o))
        .collect();
    Ok(Some(ReturnedKeys {
        first: first.map(|ByKey(_, o)| o),
        keys: listed.clone(),
        summary: Some(KeySummary {
            keys: total,
            computed,
            listed,
        }),
    }))
}

/// A key and its artifact, ordered by the key.
struct ByKey(String, OutputRef);

impl PartialEq for ByKey {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for ByKey {}
impl PartialOrd for ByKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ByKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

#[cfg(test)]
mod returned_keys_tests {
    use super::*;

    const SRC: &str = r#"
from barca import asset, partitions


@asset(partitions={"k": partitions(["a"])})
def part(k: str) -> str:
    return k
"#;

    fn dag() -> Dag {
        let nodes = barca_python::parse::extract_nodes(SRC, "p.py").unwrap();
        barca_python::link::build(&nodes).unwrap()
    }

    fn oref(path: &str) -> OutputRef {
        OutputRef {
            path: path.to_string(),
            format: "json".to_string(),
            size_bytes: 1,
            elapsed_seconds: None,
            content_hash: None,
        }
    }

    /// `n` keys of `p.py:part` and a `parallel()` branch of one of them, which no run
    /// returns. The keys do not sort as their numbers do (`k=10` is before `k=9`).
    fn outputs(n: usize) -> HashMap<String, OutputRef> {
        let mut outputs: HashMap<String, OutputRef> = (0..n)
            .map(|k| (format!("p.py:part[k={k}]"), oref(&format!("/a/{k}.json"))))
            .collect();
        outputs.insert("p.py:part[k=0,_branch=1]".to_string(), oref("/a/branch"));
        outputs.insert("p.py:other".to_string(), oref("/a/other"));
        outputs
    }

    /// The summary of a node with more keys than are listed is the one made from the whole
    /// sorted listing (`KeySummary::of`), which this replaces (#655): the same count, the
    /// same computed count and the same first thousand computed keys, in the same order.
    #[test]
    fn a_summary_made_without_the_listing_is_the_one_made_from_it() {
        use barca_model::reports::{KeySummary, LISTED_KEYS};
        let dag = dag();
        let n = 3 * LISTED_KEYS + 7;
        let outputs = outputs(n);
        for cached in [
            HashSet::new(),
            // Every other key was served from cache, the first in key order among them.
            (0..n)
                .step_by(2)
                .map(|k| format!("p.py:part[k={k}]"))
                .collect::<HashSet<String>>(),
            // All but a handful: fewer computed keys than are listed.
            (5..n).map(|k| format!("p.py:part[k={k}]")).collect(),
        ] {
            let whole = partition_outputs(&dag, "p.py:part", &outputs, None).unwrap();
            assert_eq!(whole.len(), n);
            let expected = KeySummary::of("p.py:part", &whole, false, &cached).unwrap();
            let got = returned_keys(&dag, "p.py:part", &outputs, None, &cached).unwrap();
            assert_eq!(got.summary.as_ref(), Some(&expected));
            assert_eq!(got.keys, expected.listed);
            assert_eq!(got.first.as_ref(), Some(&whole[0].1));
        }
    }

    /// Up to the listed count, and whenever a selection names the keys, every key is
    /// returned and there is no summary.
    #[test]
    fn keys_listed_in_full_are_all_returned() {
        use barca_model::reports::LISTED_KEYS;
        let dag = dag();
        let outputs = outputs(LISTED_KEYS);
        let whole = partition_outputs(&dag, "p.py:part", &outputs, None).unwrap();
        let got = returned_keys(&dag, "p.py:part", &outputs, None, &HashSet::new()).unwrap();
        assert_eq!(got.summary, None);
        assert_eq!(got.keys, whole);
        assert_eq!(got.first.as_ref(), Some(&whole[0].1));
        assert_eq!(
            returned_keys(&dag, "p.py:other", &outputs, None, &HashSet::new()),
            None
        );
    }
}
