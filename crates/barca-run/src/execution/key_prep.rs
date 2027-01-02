//! Cache preparation by key. A full domain is registered once; only keys whose folded
//! values (or ordinary input hashes and held items) are available are handed to `prepare`.
//! Dependency indexes visit each waiter once instead of rescanning every pending key.
use barca_compile::planner::{Phase, WorkerStream};
use barca_engine::batch::Grouping;
use barca_model::dag::Dag;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Need {
    Held,
    Value,
    Whole,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct Dependency {
    pub(super) kind: Need,
    pub(super) node: String,
    pub(super) display: String,
}

/// Potential call groups become one preparation fragment when their inputs are known.
/// This keeps a large fixed call from accumulating one in-flight batch per member.
#[derive(Default)]
struct PreparationGroups {
    by_key: HashMap<String, usize>,
    members: Vec<Vec<String>>,
    waiting: Vec<usize>,
    ready: Vec<usize>,
}
impl PreparationGroups {
    fn new(members: Vec<Vec<String>>) -> Self {
        let by_key = members
            .iter()
            .enumerate()
            .flat_map(|(group, keys)| keys.iter().cloned().map(move |key| (key, group)))
            .collect();
        let waiting = members.iter().map(Vec::len).collect();
        Self {
            by_key,
            members,
            waiting,
            ready: Vec::new(),
        }
    }
    fn release(
        &mut self,
        key: String,
        ready: &mut BTreeSet<(usize, String)>,
        locations: &HashMap<String, KeyLocation>,
    ) -> bool {
        if self.members.is_empty() {
            ready.insert((locations[&key].ordinal, key));
            return true;
        }
        let group = self.by_key.remove(&key).expect("pending group member");
        self.waiting[group] -= 1;
        if self.waiting[group] != 0 {
            return false;
        }
        ready.extend(
            self.members[group]
                .iter()
                .map(|key| (locations[key].ordinal, key.clone())),
        );
        self.ready.push(group);
        true
    }
    // Label calls are formed after cache decisions; these potential groups only gate readiness.
    fn take_fixed_groups(&mut self, base: &str, needs_labels: bool) -> Vec<Vec<String>> {
        let mut groups = std::mem::take(&mut self.ready);
        groups.sort_unstable();
        let mut out = Vec::new();
        for group in groups {
            let keys = std::mem::take(&mut self.members[group]);
            if !needs_labels {
                out.push(
                    keys.into_iter()
                        .map(|key| format!("{base}[{key}]"))
                        .collect(),
                );
            }
        }
        out
    }
}

fn ordered_keys(phase: &Phase) -> Vec<String> {
    let mut keys = phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .flat_map(|step| {
            step.partition_keys.iter().map(move |key| {
                let suffix = key.suffix();
                let position = step
                    .keyed
                    .order
                    .as_ref()
                    .and_then(|order| order.get(&suffix))
                    .copied()
                    .unwrap_or(usize::MAX);
                (position, suffix)
            })
        })
        .collect::<Vec<_>>();
    keys.sort_by_key(|(position, _)| *position);
    keys.into_iter().map(|(_, suffix)| suffix).collect()
}

/// Whether a table that has held `most` keys since it was last made smaller, and has `len`
/// left, is worth making smaller: a node's tables were kept at the size of its whole domain
/// until its last key was taken, although most of a long run is spent with few keys left in
/// them (#655). Each time it holds a quarter of what it held, so the keys are moved a bounded
/// number of times. Counted here: a hash table's own `capacity()` falls as keys are removed.
fn drained(len: usize, most: usize) -> bool {
    most >= 1024 && len < most / 4
}

struct KeyLocation {
    stream: u32,
    step: u32,
    /// How many of its inputs it still waits for: kept here, not in a map of its own with
    /// another copy of every key (#655). Zero for a key of a settled domain.
    waiting: u32,
    ordinal: usize,
    key: barca_model::PartitionKey,
}

struct Pending<'p> {
    base: &'p str,
    planned: usize,
    phase: Phase,
    keys: HashMap<String, KeyLocation>,
    /// The most keys `keys` has held since it was last made smaller ([`drained`]).
    most_keys: usize,
    /// Already-settled ordinary/count domains need only one owned sequence, not readiness
    /// maps or another string per key. Consumed locations leave with their fragment.
    /// Last key first: the keys are taken off its end, and it gives back what they took.
    settled: Option<Vec<KeyLocation>>,
    ready: BTreeSet<(usize, String)>,
    /// Covered keys ready to prepare after strict ungrouped keys prove cached/blocked.
    held_ready: HashSet<String>,
    validation: HashSet<String>,
    groups: PreparationGroups,
    needs_labels: bool,
    prefix: Vec<String>,
    cursor: usize,
    limit: usize,
    active: usize,
    active_keys: usize,
    key_limit: usize,
    unloaded: usize,
}

impl Pending<'_> {
    fn has_ready(&self) -> bool {
        !self.ready.is_empty() || self.settled.as_ref().is_some_and(|keys| !keys.is_empty())
    }
    fn has_keys(&self) -> bool {
        !self.keys.is_empty() || self.settled.as_ref().is_some_and(|keys| !keys.is_empty())
    }
    fn take_ready(&mut self) -> Vec<KeyLocation> {
        let limit = super::window::Limit::of(1)
            .steps
            .min(self.key_limit.saturating_sub(self.active_keys));
        if let Some(keys) = &mut self.settled {
            let mut taken = keys.split_off(keys.len() - limit.min(keys.len()));
            taken.reverse();
            if drained(keys.len(), keys.capacity()) {
                keys.shrink_to_fit();
            }
            return taken;
        }
        self.most_keys = self.most_keys.max(self.keys.len());
        let taken = self
            .take_ready_suffixes()
            .into_iter()
            .map(|suffix| self.keys.remove(&suffix).expect("ready pending key"))
            .collect();
        if drained(self.keys.len(), self.most_keys) {
            self.keys.shrink_to_fit();
            self.most_keys = self.keys.len();
        }
        taken
    }
    fn take_ready_suffixes(&mut self) -> HashSet<String> {
        // Fixed and label calls need their complete potential membership together.
        // Ordinary keys and count cuts can decide one execution window at a time;
        // the coordinator's deferred call domain carries count cuts across fragments.
        let limit = if self.groups.members.is_empty() {
            super::window::Limit::of(1)
                .steps
                .min(self.key_limit.saturating_sub(self.active_keys))
        } else {
            usize::MAX
        };
        if self.prefix.is_empty() {
            let mut chosen = HashSet::new();
            while chosen.len() < limit {
                let Some((_, key)) = self.ready.pop_first() else {
                    break;
                };
                chosen.insert(key);
            }
            return chosen;
        }
        let mut out = HashSet::new();
        while out.len() < limit {
            let Some(key) = self.prefix.get(self.cursor) else {
                break;
            };
            if !self.ready.remove(&(self.keys[key].ordinal, key.clone())) {
                break;
            }
            out.insert(key.clone());
            self.cursor += 1;
        }
        out
    }
    fn release(&mut self, key: String) -> bool {
        if !self.validation.is_empty() && !self.validation.contains(&key) {
            self.held_ready.insert(key);
            false
        } else {
            self.groups.release(key, &mut self.ready, &self.keys)
        }
    }
}

pub(super) struct Fragment<'p> {
    pub(super) base: &'p str,
    pub(super) planned: usize,
    pub(super) phase: Phase,
    pub(super) keys: Vec<String>,
    pub(super) count_members: Option<(usize, Vec<String>)>,
    pub(super) strict_validation: bool,
    pub(super) closed_groups: Vec<Vec<String>>,
}

type InputWaiters<'p> = HashMap<Dependency, Vec<(&'p str, String)>>;

pub(super) struct KeyPrep<'p> {
    candidates: HashSet<String>,
    call_layouts: HashMap<String, Grouping>,
    count_domains: HashMap<String, usize>,
    parallelism: usize,
    watched: Arc<HashSet<String>>,
    values: HashSet<String>,
    nodes: HashMap<&'p str, Pending<'p>>,
    waiters: HashMap<String, InputWaiters<'p>>,
    /// The most dependencies each input's waiters have held since they were last made
    /// smaller ([`drained`]).
    most_waiters: HashMap<String, usize>,
    dirty: HashSet<&'p str>,
}

impl<'p> KeyPrep<'p> {
    pub(super) fn new(
        dag: &Dag,
        phases: &[Phase],
        over: &barca_engine::batch::BatchOverride,
        parallelism: usize,
        whole_domain: impl Fn(&str) -> bool,
    ) -> Self {
        use barca_engine::batch::effective;
        let mut eligible_nodes = HashSet::new();
        for step in phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
        {
            if (!step.partition_keys.is_empty() || !step.pending_partitions.is_empty())
                && dag.get_node(step.step_id.base_id()).is_some()
            {
                eligible_nodes.insert(step.step_id.base_id().to_owned());
            }
        }
        let mut candidates = HashSet::new();
        for down in dag.order_for(eligible_nodes.iter().map(String::as_str)) {
            if whole_domain(down)
                || dag.upstream(down).into_iter().any(|up| {
                    barca_compile::planner::reads_settled_key(dag, up, down)
                        && (barca_model::dag::folds_output(dag, up)
                            || candidates.contains(up)
                            || !barca_compile::planner::reads_in_step(dag, up, down))
                })
            {
                candidates.insert(down.to_owned());
            }
        }
        let mut watched = HashSet::new();
        let mut values = HashSet::new();
        for down in &candidates {
            for up in dag.upstream(down) {
                if barca_compile::planner::reads_settled_key(dag, up, down) {
                    watched.insert(up.to_owned());
                    if barca_model::dag::folds_output(dag, up) {
                        values.insert(up.to_owned());
                    }
                }
            }
        }
        let call_layouts = candidates
            .iter()
            .filter_map(|base| {
                let node = dag.get_node(base)?;
                effective(node, over)
                    .filter(|g| !matches!(g, Grouping::One | Grouping::Size(0 | 1)))
                    .map(|layout| (base.clone(), layout))
            })
            .collect();
        Self {
            candidates,
            call_layouts,
            count_domains: HashMap::new(),
            parallelism: parallelism.max(1),
            watched: Arc::new(watched),
            values,
            nodes: HashMap::new(),
            waiters: HashMap::new(),
            most_waiters: HashMap::new(),
            dirty: HashSet::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// The nodes with keys still registered, in name order.
    pub(super) fn unprepared(&self) -> Vec<&'p str> {
        let mut nodes: Vec<&'p str> = self.nodes.keys().copied().collect();
        nodes.sort_unstable();
        nodes
    }

    pub(super) fn contains(&self, node: &str) -> bool {
        self.candidates.contains(node)
    }
    pub(super) fn watched(&self) -> Arc<HashSet<String>> {
        self.watched.clone()
    }
    pub(super) fn values(&self) -> impl Iterator<Item = String> + '_ {
        self.values.iter().cloned()
    }

    pub(super) fn has_calls(&self, base: &str) -> bool {
        self.call_layouts
            .get(base)
            .is_some_and(|layout| !matches!(layout, Grouping::By { .. }))
    }

    /// Reserve stable call numbers at domain discovery. Member IDs arrive with their fragment.
    pub(super) fn reserve_count_calls(
        &mut self,
        base: &str,
        phase: &Phase,
        next_call: &mut u64,
        coord: &mut barca_engine::coordinator::Coordinator,
    ) {
        let Some(Grouping::Size(size)) = self.call_layouts.get(base) else {
            return;
        };
        let count = phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|s| s.partition_keys.len())
            .sum::<usize>();
        let group = coord.begin_deferred_calls(*size, *next_call + 1, count);
        *next_call += count.div_ceil(*size) as u64;
        self.count_domains.insert(base.to_owned(), group);
    }

    fn preparation_groups(&self, base: &str, phase: &Phase) -> PreparationGroups {
        let Some(layout) = self.call_layouts.get(base) else {
            return PreparationGroups::default();
        };
        if matches!(layout, Grouping::Size(_)) {
            return PreparationGroups::default();
        }
        let keys = ordered_keys(phase);
        let uncut = match layout {
            Grouping::Groups { groups, .. } => Grouping::Groups {
                groups: groups.clone(),
                strict: false,
            },
            _ => Grouping::All,
        };
        let members = barca_engine::batch::group_keys(&keys, &uncut, None)
            .expect("static preparation groups")
            .into_iter()
            .map(|group| group.into_iter().map(|index| keys[index].clone()).collect())
            .collect();
        PreparationGroups::new(members)
    }

    pub(super) fn insert(
        &mut self,
        base: &'p str,
        planned: usize,
        phase: Phase,
        dag: &Dag,
        ready: impl Fn(&Dependency) -> bool,
    ) {
        assert!(!self.nodes.contains_key(base));
        // Whole readiness proves every key, including aligned inputs that have finished.
        // Incomplete aligned inputs still use the dependency index below.
        let settled = self
            .call_layouts
            .get(base)
            .is_none_or(|layout| matches!(layout, Grouping::Size(_)))
            && phase
                .streams
                .iter()
                .flat_map(|stream| &stream.steps)
                .all(|step| {
                    step.inputs.values().all(|up| {
                        ready(&Dependency {
                            kind: Need::Whole,
                            node: up.clone(),
                            display: up.clone(),
                        })
                    })
                });
        let validation = match self.call_layouts.get(base) {
            Some(Grouping::Groups {
                groups,
                strict: true,
            }) => {
                let covered: HashSet<&str> = groups.iter().flatten().map(String::as_str).collect();
                phase
                    .streams
                    .iter()
                    .flat_map(|s| &s.steps)
                    .flat_map(|s| &s.partition_keys)
                    .map(|key| key.suffix())
                    .filter(|key| !covered.contains(key.as_str()))
                    .collect()
            }
            _ => HashSet::new(),
        };
        let groups = self.preparation_groups(base, &phase);
        let prefix = if !settled && matches!(self.call_layouts.get(base), Some(Grouping::Size(_))) {
            ordered_keys(&phase)
        } else {
            Vec::new()
        };
        let mut pending = Pending {
            base,
            planned,
            phase,
            keys: HashMap::new(),
            most_keys: 0,
            settled: None,
            ready: BTreeSet::new(),
            held_ready: HashSet::new(),
            validation,
            groups,
            needs_labels: matches!(self.call_layouts.get(base), Some(Grouping::By { .. })),
            prefix,
            cursor: 0,
            limit: match self.call_layouts.get(base) {
                Some(Grouping::Size(size)) => size.saturating_mul(self.parallelism),
                _ => self.parallelism.saturating_mul(2),
            },
            active: 0,
            active_keys: 0,
            key_limit: super::window::Limit::of(1)
                .steps
                .saturating_mul(super::window::LOADED)
                .max(match self.call_layouts.get(base) {
                    Some(Grouping::Size(size)) => {
                        size.saturating_mul(self.parallelism).saturating_mul(2)
                    }
                    _ => 0,
                }),
            unloaded: 0,
        };
        if settled {
            let count = pending
                .phase
                .streams
                .iter()
                .flat_map(|stream| &stream.steps)
                .map(|step| step.partition_keys.len())
                .sum();
            let mut locations = Vec::with_capacity(count);
            let count_order = matches!(self.call_layouts.get(base), Some(Grouping::Size(_)));
            for (stream_at, stream) in pending.phase.streams.iter_mut().enumerate() {
                for (step_at, step) in stream.steps.iter_mut().enumerate() {
                    for key in std::mem::take(&mut step.partition_keys) {
                        let ordinal = if count_order {
                            step.keyed
                                .order
                                .as_ref()
                                .and_then(|order| order.get(&key.suffix()))
                                .copied()
                                .unwrap_or(usize::MAX)
                        } else {
                            locations.len()
                        };
                        locations.push(KeyLocation {
                            stream: stream_at as u32,
                            step: step_at as u32,
                            ordinal,
                            waiting: 0,
                            key,
                        });
                    }
                }
            }
            if count_order && !locations.is_sorted_by_key(|location| location.ordinal) {
                locations.sort_by_key(|location| location.ordinal);
            }
            locations.reverse();
            pending.settled = Some(locations);
            if pending.has_ready() {
                self.dirty.insert(base);
            }
            self.nodes.insert(base, pending);
            return;
        }
        let mut initially_ready = Vec::new();
        // How many inputs each key waits for, in the order the keys are located below.
        let mut waiting: Vec<u32> = Vec::new();
        for step in pending.phase.streams.iter().flat_map(|s| &s.steps) {
            let ups: HashSet<&str> = step.inputs.values().map(String::as_str).collect();
            for key in &step.partition_keys {
                let suffix = key.suffix();
                let mut count = 0u32;
                for up in &ups {
                    let aligned = barca_compile::planner::reads_settled_key(dag, up, base);
                    let dependency = Dependency {
                        node: (*up).to_owned(),
                        display: if aligned {
                            key.display_id(up)
                        } else {
                            (*up).to_owned()
                        },
                        kind: if !aligned {
                            Need::Whole
                        } else if self.values.contains(*up) {
                            Need::Value
                        } else {
                            Need::Held
                        },
                    };
                    if ready(&dependency) {
                        continue;
                    }
                    self.waiters
                        .entry((*up).to_owned())
                        .or_default()
                        .entry(dependency)
                        // One waiter is the rule: not the four a first push makes room for.
                        .or_insert_with(|| Vec::with_capacity(1))
                        .push((base, suffix.clone()));
                    count += 1;
                }
                if count == 0 {
                    initially_ready.push(suffix);
                }
                waiting.push(count);
            }
        }
        let mut ordinal = 0;
        for (stream_at, stream) in pending.phase.streams.iter_mut().enumerate() {
            for (step_at, step) in stream.steps.iter_mut().enumerate() {
                for key in std::mem::take(&mut step.partition_keys) {
                    pending.keys.insert(
                        key.suffix(),
                        KeyLocation {
                            stream: stream_at as u32,
                            step: step_at as u32,
                            ordinal,
                            waiting: waiting[ordinal],
                            key,
                        },
                    );
                    ordinal += 1;
                }
            }
        }
        for key in initially_ready {
            if pending.release(key) {
                self.dirty.insert(base);
            }
        }
        self.nodes.insert(base, pending);
    }

    fn resolve(&mut self, dependency: &Dependency) {
        let Some(input) = self.waiters.get_mut(&dependency.node) else {
            return;
        };
        let before = input.len();
        let waiting = input.remove(dependency);
        if input.is_empty() {
            self.waiters.remove(&dependency.node);
            self.most_waiters.remove(&dependency.node);
        } else {
            if !self.most_waiters.contains_key(&dependency.node) {
                self.most_waiters.insert(dependency.node.clone(), 0);
            }
            let most = self
                .most_waiters
                .get_mut(&dependency.node)
                .expect("just inserted");
            *most = (*most).max(before);
            if drained(input.len(), *most) {
                input.shrink_to_fit();
                *most = input.len();
            }
        }
        if let Some(keys) = waiting {
            self.release_waiters(keys);
        }
    }

    fn release_waiters(&mut self, keys: Vec<(&'p str, String)>) {
        for (node, key) in keys {
            let pending = self.nodes.get_mut(node).expect("registered waiter");
            let count = &mut pending.keys.get_mut(&key).expect("registered key").waiting;
            *count -= 1;
            if *count == 0 && pending.release(key) {
                self.dirty.insert(node);
            }
        }
    }

    pub(super) fn loaded(&mut self, node: &str, display: &str) {
        self.resolve(&Dependency {
            kind: Need::Held,
            node: node.into(),
            display: display.into(),
        });
    }
    pub(super) fn value(&mut self, node: &str, display: &str) {
        self.loaded(node, display);
        self.resolve(&Dependency {
            kind: Need::Value,
            node: node.into(),
            display: display.into(),
        });
    }
    pub(super) fn refresh(&mut self, node: &str, ready: impl Fn(&Dependency) -> bool) {
        if let Some((base, mut input)) = self.waiters.remove_entry(node) {
            for (_, keys) in input.extract_if(|dep, _| ready(dep)) {
                self.release_waiters(keys);
            }
            if !input.is_empty() {
                self.waiters.insert(base, input);
            }
        }
    }
    pub(super) fn finished(&mut self, node: &str) {
        self.most_waiters.remove(node);
        if let Some(input) = self.waiters.remove(node) {
            for keys in input.into_values() {
                self.release_waiters(keys);
            }
        }
    }

    pub(super) fn take_ready(&mut self) -> Vec<Fragment<'p>> {
        let mut out = Vec::new();
        for base in std::mem::take(&mut self.dirty) {
            let pending = self.nodes.get_mut(base).expect("dirty registered node");
            if !pending.has_ready()
                || pending.active >= pending.limit
                || pending.active_keys >= pending.key_limit
            {
                continue;
            }
            let prefix_start = pending.cursor;
            let ready = pending.take_ready();
            if ready.is_empty() {
                continue;
            }
            let count_members = self.count_domains.get(base).map(|&group| {
                let members = if pending.settled.is_some() {
                    ready
                        .iter()
                        .map(|location| location.key.display_id(base))
                        .collect()
                } else {
                    pending.prefix[prefix_start..pending.cursor]
                        .iter()
                        .map(|suffix| format!("{base}[{suffix}]"))
                        .collect()
                };
                (group, members)
            });
            let mut phase = Phase {
                reason: pending.phase.reason.clone(),
                streams: Vec::new(),
            };
            let mut keys = Vec::new();
            let mut groups = std::collections::BTreeMap::<
                (usize, usize),
                Vec<(usize, barca_model::PartitionKey)>,
            >::new();
            for KeyLocation {
                stream,
                step,
                ordinal,
                key,
                ..
            } in ready
            {
                groups
                    .entry((stream as usize, step as usize))
                    .or_default()
                    .push((ordinal, key));
            }
            for ((stream_at, step_at), mut chosen) in groups {
                chosen.sort_by_key(|(ordinal, _)| *ordinal);
                let template_stream = &pending.phase.streams[stream_at];
                let selected = chosen
                    .into_iter()
                    .map(|(_, key)| {
                        keys.push(key.display_id(base));
                        key
                    })
                    .collect();
                let step = template_stream.steps[step_at].with_keys(selected);
                if phase
                    .streams
                    .last()
                    .is_none_or(|stream| stream.stream_id != template_stream.stream_id)
                {
                    phase.streams.push(WorkerStream {
                        stream_id: template_stream.stream_id.clone(),
                        steps: Vec::new(),
                    });
                }
                phase.streams.last_mut().unwrap().steps.push(step);
            }
            pending.active += 1;
            pending.active_keys += keys.len();
            pending.unloaded += 1;
            if pending.has_ready()
                && pending.active < pending.limit
                && pending.active_keys < pending.key_limit
            {
                self.dirty.insert(base);
            }
            out.push(Fragment {
                base: pending.base,
                planned: pending.planned,
                phase,
                keys,
                count_members,
                strict_validation: !pending.validation.is_empty(),
                closed_groups: pending.groups.take_fixed_groups(base, pending.needs_labels),
            });
        }
        out.sort_by_key(|fragment| (fragment.planned, fragment.base));
        out
    }

    /// An ungrouped strict key was prepared without a usage error, so it was cached or
    /// blocked. Covered keys can prepare once every such decision is known.
    pub(super) fn prepared(&mut self, base: &str, displays: &[String]) {
        let pending = self.nodes.get_mut(base).expect("prepared fragment");
        if pending.validation.is_empty() {
            return;
        }
        let prefix = format!("{base}[");
        for display in displays {
            let suffix = display.strip_prefix(&prefix).expect("fragment member");
            pending
                .validation
                .remove(suffix.strip_suffix(']').expect("key display"));
        }
        if pending.validation.is_empty() {
            for key in std::mem::take(&mut pending.held_ready) {
                if pending
                    .groups
                    .release(key, &mut pending.ready, &pending.keys)
                {
                    self.dirty.insert(pending.base);
                }
            }
        }
    }

    /// Every key of this fragment is held or cached. Whole-node readers may proceed once
    /// no key remains unprepared and every emitted fragment has reached this point.
    pub(super) fn fragment_loaded(&mut self, base: &str) -> bool {
        let node = self.nodes.get_mut(base).expect("active fragment");
        assert!(node.unloaded > 0);
        node.unloaded -= 1;
        !node.has_keys() && node.unloaded == 0
    }

    /// A prepared fragment has finished all of its work, including cached/blocked keys.
    pub(super) fn complete(&mut self, base: &str, keys: usize) -> bool {
        let node = self.nodes.get_mut(base).expect("active fragment");
        node.active -= 1;
        node.active_keys -= keys;
        let done = node.active == 0 && node.unloaded == 0 && !node.has_keys();
        if done {
            self.nodes.remove(base);
        } else if node.has_ready() {
            self.dirty.insert(node.base);
        }
        done
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const SOURCE: &str = r#"
from barca import asset, sensor, partitions
KEYS = ["a", "b", "c"]
@sensor(partitions={"k": partitions(KEYS)})
def first(k: str) -> str:
    return k
@sensor(partitions={"k": partitions(KEYS)})
def second(k: str) -> str:
    return k
@asset(cutoff=True, partitions={"k": partitions(KEYS)}, inputs={"a": first, "b": second})
def reader(k: str, a: str, b: str) -> str:
    return a + b
@asset(partitions={"k": partitions(KEYS)}, inputs={"value": reader})
def tail(k: str, value: str) -> str:
    return value
"#;
    fn fixture() -> (Dag, Vec<Phase>) {
        fixture_with(SOURCE)
    }
    fn fixture_with(source: &str) -> (Dag, Vec<Phase>) {
        let mut nodes = barca_python::parse::extract_nodes(
            &source.replace("partitions(KEYS)", "partitions([\"a\", \"b\", \"c\"] )"),
            "t.py",
        )
        .unwrap();
        // A synthetic same-phase plan exercises window readiness independently of parsing.
        for node in &mut nodes {
            node.cutoff = false;
        }
        let dag = barca_python::link::build(&nodes).unwrap();
        let plan = barca_compile::planner::plan_from_dag(
            &dag,
            &barca_compile::planner::ResourceConfig {
                pool_size: 1,
                concurrency_groups: HashMap::new(),
            },
        );
        (dag, plan.phases)
    }
    fn batched_fixture(batch: &str) -> (Dag, Vec<Phase>) {
        let source = SOURCE
            .replace(
                "asset, sensor, partitions",
                "asset, sensor, partitions, batches",
            )
            .replace(
                "inputs={\"a\": first, \"b\": second})",
                &format!("inputs={{\"a\": first, \"b\": second}}, batch={batch})"),
            )
            .replace(
                "def reader(k: str, a: str, b: str) -> str:",
                "def reader(k: list[str], a: dict[str, str], b: dict[str, str]) -> dict:",
            )
            .replace("return a + b", "return {key: a[key] + b[key] for key in k}");
        fixture_with(&source)
    }
    fn phase(phases: &[Phase], base: &str) -> Phase {
        Phase {
            reason: barca_compile::planner::PhaseReason::Initial,
            streams: vec![WorkerStream {
                stream_id: "selected".into(),
                steps: phases
                    .iter()
                    .flat_map(|p| &p.streams)
                    .flat_map(|s| &s.steps)
                    .filter(|step| step.step_id.base_id() == base)
                    .cloned()
                    .collect(),
            }],
        }
    }
    #[test]
    fn settled_ordinary_domains_do_not_build_per_key_readiness_indexes() {
        for batch in [None, Some("3")] {
            let (dag, phases) = match batch {
                Some(batch) => batched_fixture(batch),
                None => fixture(),
            };
            let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 2, |_| true);
            keyed.insert(
                "t.py:reader",
                1,
                phase(&phases, "t.py:reader"),
                &dag,
                |_| true,
            );
            let pending = &keyed.nodes["t.py:reader"];
            assert!(pending.keys.is_empty(), "indexed already-settled keys");
            assert!(pending.ready.is_empty());
            assert!(pending.prefix.is_empty());
            assert!(keyed.waiters.is_empty());
            assert_eq!(keyed.take_ready()[0].keys.len(), 3);
            assert!(keyed.fragment_loaded("t.py:reader"));
            assert!(keyed.complete("t.py:reader", 3));
        }
    }

    #[test]
    fn settled_count_cursor_retains_declared_order_across_worker_chunks() {
        let (dag, phases) = batched_fixture("2");
        let mut selected = phase(&phases, "t.py:reader");
        let template = selected.streams[0].steps[0].clone();
        let order = Arc::new(HashMap::from([
            ("k=a".into(), 0),
            ("k=b".into(), 1),
            ("k=c".into(), 2),
        ]));
        selected.streams[0].steps = vec![
            template.with_keys(vec![
                barca_model::PartitionKey::single("k", "a"),
                barca_model::PartitionKey::single("k", "c"),
            ]),
            template.with_keys(vec![barca_model::PartitionKey::single("k", "b")]),
        ];
        for step in &mut selected.streams[0].steps {
            step.keyed.order = Some(order.clone());
        }
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 2, |_| true);
        let mut coord = barca_engine::coordinator::Coordinator::new();
        let mut next_call = 7;
        keyed.reserve_count_calls("t.py:reader", &selected, &mut next_call, &mut coord);
        assert_eq!(next_call, 9);
        keyed.insert("t.py:reader", 1, selected, &dag, |_| true);
        let mut fragments = keyed.take_ready();
        let (group, members) = fragments.remove(0).count_members.unwrap();
        assert_eq!(
            members,
            ["t.py:reader[k=a]", "t.py:reader[k=b]", "t.py:reader[k=c]"]
        );
        coord.append_deferred_members(group, members);
    }

    #[test]
    fn ordinary_partition_domains_use_preparation_windows_too() {
        let source = SOURCE.replace("@sensor(", "@asset(cutoff=True, ");
        let (dag, phases) = fixture_with(&source);
        let keyed = KeyPrep::new(&dag, &phases, &Default::default(), 2, |_| true);
        for base in ["t.py:first", "t.py:second", "t.py:reader", "t.py:tail"] {
            assert!(keyed.contains(base), "whole-domain preparation for {base}");
        }
        let sparse = KeyPrep::new(&dag, &phases, &Default::default(), 2, |_| false);
        for base in ["t.py:first", "t.py:second", "t.py:reader", "t.py:tail"] {
            assert!(
                !sparse.contains(base),
                "expanded a known sparse/fresh domain {base}"
            );
        }
    }

    #[test]
    fn a_ready_domain_is_prepared_in_bounded_fragments_without_losing_keys() {
        for batch in [None, Some("3")] {
            let (dag, phases) = match batch {
                Some(batch) => batched_fixture(batch),
                None => fixture(),
            };
            let mut selected = phase(&phases, "t.py:reader");
            let count = super::super::window::STEPS + 3;
            // Distinct values of the fixture's single partition dimension.
            let keys = (0..count)
                .map(|i| barca_model::PartitionKey::single("k", format!("{i:05}")))
                .collect();
            selected.streams[0].steps[0] = selected.streams[0].steps[0].with_keys(keys);
            let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 1, |_| true);
            keyed.insert("t.py:reader", 1, selected, &dag, |_| true);
            let first = keyed.take_ready();
            assert_eq!(first.len(), 1);
            assert_eq!(first[0].keys.len(), super::super::window::STEPS);
            assert_eq!(first[0].keys.first().unwrap(), "t.py:reader[k=00000]");
            assert_eq!(first[0].keys.last().unwrap(), "t.py:reader[k=09999]");
            assert!(!keyed.fragment_loaded("t.py:reader"));
            // A count cut can straddle the boundary: admit its remaining members
            // before waiting for the first fragment to complete.
            let second = keyed.take_ready();
            assert_eq!(second.len(), 1);
            assert_eq!(second[0].keys.len(), 3);
            assert!(!keyed.complete("t.py:reader", first[0].keys.len()));
            let unique = first[0]
                .keys
                .iter()
                .chain(&second[0].keys)
                .collect::<HashSet<_>>();
            assert_eq!(unique.len(), count);
            assert!(keyed.fragment_loaded("t.py:reader"));
            assert!(keyed.complete("t.py:reader", second[0].keys.len()));
            assert!(keyed.is_empty());
        }
    }

    #[test]
    fn count_fragments_bound_open_keys_as_well_as_fragment_count() {
        let (dag, phases) = batched_fixture("3");
        let mut selected = phase(&phases, "t.py:reader");
        let window = super::super::window::STEPS;
        selected.streams[0].steps[0] = selected.streams[0].steps[0].with_keys(
            (0..window * 2 + 3)
                .map(|i| barca_model::PartitionKey::single("k", format!("{i:05}")))
                .collect(),
        );
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 4, |_| true);
        keyed.insert("t.py:reader", 1, selected, &dag, |_| true);
        for _ in 0..2 {
            assert_eq!(keyed.take_ready()[0].keys.len(), window);
            assert!(!keyed.fragment_loaded("t.py:reader"));
        }
        assert!(
            keyed.take_ready().is_empty(),
            "count grouping bypassed the open-key budget"
        );
        assert!(!keyed.complete("t.py:reader", window));
        assert_eq!(keyed.take_ready()[0].keys.len(), 3);
        assert!(keyed.fragment_loaded("t.py:reader"));
        assert!(!keyed.complete("t.py:reader", window));
        assert!(keyed.complete("t.py:reader", 3));
    }

    #[test]
    fn refreshing_an_input_only_checks_unresolved_dependencies() {
        let (dag, phases) = fixture();
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 1, |_| true);
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| false,
        );
        keyed.value("t.py:first", "t.py:first[k=a]");
        keyed.refresh("t.py:first", |dep| {
            assert_ne!(dep.display, "t.py:first[k=a]");
            dep.display == "t.py:first[k=b]"
        });
        keyed.refresh("t.py:first", |dep| {
            assert_eq!(dep.display, "t.py:first[k=c]");
            true
        });
        assert!(!keyed.waiters.contains_key("t.py:first"));
        keyed.finished("t.py:second");
        assert!(keyed.waiters.is_empty());
        assert_eq!(keyed.take_ready()[0].keys.len(), 3);
    }

    #[test]
    fn per_key_preparation_limits_open_fragments_until_one_completes() {
        let (dag, phases) = fixture();
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 1, |_| true);
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| false,
        );
        for key in ["a", "b"] {
            keyed.value("t.py:first", &format!("t.py:first[k={key}]"));
            keyed.value("t.py:second", &format!("t.py:second[k={key}]"));
            assert_eq!(keyed.take_ready().len(), 1);
            assert!(!keyed.fragment_loaded("t.py:reader"));
        }
        keyed.value("t.py:first", "t.py:first[k=c]");
        keyed.value("t.py:second", "t.py:second[k=c]");
        assert!(
            keyed.take_ready().is_empty(),
            "open fragments exceeded admission capacity"
        );
        assert!(!keyed.complete("t.py:reader", 1));
        assert_eq!(keyed.take_ready()[0].keys, ["t.py:reader[k=c]"]);
    }

    #[test]
    fn a_waiting_key_is_held_once_with_its_count_and_a_list_of_one_waiter() {
        // #655: a key that waits for its inputs was in two maps (its place, and how many
        // inputs it waits for), each with its own copy of the key, and each input it waits
        // for held a list with room for four waiters where it has one.
        assert!(
            std::mem::size_of::<KeyLocation>() <= 40,
            "a key's place grew to {} bytes",
            std::mem::size_of::<KeyLocation>()
        );
        let (dag, phases) = fixture();
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 1, |_| true);
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| false,
        );
        let pending = &keyed.nodes["t.py:reader"];
        assert_eq!(pending.keys.len(), 3);
        // Each key waits for the same key of its two inputs.
        assert!(pending.keys.values().all(|location| location.waiting == 2));
        let lists: Vec<&Vec<(&str, String)>> =
            keyed.waiters.values().flat_map(|w| w.values()).collect();
        assert_eq!(lists.len(), 6);
        assert!(
            lists
                .iter()
                .all(|list| list.len() == 1 && list.capacity() == 1)
        );
        // One input of a key is not enough; both are.
        keyed.value("t.py:first", "t.py:first[k=a]");
        assert_eq!(keyed.nodes["t.py:reader"].keys["k=a"].waiting, 1);
        assert!(keyed.take_ready().is_empty());
        keyed.value("t.py:second", "t.py:second[k=a]");
        assert_eq!(keyed.take_ready()[0].keys, ["t.py:reader[k=a]"]);
        // A key that is taken leaves the index with its count.
        assert_eq!(keyed.nodes["t.py:reader"].keys.len(), 2);
    }

    /// The fixture over `n` keys, `k0` to `k{n-1}`.
    fn wide_fixture(n: usize) -> (Dag, Vec<Phase>) {
        let keys: Vec<String> = (0..n).map(|k| format!("\"k{k}\"")).collect();
        fixture_with(&SOURCE.replace(
            "partitions(KEYS)",
            &format!("partitions([{}])", keys.join(", ")),
        ))
    }

    #[test]
    fn a_nodes_tables_shrink_as_its_keys_are_taken() {
        // #655: the tables of a node were kept at the size of its whole domain until its
        // last key was taken. 50,000 keys, taken 10,000 at a time (`window::STEPS`).
        let n = 50_000;
        let (dag, phases) = wide_fixture(n);
        // Whole inputs: one sequence of places.
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 2, |_| true);
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| true,
        );
        let room = |keyed: &KeyPrep<'_>| {
            keyed.nodes["t.py:reader"]
                .settled
                .as_ref()
                .unwrap()
                .capacity()
        };
        assert!(room(&keyed) >= n);
        let mut taken = Vec::new();
        for left in [40_000, 30_000, 20_000, 10_000] {
            let fragment = keyed.take_ready().pop().expect("a fragment");
            assert_eq!(fragment.keys.len(), 10_000);
            assert!(!keyed.fragment_loaded("t.py:reader"));
            assert!(!keyed.complete("t.py:reader", 10_000));
            taken.extend(fragment.keys);
            let pending = &keyed.nodes["t.py:reader"];
            assert_eq!(pending.settled.as_ref().unwrap().len(), left);
        }
        assert!(
            room(&keyed) <= 10_000,
            "{} places for 10,000 keys",
            room(&keyed)
        );
        taken.extend(keyed.take_ready().pop().expect("the last fragment").keys);
        // Every key once, in the order of the plan.
        let expected: Vec<String> = (0..n).map(|k| format!("t.py:reader[k=k{k}]")).collect();
        assert_eq!(taken, expected);

        // Inputs that settle key by key: an index of places and one of waiters.
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 2, |_| true);
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| false,
        );
        let places = keyed.nodes["t.py:reader"].keys.capacity();
        let waiters = keyed.waiters["t.py:first"].capacity();
        assert!(places >= n && waiters >= n);
        let mut taken = Vec::new();
        for k in 0..40_000 {
            keyed.value("t.py:first", &format!("t.py:first[k=k{k}]"));
            keyed.value("t.py:second", &format!("t.py:second[k=k{k}]"));
            if (k + 1) % 10_000 == 0 {
                let fragment = keyed.take_ready().pop().expect("a fragment");
                assert_eq!(fragment.keys.len(), 10_000);
                keyed.fragment_loaded("t.py:reader");
                keyed.complete("t.py:reader", 10_000);
                taken.extend(fragment.keys);
            }
        }
        let pending = &keyed.nodes["t.py:reader"];
        assert_eq!(pending.keys.len(), 10_000);
        assert!(
            pending.keys.capacity() <= places / 2,
            "{} places for 10,000 keys, of {places}",
            pending.keys.capacity()
        );
        for input in ["t.py:first", "t.py:second"] {
            assert_eq!(keyed.waiters[input].len(), 10_000);
            assert!(
                keyed.waiters[input].capacity() <= waiters / 2,
                "{} waiter lists for 10,000 keys, of {waiters}",
                keyed.waiters[input].capacity()
            );
        }
        // The keys left are still found, and released as before.
        for k in 40_000..n {
            keyed.value("t.py:first", &format!("t.py:first[k=k{k}]"));
            keyed.value("t.py:second", &format!("t.py:second[k=k{k}]"));
        }
        taken.extend(keyed.take_ready().pop().expect("the last fragment").keys);
        taken.sort();
        let mut expected = expected;
        expected.sort();
        assert_eq!(taken, expected);
        assert!(keyed.waiters.is_empty());
    }

    #[test]
    fn count_preparation_waits_for_the_known_prefix_instead_of_loading_later_keys() {
        let (dag, phases) = batched_fixture("2");
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 4, |_| true);
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| false,
        );
        for key in ["b", "c"] {
            keyed.value("t.py:first", &format!("t.py:first[k={key}]"));
            keyed.value("t.py:second", &format!("t.py:second[k={key}]"));
            assert!(
                keyed.take_ready().is_empty(),
                "a later key bypassed the unknown count prefix"
            );
        }
        keyed.value("t.py:first", "t.py:first[k=a]");
        keyed.value("t.py:second", "t.py:second[k=a]");
        assert_eq!(
            keyed.take_ready()[0].keys,
            ["t.py:reader[k=a]", "t.py:reader[k=b]", "t.py:reader[k=c]"]
        );
    }

    #[test]
    fn a_fixed_call_waits_for_its_members_without_accumulating_fragments() {
        let (dag, phases) = batched_fixture("\"all\"");
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 4, |_| true);
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| false,
        );
        for key in ["a", "b"] {
            keyed.value("t.py:first", &format!("t.py:first[k={key}]"));
            keyed.value("t.py:second", &format!("t.py:second[k={key}]"));
            assert!(
                keyed.take_ready().is_empty(),
                "an incomplete fixed call created an in-flight fragment"
            );
        }
        keyed.value("t.py:first", "t.py:first[k=c]");
        keyed.value("t.py:second", "t.py:second[k=c]");
        let ready = keyed.take_ready();
        assert_eq!(ready.len(), 1);
        assert_eq!(
            ready[0].keys,
            ["t.py:reader[k=a]", "t.py:reader[k=b]", "t.py:reader[k=c]"]
        );
    }

    #[test]
    fn strict_covered_keys_wait_for_ungrouped_cache_validation() {
        let (dag, phases) = batched_fixture("batches([[\"a\", \"b\"]], strict=True)");
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 4, |_| true);
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| true,
        );
        let validation = keyed.take_ready();
        assert_eq!(validation.len(), 1);
        assert!(validation[0].strict_validation);
        assert_eq!(validation[0].keys, ["t.py:reader[k=c]"]);
        keyed.prepared("t.py:reader", &validation[0].keys);
        assert!(!keyed.fragment_loaded("t.py:reader"));
        assert!(!keyed.complete("t.py:reader", 1));
        let covered = keyed.take_ready();
        assert_eq!(covered.len(), 1);
        assert!(!covered[0].strict_validation);
        assert_eq!(covered[0].keys, ["t.py:reader[k=a]", "t.py:reader[k=b]"]);
        assert!(keyed.fragment_loaded("t.py:reader"));
        assert!(keyed.complete("t.py:reader", 2));
    }

    #[test]
    fn a_key_waits_for_each_own_value_and_node_completion_waits_for_all_fragments() {
        let (dag, phases) = fixture();
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 4, |_| true);
        assert!(keyed.contains("t.py:reader"));
        assert!(keyed.contains("t.py:tail"));
        keyed.insert(
            "t.py:reader",
            1,
            phase(&phases, "t.py:reader"),
            &dag,
            |_| false,
        );
        keyed.value("t.py:first", "t.py:first[k=a]");
        keyed.value("t.py:second", "t.py:second[k=b]");
        assert!(keyed.take_ready().is_empty());
        keyed.value("t.py:second", "t.py:second[k=a]");
        let first = keyed.take_ready();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].keys, vec!["t.py:reader[k=a]"]);
        assert!(!keyed.fragment_loaded("t.py:reader"));
        assert!(!keyed.complete("t.py:reader", 1));
        // A failed/missing key becomes decidable after the producer finishes, so the
        // normal blocked-key/fallback preparation handles it rather than inventing a value.
        keyed.finished("t.py:first");
        let second = keyed.take_ready();
        assert_eq!(second[0].keys, vec!["t.py:reader[k=b]"]);
        keyed.finished("t.py:second");
        let third = keyed.take_ready();
        assert_eq!(third[0].keys, vec!["t.py:reader[k=c]"]);
        assert!(!keyed.fragment_loaded("t.py:reader"));
        assert!(keyed.fragment_loaded("t.py:reader"));
        assert!(!keyed.complete("t.py:reader", 1));
        assert!(keyed.complete("t.py:reader", 1));
        assert!(keyed.is_empty());
    }
    #[test]
    fn ordinary_descendants_wait_for_held_input_keys_without_waiting_for_the_node() {
        let (dag, phases) = fixture();
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default(), 4, |_| true);
        keyed.insert("t.py:tail", 1, phase(&phases, "t.py:tail"), &dag, |_| false);
        keyed.loaded("t.py:reader", "t.py:reader[k=b]");
        let ready = keyed.take_ready();
        assert_eq!(ready[0].keys, vec!["t.py:tail[k=b]"]);
        assert!(!keyed.fragment_loaded("t.py:tail"));
        assert!(!keyed.complete("t.py:tail", 1));
        keyed.finished("t.py:reader");
        let rest = keyed.take_ready();
        assert_eq!(rest[0].keys, vec!["t.py:tail[k=a]", "t.py:tail[k=c]"]);
        assert!(keyed.fragment_loaded("t.py:tail"));
        assert!(keyed.complete("t.py:tail", 2));
    }
}
