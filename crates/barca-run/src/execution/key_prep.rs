//! Cache preparation by key. A full domain is registered once; only keys whose folded
//! values (or ordinary input hashes and held items) are available are handed to `prepare`.
//! Dependency indexes visit each waiter once instead of rescanning every pending key.
use barca_compile::planner::{Phase, WorkerStream};
use barca_model::dag::Dag;
use std::collections::{HashMap, HashSet};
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

struct Pending<'p> {
    base: &'p str,
    planned: usize,
    phase: Phase,
    keys: HashMap<String, (usize, usize, usize, barca_model::PartitionKey)>,
    waiting: HashMap<String, usize>,
    ready: HashSet<String>,
    active: usize,
    unloaded: usize,
}

pub(super) struct Fragment<'p> {
    pub(super) base: &'p str,
    pub(super) planned: usize,
    pub(super) phase: Phase,
    pub(super) keys: Vec<String>,
}

pub(super) struct KeyPrep<'p> {
    candidates: HashSet<String>,
    count_cuts: HashMap<String, usize>,
    watched: Arc<HashSet<String>>,
    values: HashSet<String>,
    nodes: HashMap<&'p str, Pending<'p>>,
    waiters: HashMap<Dependency, Vec<(&'p str, String)>>,
    by_input: HashMap<String, Vec<Dependency>>,
    dirty: HashSet<&'p str>,
}

impl<'p> KeyPrep<'p> {
    pub(super) fn new(
        dag: &Dag,
        phases: &[Phase],
        over: &barca_engine::batch::BatchOverride,
    ) -> Self {
        use barca_engine::batch::{Grouping, effective};
        let mut eligible_nodes = HashSet::new();
        for step in phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
        {
            if (!step.partition_keys.is_empty() || !step.pending_partitions.is_empty())
                && dag.get_node(step.step_id.base_id()).is_some_and(|n| {
                    matches!(
                        effective(n, over),
                        None | Some(Grouping::One | Grouping::Size(_))
                    )
                })
            {
                eligible_nodes.insert(step.step_id.base_id().to_owned());
            }
        }
        let mut candidates = HashSet::new();
        for down in dag.order_for(eligible_nodes.iter().map(String::as_str)) {
            if dag.upstream(down).into_iter().any(|up| {
                barca_compile::planner::reads_settled_key(dag, up, down)
                    && (barca_model::dag::folds_output(dag, up)
                        || candidates.contains(up)
                        || !barca_compile::planner::reads_in_step(dag, up, down))
            }) {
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
        let count_cuts = candidates
            .iter()
            .filter_map(|base| {
                let node = dag.get_node(base)?;
                match effective(node, over) {
                    Some(Grouping::Size(size)) if size > 1 => Some((base.clone(), size)),
                    _ => None,
                }
            })
            .collect();
        Self {
            candidates,
            count_cuts,
            watched: Arc::new(watched),
            values,
            nodes: HashMap::new(),
            waiters: HashMap::new(),
            by_input: HashMap::new(),
            dirty: HashSet::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.nodes.is_empty()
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

    pub(super) fn count_cut(&self, base: &str) -> bool {
        self.count_cuts.contains_key(base)
    }

    /// Reserve the full selected domain once, before per-key cache pruning. The coordinator
    /// cuts the keys that actually run, in domain order, across later preparation loads.
    pub(super) fn counted_calls(
        &self,
        base: &str,
        phase: &Phase,
        next_call: &mut u64,
    ) -> Option<barca_engine::coordinator::DeferredCalls> {
        let size = *self.count_cuts.get(base)?;
        let mut members = phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .flat_map(|step| {
                step.partition_keys.iter().map(move |key| {
                    let position = step
                        .keyed
                        .order
                        .as_ref()
                        .and_then(|order| order.get(&key.suffix()))
                        .copied()
                        .unwrap_or(usize::MAX);
                    (position, key.display_id(base))
                })
            })
            .collect::<Vec<_>>();
        members.sort_by_key(|(position, _)| *position);
        let first_id = *next_call + 1;
        *next_call += members.len().div_ceil(size) as u64;
        Some(barca_engine::coordinator::DeferredCalls {
            size,
            first_id,
            members: members.into_iter().map(|(_, display)| display).collect(),
        })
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
        let mut pending = Pending {
            base,
            planned,
            phase,
            keys: HashMap::new(),
            waiting: HashMap::new(),
            ready: HashSet::new(),
            active: 0,
            unloaded: 0,
        };
        for step in pending.phase.streams.iter().flat_map(|s| &s.steps) {
            let ups: HashSet<&str> = step.inputs.values().map(String::as_str).collect();
            for key in &step.partition_keys {
                let suffix = key.suffix();
                let mut count = 0;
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
                    if !self.waiters.contains_key(&dependency) {
                        self.by_input
                            .entry((*up).to_owned())
                            .or_default()
                            .push(dependency.clone());
                    }
                    self.waiters
                        .entry(dependency)
                        .or_default()
                        .push((base, suffix.clone()));
                    count += 1;
                }
                if count == 0 {
                    pending.ready.insert(suffix.clone());
                    self.dirty.insert(base);
                }
                pending.waiting.insert(suffix, count);
            }
        }
        let mut ordinal = 0;
        for (stream_at, stream) in pending.phase.streams.iter_mut().enumerate() {
            for (step_at, step) in stream.steps.iter_mut().enumerate() {
                for key in std::mem::take(&mut step.partition_keys) {
                    pending
                        .keys
                        .insert(key.suffix(), (stream_at, step_at, ordinal, key));
                    ordinal += 1;
                }
            }
        }
        self.nodes.insert(base, pending);
    }

    fn resolve(&mut self, dependency: &Dependency) {
        for (node, key) in self.waiters.remove(dependency).unwrap_or_default() {
            let pending = self.nodes.get_mut(node).expect("registered waiter");
            let count = pending.waiting.get_mut(&key).expect("registered key");
            *count -= 1;
            if *count == 0 {
                pending.ready.insert(key);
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
        for dependency in self.by_input.get(node).cloned().unwrap_or_default() {
            if ready(&dependency) {
                self.resolve(&dependency);
            }
        }
    }
    pub(super) fn finished(&mut self, node: &str) {
        for dependency in self.by_input.remove(node).unwrap_or_default() {
            self.resolve(&dependency);
        }
    }

    pub(super) fn take_ready(&mut self) -> Vec<Fragment<'p>> {
        let mut out = Vec::new();
        for base in self.dirty.drain() {
            let pending = self.nodes.get_mut(base).expect("dirty registered node");
            if pending.ready.is_empty() {
                continue;
            }
            let ready = std::mem::take(&mut pending.ready);
            let mut phase = Phase {
                reason: pending.phase.reason.clone(),
                streams: Vec::new(),
            };
            let mut keys = Vec::new();
            let mut groups = std::collections::BTreeMap::<
                (usize, usize),
                Vec<(usize, barca_model::PartitionKey)>,
            >::new();
            for suffix in ready {
                let (stream, step, ordinal, key) =
                    pending.keys.remove(&suffix).expect("ready pending key");
                pending.waiting.remove(&suffix);
                groups
                    .entry((stream, step))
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
            pending.unloaded += 1;
            out.push(Fragment {
                base: pending.base,
                planned: pending.planned,
                phase,
                keys,
            });
        }
        out.sort_by_key(|fragment| (fragment.planned, fragment.base));
        out
    }

    /// Every key of this fragment is held or cached. Whole-node readers may proceed once
    /// no key remains unprepared and every emitted fragment has reached this point.
    pub(super) fn fragment_loaded(&mut self, base: &str) -> bool {
        let node = self.nodes.get_mut(base).expect("active fragment");
        assert!(node.unloaded > 0);
        node.unloaded -= 1;
        node.keys.is_empty() && node.unloaded == 0
    }

    /// A prepared fragment has finished all of its work, including cached/blocked keys.
    pub(super) fn complete(&mut self, base: &str) -> bool {
        let node = self.nodes.get_mut(base).expect("active fragment");
        node.active -= 1;
        let done = node.active == 0 && node.unloaded == 0 && node.keys.is_empty();
        if done {
            self.nodes.remove(base);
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
@asset(partitions={"k": partitions(KEYS)}, inputs={"a": first, "b": second})
def reader(k: str, a: str, b: str) -> str:
    return a + b
@asset(partitions={"k": partitions(KEYS)}, inputs={"value": reader})
def tail(k: str, value: str) -> str:
    return value
"#;
    fn fixture() -> (Dag, Vec<Phase>) {
        let nodes = barca_python::parse::extract_nodes(
            &SOURCE.replace("partitions(KEYS)", "partitions([\"a\", \"b\", \"c\"] )"),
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
        (dag, plan.phases)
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
    fn a_key_waits_for_each_own_value_and_node_completion_waits_for_all_fragments() {
        let (dag, phases) = fixture();
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default());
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
        assert!(!keyed.complete("t.py:reader"));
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
        assert!(!keyed.complete("t.py:reader"));
        assert!(keyed.complete("t.py:reader"));
        assert!(keyed.is_empty());
    }
    #[test]
    fn ordinary_descendants_wait_for_held_input_keys_without_waiting_for_the_node() {
        let (dag, phases) = fixture();
        let mut keyed = KeyPrep::new(&dag, &phases, &Default::default());
        keyed.insert("t.py:tail", 1, phase(&phases, "t.py:tail"), &dag, |_| false);
        keyed.loaded("t.py:reader", "t.py:reader[k=b]");
        let ready = keyed.take_ready();
        assert_eq!(ready[0].keys, vec!["t.py:tail[k=b]"]);
        assert!(!keyed.fragment_loaded("t.py:tail"));
        assert!(!keyed.complete("t.py:tail"));
        keyed.finished("t.py:reader");
        let rest = keyed.take_ready();
        assert_eq!(rest[0].keys, vec!["t.py:tail[k=a]", "t.py:tail[k=c]"]);
        assert!(keyed.fragment_loaded("t.py:tail"));
        assert!(keyed.complete("t.py:tail"));
    }
}
