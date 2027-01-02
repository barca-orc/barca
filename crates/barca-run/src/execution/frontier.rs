//! Which steps of the plan can be started (#1192).
//!
//! The plan is a list of phases, and a run used to finish one before it looked at the next. A
//! step now starts when the steps it reads are done, whatever else its phase or the phases
//! before it still have running. The plan's phases keep one meaning here: two steps of the
//! same phase that read each other can be handed to the coordinator together (it orders them,
//! key for key), and a whole-result reader in a later phase is prepared only once that
//! upstream is over, because preparing it reads the upstream's result (its keys for
//! `partitions_from`, every key for `collect()`, its output for a run hash, its failed keys for
//! a batched call).
//!
//! So a node is startable when each of its upstreams in the plan is finished, or is in its own
//! phase and startable with it, or is already loaded and read *in step*: an edge the
//! coordinator orders by itself, key for key (`planner::reads_in_step`), across which nothing of
//! the upstream's result is needed to prepare the reader. Such a reader is loaded beside its
//! running upstream and each of its keys waits for its own key of it, not for the whole.
//!
//! A node handed to the coordinator in windows (`window`, #655) announces its first load.
//! Indexed key preparation waits for each own held item or settled value; other readers
//! still require full coverage. The last load reconsiders that coverage. A reader whose
//! calls require a whole upstream (`InStep::Whole`) retains that stronger requirement.

use barca_compile::planner::Phase;
use barca_model::dag::Dag;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

/// Whether a reader can be loaded while an upstream it reads is still running.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum InStep {
    /// No: something of the upstream's result is needed to prepare the reader.
    No,
    /// Yes, once the coverage callback proves the inputs the reader needs are available.
    Yes,
    /// Only beside an upstream that was loaded whole, not in windows.
    Whole,
}

impl From<bool> for InStep {
    fn from(in_step: bool) -> Self {
        if in_step { InStep::Yes } else { InStep::No }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Stage {
    Waiting,
    /// Taken by a batch: being prepared, or waiting for an input to be computed again.
    Started,
    /// Its items are in the coordinator.
    Loaded,
    Finished,
}

struct Node<'p> {
    id: &'p str,
    phase: usize,
    /// Its position in the plan's dependency order.
    order: usize,
    /// The planned nodes it reads, each with whether it reads it in step, and those that
    /// read it.
    ups: Vec<(usize, InStep)>,
    downs: Vec<usize>,
    readers_left: usize,
    stage: Stage,
    /// Loaded in one piece, not in windows.
    whole: bool,
}

pub(super) struct Frontier<'p> {
    phases: &'p [Phase],
    nodes: Vec<Node<'p>>,
    index: HashMap<&'p str, usize>,
    /// The nodes of each phase, in dependency order.
    by_phase: Vec<Vec<usize>>,
    /// How many nodes of each phase have not been started.
    waiting: Vec<usize>,
    finished: Vec<&'p str>,
    consumed: Vec<&'p str>,
    /// Phases where a node may have become startable since they were last looked at.
    dirty: Vec<bool>,
}

impl<'p> Frontier<'p> {
    /// `in_step(up, down)`: whether `down` can be loaded while `up` is running.
    pub(super) fn new(
        dag: &Dag,
        phases: &'p [Phase],
        in_step: impl Fn(&str, &str) -> InStep,
    ) -> Self {
        let mut index: HashMap<&'p str, usize> = HashMap::new();
        let mut nodes: Vec<Node<'p>> = Vec::new();
        for (phase, planned) in phases.iter().enumerate() {
            for step in planned.streams.iter().flat_map(|s| &s.steps) {
                let id = step.step_id.base_id();
                // A partitioned step is split into chunks across streams: one node.
                if !index.contains_key(id) {
                    index.insert(id, nodes.len());
                    nodes.push(Node {
                        id,
                        phase,
                        order: usize::MAX,
                        ups: Vec::new(),
                        downs: Vec::new(),
                        readers_left: 0,
                        stage: Stage::Waiting,
                        whole: false,
                    });
                }
            }
        }
        for (order, id) in dag
            .order_for(nodes.iter().map(|n| n.id))
            .into_iter()
            .enumerate()
        {
            if let Some(&i) = index.get(id) {
                nodes[i].order = order;
            }
        }
        for i in 0..nodes.len() {
            let mut ups: Vec<usize> = dag
                .upstream(nodes[i].id)
                .into_iter()
                .filter_map(|up| index.get(up).copied())
                .filter(|&up| up != i)
                .collect();
            ups.sort_unstable();
            ups.dedup();
            for &up in &ups {
                nodes[up].downs.push(i);
                nodes[up].readers_left += 1;
            }
            nodes[i].ups = ups
                .into_iter()
                .map(|up| (up, in_step(nodes[up].id, nodes[i].id)))
                .collect();
        }
        let mut by_phase: Vec<Vec<usize>> = vec![Vec::new(); phases.len()];
        for (i, node) in nodes.iter().enumerate() {
            by_phase[node.phase].push(i);
        }
        for list in &mut by_phase {
            list.sort_by_key(|&i| (nodes[i].order, i));
        }
        let waiting = by_phase.iter().map(Vec::len).collect();
        Self {
            dirty: vec![true; phases.len()],
            phases,
            nodes,
            index,
            by_phase,
            waiting,
            finished: Vec::new(),
            consumed: Vec::new(),
        }
    }

    /// The nodes that can be started now, grouped by the phase they were planned in (those of
    /// one phase are prepared and loaded together), and marked started. `limit` is the last
    /// phase a run that is stopping still starts steps of.
    #[cfg(test)]
    pub(super) fn take_startable(&mut self, limit: Option<usize>) -> Vec<(usize, Vec<&'p str>)> {
        self.take_startable_with(limit, |_, _| true)
    }

    pub(super) fn take_startable_with(
        &mut self,
        limit: Option<usize>,
        loaded_keys: impl Fn(&str, &str) -> bool,
    ) -> Vec<(usize, Vec<&'p str>)> {
        let mut out = Vec::new();
        for phase in 0..self.by_phase.len() {
            if limit.is_some_and(|limit| phase > limit) {
                break;
            }
            if !self.dirty[phase] || self.waiting[phase] == 0 {
                continue;
            }
            self.dirty[phase] = false;
            let mut chosen: HashSet<usize> = HashSet::new();
            let mut ids = Vec::new();
            for &i in &self.by_phase[phase] {
                let node = &self.nodes[i];
                if node.stage != Stage::Waiting {
                    continue;
                }
                let startable = node.ups.iter().all(|&(at, in_step)| {
                    let up = &self.nodes[at];
                    up.stage == Stage::Finished
                        || (up.phase == phase
                            && chosen.contains(&at)
                            && loaded_keys(up.id, node.id))
                        || (up.stage == Stage::Loaded
                            && match in_step {
                                InStep::No => false,
                                InStep::Yes => true,
                                InStep::Whole => up.whole,
                            }
                            && loaded_keys(up.id, node.id))
                });
                if startable {
                    chosen.insert(i);
                    ids.push(node.id);
                }
            }
            if ids.is_empty() {
                continue;
            }
            for &i in &chosen {
                self.nodes[i].stage = Stage::Started;
            }
            self.waiting[phase] -= chosen.len();
            out.push((phase, ids));
        }
        out
    }

    /// The steps of `phase` for `nodes`: the planned phase itself when they are all of it.
    pub(super) fn steps(&self, phase: usize, nodes: &[&str]) -> Cow<'p, Phase> {
        let planned = &self.phases[phase];
        if nodes.len() == self.by_phase[phase].len() {
            return Cow::Borrowed(planned);
        }
        let wanted: HashSet<&str> = nodes.iter().copied().collect();
        let mut part = Phase {
            reason: planned.reason.clone(),
            streams: Vec::new(),
        };
        for stream in &planned.streams {
            let steps: Vec<_> = stream
                .steps
                .iter()
                .filter(|step| wanted.contains(step.step_id.base_id()))
                .cloned()
                .collect();
            if !steps.is_empty() {
                part.streams.push(barca_compile::planner::WorkerStream {
                    stream_id: stream.stream_id.clone(),
                    steps,
                });
            }
        }
        Cow::Owned(part)
    }

    /// Items of `id` are held or over. Keywise readers gate their own items; other readers
    /// require coverage. `whole` says the node was loaded in one piece, not in windows.
    /// Announcing another window reconsiders coverage even when the stage is already loaded.
    pub(super) fn loaded(&mut self, id: &str, whole: bool) {
        let Some(&i) = self.index.get(id) else {
            return;
        };
        if !matches!(self.nodes[i].stage, Stage::Started | Stage::Loaded) {
            return;
        }
        self.nodes[i].stage = Stage::Loaded;
        self.nodes[i].whole |= whole;
        for d in 0..self.nodes[i].downs.len() {
            let down = self.nodes[i].downs[d];
            self.dirty[self.nodes[down].phase] = true;
        }
    }

    /// `id` is over: it ran, failed, was served from cache or will not run. What reads it may
    /// be startable now.
    pub(super) fn finish(&mut self, id: &str) {
        let Some(&i) = self.index.get(id) else {
            return;
        };
        if self.nodes[i].stage == Stage::Finished {
            return;
        }
        if self.nodes[i].stage == Stage::Waiting {
            self.waiting[self.nodes[i].phase] -= 1;
        }
        self.nodes[i].stage = Stage::Finished;
        self.finished.push(self.nodes[i].id);
        if self.nodes[i].readers_left == 0 && !self.nodes[i].downs.is_empty() {
            self.consumed.push(self.nodes[i].id);
        }
        for at in 0..self.nodes[i].ups.len() {
            let up = self.nodes[i].ups[at].0;
            let producer = &mut self.nodes[up];
            producer.readers_left -= 1;
            if producer.readers_left == 0 && producer.stage == Stage::Finished {
                self.consumed.push(producer.id);
            }
        }
        for d in 0..self.nodes[i].downs.len() {
            let down = self.nodes[i].downs[d];
            self.dirty[self.nodes[down].phase] = true;
        }
    }

    pub(super) fn has_readers(&self, id: &str) -> bool {
        self.index
            .get(id)
            .is_some_and(|&i| !self.nodes[i].downs.is_empty())
    }

    pub(super) fn is_finished(&self, id: &str) -> bool {
        self.index
            .get(id)
            .is_some_and(|&at| self.nodes[at].stage == Stage::Finished)
    }

    pub(super) fn take_finished(&mut self) -> Vec<&'p str> {
        std::mem::take(&mut self.finished)
    }

    /// Intermediate nodes that finished and whose last planned reader finished too.
    pub(super) fn take_consumed(&mut self) -> Vec<&'p str> {
        std::mem::take(&mut self.consumed)
    }

    /// Whether every node of the plan has been started.
    pub(super) fn all_started(&self) -> bool {
        self.waiting.iter().all(|&n| n == 0)
    }

    /// The position of `id` in the plan's dependency order; after every planned node for one
    /// that is not planned.
    pub(super) fn order_of(&self, id: &str) -> usize {
        self.index
            .get(id)
            .map_or(usize::MAX, |&i| self.nodes[i].order)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use barca_compile::planner::{ResourceConfig, decompose, plan};

    fn dag(source: &str, same_phase: &[&str]) -> Dag {
        // Model a legacy same-phase plan directly for the scheduler tests.
        let mut nodes = barca_python::parse::extract_nodes(source, "p.py").unwrap();
        for node in &mut nodes {
            if same_phase.contains(&node.function_name.as_str()) {
                node.cutoff = false;
            }
        }
        barca_python::link::build(&nodes).unwrap()
    }

    fn planned(dag: &Dag) -> Vec<Phase> {
        plan(
            dag,
            &decompose(dag),
            &ResourceConfig {
                pool_size: 4,
                concurrency_groups: HashMap::new(),
            },
        )
        .phases
    }

    fn short<'a>(batches: &'a [(usize, Vec<&'a str>)]) -> Vec<(usize, Vec<&'a str>)> {
        batches
            .iter()
            .map(|(phase, ids)| {
                let mut ids: Vec<&str> = ids
                    .iter()
                    .map(|id| id.rsplit(':').next().unwrap_or(id))
                    .collect();
                ids.sort_unstable();
                (*phase, ids)
            })
            .collect()
    }

    const FAN_IN: &str = "\
from barca import asset, partitions, collect

@asset()
def slow():
    return 1

@asset(partitions={'k': partitions(['a', 'b'])})
def part(k):
    return k

@asset(inputs={'xs': collect(part)})
def total(xs):
    return 1

@asset(inputs={'t': total, 's': slow})
def last(t, s):
    return 1
";

    #[test]
    fn a_fan_in_starts_when_what_it_collects_is_done_not_its_phase() {
        let dag = dag(FAN_IN, &[]);
        let phases = planned(&dag);
        let mut frontier = Frontier::new(&dag, &phases, |up, down| {
            barca_compile::planner::reads_in_step(&dag, up, down).into()
        });
        let first = frontier.take_startable(None);
        assert_eq!(short(&first), vec![(0, vec!["part", "slow"])]);
        assert!(frontier.take_startable(None).is_empty());
        // `part` is over while `slow` still runs: the fan-in starts, `last` waits for `slow`.
        let part = first[0].1.iter().find(|id| id.ends_with(":part")).unwrap();
        frontier.finish(part);
        assert!(frontier.take_consumed().is_empty());
        let second = frontier.take_startable(None);
        assert_eq!(short(&second), vec![(1, vec!["total"])]);
        // Only that step of the phase: its other steps are not copied.
        let steps = frontier.steps(second[0].0, &second[0].1);
        let ids: Vec<&str> = steps
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|st| st.step_id.base_id())
            .collect();
        assert_eq!(ids.len(), 1);
        frontier.finish(second[0].1[0]);
        assert_eq!(frontier.take_consumed(), vec![*part]);
        assert!(frontier.take_startable(None).is_empty());
        assert!(!frontier.all_started());
        let slow = first[0].1.iter().find(|id| id.ends_with(":slow")).unwrap();
        frontier.finish(slow);
        assert_eq!(short(&frontier.take_startable(None)).len(), 1);
        assert!(frontier.all_started());
    }

    #[test]
    fn a_stopping_run_starts_nothing_past_its_phase() {
        let dag = dag(FAN_IN, &[]);
        let phases = planned(&dag);
        let mut frontier = Frontier::new(&dag, &phases, |up, down| {
            barca_compile::planner::reads_in_step(&dag, up, down).into()
        });
        let first = frontier.take_startable(Some(0));
        for id in &first[0].1 {
            frontier.finish(id);
        }
        assert!(frontier.take_startable(Some(0)).is_empty());
        assert_eq!(short(&frontier.take_startable(Some(1))).len(), 1);
    }

    #[test]
    fn a_whole_phase_is_borrowed_from_the_plan() {
        let dag = dag(FAN_IN, &[]);
        let phases = planned(&dag);
        let mut frontier = Frontier::new(&dag, &phases, |up, down| {
            barca_compile::planner::reads_in_step(&dag, up, down).into()
        });
        let first = frontier.take_startable(None);
        assert!(matches!(
            frontier.steps(first[0].0, &first[0].1),
            Cow::Borrowed(_)
        ));
    }

    const LATE: &str = "\
from barca import asset, partitions, collect

@asset(partitions={'j': partitions(['p'])})
def slow_keys(j):
    return j

@asset(partitions={'k': partitions(['a', 'b'])})
def first(k):
    return k

@asset(inputs={'x': first, 'xs': collect(slow_keys)}, partitions={'k': partitions(['a', 'b'])})
def second(k, x, xs):
    return x
";

    #[test]
    fn a_reader_in_step_starts_beside_an_upstream_that_is_loaded() {
        let dag = dag(LATE, &["slow_keys", "first"]);
        let phases = planned(&dag);
        let mut frontier = Frontier::new(&dag, &phases, |up, down| {
            barca_compile::planner::reads_in_step(&dag, up, down).into()
        });
        let first = frontier.take_startable(None);
        let ids: Vec<&str> = first.iter().flat_map(|(_, ids)| ids.clone()).collect();
        assert!(!ids.iter().any(|id| id.ends_with(":second")));
        let step = ids.iter().find(|id| id.ends_with(":first")).unwrap();
        let fan = ids.iter().find(|id| id.ends_with(":slow_keys")).unwrap();
        // What it collects is over while `first` is only being prepared: not yet.
        frontier.finish(fan);
        assert!(frontier.take_startable(None).is_empty());
        // `first` is loaded and still running: `second` reads it key for key, and starts.
        frontier.loaded(step, true);
        let late = frontier.take_startable(None);
        assert_eq!(short(&late).len(), 1);
        assert_eq!(short(&late)[0].1, vec!["second"]);
        // The collected node, read whole, has to be over: loaded is not enough.
        let mut frontier = Frontier::new(&dag, &phases, |up, down| {
            barca_compile::planner::reads_in_step(&dag, up, down).into()
        });
        frontier.take_startable(None);
        frontier.loaded(step, true);
        frontier.loaded(fan, true);
        assert!(frontier.take_startable(None).is_empty());
        frontier.finish(fan);
        assert_eq!(short(&frontier.take_startable(None)).len(), 1);
    }

    #[test]
    fn a_reader_without_covered_keys_waits_until_the_producer_finishes() {
        let dag = dag(LATE, &["slow_keys", "first"]);
        let phases = planned(&dag);
        let mut frontier = Frontier::new(&dag, &phases, |up, down| {
            barca_compile::planner::reads_in_step(&dag, up, down).into()
        });
        let first = frontier.take_startable(None);
        let ids: Vec<&str> = first.iter().flat_map(|(_, ids)| ids.clone()).collect();
        let step = ids.iter().find(|id| id.ends_with(":first")).unwrap();
        let fan = ids.iter().find(|id| id.ends_with(":slow_keys")).unwrap();
        frontier.finish(fan);
        frontier.loaded(step, true);
        assert!(frontier.take_startable_with(None, |_, _| false).is_empty());
        frontier.finish(step);
        let ready = frontier.take_startable_with(None, |_, _| false);
        assert_eq!(short(&ready)[0].1, vec!["second"]);
    }

    #[test]
    fn another_window_reconsiders_a_readers_domain_coverage() {
        let dag = dag(LATE, &["slow_keys", "first"]);
        let phases = planned(&dag);
        let mut frontier = Frontier::new(&dag, &phases, |up, down| {
            barca_compile::planner::reads_in_step(&dag, up, down).into()
        });
        let first = frontier.take_startable(None);
        let ids: Vec<&str> = first.iter().flat_map(|(_, ids)| ids.clone()).collect();
        let step = ids.iter().find(|id| id.ends_with(":first")).unwrap();
        let fan = ids.iter().find(|id| id.ends_with(":slow_keys")).unwrap();
        frontier.finish(fan);
        frontier.loaded(step, false);
        assert!(frontier.take_startable_with(None, |_, _| false).is_empty());
        frontier.loaded(step, false);
        let ready = frontier.take_startable_with(None, |_, _| true);
        assert_eq!(short(&ready)[0].1, vec!["second"]);
    }

    #[test]
    fn a_reader_that_must_be_loaded_whole_waits_for_an_upstream_loaded_in_windows() {
        let dag = dag(LATE, &["slow_keys", "first"]);
        let phases = planned(&dag);
        for (edge, windows_start_it) in [(InStep::Yes, true), (InStep::Whole, false)] {
            let mut frontier = Frontier::new(&dag, &phases, |up, down| {
                if barca_compile::planner::reads_in_step(&dag, up, down) {
                    edge
                } else {
                    InStep::No
                }
            });
            let first = frontier.take_startable(None);
            let ids: Vec<&str> = first.iter().flat_map(|(_, ids)| ids.clone()).collect();
            let step = ids.iter().find(|id| id.ends_with(":first")).unwrap();
            let fan = ids.iter().find(|id| id.ends_with(":slow_keys")).unwrap();
            frontier.finish(fan);
            // The last window of `first` is loaded: its reader starts, unless it needs it whole.
            frontier.loaded(step, false);
            assert_eq!(
                frontier.take_startable(None).len(),
                usize::from(windows_start_it),
                "{edge:?}"
            );
            frontier.finish(step);
            assert_eq!(
                frontier.take_startable(None).len(),
                usize::from(!windows_start_it)
            );
        }
    }
}

#[cfg(test)]
mod fragment_completion_tests {
    use super::*;
    #[test]
    fn a_loaded_domain_can_be_upgraded_once_all_fragments_are_held() {
        // Reuse the real planner fixture from the neighboring test module through parsing.
        let source = r#"from barca import asset, collect, partitions
@asset(partitions={"k": partitions(["a", "b"])})
def first(k: str) -> str:
    return k
@asset()
def other() -> int:
    return 1
@asset(partitions={"k": partitions(["a", "b"])}, inputs={"x": first, "other": other}, batch=2)
def second(k: list[str], x: dict, other: int) -> dict:
    return x
"#;
        let nodes = barca_python::parse::extract_nodes(source, "t.py").unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        let phases = barca_compile::planner::plan_from_dag(
            &dag,
            &barca_compile::planner::ResourceConfig {
                pool_size: 2,
                concurrency_groups: HashMap::new(),
            },
        )
        .phases;
        let mut frontier = Frontier::new(&dag, &phases, |up, down| {
            if up == "t.py:first" && down == "t.py:second" {
                InStep::Whole
            } else {
                InStep::No
            }
        });
        frontier.take_startable(None);
        frontier.finish("t.py:other");
        frontier.loaded("t.py:first", false);
        assert!(frontier.take_startable(None).is_empty());
        frontier.loaded("t.py:first", true);
        let ready = frontier.take_startable(None);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].1, vec!["t.py:second"]);
    }
}
