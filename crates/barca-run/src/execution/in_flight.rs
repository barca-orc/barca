//! The pieces of the plan a run is working on at once (#1192): a `Batch` of steps and the work
//! they need, which batch waits for another's recovery, and the nodes loaded and not read
//! (`OpenNodes`, #1237).

use super::*;

/// One piece of the plan the run is working on: steps of one planned phase whose inputs are
/// done, and the work they turn out to need, in order (an input computed again before they
/// run, their cache hits' sinks republished after). Several are in flight at once (#1192).
pub(super) struct Batch<'p> {
    /// The planned phase its steps are from (past the last one for the returned output).
    pub(super) planned: usize,
    /// The planned nodes it covers.
    pub(super) nodes: Vec<&'p str>,
    /// Its work still to do, front first.
    pub(super) queue: VecDeque<Work<'p>>,
    /// The nodes of its dispatch in flight that are not over yet, by tag.
    pub(super) open: HashMap<barca_engine::coordinator::Tag, String>,
    /// What the coordinator holds of that dispatch: each load's tags are released from it
    /// together, when the last of them is read. One load, or the windows of a large dispatch
    /// that are loaded now (`window`, #655).
    /// Reuse each released slot so an early, slow window can keep its index while
    /// later windows finish without growing the list.
    loads: Vec<Option<Load>>,
    /// How many of `loads` the coordinator holds now.
    held: usize,
    /// The place in `loads` of each tag not read yet.
    load_of: HashMap<barca_engine::coordinator::Tag, usize>,
    /// The windows of that dispatch still to load, in order, with the inputs they are given.
    pub(super) windows: VecDeque<window::Window>,
    pub(super) provided: HashMap<String, dispatch::ProvidedInput>,
    /// The calls of that dispatch the coordinator cuts as the run goes, handed over with its
    /// first load: such a dispatch is loaded whole (`plan_calls`).
    pub(super) deferred: Vec<barca_engine::coordinator::DeferredCalls>,
    /// The nodes with steps in them, and in how many.
    pub(super) later: HashMap<String, usize>,
    /// The nodes of a dispatch loaded in more than one window.
    pub(super) windowed: std::collections::HashSet<String>,
    /// The dispatch in flight computes cached steps again (`Work::Recompute`), not its own.
    pub(super) recompute: bool,
    /// A subset decided after its own folded inputs settled; the key preparer owns node completion.
    pub(super) fragment: Option<(&'p str, Vec<String>)>,
    /// Its call domains are already registered across preparation fragments.
    pub(super) streamed_calls: bool,
    /// Only ungrouped strict keys: normal call planning validates any cache misses.
    pub(super) strict_validation: bool,
    /// Complete potential fixed calls; cache pruning only removes members.
    pub(super) closed_groups: Vec<Vec<String>>,
    pub(super) fragment_prepared: bool,
    pub(super) fragment_loaded: bool,
    pub(super) track_nodes: Option<std::sync::Arc<std::collections::HashSet<String>>>,
    pub(super) key_loads: Vec<(String, String)>,
    /// The dispatch in flight was loaded beside steps it reads, all of them in its first
    /// window (`window::split_beside`), and that window is loaded.
    pub(super) apart: bool,
}

/// One hand-over to the coordinator: its tags, and the nodes of it that are not read yet
/// with how many tags each has left. Counted, not searched: a load can be 20,000 nodes, and
/// each of them is read once (#1237).
pub(super) struct Load {
    tags: Vec<barca_engine::coordinator::Tag>,
    unread: HashMap<String, usize>,
    /// Its steps read no step of another load: recorded results, and its own steps.
    apart: bool,
}

impl<'p> Batch<'p> {
    /// A batch of `nodes` of planned phase `planned` with `work` to do.
    pub(super) fn new(planned: usize, nodes: Vec<&'p str>, work: Work<'p>) -> Self {
        Self {
            planned,
            nodes,
            queue: VecDeque::from([work]),
            open: HashMap::new(),
            loads: Vec::new(),
            held: 0,
            load_of: HashMap::new(),
            windows: VecDeque::new(),
            provided: HashMap::new(),
            deferred: Vec::new(),
            later: HashMap::new(),
            windowed: std::collections::HashSet::new(),
            recompute: false,
            fragment: None,
            streamed_calls: false,
            strict_validation: false,
            closed_groups: Vec::new(),
            fragment_prepared: false,
            fragment_loaded: false,
            track_nodes: None,
            key_loads: Vec::new(),
            apart: false,
        }
    }

    /// Whether the next window of its dispatch can be handed to the coordinator now.
    pub(super) fn wants_window(&self) -> bool {
        !self.windows.is_empty() && self.held < window::LOADED
    }

    /// `tags` were handed to the coordinator together, each with its node.
    pub(super) fn loaded(&mut self, tags: Vec<(barca_engine::coordinator::Tag, String)>) {
        let at = self
            .loads
            .iter()
            .position(Option::is_none)
            .unwrap_or_else(|| {
                self.loads.push(None);
                self.loads.len() - 1
            });
        let mut unread: HashMap<String, usize> = HashMap::new();
        for (tag, base) in &tags {
            *unread.entry(base.clone()).or_default() += 1;
            self.load_of.insert(*tag, at);
        }
        self.loads[at] = Some(Load {
            tags: tags.iter().map(|(tag, _)| *tag).collect(),
            unread,
            apart: self.apart,
        });
        self.held += 1;
        self.open.extend(tags);
    }

    /// Whether `node`, a node of a dispatch loaded in windows, has nothing left to read in
    /// the window `tag` is of: a step of that window that reads it has what it needs of it.
    pub(super) fn read_in_window(&self, tag: barca_engine::coordinator::Tag, node: &str) -> bool {
        self.windowed.contains(node)
            && self
                .load_of
                .get(&tag)
                .and_then(|at| self.loads[*at].as_ref())
                .is_some_and(|load| !load.unread.contains_key(node))
    }

    /// Whether the steps of the load `tag` is of read no step of another dispatch: a window
    /// after the first of a dispatch loaded beside what it reads. Nothing of such a load
    /// waits for a node that is still open to be read.
    pub(super) fn reads_recorded(&self, tag: barca_engine::coordinator::Tag) -> bool {
        self.load_of
            .get(&tag)
            .and_then(|at| self.loads[*at].as_ref())
            .is_some_and(|load| load.apart)
    }

    /// `tag` was read. Returns its load's tags when it was the last of them, to release, and
    /// whether its node `base` has no step left in this dispatch.
    pub(super) fn read(
        &mut self,
        tag: barca_engine::coordinator::Tag,
        base: &str,
    ) -> (Option<Vec<barca_engine::coordinator::Tag>>, bool) {
        self.open.remove(&tag);
        let mut release = None;
        if let Some(at) = self.load_of.remove(&tag)
            && let Some(load) = self.loads[at].as_mut()
        {
            if let Some(left) = load.unread.get_mut(base) {
                *left -= 1;
                if *left == 0 {
                    load.unread.remove(base);
                }
            }
            if load.unread.is_empty() {
                release = self.loads[at].take().map(|load| load.tags);
                self.held -= 1;
            }
        }
        if self.held == 0 {
            self.loads.clear();
        }
        let over = !self.later.contains_key(base)
            && !self
                .loads
                .iter()
                .flatten()
                .any(|load| load.unread.contains_key(base));
        (release, over)
    }

    /// Whether the run, stopping at planned phase `stop_at`, does no more of this batch's work.
    pub(super) fn past(&self, stop_at: Option<usize>) -> bool {
        stop_at.is_some_and(|stop| self.planned > stop)
    }

    /// The nodes whose missing result this batch is computing again (`in_flight`), or has
    /// queued to (`queued`; none for a batch past `stop_at`, which does no more work). A node
    /// computed again is neither a cache hit nor a result until it is read.
    fn recovering(&self, stop_at: Option<usize>) -> (Vec<&str>, Vec<&str>) {
        let in_flight = if self.recompute {
            self.open.values().map(String::as_str).collect()
        } else {
            Vec::new()
        };
        let queued = if self.past(stop_at) {
            Vec::new()
        } else {
            self.recompute_ids().map(recover::base_of).collect()
        };
        (in_flight, queued)
    }

    /// The steps this batch has queued to compute again.
    fn recompute_ids(&self) -> impl Iterator<Item = &str> {
        self.queue
            .iter()
            .filter_map(|work| match work {
                Work::Recompute(ids) => Some(ids),
                _ => None,
            })
            .flatten()
            .map(String::as_str)
    }

    /// Whether the work this batch does next reads, or is, one of `nodes`: its own nodes and
    /// what they read, the steps it has queued to compute again and what those read.
    fn touches(&self, dag: &Dag, nodes: &std::collections::HashSet<&str>) -> bool {
        self.nodes
            .iter()
            .copied()
            .chain(self.recompute_ids().map(recover::base_of))
            .any(|node| {
                nodes.contains(node) || dag.upstream(node).iter().any(|up| nodes.contains(up))
            })
    }
}

/// Whether batch `at` waits for another batch that is computing a missing result again
/// (#1192): one that it reads or would compute again itself. Any other batch is prepared and
/// loaded meanwhile. A batch waits for what is in flight anywhere, and for what a batch before
/// it has queued (never the other way round, so two batches that lost the same input do not
/// wait for each other).
pub(super) fn held_by_recovery(
    dag: &Dag,
    batches: &[Batch<'_>],
    at: usize,
    stop_at: Option<usize>,
) -> bool {
    let mut nodes: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for (other, batch) in batches.iter().enumerate() {
        if other == at {
            continue;
        }
        let (in_flight, queued) = batch.recovering(stop_at);
        nodes.extend(in_flight);
        if other < at {
            nodes.extend(queued);
        }
    }
    !nodes.is_empty() && batches[at].touches(dag, &nodes)
}

/// The nodes loaded and not read, and what the run loop has done to follow them (#1237).
#[derive(Default)]
pub(super) struct OpenNodes {
    pub(super) nodes: std::collections::HashSet<String>,
    /// Nodes read as they ended (`collect_closed`).
    pub(super) read: u64,
    /// What the loop looked at to read them: the batches in flight each time it went round
    /// and for each node that ended, and each upstream of such a node. A few per node read;
    /// it was the number of open nodes per node read while the loop walked them. Reported
    /// with the coordinator's own count as `run_loop_work` (`BARCA_TRACE_TIMING`), which
    /// `scripts/perf-gate.py` and `test_phase_barriers.py` hold to a multiple of `read`.
    pub(super) work: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use barca_engine::coordinator::Tag;

    #[test]
    fn a_slow_window_keeps_its_slot_while_later_windows_reuse_theirs() {
        let mut batch = Batch::new(0, vec!["node"], Work::Returned);
        batch.loaded(vec![(Tag(0), "node".into())]);
        for next in 1..100 {
            batch.loaded(vec![(Tag(next), "node".into())]);
            assert_eq!(batch.loads.len(), 2);
            assert_eq!(
                batch.read(Tag(next), "node"),
                (Some(vec![Tag(next)]), false)
            );
        }
        assert_eq!(batch.read(Tag(0), "node"), (Some(vec![Tag(0)]), true));
        assert!(batch.loads.is_empty());
    }
}
