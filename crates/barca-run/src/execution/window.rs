//! Handing a large load to the coordinator a window at a time (#655).
//!
//! A step of 200,000 partition keys used to become 200,000 items of the coordinator at once,
//! each held with its result until its node was over: about a kilobyte and a half a key, for
//! every key of the node, whatever the number of workers. A load larger than [`STEPS`] is cut
//! into windows instead. The coordinator holds [`LOADED`] of them at a time: when every step
//! of one is over it is read (its outputs, failures and skips go where a whole node's go) and
//! released, and the next is loaded. So the coordinator's share of a run grows with the
//! window, not with the number of keys.
//!
//! A window is closed under everything the coordinator orders: a key and the same key of the
//! steps it reads or is read by, every key of a batched call (RFC-0013), and a step with the
//! whole step before it where the plan orders them so. Nothing the coordinator would have
//! made wait for something else is ever loaded without it, so a window needs nothing of
//! another to run and each key's inputs, call and retries are what they were. A load that
//! cannot be cut that way (every key reads one unpartitioned step loaded with it) is loaded
//! whole, as before.

use super::*;

/// How many steps a window holds before the next one is started: a load of no more than this
/// is not cut. A window is larger when a single call or chain of calls is, and when it takes
/// more to keep every worker busy ([`Limit::groups`]).
pub(super) const STEPS: usize = 10_000;

/// How many windows of a load the coordinator holds at once. Two, so that the last steps of
/// one window do not leave the other workers with nothing to start.
pub(super) const LOADED: usize = 2;

/// How large a window is made.
#[derive(Clone, Copy)]
pub(super) struct Limit {
    /// A window is closed once it holds this many steps
    pub(super) steps: usize,
    /// and this many groups of steps that wait for nothing outside themselves: twice the
    /// capacity, so that windows of large batched calls still offer every worker a call.
    pub(super) groups: usize,
}

impl Limit {
    /// No limit: the load is not cut.
    pub(super) fn whole() -> Self {
        Self {
            steps: usize::MAX,
            groups: 0,
        }
    }

    /// The limit of a run whose workers take `capacity` steps at a time.
    pub(super) fn of(capacity: usize) -> Self {
        Self {
            steps: barca_model::test_hooks::load_window()
                .unwrap_or(STEPS)
                .max(1),
            groups: capacity.max(1) * 2,
        }
    }
}

/// One part of a load: steps to hand to the coordinator together, with their batched calls.
pub(super) struct Window {
    pub(super) phase: Phase,
    pub(super) calls: Vec<(String, Vec<String>)>,
    /// The nodes it has steps of.
    pub(super) bases: Vec<String>,
}

/// Sets of steps that must be loaded together, merged as the edges between them are found.
struct Groups {
    parent: Vec<u32>,
    size: Vec<u32>,
}

impl Groups {
    fn new(n: usize) -> Self {
        Self {
            parent: (0..n as u32).collect(),
            size: vec![1; n],
        }
    }

    fn find(&mut self, mut i: u32) -> u32 {
        while self.parent[i as usize] != i {
            let up = self.parent[self.parent[i as usize] as usize];
            self.parent[i as usize] = up;
            i = up;
        }
        i
    }

    fn join(&mut self, a: u32, b: u32) {
        let (a, b) = (self.find(a), self.find(b));
        if a == b {
            return;
        }
        let (small, large) = if self.size[a as usize] < self.size[b as usize] {
            (a, b)
        } else {
            (b, a)
        };
        self.parent[small as usize] = large;
        self.size[large as usize] += self.size[small as usize];
    }
}

fn bases_of(phase: &Phase) -> Vec<String> {
    let mut bases: Vec<String> = Vec::new();
    for step in phase.streams.iter().flat_map(|s| &s.steps) {
        let base = step.step_id.base_id();
        if !bases.iter().any(|b| b == base) {
            bases.push(base.to_string());
        }
    }
    bases
}

fn whole(phase: Phase, calls: Vec<(String, Vec<String>)>) -> Vec<Window> {
    let bases = bases_of(&phase);
    vec![Window {
        phase,
        calls,
        bases,
    }]
}

/// Cut `phase` and its batched `calls` into windows of about `limit` steps, in step order.
/// One window, the phase itself, when it is no larger than that or cannot be cut.
///
/// The edges are the ones `Coordinator::load_phase` makes between the items of one load: a
/// partition key reads the same key of an input loaded with it, or else the input's
/// unpartitioned step; an unpartitioned step reads its inputs; a step is ordered after the
/// whole step before it in its stream when it reads that node and not key for key; the keys
/// of a call run together.
pub(super) fn split(phase: Phase, calls: Vec<(String, Vec<String>)>, limit: Limit) -> Vec<Window> {
    split_beside(phase, calls, limit, &|_| false)
}

/// [`split`] for a load made beside steps the coordinator still holds (`held`, by display
/// id): what reads one of them waits for it there, and it is released when its own load is
/// read. So every step that reads a held one goes into the first window, whatever its size,
/// with what must be loaded with it. The steps of the other windows read recorded results
/// only, and can be loaded at any time.
pub(super) fn split_beside(
    phase: Phase,
    calls: Vec<(String, Vec<String>)>,
    limit: Limit,
    held: &dyn Fn(&str) -> bool,
) -> Vec<Window> {
    let total = phase_step_count(&phase);
    if total <= limit.steps {
        return whole(phase, calls);
    }
    // Every item the load would make, numbered in load order, by display id.
    let mut index: HashMap<String, u32> = HashMap::with_capacity(total);
    let mut n = 0u32;
    for step in phase.streams.iter().flat_map(|s| &s.steps) {
        if step.partition_keys.is_empty() {
            index.insert(step.step_id.display(), n);
            n += 1;
        } else {
            for pk in &step.partition_keys {
                index.insert(pk.display_id(step.step_id.base_id()), n);
                n += 1;
            }
        }
    }
    let mut groups = Groups::new(n as usize);
    // The items that read a step of another load (`Coordinator::load_phase` looks for the
    // same ids, in the same order).
    let mut pinned: Vec<u32> = Vec::new();
    let mut at = 0u32;
    for stream in &phase.streams {
        // The items of the step before this one in its stream, and its node.
        let mut prev: Option<(std::ops::Range<u32>, &str)> = None;
        for step in &stream.steps {
            let count = step.partition_keys.len().max(1) as u32;
            let items = at..at + count;
            at += count;
            let ordered = prev
                .take()
                .filter(|(_, node)| step.inputs.values().any(|input| input == node));
            // Every item of the step before, as one group, the first time a key waits for
            // all of them.
            let mut gate: Option<u32> = None;
            let mut after_all = |groups: &mut Groups, me: u32| {
                let Some((members, _)) = &ordered else {
                    return;
                };
                let first = *gate.get_or_insert_with(|| {
                    for member in members.clone() {
                        groups.join(members.start, member);
                    }
                    members.start
                });
                groups.join(me, first);
            };
            if step.partition_keys.is_empty() {
                let me = items.start;
                for upstream in step.inputs.values() {
                    if let Some(&up) = index.get(upstream) {
                        groups.join(me, up);
                    } else if held(upstream) {
                        pinned.push(me);
                    }
                }
                after_all(&mut groups, me);
            } else {
                for (k, pk) in step.partition_keys.iter().enumerate() {
                    let me = items.start + k as u32;
                    let mut reads_prev_key = false;
                    for (param, upstream) in &step.inputs {
                        if param.starts_with('_') {
                            continue;
                        }
                        if let Some(&up) = index.get(&pk.display_id(upstream)) {
                            groups.join(me, up);
                            reads_prev_key |=
                                ordered.as_ref().is_some_and(|(_, node)| node == upstream);
                        } else if let Some(&up) = index.get(upstream) {
                            groups.join(me, up);
                        } else if held(&pk.display_id(upstream)) || held(upstream) {
                            pinned.push(me);
                        }
                    }
                    if !reads_prev_key {
                        after_all(&mut groups, me);
                    }
                }
            }
            prev = Some((items, step.step_id.base_id()));
        }
    }
    for (_, members) in &calls {
        let mut first = None;
        for member in members {
            let Some(&item) = index.get(member) else {
                continue;
            };
            match first {
                None => first = Some(item),
                Some(first) => groups.join(first, item),
            }
        }
    }
    // Groups go to windows whole, in the order of their first step.
    const UNSET: u32 = u32::MAX;
    let mut window_of_group: Vec<u32> = vec![UNSET; n as usize];
    let mut window_of: Vec<u32> = Vec::with_capacity(n as usize);
    let (mut window, mut steps, mut held) = (0u32, 0usize, 0usize);
    for item in pinned {
        let group = groups.find(item) as usize;
        if window_of_group[group] == UNSET {
            window_of_group[group] = 0;
            steps += groups.size[group] as usize;
            held += 1;
        }
    }
    for item in 0..n {
        let group = groups.find(item) as usize;
        if window_of_group[group] == UNSET {
            let size = groups.size[group] as usize;
            if steps > 0 && steps + size > limit.steps && held >= limit.groups {
                window += 1;
                steps = 0;
                held = 0;
            }
            window_of_group[group] = window;
            steps += size;
            held += 1;
        }
        window_of.push(window_of_group[group]);
    }
    let windows = window as usize + 1;
    if windows == 1 {
        return whole(phase, calls);
    }
    drop(window_of_group);
    let mut out: Vec<Window> = (0..windows)
        .map(|_| Window {
            phase: Phase {
                reason: phase.reason.clone(),
                streams: Vec::new(),
            },
            calls: Vec::new(),
            bases: Vec::new(),
        })
        .collect();
    for (id, members) in calls {
        let window = members
            .iter()
            .find_map(|member| index.get(member))
            .map_or(0, |&item| window_of[item as usize]);
        out[window as usize].calls.push((id, members));
    }
    drop(index);
    let mut at = 0usize;
    for stream in phase.streams {
        // This stream's steps in each window that has some, in order.
        let mut parts: Vec<Option<Vec<barca_compile::planner::StreamStep>>> =
            (0..windows).map(|_| None).collect();
        for mut step in stream.steps {
            if step.partition_keys.is_empty() {
                parts[window_of[at] as usize]
                    .get_or_insert_default()
                    .push(step);
                at += 1;
                continue;
            }
            let first = window_of[at];
            let count = step.partition_keys.len();
            if window_of[at..at + count].iter().all(|&w| w == first) {
                parts[first as usize].get_or_insert_default().push(step);
                at += count;
                continue;
            }
            let mut keys: Vec<Vec<barca_model::PartitionKey>> = vec![Vec::new(); windows];
            let mut hashes: Vec<HashMap<String, String>> = vec![HashMap::new(); windows];
            for pk in std::mem::take(&mut step.partition_keys) {
                let window = window_of[at] as usize;
                at += 1;
                let id = pk.display_id(step.step_id.base_id());
                if let Some((id, hash)) = step.run_hashes.remove_entry(&id) {
                    hashes[window].insert(id, hash);
                }
                keys[window].push(pk);
            }
            for (window, (keys, hashes)) in keys.into_iter().zip(hashes).enumerate() {
                if keys.is_empty() {
                    continue;
                }
                let mut part = step.with_keys(keys);
                part.run_hashes = hashes;
                parts[window].get_or_insert_default().push(part);
            }
        }
        for (window, steps) in parts.into_iter().enumerate() {
            if let Some(steps) = steps {
                out[window]
                    .phase
                    .streams
                    .push(barca_compile::planner::WorkerStream {
                        stream_id: stream.stream_id.clone(),
                        steps,
                    });
            }
        }
    }
    for window in &mut out {
        window.bases = bases_of(&window.phase);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use barca_compile::planner::{PhaseReason, StreamStep, WorkerStream};
    use barca_model::{PartitionKey, StepId};

    fn key(k: usize) -> PartitionKey {
        PartitionKey::single("k", format!("r{k}"))
    }

    /// A step of `name` with `keys` (none: unpartitioned) reading `inputs` as (param, node),
    /// with a run hash for each of its keys.
    fn step(name: &str, inputs: &[(&str, &str)], keys: Vec<PartitionKey>) -> StreamStep {
        let run_hashes = keys
            .iter()
            .map(|k| {
                (
                    k.display_id(name),
                    format!("hash of {}", k.display_id(name)),
                )
            })
            .collect();
        StreamStep {
            step_id: StepId::unpartitioned(name),
            kind: barca_model::NodeKind::Asset,
            invoke: std::sync::Arc::new(barca_model::python_content::function("f", name)),
            inputs: inputs
                .iter()
                .map(|(p, n)| (p.to_string(), n.to_string()))
                .collect(),
            pending_partitions: HashMap::new(),
            serializer: None,
            sinks: vec![],
            run_hashes,
            timeout_seconds: 300,
            retries: 1,
            weight: 1,
            retry_backoff_seconds: 0.0,
            partition_range: None,
            partition_keys: keys,
            ranged_inputs: Default::default(),
            collected_inputs: Default::default(),
            keyed: Default::default(),
        }
    }

    fn phase(streams: Vec<Vec<StreamStep>>) -> Phase {
        Phase {
            reason: PhaseReason::Initial,
            streams: streams
                .into_iter()
                .enumerate()
                .map(|(i, steps)| WorkerStream {
                    stream_id: format!("w{i}"),
                    steps,
                })
                .collect(),
        }
    }

    /// Calls of `size` keys of `node` over keys `0..n`, in key order.
    fn calls(node: &str, n: usize, size: usize, first: usize) -> Vec<(String, Vec<String>)> {
        (0..n)
            .collect::<Vec<_>>()
            .chunks(size)
            .enumerate()
            .map(|(i, chunk)| {
                (
                    format!("c{}", first + i),
                    chunk.iter().map(|&k| key(k).display_id(node)).collect(),
                )
            })
            .collect()
    }

    fn limit(steps: usize, groups: usize) -> Limit {
        Limit { steps, groups }
    }

    /// The display ids of each window's steps, in load order.
    fn ids(windows: &[Window]) -> Vec<Vec<String>> {
        windows
            .iter()
            .map(|w| {
                w.phase
                    .streams
                    .iter()
                    .flat_map(|s| &s.steps)
                    .flat_map(|st| {
                        if st.partition_keys.is_empty() {
                            vec![st.step_id.display()]
                        } else {
                            st.partition_keys
                                .iter()
                                .map(|k| k.display_id(st.step_id.base_id()))
                                .collect()
                        }
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn a_load_within_the_limit_is_one_window_and_unchanged() {
        let p = phase(vec![vec![step("a", &[], (0..10).map(key).collect())]]);
        let windows = split(p, Vec::new(), limit(10, 1));
        assert_eq!(windows.len(), 1);
        assert_eq!(ids(&windows)[0].len(), 10);
        assert_eq!(windows[0].bases, ["a"]);
    }

    #[test]
    fn independent_keys_are_cut_in_order_into_windows_of_the_limit() {
        let p = phase(vec![vec![step("a", &[], (0..25).map(key).collect())]]);
        let windows = split(p, Vec::new(), limit(10, 1));
        let ids = ids(&windows);
        assert_eq!(
            ids.iter().map(Vec::len).collect::<Vec<_>>(),
            [10, 10, 5],
            "{ids:?}"
        );
        let all: Vec<String> = ids.concat();
        let expected: Vec<String> = (0..25).map(|k| key(k).display_id("a")).collect();
        assert_eq!(all, expected, "every key once, in key order");
        // Each key's run hash goes with it.
        for window in &windows {
            let step = &window.phase.streams[0].steps[0];
            assert_eq!(step.run_hashes.len(), step.partition_keys.len());
            for k in &step.partition_keys {
                let id = k.display_id("a");
                assert_eq!(step.run_hashes[&id], format!("hash of {id}"));
            }
        }
    }

    #[test]
    fn a_window_holds_enough_groups_to_keep_the_workers_busy() {
        // 6 calls of 10 keys: with a limit of 10 steps a window would be one call, and a
        // pool of 2 would have one call to run at a time. It holds 4 (twice the capacity).
        let p = phase(vec![vec![step("a", &[], (0..60).map(key).collect())]]);
        let windows = split(p, calls("a", 60, 10, 0), limit(10, 4));
        assert_eq!(
            ids(&windows).iter().map(Vec::len).collect::<Vec<_>>(),
            [40, 20]
        );
        assert_eq!(windows[0].calls.len(), 4);
        assert_eq!(windows[1].calls.len(), 2);
    }

    #[test]
    fn a_key_its_reader_and_their_calls_are_in_one_window() {
        // cleaned -> scored, key for key, each in calls of 4 keys, the readers' calls offset
        // by two keys: calls chain into each other, so a window is cut only where no call
        // crosses. Bin packing put the two halves of each node in different streams.
        let n = 16;
        let half = |node: &str, inputs: &[(&str, &str)], range: std::ops::Range<usize>| {
            step(node, inputs, range.map(key).collect())
        };
        let reads = [("cleaned", "cleaned")];
        let p = phase(vec![
            vec![half("cleaned", &[], 0..8), half("scored", &reads, 0..8)],
            vec![half("scored", &reads, 8..16), half("cleaned", &[], 8..16)],
        ]);
        let mut all_calls = calls("cleaned", n, 8, 0);
        all_calls.extend(calls("scored", n, 8, 10));
        let windows = split(p, all_calls, limit(8, 1));
        assert_eq!(windows.len(), 2, "{:?}", ids(&windows));
        for window in &windows {
            let ids: std::collections::HashSet<String> = self::ids(std::slice::from_ref(window))
                .concat()
                .into_iter()
                .collect();
            assert_eq!(ids.len(), 16);
            for id in &ids {
                // The same key of the other node is here too.
                let (base, pk) = PartitionKey::parse_from_id(id);
                let other = if base == "cleaned" {
                    "scored"
                } else {
                    "cleaned"
                };
                assert!(ids.contains(&pk.display_id(other)), "{id} without {other}");
            }
            for (call, members) in &window.calls {
                assert!(
                    members.iter().all(|m| ids.contains(m)),
                    "call {call} is cut by a window"
                );
            }
            assert_eq!(window.calls.len(), 2);
            assert_eq!(window.bases.len(), 2);
        }
    }

    #[test]
    fn calls_that_overlap_across_nodes_make_one_group() {
        // Readers' calls offset by half a call: every call shares keys with the next node's
        // calls on both sides, so nothing can be cut.
        let p = phase(vec![vec![
            step("cleaned", &[], (0..16).map(key).collect()),
            step(
                "scored",
                &[("cleaned", "cleaned")],
                (0..16).map(key).collect(),
            ),
        ]]);
        let mut all_calls = calls("cleaned", 16, 4, 0);
        let mut offset: Vec<(String, Vec<String>)> = vec![(
            "s0".to_string(),
            (0..2).map(|k| key(k).display_id("scored")).collect(),
        )];
        offset.extend(
            (2..16)
                .collect::<Vec<_>>()
                .chunks(4)
                .enumerate()
                .map(|(i, c)| {
                    (
                        format!("s{}", i + 1),
                        c.iter().map(|&k| key(k).display_id("scored")).collect(),
                    )
                }),
        );
        all_calls.extend(offset);
        let windows = split(p, all_calls, limit(4, 1));
        assert_eq!(windows.len(), 1, "{:?}", ids(&windows));
        assert_eq!(windows[0].calls.len(), 9);
    }

    #[test]
    fn keys_that_read_an_unpartitioned_step_of_the_load_are_not_cut() {
        let p = phase(vec![vec![
            step("config", &[], Vec::new()),
            step("a", &[("config", "config")], (0..30).map(key).collect()),
        ]]);
        let windows = split(p, Vec::new(), limit(10, 1));
        assert_eq!(windows.len(), 1);
        assert_eq!(ids(&windows)[0].len(), 31);
    }

    #[test]
    fn a_step_ordered_after_the_whole_step_before_it_stays_with_it() {
        // `b` reads `a` but not key for key (its keys are other keys): the coordinator makes
        // each key of `b` wait for every key of `a` in its stream.
        let p = phase(vec![vec![
            step("a", &[], (0..12).map(key).collect()),
            step("b", &[("a", "a")], (100..112).map(key).collect()),
        ]]);
        let windows = split(p, Vec::new(), limit(4, 1));
        assert_eq!(windows.len(), 1, "{:?}", ids(&windows));
    }

    #[test]
    fn an_unpartitioned_step_nothing_reads_is_loaded_with_the_first_window() {
        let p = phase(vec![
            vec![step("lone", &[], Vec::new())],
            vec![step("a", &[], (0..20).map(key).collect())],
        ]);
        let windows = split(p, Vec::new(), limit(10, 1));
        let ids = ids(&windows);
        assert_eq!(ids.concat().len(), 21);
        assert_eq!(ids[0][0], "lone");
        assert!(windows.len() >= 2);
        // A stream with nothing in a window is not in it.
        assert!(
            windows
                .iter()
                .all(|w| w.phase.streams.iter().all(|s| !s.steps.is_empty()))
        );
    }

    #[test]
    fn a_step_that_names_the_step_before_it_only_by_an_underscore_parameter_still_follows_it() {
        // The coordinator does not resolve a partitioned step's `_`-prefixed parameter, but
        let p = phase(vec![vec![
            step("config", &[], Vec::new()),
            step("a", &[("_config", "config")], (0..30).map(key).collect()),
        ]]);
        // `a` follows `config` in its stream and names it: it is ordered after it, whole.
        let windows = split(p, Vec::new(), limit(10, 1));
        assert_eq!(windows.len(), 1);
    }

    #[test]
    fn what_reads_a_step_the_coordinator_holds_is_in_the_first_window() {
        // `b` reads `a` key for key; `a` is of another load, of which the coordinator still
        // holds keys 3 and 20 to 29. Those keys of `b`, and the calls they are in, are loaded
        // first; the rest of `b` reads recorded results and is cut as any load.
        let b = || {
            phase(vec![vec![step(
                "b",
                &[("x", "a")],
                (0..30).map(key).collect(),
            )]])
        };
        let held = |id: &str| (20..30).chain([3]).any(|k| key(k).display_id("a") == id);
        let windows = split_beside(b(), Vec::new(), limit(4, 1), &held);
        let ids = ids(&windows);
        let first: Vec<String> = [3]
            .into_iter()
            .chain(20..30)
            .map(|k| key(k).display_id("b"))
            .collect();
        assert_eq!(ids[0], first, "{ids:?}");
        assert_eq!(
            ids[1..].iter().map(Vec::len).collect::<Vec<_>>(),
            [4, 4, 4, 4, 3],
            "{ids:?}"
        );
        assert!(ids[1..].concat().iter().all(|id| !first.contains(id)));
        assert_eq!(ids.concat().len(), 30);

        // A call with a key that reads a held step is loaded with it, whole.
        let windows = split_beside(b(), calls("b", 30, 5, 0), limit(4, 1), &held);
        let first: Vec<String> = (0..5)
            .chain(20..30)
            .map(|k| key(k).display_id("b"))
            .collect();
        assert_eq!(super::tests::ids(&windows)[0], first);
        assert_eq!(
            windows[0]
                .calls
                .iter()
                .map(|(id, _)| id.as_str())
                .collect::<Vec<_>>(),
            ["c0", "c4", "c5"]
        );

        // Nothing held: the windows of `split`.
        let windows = split_beside(b(), Vec::new(), limit(10, 1), &|_| false);
        assert_eq!(
            super::tests::ids(&windows)
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            [10, 10, 10]
        );

        // An unpartitioned step that reads a held one is first too.
        let p = phase(vec![
            vec![step("b", &[], (0..20).map(key).collect())],
            vec![step("lone", &[("x", "up")], Vec::new())],
        ]);
        let windows = split_beside(p, Vec::new(), limit(10, 1), &|id| id == "up");
        let ids = super::tests::ids(&windows);
        assert!(ids[0].contains(&"lone".to_string()), "{ids:?}");
    }
}
