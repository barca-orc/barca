use super::*;
use barca_compile::planner::{ResourceConfig, decompose, plan};
use barca_model::dag::Dag;

pub(crate) fn dag_of(src: &str) -> Dag {
    barca_python::link::build(&barca_python::parse::extract_nodes(src, "p.py").unwrap()).unwrap()
}

pub(crate) fn phase_of(dag: &Dag) -> Phase {
    let config = ResourceConfig {
        pool_size: 2,
        concurrency_groups: HashMap::new(),
    };
    plan(dag, &decompose(dag), &config).phases.remove(0)
}

/// An `Incremental` as `open` would build it for `phase`, with a proof recorded for every
/// planned node (as if the previous run cached them all).
pub(crate) fn incremental_for(phase: &Phase) -> Incremental {
    let mut templates = HashMap::new();
    let mut signatures = HashMap::new();
    let mut previous = Snapshot::default();
    for step in phase.streams.iter().flat_map(|s| &s.steps) {
        let id = step.step_id.base_id().to_owned();
        templates.insert(id.clone(), step.with_keys(Vec::new()));
        signatures.insert(id.clone(), "sig".to_string());
        previous.nodes.insert(
            id,
            Proof {
                signature: "sig".to_string(),
                count: 1,
                run_hash: Some("h".to_string()),
                ..Default::default()
            },
        );
    }
    Incremental {
        key: "k".into(),
        generation: 1,
        proved_at: previous.nodes.keys().map(|id| (id.clone(), 1)).collect(),
        cone: Vec::new(),
        previous,
        next: Snapshot::default(),
        signatures,
        changes: HashMap::new(),
        templates,
        cached: HashMap::new(),
        cached_total: 0,
        filters: HashMap::new(),
        keywise_domains: HashMap::new(),
        seeded: HashSet::new(),
        held: HashSet::new(),
        older: std::sync::OnceLock::new(),
    }
}

/// For the tests of `crate::resolutions`: `incremental` as it is once this run has reached
/// the node `id` and holds `proof` of it.
pub(crate) fn reached(incremental: &mut Incremental, id: &str, proof: Proof) {
    incremental.next.nodes.insert(id.to_owned(), proof);
}

/// A node the run holds (paused under a tick, pinned) is never proven fresh, whatever its
/// proof says: it goes through the cache, which reads it as it is, and so does what reads it.
/// A proof that survived a hold would call the node fresh after `barca resume`, for inputs
/// that changed while it was held (#988).
#[test]
fn a_held_node_is_not_proven_fresh_and_neither_is_what_reads_it() {
    let dag = dag_of(
        "from barca import asset\n\n@asset\ndef a():\n    return 1\n\n@asset(inputs={\"a\": a})\ndef b(a):\n    return a\n\n@asset(inputs={\"b\": b})\ndef c(b):\n    return b\n",
    );
    let phase = phase_of(&dag);
    let mut inc = incremental_for(&phase);
    inc.held.insert("p.py:b".to_string());
    let (pruned, reports, _) = inc.prune(&dag, &phase);
    let cached: Vec<_> = reports.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(cached, ["p.py:a"]);
    let mut left: Vec<_> = pruned
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .map(|s| s.step_id.base_id().to_owned())
        .collect();
    left.sort();
    assert_eq!(left, ["p.py:b", "p.py:c"]);
}

/// A node with a recorded proof that the source no longer defines (the plan is stale, or the
/// proof outlived the node) reads as not cached rather than panicking (#800).
#[test]
fn a_recorded_node_removed_from_the_dag_is_not_cached() {
    let before = dag_of(
        "from barca import asset\n\n@asset\ndef a():\n    return 1\n\n@asset(inputs={\"a\": a})\ndef gone(a):\n    return a\n",
    );
    let phase = phase_of(&before);
    let after = dag_of("from barca import asset\n\n@asset\ndef a():\n    return 1\n");
    assert!(after.get_node("p.py:gone").is_none());

    let mut inc = incremental_for(&phase);
    assert!(matches!(inc.change(&after, "p.py:gone"), Change::All));
    // What the phase planned for it: an unexpanded step has no keys.
    assert_eq!(inc.count(&after, "p.py:gone", &phase), 0);

    let (pruned, reports, omitted) = inc.prune(&after, &phase);
    let cached: Vec<_> = reports.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(
        cached,
        ["p.py:a"],
        "only the node still in the DAG is cached"
    );
    assert_eq!(omitted, 1);
    let left: Vec<_> = pruned
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .map(|s| s.step_id.base_id().to_owned())
        .collect();
    assert_eq!(left, ["p.py:gone"], "the removed node's step stays planned");
}

#[test]
fn disjoint_fragments_account_only_their_keys_and_never_become_unpartitioned() {
    let dag = dag_of(
        r#"
from barca import asset, partitions
@asset(partitions={"k": partitions(["a", "b", "c"])})
def up(k):
    return k
@asset(partitions={"k": partitions(["a", "b", "c"])}, inputs={"value": up})
def reader(k, value):
    return value + k
"#,
    );
    let mut domain = barca_compile::planner::plan_from_dag(
        &dag,
        &ResourceConfig {
            pool_size: 2,
            concurrency_groups: HashMap::new(),
        },
    )
    .phases
    .remove(0);
    for stream in &mut domain.streams {
        stream
            .steps
            .retain(|s| s.step_id.base_id() == "p.py:reader");
    }
    domain.streams.retain(|s| !s.steps.is_empty());
    let mut inc = incremental_for(&domain);
    inc.changes.insert(
        "p.py:up".into(),
        Change::Keys("k".into(), Arc::new(HashSet::from(["b".into()]))),
    );
    inc.register_keywise_phase(&domain);
    for (values, expected_cached, expected_run) in [(vec!["a", "c"], 2, 0), (vec!["b"], 0, 1)] {
        let mut fragment = domain.clone();
        for step in fragment.streams.iter_mut().flat_map(|s| &mut s.steps) {
            step.partition_keys
                .retain(|key| values.contains(&key["k"].as_str()));
        }
        for stream in &mut fragment.streams {
            stream.steps.retain(|step| !step.partition_keys.is_empty());
        }
        fragment.streams.retain(|stream| !stream.steps.is_empty());
        let (pruned, _, omitted) = inc.prune(&dag, &fragment);
        assert_eq!(omitted, expected_cached);
        assert_eq!(
            pruned
                .streams
                .iter()
                .flat_map(|s| &s.steps)
                .map(|s| s.partition_keys.len())
                .sum::<usize>(),
            expected_run
        );
        assert!(
            pruned
                .streams
                .iter()
                .flat_map(|s| &s.steps)
                .all(|s| !s.partition_keys.is_empty())
        );
    }
    assert_eq!(inc.cached_total, 2);
    assert_eq!(inc.cached["p.py:reader"], 2);
    assert_eq!(inc.next.nodes["p.py:reader"].count, 3);
}

/// #1411: one key of `part` changed. A node that reads `part` key for key has that key to
/// decide and the others proven fresh; a node that `collect()`s `part` reads every key of
/// it, so none of its keys is proven fresh, also when it has the keys of `part`. The changed
/// keys were taken for the collecting node's own, and its other keys stayed cached with a
/// list that had changed, where `--dry-run` said they would run.
#[test]
fn a_changed_key_of_what_a_node_collects_leaves_none_of_its_keys_proven_fresh() {
    let dag = dag_of(
        "from barca import asset, collect, partitions\n\n\
         @asset(partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})\n\
         def part(k):\n    return k\n\n\
         @asset(inputs={\"own\": part}, partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})\n\
         def each(k, own):\n    return own\n\n\
         @asset(inputs={\"every\": collect(part)}, partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})\n\
         def whole(k, every):\n    return every\n\n\
         @asset(inputs={\"own\": part, \"every\": collect(part)}, partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})\n\
         def both(k, own, every):\n    return every\n",
    );
    let mut inc = incremental_for(&phase_of(&dag));
    for id in ["p.py:each", "p.py:whole", "p.py:both"] {
        inc.signatures.insert(id.to_string(), "sig".to_string());
        inc.previous.nodes.insert(
            id.to_string(),
            Proof {
                signature: "sig".to_string(),
                count: 3,
                run_hash: Some("h".to_string()),
                ..Default::default()
            },
        );
    }
    inc.changes.insert(
        "p.py:part".to_string(),
        Change::Keys("k".into(), Arc::new(HashSet::from(["b".into()]))),
    );
    match inc.change(&dag, "p.py:each") {
        Change::Keys(dim, keys) => {
            assert_eq!(dim, "k");
            assert_eq!(*keys, HashSet::from(["b".to_string()]));
        }
        _ => panic!("a key-for-key reader has the changed key to decide"),
    }
    assert!(matches!(inc.change(&dag, "p.py:whole"), Change::All));
    assert!(matches!(inc.change(&dag, "p.py:both"), Change::All));

    // Nothing of `part` changed: every key of each reader is proven fresh.
    inc.changes.insert("p.py:part".to_string(), Change::Fresh);
    for id in ["p.py:each", "p.py:whole", "p.py:both"] {
        assert!(matches!(inc.change(&dag, id), Change::Fresh), "{id}");
    }
}
