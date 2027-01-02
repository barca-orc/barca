use super::*;
use barca_compile::planner::{ResourceConfig, decompose, plan};
use barca_model::dag::Dag;

pub(crate) fn dag_of(src: &str) -> Dag {
    barca_python::link::build(&barca_python::parse::extract_nodes(src, "p.py").unwrap()).unwrap()
}

// Isolate incremental proof handling from phase planning in these synthetic DAGs.
fn single_phase_dag(src: &str) -> Dag {
    let mut nodes = barca_python::parse::extract_nodes(src, "p.py").unwrap();
    for node in &mut nodes {
        node.cutoff = false;
    }
    barca_python::link::build(&nodes).unwrap()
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
    let dag = single_phase_dag(
        "from barca import asset\n\n@asset()\ndef a():\n    return 1\n\n@asset(inputs={\"a\": a})\ndef b(a):\n    return a\n\n@asset(inputs={\"b\": b})\ndef c(b):\n    return b\n",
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
    let before = single_phase_dag(
        "from barca import asset\n\n@asset()\ndef a():\n    return 1\n\n@asset(inputs={\"a\": a})\ndef gone(a):\n    return a\n",
    );
    let phase = phase_of(&before);
    let after = single_phase_dag("from barca import asset\n\n@asset()\ndef a():\n    return 1\n");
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
    let dag = single_phase_dag(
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

const UNALIGNED: &str = r#"
from barca import asset, collect, partitions, partitions_from
@asset
def src():
    return {"a": 1, "b": 2, "c": 3}
@asset(partitions={"k": partitions_from(src)}, inputs={"s": src})
def up(k, s):
    return s
@asset(partitions={"k": partitions_from(src)}, inputs={"u": up})
def aligned(k, u):
    return u
@asset(partitions={"k": partitions_from(up)}, inputs={"u": up})
def inherits(k, u):
    return u
@asset(partitions={"k": partitions(["a", "d"])}, inputs={"u": up})
def same(k, u):
    return u
@asset(partitions={"k": partitions(["a", "d"])}, inputs={"s": same})
def alike(k, s):
    return s
@asset(partitions={"k": partitions(["d", "a"])}, inputs={"s": same})
def reordered(k, s):
    return s
@asset(inputs={"values": collect(up)})
def total(values):
    return values
"#;

/// The steps of every phase of `dag` in one phase: `prune` takes the nodes in DAG order.
fn whole_plan(dag: &Dag) -> Phase {
    let config = ResourceConfig {
        pool_size: 2,
        concurrency_groups: HashMap::new(),
    };
    let mut phases = plan(dag, &decompose(dag), &config).phases;
    let mut all = phases.remove(0);
    for phase in phases {
        all.streams.extend(phase.streams);
    }
    all
}

/// What the source `src` of [`UNALIGNED`] returned in the run before (`a`, `b`, `c`) and in
/// this one (`now`, a JSON object in a file the keys are read from), with the delta its
/// worker sends: the keys with another value and the keys gone.
fn observed(
    now: &str,
    changed: &[&str],
    removed: &[&str],
) -> (tempfile::NamedTempFile, Arc<Source>, Arc<Source>) {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), now).unwrap();
    let path = file.path().to_str().unwrap().to_owned();
    let count = serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(now)
        .unwrap()
        .len();
    let (old, new, members) = ("0".repeat(64), "1".repeat(64), "2".repeat(64));
    let before = serde_json::json!({"count": 3, "keyed": true, "membership_hash": members});
    let after = serde_json::json!({
        "count": count,
        "keyed": true,
        "membership_hash": members,
        "previous_hash": old,
        "changed": changed.iter().map(|key| (key.to_string(), 9)).collect::<HashMap<_, _>>(),
        "changed_order": changed,
        "removed": removed,
    });
    (
        file,
        Arc::new(Source::observed(&path, &old, &before).unwrap()),
        Arc::new(Source::observed(&path, &new, &after).unwrap()),
    )
}

/// An `Incremental` for [`UNALIGNED`] whose source `src` was observed again as `after`.
fn with_source(phase: &Phase, before: Arc<Source>, after: Arc<Source>) -> Incremental {
    let mut inc = incremental_for(phase);
    for proof in inc.previous.nodes.values_mut() {
        proof.count = 3;
    }
    inc.previous.nodes.get_mut("p.py:src").unwrap().source = Some(before);
    reached(
        &mut inc,
        "p.py:src",
        Proof {
            source: Some(after),
            ..Default::default()
        },
    );
    inc.changes.insert("p.py:src".into(), Change::All);
    inc
}

fn keys_of(change: &Change) -> Vec<String> {
    let Change::Keys(_, values) = change else {
        panic!("not a change of some keys: {change:?}");
    };
    let mut values: Vec<_> = values.iter().cloned().collect();
    values.sort();
    values
}

/// Nodes with the same keys are read key for key. Any other pair is compared key by key: a
/// key the upstream does not have reads every key of it (#1386, #1410).
#[test]
fn only_nodes_with_the_same_keys_by_declaration_are_read_key_for_key() {
    let dag = dag_of(UNALIGNED);
    for (reader, up, expected) in [
        ("p.py:up", "p.py:src", true),
        ("p.py:aligned", "p.py:up", true),
        ("p.py:inherits", "p.py:up", true),
        ("p.py:inherits", "p.py:aligned", true),
        ("p.py:alike", "p.py:same", true),
        ("p.py:same", "p.py:up", false),
        ("p.py:reordered", "p.py:same", false),
        ("p.py:same", "p.py:inherits", false),
    ] {
        assert_eq!(
            key_for_key(&dag, reader, up),
            expected,
            "{reader} reads {up}"
        );
    }
}

/// `same` has the keys `a` and `d`, `up` the keys `a`, `b`, `c`: `same[k=d]` reads every key
/// of `up`. When `up[k=b]` is computed again, `same[k=d]` is decided again and `same[k=a]`,
/// which reads `up[k=a]` only, stays proven fresh. Only the changed keys were passed down,
/// so no key of `same` was decided and `same[k=d]` kept the list of the old values (#1410).
#[test]
fn a_key_that_reads_its_upstream_whole_is_decided_again_when_any_key_of_it_changes() {
    let dag = dag_of(UNALIGNED);
    let phase = whole_plan(&dag);
    let (_file, before, after) = observed(r#"{"a": 1, "b": 9, "c": 3}"#, &["b"], &[]);
    let mut inc = with_source(&phase, before, after);
    for id in ["p.py:up", "p.py:aligned"] {
        let change = inc.change(&dag, id);
        assert_eq!(keys_of(&change), ["b"], "{id}");
        inc.changes.insert(id.into(), change);
        reached(&mut inc, id, Proof::default());
    }
    let change = inc.change(&dag, "p.py:same");
    assert_eq!(keys_of(&change), ["d"]);
    inc.changes.insert("p.py:same".into(), change);
    // What reads `same` key for key follows it; a `collect()` reads every key.
    assert_eq!(keys_of(&inc.change(&dag, "p.py:alike")), ["d"]);
    assert!(matches!(inc.change(&dag, "p.py:total"), Change::All));
}

/// A key `up` loses makes every key of `same` that `up` does not have (now `a` too) read
/// another list; so does a key `up` gains, which `same[k=a]` does not read. Left out of the
/// phase when it has keys and none to decide, `up` is not decided as a node with no key.
#[test]
fn a_key_added_to_or_removed_from_the_upstream_decides_the_keys_that_read_it_whole() {
    let dag = dag_of(UNALIGNED);
    let whole = whole_plan(&dag);
    // `src` is over and observed by the time what takes its keys from it is prepared.
    let mut phase = whole.clone();
    for stream in &mut phase.streams {
        stream
            .steps
            .retain(|step| step.step_id.base_id() != "p.py:src");
    }
    for (now, changed, removed, expected, up_left) in [
        (
            r#"{"b": 2, "c": 3}"#,
            &[][..],
            &["a"][..],
            &["a", "d"][..],
            false,
        ),
        (r#"{"a": 1, "b": 2}"#, &[], &["c"], &["d"], false),
        (
            r#"{"a": 1, "b": 2, "c": 3, "e": 9}"#,
            &["e"],
            &[],
            &["d"],
            true,
        ),
        (
            r#"{"a": 9, "b": 2, "c": 3}"#,
            &["a"],
            &[],
            &["a", "d"],
            true,
        ),
        // No key at all: `up` is decided as the empty node it is.
        (r#"{}"#, &[], &["a", "b", "c"], &["a", "d"], true),
    ] {
        let (_file, before, after) = observed(now, changed, removed);
        let mut inc = with_source(&whole, before, after);
        let (pruned, _, _) = inc.prune(&dag, &phase);
        assert_eq!(
            keys_of(&inc.changes["p.py:same"]),
            expected,
            "the keys of `same` decided when `src` is {now}"
        );
        assert!(matches!(inc.changes["p.py:total"], Change::All), "{now}");
        let left: HashSet<&str> = pruned
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|s| s.step_id.base_id())
            .collect();
        assert_eq!(
            left.contains("p.py:up"),
            up_left,
            "`up` in the phase, {now}"
        );
        assert!(
            left.contains("p.py:same") && left.contains("p.py:total"),
            "{now}"
        );
        // The keys of `up` left unchanged can be read from the proof: what `same` and
        // `total` read whole is hashed from them, not from an empty node.
        assert!(inc.can_seed_base("p.py:up"), "{now}");
    }
}
