use super::*;
use crate::health::{Checks, Evidence, Root, classify};
use crate::status::{LastMaterialization, PartitionState};
use crate::views::Cause;
use barca_model::cache_state::CacheState;

fn node(id: &str, kind: &str, inputs: &[&str], state: CacheState) -> NodeStatus {
    let name = id.rsplit(':').next().unwrap();
    let mut n: NodeStatus = serde_json::from_value(serde_json::json!({
        "id": id, "name": name, "kind": kind, "inputs": inputs, "partitioned": false,
        "cache": {"state": "unknown", "reason": "", "detail": ""},
        "last_materialization": null, "shape": null, "env": [],
    }))
    .unwrap();
    n.cache.state = state;
    n
}

fn failed(mut n: NodeStatus, error: &str) -> NodeStatus {
    n.last_materialization = Some(LastMaterialization {
        skip_reason: None,
        content_hash: None,
        status: "failed".to_string(),
        created_at: "2026-11-16 10:00:00".to_string(),
        elapsed_seconds: None,
        run_hash: None,
        artifact: None,
        format: None,
        size_bytes: None,
        rows: None,
        partition: None,
        error: Some(error.to_string()),
    });
    n
}

fn keys(mut n: NodeStatus, total: usize, cached: usize, failed: usize) -> NodeStatus {
    n.partitioned = true;
    n.partitions = Some(PartitionState {
        total,
        cached,
        missing: total - cached,
        failed,
        ..serde_json::from_value(serde_json::json!({
            "total": 0, "cached": 0, "missing": 0, "missing_keys": [],
        }))
        .unwrap()
    });
    n
}

fn group(id: &str, members: &[&str]) -> NodeGroup {
    NodeGroup {
        id: id.to_string(),
        name: id.rsplit(':').next().unwrap().to_string(),
        description: String::new(),
        members: members.iter().map(|m| m.to_string()).collect(),
        output: String::new(),
    }
}

fn classified(mut nodes: Vec<NodeStatus>) -> Vec<NodeStatus> {
    classify(
        &mut nodes,
        Evidence {
            ages: &HashMap::new(),
            pinned: &HashSet::new(),
            late: &HashSet::new(),
            checks: &Checks::default(),
            path: crate::refresh_path::PathEvidence::none(),
            timing: crate::estimates::Timing::none(),
            now: 0,
        },
    );
    nodes
}

fn now() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339("2026-11-17T14:57:00Z")
        .unwrap()
        .to_utc()
}

/// A sensor and a failing asset in `ingest`; two assets it blocks and a task in `model`,
/// nested in `reports`; a loose cached asset and a loose task in another file.
fn fixture() -> (Vec<NodeStatus>, Vec<NodeGroup>) {
    let nodes = classified(vec![
        node("p.py:inbox", "sensor", &[], CacheState::AlwaysRuns),
        failed(
            node("p.py:orders", "asset", &["p.py:inbox"], CacheState::Stale),
            "ValueError: 12 rows rejected",
        ),
        node("p.py:clean", "asset", &["p.py:orders"], CacheState::Stale),
        keys(
            node("p.py:scored", "asset", &["p.py:clean"], CacheState::Partial),
            10,
            6,
            0,
        ),
        node("p.py:notify", "task", &[], CacheState::AlwaysRuns),
        node("q.py:lookup", "asset", &[], CacheState::Cached),
        node("q.py:sweep", "task", &[], CacheState::AlwaysRuns),
    ]);
    let groups = vec![
        group("group:p.py:ingest", &["p.py:inbox", "p.py:orders"]),
        group("group:p.py:model", &["p.py:clean", "p.py:scored"]),
        group("group:p.py:reports", &["group:p.py:model", "p.py:notify"]),
    ];
    (nodes, groups)
}

fn entry<'a>(rollup: &'a Rollup, id: &str) -> &'a RollupEntry {
    rollup
        .entries
        .iter()
        .find(|e| e.id == id)
        .unwrap_or_else(|| panic!("no entry {id}"))
}

/// INV-HEALTH-03: every count of an entry is the sum over its children, and every node is
/// under exactly one parent.
fn assert_sums(rollup: &Rollup, nodes: &[NodeStatus]) {
    let by_id: HashMap<&str, &RollupEntry> =
        rollup.entries.iter().map(|e| (e.id.as_str(), e)).collect();
    assert_eq!(by_id.len(), rollup.entries.len(), "entry ids are unique");
    let mut parents: HashMap<&str, usize> = HashMap::new();
    for e in &rollup.entries {
        for child in &e.children {
            *parents.entry(child.as_str()).or_default() += 1;
            assert_eq!(by_id[child.as_str()].parent.as_deref(), Some(e.id.as_str()));
        }
        assert_eq!(e.health.total(), e.nodes, "{}: health counts nodes", e.id);
        // A cause exactly for the nodes that are not fresh (INV-HEALTH-01).
        assert_eq!(
            e.causes.total(),
            e.nodes - e.health.ok - e.health.suspect,
            "{}: causes count the nodes that are not fresh",
            e.id
        );
        assert_eq!(
            e.asset_causes.total(),
            e.assets - e.asset_health.ok - e.asset_health.suspect,
            "{}",
            e.id
        );
        assert_eq!(e.asset_health.total(), e.assets, "{}", e.id);
        assert_eq!(e.data_coverage.assets, e.assets, "{}", e.id);
        assert_eq!(e.not_fresh, e.causes.total(), "{}", e.id);
        // The weight is one per fresh node and each cause's weight per node that is
        // not fresh (#1028), and what the roots hold here weighs the rest.
        assert_eq!(e.weight, e.weights.total(), "{}", e.id);
        assert_eq!(
            e.weight,
            (e.nodes - e.not_fresh) * FRESH_WEIGHT + e.causes.weight(),
            "{}",
            e.id
        );
        if e.kind != EntryKind::Node {
            assert_eq!(
                e.held_by.iter().map(|h| h.weight).sum::<usize>(),
                e.causes.weight(),
                "{}",
                e.id
            );
            assert!(
                e.held_by.windows(2).all(|w| w[0].weight >= w[1].weight),
                "{}: held_by is ranked by weight",
                e.id
            );
        }
        if e.kind == EntryKind::Node {
            assert!(e.children.is_empty());
            assert_eq!(e.nodes, 1);
            continue;
        }
        let mut sum = RollupEntry::inner(String::new(), e.kind, String::new());
        for child in &e.children {
            sum.add(by_id[child.as_str()]);
        }
        assert_eq!(
            (sum.nodes, sum.assets, sum.running),
            (e.nodes, e.assets, e.running),
            "{}",
            e.id
        );
        assert_eq!((sum.health, sum.asset_health), (e.health, e.asset_health));
        assert_eq!((sum.causes, sum.asset_causes), (e.causes, e.asset_causes));
        assert_eq!(sum.not_fresh, e.not_fresh, "{}", e.id);
        assert_eq!((sum.weight, sum.weights), (e.weight, e.weights), "{}", e.id);
        // The roots of a scope: what each holds adds up to the scope's not-fresh nodes,
        // gap and unbounded nodes, and to what its children's roots hold.
        assert_eq!(
            e.held_by.iter().map(|h| h.nodes).sum::<usize>(),
            e.not_fresh,
            "{}",
            e.id
        );
        assert_eq!(
            e.held_by.iter().map(|h| h.gap_seconds).sum::<i64>(),
            e.gap_seconds,
            "{}",
            e.id
        );
        assert_eq!(
            e.held_by.iter().map(|h| h.unbounded).sum::<usize>(),
            e.unbounded,
            "{}",
            e.id
        );
        assert_eq!(
            e.held_by.last().map_or(0, |h| h.cumulative_nodes),
            e.not_fresh,
            "{}",
            e.id
        );
        let mut below: BTreeMap<&str, usize> = BTreeMap::new();
        for child in &e.children {
            let child = by_id[child.as_str()];
            for h in &child.held_by {
                *below.entry(h.root.as_str()).or_default() += h.nodes;
            }
            if child.kind == EntryKind::Node {
                assert!(
                    child.held_by.is_empty(),
                    "{}: a node lists no roots",
                    child.id
                );
                let row = nodes.iter().find(|n| n.id == child.id).expect("a row");
                if let Some(root) = &row.root {
                    *below.entry(root.id.as_str()).or_default() += 1;
                }
            }
        }
        let here: BTreeMap<&str, usize> = e
            .held_by
            .iter()
            .map(|h| (h.root.as_str(), h.nodes))
            .collect();
        assert_eq!(here, below, "{}: its roots are its children's", e.id);
        assert_eq!(
            (sum.gap_seconds, sum.unbounded),
            (e.gap_seconds, e.unbounded)
        );
        assert_eq!(sum.data_coverage, e.data_coverage);
    }
    for e in rollup.entries.iter().filter(|e| e.kind != EntryKind::Root) {
        assert_eq!(parents.get(e.id.as_str()), Some(&1), "{}: one parent", e.id);
    }
    assert!(rollup.root().parent.is_none());
    let leaves: HashSet<&str> = rollup
        .entries
        .iter()
        .filter(|e| e.kind == EntryKind::Node)
        .map(|e| e.id.as_str())
        .collect();
    assert_eq!(leaves, nodes.iter().map(|n| n.id.as_str()).collect());
    assert_eq!(rollup.root().nodes, nodes.len());
    assert_eq!(rollup.data_coverage, DataCoverage::of(nodes));
    // The files are the same nodes cut another way: they add up to the root.
    let root = rollup.root();
    let mut of_files = RollupEntry::inner("files".into(), EntryKind::Root, String::new());
    for f in &rollup.files {
        of_files.nodes += f.nodes;
        of_files.assets += f.assets;
        of_files.running += f.running;
        of_files.health.add(&f.health);
        of_files.asset_health.add(&f.asset_health);
        assert_eq!(Some(f.worst), f.health.worst(), "{}", f.file);
        assert_eq!(f.causes.total() + f.fresh, f.nodes, "{}", f.file);
    }
    assert_eq!(
        (of_files.nodes, of_files.assets, of_files.running),
        (root.nodes, root.assets, root.running)
    );
    assert_eq!(
        (of_files.health, of_files.asset_health),
        (root.health, root.asset_health)
    );
}

#[test]
fn a_node_declared_in_two_groups_is_counted_once_and_names_the_other() {
    let (nodes, mut groups) = fixture();
    let shared = nodes[0].id.clone();
    let first = rollup_parent(
        &build(
            &nodes,
            &groups,
            &HashSet::new(),
            now(),
            Evidence::none(0),
            false,
        ),
        &shared,
    );
    groups.push(NodeGroup {
        id: "group:zz.py:extra".into(),
        name: "extra".into(),
        description: String::new(),
        members: vec![shared.clone(), "q.py:lookup".to_string()],
        output: shared.clone(),
    });
    let rollup = build(
        &nodes,
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    assert_sums(&rollup, &nodes);
    let entry = rollup.entries.iter().find(|e| e.id == shared).unwrap();
    assert_eq!(first, "group:p.py:ingest");
    assert_eq!(entry.parent.as_deref(), Some(first.as_str()));
    assert_eq!(entry.also_in, vec!["group:zz.py:extra".to_string()]);
    // Every node in a group sits where `node_groups` says, the rule a run in progress
    // counts its nodes by.
    let by_node = node_groups(&groups);
    for e in rollup.entries.iter().filter(|e| e.kind == EntryKind::Node) {
        let parent = e.parent.as_deref().unwrap();
        match by_node.get(e.id.as_str()) {
            Some(group) => assert_eq!(parent, group.id, "{}", e.id),
            None => assert!(parent.starts_with("file:"), "{}", e.id),
        }
    }
}

fn rollup_parent(rollup: &Rollup, id: &str) -> String {
    rollup
        .entries
        .iter()
        .find(|e| e.id == id)
        .and_then(|e| e.parent.clone())
        .unwrap()
}

#[test]
fn every_level_is_the_sum_of_its_children_in_both_units() {
    let (nodes, groups) = fixture();
    let running = HashSet::from(["p.py:scored".to_string()]);
    let rollup = build(&nodes, &groups, &running, now(), Evidence::none(0), false);
    assert_sums(&rollup, &nodes);
    assert_eq!(rollup.as_of, "2026-11-17T14:57:00Z");

    // Nodes and assets are both stated: 7 nodes, of which 4 are assets.
    let root = rollup.root();
    assert_eq!((root.id.as_str(), root.kind), (ROOT_ID, EntryKind::Root));
    assert_eq!((root.nodes, root.assets, root.running), (7, 4, 1));
    assert_eq!(
        root.health,
        HealthCounts {
            failing: 1,
            blocked: 2,
            never_run: 3,
            ok: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        root.asset_health,
        HealthCounts {
            failing: 1,
            blocked: 2,
            ok: 1,
            ..Default::default()
        }
    );
    // Worst first: the failing group, the blocked one, then the file of the loose nodes.
    assert_eq!(
        root.children,
        ["group:p.py:ingest", "group:p.py:reports", "file:q.py"]
    );
    let reports = entry(&rollup, "group:p.py:reports");
    assert_eq!((reports.nodes, reports.assets), (3, 2));
    assert_eq!(reports.children, ["group:p.py:model", "p.py:notify"]);
    assert_eq!(reports.label, "reports");
    let file = entry(&rollup, "file:q.py");
    assert_eq!((file.kind, file.label.as_str()), (EntryKind::File, "q.py"));
    assert_eq!((file.nodes, file.assets), (2, 1));
    // A partitioned node's keys: failed, not up to date, ok.
    let scored = entry(&rollup, "p.py:scored");
    assert_eq!(
        scored.keys,
        Some(KeyCounts {
            failed: 0,
            behind: 4,
            ok: 6,
            // Why its keys are behind: the failure upstream that blocks the node.
            cause: Some(Cause::Failing),
        })
    );
    // The same nodes by kind (#992): what a list of one kind counts its filters with.
    let kinds = rollup.kinds;
    assert_eq!(
        (kinds.asset.nodes, kinds.task.nodes, kinds.sensor.nodes),
        (4, 2, 1)
    );
    assert_eq!((kinds.asset.fresh, kinds.asset.causes.failing), (1, 3));
    // A sensor that never ran is not fresh: it has a cause like any node.
    assert_eq!(kinds.sensor.fresh + kinds.sensor.causes.total(), 1);
    for kind in [kinds.asset, kinds.task, kinds.sensor] {
        assert_eq!(kind.fresh + kind.causes.total(), kind.nodes);
    }
    assert_eq!(
        kinds.asset.nodes + kinds.task.nodes + kinds.sensor.nodes,
        rollup.root().nodes
    );
    // A file's are its own nodes', whichever group they sit in.
    let by_file: HashMap<&str, &FileRollup> =
        rollup.files.iter().map(|f| (f.file.as_str(), f)).collect();
    assert_eq!(
        (
            by_file["p.py"].kinds.asset.nodes,
            by_file["q.py"].kinds.asset.nodes
        ),
        (3, 1)
    );
    assert_eq!(by_file["q.py"].kinds.task.nodes, 1);
    assert_eq!(scored.parent.as_deref(), Some("group:p.py:model"));
    assert_eq!(entry(&rollup, "p.py:clean").keys, None);
    // The root comes first, then depth first in display order.
    let order: Vec<&str> = rollup.entries.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(
        order,
        [
            "root",
            "group:p.py:ingest",
            "p.py:orders",
            "p.py:inbox",
            "group:p.py:reports",
            "group:p.py:model",
            "p.py:clean",
            "p.py:scored",
            "p.py:notify",
            "file:q.py",
            "q.py:sweep",
            "q.py:lookup",
        ]
    );
}

#[test]
fn a_node_in_several_groups_is_counted_once_under_the_first_by_group_id() {
    let nodes = classified(vec![
        node("p.py:a", "asset", &[], CacheState::Cached),
        node("p.py:b", "asset", &[], CacheState::Stale),
    ]);
    // Declared out of id order, with a group in two groups and a cycle between two.
    let groups = vec![
        group("group:p.py:z", &["p.py:a", "p.py:b", "group:p.py:inner"]),
        group("group:p.py:m", &["p.py:a", "group:p.py:inner"]),
        group("group:p.py:inner", &["p.py:b", "group:p.py:m"]),
    ];
    let rollup = build(
        &nodes,
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    assert_sums(&rollup, &nodes);
    // `inner` sorts first and claims `b` and `m`; `m` claims `a` and cannot claim `inner`,
    // which is above it; `z` is left with `inner` alone.
    assert_eq!(
        entry(&rollup, "p.py:b").parent.as_deref(),
        Some("group:p.py:inner")
    );
    assert_eq!(
        entry(&rollup, "p.py:a").parent.as_deref(),
        Some("group:p.py:m")
    );
    assert_eq!(
        entry(&rollup, "group:p.py:m").parent.as_deref(),
        Some("group:p.py:inner")
    );
    assert_eq!(
        entry(&rollup, "group:p.py:z").children,
        ["group:p.py:inner"]
    );
    assert_eq!(rollup.root().children, ["group:p.py:z"]);
    assert_eq!(rollup.root().nodes, 2);
}

#[test]
fn a_scope_keeps_only_the_groups_with_a_node_in_it_and_an_empty_scope_is_a_bare_root() {
    let (nodes, groups) = fixture();
    let scoped: Vec<NodeStatus> = nodes
        .iter()
        .filter(|n| ["p.py:inbox", "p.py:orders"].contains(&n.id.as_str()))
        .cloned()
        .collect();
    let rollup = build(
        &scoped,
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    assert_sums(&rollup, &scoped);
    assert_eq!(rollup.root().children, ["group:p.py:ingest"]);
    let empty = build(
        &[],
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    assert_eq!(empty.entries.len(), 1);
    assert_eq!(empty.root().nodes, 0);
    assert_eq!(empty.root().health.worst(), None);
    assert!(empty.roots.is_empty());
}

#[test]
fn a_failing_node_is_a_root_holding_itself_and_what_it_blocks() {
    let (mut nodes, groups) = fixture();
    nodes.push(failed(
        node("q.py:audit", "task", &[], CacheState::AlwaysRuns),
        "ValueError: 7 rows rejected",
    ));
    nodes.push(keys(
        node("q.py:daily", "asset", &[], CacheState::Partial),
        8,
        5,
        3,
    ));
    let nodes = classified(nodes);
    let rollup = build(
        &nodes,
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    assert_sums(&rollup, &nodes);
    // A scope lists the roots that hold its nodes, wherever the root's own node is
    // (#967): `orders` fails in `ingest` and holds the two assets of `model`.
    let held = |id: &str| -> Vec<(String, usize, usize)> {
        entry(&rollup, id)
            .held_by
            .iter()
            .map(|h| (h.root.clone(), h.nodes, h.cumulative_nodes))
            .collect()
    };
    assert_eq!(
        held("group:p.py:model"),
        [("failure:p.py:orders".to_string(), 2, 2)]
    );
    assert_eq!(
        held("group:p.py:ingest"),
        [
            ("failure:p.py:orders".to_string(), 1, 1),
            ("no_schedule:p.py:inbox".to_string(), 1, 2)
        ]
    );
    assert_eq!(entry(&rollup, "group:p.py:model").not_fresh, 2);
    assert_eq!(
        entry(&rollup, ROOT_ID).held_by.first().map(|h| h.nodes),
        rollup.roots.first().map(|r| r.nodes)
    );
    // The root entry's list is the root list, in its order.
    assert_eq!(
        entry(&rollup, ROOT_ID)
            .held_by
            .iter()
            .map(|h| (h.root.as_str(), h.nodes, h.gap_seconds, h.unbounded))
            .collect::<Vec<_>>(),
        rollup
            .roots
            .iter()
            .map(|r| (r.id.as_str(), r.nodes, r.gap_seconds, r.unbounded))
            .collect::<Vec<_>>()
    );
    // The most nodes first, then by id. `orders` holds itself, `clean` and `scored`.
    let seen: Vec<_> = rollup
        .roots
        .iter()
        .filter(|r| r.kind == RootKind::Failure)
        .map(|r| {
            (
                r.id.as_str(),
                r.detail.as_str(),
                r.error_group.as_deref(),
                (r.nodes, r.assets),
                r.action.kind,
                r.action.command.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            (
                "failure:p.py:orders",
                "ValueError: 12 rows rejected",
                Some("ValueError: # rows rejected"),
                (3, 3),
                ActionKind::FixFailure,
                Some("barca get orders"),
            ),
            (
                "failure:q.py:audit",
                "ValueError: 7 rows rejected",
                Some("ValueError: # rows rejected"),
                (1, 0),
                ActionKind::FixFailure,
                Some("barca run audit"),
            ),
            (
                "failure:q.py:daily",
                "3 of 8 keys failed",
                None,
                (1, 1),
                ActionKind::FixFailure,
                Some("barca get daily"),
            ),
        ]
    );
    // A failure has no estimate: every node it holds is unbounded, and its cause failing.
    assert!(
        rollup
            .roots
            .iter()
            .filter(|r| r.kind == RootKind::Failure)
            .all(|r| r.unbounded == r.nodes && r.causes.failing == r.nodes)
    );
    // Each row names the root that holds it, and the roots' nodes are exactly those rows.
    let held: usize = rollup.roots.iter().map(|r| r.nodes).sum();
    assert_eq!(held, nodes.iter().filter(|n| n.root.is_some()).count());
    assert_eq!(
        nodes.iter().find(|n| n.id == "p.py:scored").unwrap().root,
        Some(Root::failure("p.py:orders"))
    );
    let root = rollup.root();
    assert_eq!(held, root.causes.total());
    let failing: usize = rollup
        .roots
        .iter()
        .filter(|r| r.kind == RootKind::Failure)
        .map(|r| r.nodes)
        .sum();
    assert_eq!(failing, root.health.failing + root.health.blocked);
    assert_eq!(failing, root.causes.failing);
}

#[test]
fn an_error_is_one_line_and_its_numbers_do_not_tell_groups_apart() {
    assert_eq!(
        headline("  \nValueError: bad\n  at x"),
        Some("ValueError: bad".into())
    );
    assert_eq!(
        headline("Traceback (most recent call last):\n  File \"a.py\", line 3\nKeyError: 'id'"),
        Some("KeyError: 'id'".into())
    );
    assert_eq!(
        headline("File \"a.py\", line 3"),
        Some("File \"a.py\", line 3".into())
    );
    assert_eq!(headline(" \n"), None);
    assert_eq!(
        error_group("row count fell 64% day over day"),
        error_group("row count fell 12% day over day")
    );
    assert_eq!(
        error_group("got 1,205.5 rows, 3 files."),
        "got # rows, # files."
    );
    assert_eq!(error_group("v1_2 at 10:42"), "v# at #:#");
    assert_eq!(error_group("no numbers"), "no numbers");
}

#[test]
fn the_counts_read_as_one_line_most_severe_first() {
    let (nodes, groups) = fixture();
    let rollup = build(
        &nodes,
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    assert_eq!(
        rollup.root().health.line(),
        "1 failing · 2 blocked · 3 never run · 1 ok"
    );
    assert_eq!(rollup.root().health.worst(), Some(Health::Failing));
    assert_eq!(HealthCounts::default().line(), "");
}

#[test]
fn fresh_by_is_the_latest_estimate_underneath_and_unbounded_counts_the_rest() {
    let (mut nodes, groups) = fixture();
    // Without estimates every node that is not fresh is unbounded, at every level.
    let rollup = build(
        &nodes,
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    let not_fresh = nodes.iter().filter(|n| !n.health.is_fresh()).count();
    assert!(not_fresh >= 2, "the fixture has nodes that are not fresh");
    assert_eq!(rollup.root().unbounded, not_fresh);
    assert_eq!(rollup.root().fresh_by, None);
    // Two of them get an estimate: the root carries the later one, and counts them out.
    let mut times = ["2026-11-17T15:00:20Z", "2026-11-17T15:04:05Z"].into_iter();
    for node in nodes.iter_mut().filter(|n| !n.health.is_fresh()).take(2) {
        node.expected_fresh_at = times.next().map(str::to_string);
    }
    let rollup = build(
        &nodes,
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    assert_eq!(rollup.root().unbounded, not_fresh - 2);
    assert_eq!(
        rollup.root().fresh_by.as_deref(),
        Some("2026-11-17T15:04:05Z")
    );
    // Every level is the sum, and the latest, of its children.
    let by_id: HashMap<&str, &RollupEntry> =
        rollup.entries.iter().map(|e| (e.id.as_str(), e)).collect();
    for entry in rollup.entries.iter().filter(|e| !e.children.is_empty()) {
        let children = entry.children.iter().map(|id| by_id[id.as_str()]);
        assert_eq!(
            entry.unbounded,
            children.clone().map(|c| c.unbounded).sum::<usize>(),
            "{}",
            entry.id
        );
        assert_eq!(
            entry.fresh_by,
            children.filter_map(|c| c.fresh_by.clone()).max(),
            "{}",
            entry.id
        );
    }
}

#[test]
fn the_wire_names_are_the_specified_ones() {
    let (nodes, groups) = fixture();
    let rollup = build(
        &nodes,
        &groups,
        &HashSet::new(),
        now(),
        Evidence::none(0),
        false,
    );
    let json = serde_json::to_value(&rollup).unwrap();
    let keys = |v: &serde_json::Value| -> Vec<String> {
        let mut k: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
        k.sort();
        k
    };
    assert_eq!(
        keys(&json),
        [
            "as_of",
            "data_coverage",
            "entries",
            "files",
            "kinds",
            "roots"
        ]
    );
    assert_eq!(
        keys(&json["files"][0]),
        [
            "asset_health",
            "assets",
            "causes",
            "file",
            "fresh",
            "health",
            "kinds",
            "nodes",
            "running",
            "worst"
        ]
    );
    assert_eq!(
        keys(&json["entries"][0]),
        [
            "also_in",
            "asset_causes",
            "asset_health",
            "assets",
            "causes",
            "children",
            "data_coverage",
            "fresh_by",
            "gap_seconds",
            "health",
            "held_by",
            "id",
            "kind",
            "label",
            "nodes",
            "not_fresh",
            "parent",
            "running",
            "split",
            "stale_since",
            "unbounded",
            "weight",
            "weights"
        ]
    );
    assert_eq!(json["entries"][0]["parent"], serde_json::Value::Null);
    assert_eq!(json["entries"][0]["kind"], "root");
    assert_eq!(
        keys(&json["entries"][0]["health"]),
        [
            "behind",
            "blocked",
            "failing",
            "never_run",
            "ok",
            "suspect",
            "undecided"
        ]
    );
    let scored = json["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["id"] == "p.py:scored")
        .unwrap();
    assert_eq!(
        scored["keys"],
        serde_json::json!({"failed": 0, "behind": 4, "ok": 6, "cause": "failing"})
    );
    assert_eq!(scored["kind"], "node");
    assert_eq!(
        keys(&json["roots"][0]),
        [
            "action",
            "assets",
            "causes",
            "detail",
            "error_group",
            "fresh_by",
            "gap_seconds",
            "id",
            "kind",
            "needs_someone",
            "node",
            "nodes",
            "stale_since",
            "unbounded",
            "weight"
        ]
    );
    assert_eq!(
        keys(&json["entries"][0]["weights"]),
        [
            "catching_up",
            "failing",
            "fresh",
            "no_refresh_path",
            "overdue",
            "queued",
            "undecided"
        ]
    );
    assert_eq!(json["roots"][0]["kind"], "failure");
    assert_eq!(
        json["roots"][0]["action"],
        serde_json::json!(
            {"kind": "fix_failure", "command": "barca get orders", "run_once": null, "estimated_seconds": null}
        )
    );
    assert_eq!(
        keys(&json["entries"][0]["causes"]),
        [
            "catching_up",
            "failing",
            "no_refresh_path",
            "overdue",
            "queued",
            "undecided"
        ]
    );
    assert_eq!(
        keys(&json["entries"][0]["asset_causes"]),
        keys(&json["entries"][0]["causes"])
    );
    // Every kind and action is spelled as the specification names it.
    for (kind, name) in [
        (RootKind::SensorValue, "sensor_value"),
        (RootKind::Code, "code"),
        (RootKind::Env, "env"),
        (RootKind::Input, "input"),
        (RootKind::NeverRun, "never_run"),
        (RootKind::NoSchedule, "no_schedule"),
        (RootKind::SchedulePaused, "schedule_paused"),
        (RootKind::SchedulerOff, "scheduler_off"),
        (RootKind::Failure, "failure"),
        (RootKind::Queue, "queue"),
        (RootKind::Undecided, "undecided"),
    ] {
        assert_eq!(serde_json::json!(kind), name);
        assert_eq!(kind.as_str(), name);
    }
    for (action, name) in [
        (ActionKind::Wait, "wait"),
        (ActionKind::Run, "run"),
        (ActionKind::AddSchedule, "add_schedule"),
        (ActionKind::ResumeSchedule, "resume_schedule"),
        (ActionKind::StartServer, "start_server"),
        (ActionKind::FixFailure, "fix_failure"),
        (ActionKind::RaiseMaxRuns, "raise_max_runs"),
    ] {
        assert_eq!(serde_json::json!(action), name);
        assert_eq!(action.as_str(), name);
    }
    for cause in Cause::ALL {
        assert_eq!(serde_json::json!(cause), cause.as_str());
    }
    let back: Rollup = serde_json::from_value(json).unwrap();
    assert_eq!(back, rollup);
}

/// #1028: the order of a root list is the weight held; among roots that hold the same
/// weight a failure comes first, then the most nodes, the largest gap and the id.
#[test]
fn roots_rank_by_weight_then_failures_first() {
    let r = |weight, failure, nodes, gap, id| Rank {
        scheduler: false,
        needs: true,
        weight,
        failure,
        nodes,
        gap,
        id,
    };
    let mut list = [
        r(12, false, 6, 0, "queue:a"),
        r(12, false, 2, 900, "no_schedule:b"),
        r(12, true, 2, 0, "failure:c"),
        r(90, false, 15, 0, "no_schedule:d"),
        r(12, false, 2, 900, "code:e"),
        r(12, false, 2, 60, "input:f"),
    ];
    list.sort_by(|a, b| {
        rank(
            r(a.weight, a.failure, a.nodes, a.gap, a.id),
            r(b.weight, b.failure, b.nodes, b.gap, b.id),
        )
    });
    assert_eq!(
        list.iter().map(|r| r.id).collect::<Vec<_>>(),
        [
            "no_schedule:d",
            "failure:c",
            "queue:a",
            "code:e",
            "no_schedule:b",
            "input:f"
        ]
    );
    // A node's weight is its cause's, a fresh node's is 1.
    assert_eq!(
        Cause::ALL.map(Cause::weight),
        [6, 6, 6, 2, 2, 2],
        "failing, overdue, no refresh path; queued, undecided, catching up"
    );
    assert_eq!(FRESH_WEIGHT, 1);
}
