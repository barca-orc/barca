//! The rollup (`specs/behavior/health.md`, "Rollup"): one tree over the rows of a status
//! result, root → group → … → node, with nodes in no group under their source file. Every
//! node has exactly one parent, so every level is the exact sum of its children and no two
//! surfaces can disagree about a scope: `GET /state/rollup`, `barca status --rollup` and the
//! web UI's health map, bars, group rows, causes list and failures view all read this one
//! response.
//!
//! This is classification: it reads rows [`crate::health::classify`] has filled, the groups
//! of the graph and which nodes a run is working on, and writes nothing.
//!
//! Both units are always present: `nodes` and `health` count every node, `assets` and
//! `asset_health` count assets only (tasks and sensors are nodes, not assets).
//!
//! The same counts are kept by cause (`causes`, `asset_causes`), with the freshness gap
//! (`gap_seconds`) and how many nodes have no estimate (`unbounded`); [`Sums::add`] is the one
//! place a level adds up its children.
//!
//! [`roots`] is the to-do list: each row's `root` ([`crate::health::Root`]) names what holds
//! it, so the list is the rows grouped by `root.id`, each with what it holds and the action
//! that clears it.

use crate::estimates::Evidence;
pub use crate::views::{
    ActionKind, CauseCounts, EntryKind, FRESH_WEIGHT, HealthCounts, HeldBy, HeldSplit, KeyCounts,
    KindCounts, KindRollup, ROOT_ID, RollupEntry, Weights,
};
use crate::views::{
    DataCoverage, Health, NodeStatus, RootKind, Sums, last_attempt_failed, latest, oldest,
};
use barca_model::ir::NodeGroup;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

/// What clears a root, and what that costs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct RootAction {
    pub kind: ActionKind,
    /// The `barca` command that clears the root, when one does; `null` when the action is
    /// not a command (waiting, a schedule to declare, a server setting).
    pub command: Option<String>,
    /// The typical compute time of the nodes the root holds, whole seconds: the sum of
    /// their typical step durations (a partitioned node once per key without a result; a
    /// node without samples takes the project's median). `null` when none has a sample.
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub estimated_seconds: Option<u64>,
    /// The `barca` command that brings what the root holds up to date once, now, where
    /// `command` is `null` because what clears the root is a declaration (`add_schedule`):
    /// the chain is fresh after it and falls behind again at the next change. `null` for
    /// every other action.
    #[serde(default)]
    pub run_once: Option<String>,
}

/// One upstream fact and what it holds: every node whose `root.id` is this root's.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct RollupRoot {
    /// `<kind>:<node id>`: the `root.id` of every row it holds.
    pub id: String,
    pub kind: RootKind,
    /// The node the fact is about: the failing node, the sensor, the node whose code
    /// changed, the scheduled node.
    pub node: String,
    /// The fact in a line: a failure's error headline as recorded, what changed, why no
    /// tick comes, how long its ticks wait for a run slot.
    pub detail: String,
    /// A failure's error headline with its numbers replaced by `#`: failure roots sharing one
    /// are shown as one entry. `null` for every other kind and when no error was recorded.
    pub error_group: Option<String>,
    /// Nodes it holds.
    pub nodes: usize,
    /// Of them, assets.
    pub assets: usize,
    /// The nodes it holds, by cause.
    #[serde(default)]
    pub causes: CauseCounts,
    /// The freshness gap it holds, node-seconds: the sum of its nodes' `gap_seconds`.
    #[serde(default)]
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub gap_seconds: i64,
    /// Of its nodes, those with no `expected_fresh_at`: their gap grows until someone acts.
    #[serde(default)]
    pub unbounded: usize,
    /// The weight of the nodes it holds: what each part of `roots` is ranked by
    /// ([`CauseCounts::weight`]).
    #[serde(default)]
    pub weight: usize,
    /// The oldest `stale_since` among its nodes (RFC 3339, UTC): since when the first of
    /// them has been out of date. `null` when none has one recorded.
    #[serde(default)]
    pub stale_since: Option<String>,
    /// The latest `expected_fresh_at` among its nodes: when the ones with an estimate are
    /// all expected fresh. `null` when none has one (`unbounded` is all of them).
    #[serde(default)]
    pub fresh_by: Option<String>,
    /// Whether it needs someone: its action is neither `wait` nor `run_by_hand`
    /// ([`ActionKind::needs_someone`]). `roots` lists the ones that do first.
    #[serde(default)]
    pub needs_someone: bool,
    /// What clears it.
    pub action: RootAction,
}

/// One source file's nodes, summed: every node of the file in scope, in whichever group it
/// sits. The tree has a `file` entry only for the nodes of a file that are in no group, so a
/// surface that lists files (the web UI's sidebar) reads these.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct FileRollup {
    /// The source file, as node ids name it.
    pub file: String,
    /// Its nodes in scope.
    pub nodes: usize,
    /// Of them, assets.
    pub assets: usize,
    /// Of them, nodes a run is working on now.
    pub running: usize,
    /// Its nodes by health.
    pub health: HealthCounts,
    /// Its assets by health.
    pub asset_health: HealthCounts,
    /// The most severe health among its nodes.
    pub worst: Health,
    /// Its nodes that are not fresh, by cause: the first with a node, in the served order of
    /// the causes, is the one word and colour a line about the file shows.
    #[serde(default)]
    pub causes: CauseCounts,
    /// Its nodes that are fresh: no cause. With `causes` they add up to `nodes`.
    #[serde(default)]
    pub fresh: usize,
    /// Its nodes by kind: how many of each are fresh and how many have each cause.
    #[serde(default)]
    pub kinds: KindRollup,
}

/// `GET /state/rollup` and `barca status --rollup --json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct Rollup {
    /// When the rows were classified: RFC 3339 UTC.
    pub as_of: String,
    /// Every entry, the root first, then depth first in `children` order.
    pub entries: Vec<RollupEntry>,
    /// What holds the nodes that are not fresh: the roots that need someone first, then the
    /// ones in hand; in each part the most weight held first, a failure first among equals,
    /// then nodes held, gap held and id.
    pub roots: Vec<RollupRoot>,
    /// The root entry's data coverage.
    pub data_coverage: DataCoverage,
    /// Each source file in scope with its nodes summed, by file path.
    #[serde(default)]
    pub files: Vec<FileRollup>,
    /// Every node in scope by kind (asset, task, sensor): how many of each are fresh and how
    /// many have each cause. What a list of one kind counts its filters with.
    #[serde(default)]
    pub kinds: KindRollup,
}

impl Rollup {
    /// The root entry.
    pub fn root(&self) -> &RollupEntry {
        &self.entries[0]
    }
}

/// The source file of a node id: what is before its last `:`.
fn source_file(id: &str) -> &str {
    id.rsplit_once(':').map_or(id, |(file, _)| file)
}

/// A node's own entry.
///
/// `unbounded` and `fresh_by` are read off the row's times (#962), `causes` and
/// `gap_seconds` off the row's own (#963).
fn leaf(node: &NodeStatus, running: bool) -> RollupEntry {
    let mut entry = RollupEntry::inner(node.id.clone(), EntryKind::Node, node.name.clone());
    let asset = node.kind == "asset";
    entry.nodes = 1;
    entry.assets = usize::from(asset);
    entry.running = usize::from(running);
    *entry.health.slot(node.health) = 1;
    if asset {
        *entry.asset_health.slot(node.health) = 1;
    }
    entry.data_coverage = DataCoverage::of(std::slice::from_ref(node));
    if let Some(cause) = node.cause {
        *entry.causes.slot(cause) = 1;
        if asset {
            *entry.asset_causes.slot(cause) = 1;
        }
    }
    entry.not_fresh = usize::from(node.cause.is_some());
    entry.weigh();
    entry.stale_since.clone_from(&node.stale_since);
    entry.gap_seconds = node.gap_seconds;
    entry.unbounded = usize::from(!node.health.is_fresh() && node.expected_fresh_at.is_none());
    entry.fresh_by.clone_from(&node.expected_fresh_at);
    entry.keys = node
        .partitions
        .as_ref()
        .filter(|p| node.partitioned && p.total > 0)
        .map(|p| KeyCounts {
            failed: p.failed,
            behind: p.total.saturating_sub(p.cached).saturating_sub(p.failed),
            ok: p.cached,
            cause: node.cause,
        });
    entry
}

/// The group each node sits under in the rollup: the first group, by group id, that declares
/// it. The same rule [`build`] places a node by, for a caller that has no status rows (a run
/// in progress counting its nodes by group, [`crate::run_list::run_now`]).
pub fn node_groups(groups: &[NodeGroup]) -> HashMap<&str, &NodeGroup> {
    let ids: HashSet<&str> = groups.iter().map(|g| g.id.as_str()).collect();
    let by_id: BTreeMap<&str, &NodeGroup> = groups.iter().map(|g| (g.id.as_str(), g)).collect();
    let mut out = HashMap::new();
    for group in by_id.values() {
        for member in &group.members {
            if !ids.contains(member.as_str()) {
                out.entry(member.as_str()).or_insert(*group);
            }
        }
    }
    out
}

/// Each source file of `nodes`, summed, by file path.
fn files(nodes: &[NodeStatus], running: &HashSet<String>) -> Vec<FileRollup> {
    let mut out: BTreeMap<&str, FileRollup> = BTreeMap::new();
    for node in nodes {
        let file = source_file(&node.id);
        let sums = out.entry(file).or_insert_with(|| FileRollup {
            file: file.to_string(),
            nodes: 0,
            assets: 0,
            running: 0,
            health: HealthCounts::default(),
            asset_health: HealthCounts::default(),
            worst: Health::Ok,
            causes: CauseCounts::default(),
            fresh: 0,
            kinds: KindRollup::default(),
        });
        sums.kinds.count(node);
        match node.cause {
            Some(cause) => *sums.causes.slot(cause) += 1,
            None => sums.fresh += 1,
        }
        sums.nodes += 1;
        sums.running += usize::from(running.contains(&node.id));
        *sums.health.slot(node.health) += 1;
        if node.kind == "asset" {
            sums.assets += 1;
            *sums.asset_health.slot(node.health) += 1;
        }
    }
    out.into_values()
        .map(|mut f| {
            f.worst = f.health.worst().unwrap_or(Health::Ok);
            f
        })
        .collect()
}

/// Whether `ancestor` is `id` or above it.
fn is_above(parent: &HashMap<String, String>, ancestor: &str, id: &str) -> bool {
    let mut at = Some(id);
    let mut steps = 0;
    while let Some(here) = at {
        if here == ancestor {
            return true;
        }
        steps += 1;
        if steps > parent.len() + 1 {
            return true;
        }
        at = parent.get(here).map(String::as_str);
    }
    false
}

/// The rollup of `nodes`, which [`crate::health::classify`] has filled: one status result's
/// rows (a scope with its upstream cone). `groups` are the graph's; a group with no node in
/// scope is left out. `running` holds the nodes a run is working on. A node (or group)
/// declared in several groups sits under the first by group id.
///
/// `evidence` is what the rows were classified with: the root list reads the schedules, the
/// typical durations and `max_runs` from it. `server`: a server answers, so a root's command
/// names `--server`.
pub fn build(
    nodes: &[NodeStatus],
    groups: &[NodeGroup],
    running: &HashSet<String>,
    as_of: chrono::DateTime<chrono::Utc>,
    evidence: Evidence<'_>,
    server: bool,
) -> Rollup {
    let mut entries: HashMap<String, RollupEntry> = nodes
        .iter()
        .map(|n| (n.id.clone(), leaf(n, running.contains(&n.id))))
        .collect();
    let by_id: BTreeMap<&str, &NodeGroup> = groups.iter().map(|g| (g.id.as_str(), g)).collect();

    // Parents: groups in id order claim their members, so the first by id wins.
    let mut parent: HashMap<String, String> = HashMap::new();
    let mut also_in: HashMap<String, Vec<String>> = HashMap::new();
    for (id, group) in &by_id {
        for member in &group.members {
            let known = entries.contains_key(member) || by_id.contains_key(member.as_str());
            if !known || is_above(&parent, member, id) {
                continue;
            }
            match parent.get(member) {
                // Declared again: it stays under the first group and names this one.
                Some(first) if first != id => {
                    let also = also_in.entry(member.clone()).or_default();
                    if !also.iter().any(|g| g == id) {
                        also.push((*id).to_string());
                    }
                }
                Some(_) => {}
                None => {
                    parent.insert(member.clone(), (*id).to_string());
                }
            }
        }
    }
    for id in by_id.keys() {
        let group = by_id[id];
        entries.insert(
            (*id).to_string(),
            RollupEntry::inner((*id).to_string(), EntryKind::Group, group.name.clone()),
        );
    }
    // Nodes in no group sit under their source file.
    for node in nodes {
        if parent.contains_key(&node.id) {
            continue;
        }
        let file = source_file(&node.id);
        let id = format!("file:{file}");
        entries
            .entry(id.clone())
            .or_insert_with(|| RollupEntry::inner(id.clone(), EntryKind::File, file.to_string()));
        parent.insert(node.id.clone(), id);
    }
    entries.insert(
        ROOT_ID.to_string(),
        RollupEntry::inner(ROOT_ID.to_string(), EntryKind::Root, "all".to_string()),
    );
    let ids: Vec<String> = entries
        .keys()
        .filter(|id| *id != ROOT_ID)
        .cloned()
        .collect();
    for id in ids {
        let above = parent
            .get(&id)
            .cloned()
            .unwrap_or_else(|| ROOT_ID.to_string());
        if let Some(entry) = entries.get_mut(&id) {
            entry.parent = Some(above.clone());
            entry.also_in = also_in.remove(&id).unwrap_or_default();
        }
        if let Some(entry) = entries.get_mut(&above) {
            entry.children.push(id);
        }
    }

    // Sums bottom-up, then each level's children in display order; an empty group is dropped.
    fn sum(id: &str, entries: &mut HashMap<String, RollupEntry>) {
        let children = std::mem::take(&mut entries.get_mut(id).expect("an entry").children);
        let mut kept = Vec::with_capacity(children.len());
        for child in children {
            sum(&child, entries);
            if entries[&child].nodes == 0 {
                entries.remove(&child);
                continue;
            }
            let summed = entries[&child].clone();
            entries.get_mut(id).expect("an entry").add(&summed);
            kept.push(child);
        }
        kept.sort_by(|a, b| {
            let (a, b) = (&entries[a], &entries[b]);
            a.health
                .worst()
                .cmp(&b.health.worst())
                .then(b.assets.cmp(&a.assets))
                .then_with(|| a.label.cmp(&b.label))
                .then_with(|| a.id.cmp(&b.id))
        });
        entries.get_mut(id).expect("an entry").children = kept;
    }
    sum(ROOT_ID, &mut entries);

    fn walk(id: &str, entries: &mut HashMap<String, RollupEntry>, out: &mut Vec<RollupEntry>) {
        let Some(entry) = entries.remove(id) else {
            return;
        };
        let children = entry.children.clone();
        out.push(entry);
        for child in children {
            walk(&child, entries, out);
        }
    }
    let mut ordered = Vec::with_capacity(entries.len());
    walk(ROOT_ID, &mut entries, &mut ordered);
    let data_coverage = ordered[0].data_coverage;
    // A group left out as empty is not named as another place a node is declared.
    let kept: HashSet<String> = ordered.iter().map(|e| e.id.clone()).collect();
    for entry in &mut ordered {
        entry.also_in.retain(|g| kept.contains(g));
    }
    // What each root holds under every scope: a node that is not fresh is counted under
    // each entry above it, so a level's roots are the exact sum of its children's.
    let above: HashMap<String, String> = ordered
        .iter()
        .filter_map(|e| Some((e.id.clone(), e.parent.clone()?)))
        .collect();
    let mut under: HashMap<&str, Vec<&NodeStatus>> = HashMap::new();
    for node in nodes.iter().filter(|n| n.root.is_some()) {
        // Its own entry first (for its `split`), then every entry above it.
        let mut at = Some(&node.id);
        while let Some(id) = at {
            under.entry(id.as_str()).or_default().push(node);
            at = above.get(id);
        }
    }
    let roots = roots(nodes, evidence, server);
    let actions = root_actions(&roots);
    for entry in &mut ordered {
        if let Some(rows) = under.remove(entry.id.as_str()) {
            entry.split = HeldSplit::of(rows.iter().copied(), &actions);
            // A node's root is on its row: its entry lists none.
            if entry.kind != EntryKind::Node {
                entry.held_by = held_by(rows, &actions);
            }
        }
    }
    Rollup {
        as_of: as_of.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        entries: ordered,
        roots,
        data_coverage,
        files: files(nodes, running),
        kinds: KindRollup::of(nodes),
    }
}

/// The root entry of `nodes` alone: every count of the scope, without the tree. What
/// `barca status --json` carries as `rollup`; `running` and `evidence` as in [`build`].
pub fn total(
    nodes: &[NodeStatus],
    running: &HashSet<String>,
    actions: &HashMap<String, ActionKind>,
) -> RollupEntry {
    let mut root = RollupEntry::inner(ROOT_ID.to_string(), EntryKind::Root, "all".to_string());
    for node in nodes {
        root.add(&leaf(node, running.contains(&node.id)));
    }
    root.split = HeldSplit::of(nodes, actions);
    root.held_by = held_by(nodes, actions);
    root
}

/// The action for each root id in the classified scope.
pub(crate) fn root_actions(roots: &[RollupRoot]) -> HashMap<String, ActionKind> {
    roots
        .iter()
        .map(|r| (r.id.clone(), r.action.kind))
        .collect()
}

/// What a root list is ranked by: whether the root needs someone, what it holds, and whether
/// it is a failure.
struct Rank<'a> {
    /// The scheduler root: nothing it holds clears until a scheduler runs, whatever else
    /// is wrong, so it comes before every other root.
    scheduler: bool,
    needs: bool,
    weight: usize,
    failure: bool,
    nodes: usize,
    gap: i64,
    id: &'a str,
}

/// The order of a root list: the roots that need someone before the ones in hand (a root
/// that only waits is nothing to do, however much it holds); in each part the most weight
/// held first (how far what the root holds is from fresh), a failure first among equals,
/// then the most nodes, the largest gap, and id.
fn rank(a: Rank<'_>, b: Rank<'_>) -> std::cmp::Ordering {
    b.scheduler
        .cmp(&a.scheduler)
        .then(b.needs.cmp(&a.needs))
        .then(b.weight.cmp(&a.weight))
        .then(b.failure.cmp(&a.failure))
        .then(b.nodes.cmp(&a.nodes))
        .then(b.gap.cmp(&a.gap))
        .then_with(|| a.id.cmp(b.id))
}

/// Whether a root id (`<kind>:<node id>`) is a failure's.
fn is_failure(root: &str) -> bool {
    root.starts_with("failure:")
}

/// What each root holds among `rows` (one scope's nodes), in the root list's order. `needs`:
/// the roots that need someone ([`root_actions`]).
fn held_by<'a>(
    rows: impl IntoIterator<Item = &'a NodeStatus>,
    actions: &HashMap<String, ActionKind>,
) -> Vec<HeldBy> {
    let mut held: BTreeMap<&str, HeldBy> = BTreeMap::new();
    for node in rows {
        let Some(root) = &node.root else { continue };
        let entry = held.entry(root.id.as_str()).or_insert_with(|| HeldBy {
            root: root.id.clone(),
            nodes: 0,
            assets: 0,
            causes: CauseCounts::default(),
            gap_seconds: 0,
            unbounded: 0,
            weight: 0,
            cumulative_nodes: 0,
            action_kind: actions[&root.id],
            stale_since: None,
            fresh_by: None,
        });
        entry.nodes += 1;
        entry.assets += usize::from(node.kind == "asset");
        if let Some(cause) = node.cause {
            *entry.causes.slot(cause) += 1;
        }
        entry.gap_seconds += node.gap_seconds;
        entry.unbounded += usize::from(node.expected_fresh_at.is_none());
        oldest(&mut entry.stale_since, node.stale_since.as_deref());
        latest(&mut entry.fresh_by, node.expected_fresh_at.as_deref());
    }
    let mut out: Vec<HeldBy> = held.into_values().collect();
    for entry in &mut out {
        entry.weight = entry.causes.weight();
    }
    fn key(h: &HeldBy) -> Rank<'_> {
        Rank {
            scheduler: h.root == RootKind::SchedulerOff.as_str(),
            needs: h.action_kind.needs_someone(),
            weight: h.weight,
            failure: is_failure(&h.root),
            nodes: h.nodes,
            gap: h.gap_seconds,
            id: &h.root,
        }
    }
    out.sort_by(|a, b| rank(key(a), key(b)));
    let mut so_far = 0;
    for entry in &mut out {
        so_far += entry.nodes;
        entry.cumulative_nodes = so_far;
    }
    out
}

/// A node as a `barca` command names it: its declared name, or its id when another node in
/// scope has the same name.
fn target<'a>(node: &'a NodeStatus, names: &HashMap<&str, usize>) -> &'a str {
    if names.get(node.name.as_str()).copied().unwrap_or(0) > 1 {
        &node.id
    } else {
        &node.name
    }
}

/// The roots of `nodes`: each `root` the rows name, with what it holds and what clears it.
/// The roots that need someone come first, then the ones in hand; in each part the most
/// weight held first, a failure first among equals; then nodes held, gap held and id.
/// `evidence` and `server` as in [`build`].
pub fn roots(nodes: &[NodeStatus], evidence: Evidence<'_>, server: bool) -> Vec<RollupRoot> {
    struct Held<'a> {
        root: RollupRoot,
        rows: Vec<&'a NodeStatus>,
    }
    let by_id: HashMap<&str, &NodeStatus> = nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    let mut held: BTreeMap<&str, Held<'_>> = BTreeMap::new();
    for node in nodes {
        let Some(root) = &node.root else { continue };
        let entry = held.entry(root.id.as_str()).or_insert_with(|| Held {
            root: RollupRoot {
                id: root.id.clone(),
                kind: root.kind,
                node: root.node.clone(),
                detail: String::new(),
                error_group: None,
                nodes: 0,
                assets: 0,
                causes: CauseCounts::default(),
                gap_seconds: 0,
                unbounded: 0,
                weight: 0,
                stale_since: None,
                fresh_by: None,
                needs_someone: false,
                action: RootAction {
                    kind: ActionKind::Wait,
                    command: None,
                    estimated_seconds: None,
                    run_once: None,
                },
            },
            rows: Vec::new(),
        });
        entry.root.nodes += 1;
        entry.root.assets += usize::from(node.kind == "asset");
        if let Some(cause) = node.cause {
            *entry.root.causes.slot(cause) += 1;
        }
        entry.root.gap_seconds += node.gap_seconds;
        entry.root.unbounded += usize::from(node.expected_fresh_at.is_none());
        oldest(&mut entry.root.stale_since, node.stale_since.as_deref());
        latest(&mut entry.root.fresh_by, node.expected_fresh_at.as_deref());
        entry.rows.push(node);
    }
    if held.is_empty() {
        return Vec::new();
    }
    let mut names: HashMap<&str, usize> = HashMap::new();
    for node in nodes {
        *names.entry(node.name.as_str()).or_default() += 1;
    }
    let durations = evidence.timing.durations;
    let default = crate::estimates::project_median(durations);
    let via = if server { " --server" } else { "" };
    let mut out: Vec<RollupRoot> = held
        .into_values()
        .map(|Held { mut root, rows }| {
            let about = by_id.get(root.node.as_str()).copied();
            let name = about.map_or_else(
                || barca_compile::targets::short_name(&root.node).to_string(),
                |n| target(n, &names).to_string(),
            );
            let schedule = evidence.path.schedules.get(&root.node);
            let (detail, error_group) = detail(&root, &name, about, schedule, evidence);
            let name = barca_store::text::shell_quote(&name);
            root.detail = detail;
            root.error_group = error_group;
            root.weight = root.causes.weight();
            // The command that computes everything the root holds: the held nodes nothing
            // else held reads (a run computes what is above its targets). Tasks are run,
            // never got.
            let run = |refresh: &str| {
                let ids: HashSet<&str> = rows.iter().map(|n| n.id.as_str()).collect();
                let read: HashSet<&str> = rows
                    .iter()
                    .flat_map(|n| n.inputs.iter().map(String::as_str))
                    .filter(|input| ids.contains(input))
                    .collect();
                let mut assets = Vec::new();
                let mut tasks = Vec::new();
                for node in rows.iter().filter(|n| !read.contains(n.id.as_str())) {
                    let targets = if node.kind == "task" {
                        &mut tasks
                    } else {
                        &mut assets
                    };
                    targets.push(target(node, &names));
                }
                let mut commands = Vec::new();
                for (verb, mut targets) in [("get", assets), ("run", tasks)] {
                    if !targets.is_empty() {
                        targets.sort_unstable();
                        commands.push(format!(
                            "barca {verb} {}{refresh}{via}",
                            barca_store::text::shell_quote(&targets.join(","))
                        ));
                    }
                }
                commands.join(" && ")
            };
            let overdue = root.causes.overdue > 0;
            let (kind, command) = match root.kind {
                RootKind::Failure => (
                    ActionKind::FixFailure,
                    Some(match about.map(|n| n.kind.as_str()) {
                        Some("task") => format!("barca run {name}{via}"),
                        _ => format!("barca get {name}{via}"),
                    }),
                ),
                RootKind::Queue => (
                    if schedule
                        .and_then(|s| s.standing.as_ref())
                        .is_some_and(|st| st.queue_bound)
                    {
                        ActionKind::RaiseMaxRuns
                    } else {
                        ActionKind::Wait
                    },
                    None,
                ),
                // One action whatever it holds: nothing under it moves until a scheduler runs.
                RootKind::SchedulerOff => {
                    (ActionKind::StartServer, Some("barca serve".to_string()))
                }
                // A paused node is resumed by name, a paused schedule by its scheduled node;
                // both pauses live on the server.
                RootKind::SchedulePaused => (
                    ActionKind::ResumeSchedule,
                    Some(if evidence.path.paused.contains(&root.node) {
                        format!("barca resume {name} --server")
                    } else {
                        format!("barca resume --schedule {name} --server")
                    }),
                ),
                RootKind::NoSchedule if evidence.path.pinned.contains(&root.node) => {
                    (ActionKind::Run, Some(format!("barca unpin {name}{via}")))
                }
                // Run by hand by declaration: nobody is asked to act. A run reads a `Manual`
                // node as it is unless it is named in `--refresh`, which also recomputes
                // what is below it; a task no schedule reaches is run with `barca run`.
                RootKind::NoSchedule if evidence.path.paths.is_manual(&root.node) => (
                    ActionKind::RunByHand,
                    Some(run(&format!(" --refresh {name}"))),
                ),
                RootKind::NoSchedule if about.is_some_and(|n| n.kind == "task") => {
                    (ActionKind::RunByHand, Some(run("")))
                }
                RootKind::NoSchedule => (ActionKind::AddSchedule, None),
                _ if overdue => (ActionKind::Run, Some(run(""))),
                _ => (ActionKind::Wait, None),
            };
            let sampled = rows.iter().any(|n| durations.contains_key(&n.id));
            root.needs_someone = kind.needs_someone();
            root.action = RootAction {
                kind,
                // What a missing schedule holds can still be computed once, by hand.
                run_once: (kind == ActionKind::AddSchedule).then(|| run("")),
                command,
                estimated_seconds: sampled.then(|| {
                    rows.iter()
                        .map(|n| crate::estimates::work(n, durations, default))
                        .sum::<f64>()
                        .ceil() as u64
                }),
            };
            root
        })
        .collect();
    fn key(r: &RollupRoot) -> Rank<'_> {
        Rank {
            scheduler: r.id == RootKind::SchedulerOff.as_str(),
            needs: r.needs_someone,
            weight: r.weight,
            failure: r.kind == RootKind::Failure,
            nodes: r.nodes,
            gap: r.gap_seconds,
            id: &r.id,
        }
    }
    out.sort_by(|a, b| rank(key(a), key(b)));
    out
}

/// A root's fact in a line, and a failure's error group. `name` is the root's node as a
/// command names it, `about` its row, `schedule` its schedule when it is a scheduled node.
fn detail(
    root: &RollupRoot,
    name: &str,
    about: Option<&NodeStatus>,
    schedule: Option<&crate::refresh_path::PathSchedule>,
    evidence: Evidence<'_>,
) -> (String, Option<String>) {
    use barca_store::text::span;
    let standing = schedule.and_then(|s| s.standing.as_ref());
    let line = match root.kind {
        RootKind::Failure => {
            return match about.filter(|n| last_attempt_failed(n)) {
                Some(node) => failure_detail(node),
                // A schedule held after `max_failures` failed ticks.
                None => (
                    format!("{name}'s schedule is held after repeated failed ticks"),
                    None,
                ),
            };
        }
        RootKind::SensorValue => format!("{name} observed a new value"),
        RootKind::Code => format!("the code of {name} changed"),
        RootKind::Env => format!("an environment variable that {name} declares changed"),
        RootKind::Input => match about.is_some_and(|n| n.health.is_fresh()) {
            true => format!("{name} has a newer result than what reads it"),
            false => format!("{name} is out of date against what it reads"),
        },
        RootKind::NeverRun => match about.is_some_and(|n| n.health == Health::NeverRun) {
            true => format!("{name} has never run"),
            false => format!("{name} has keys that never ran"),
        },
        RootKind::NoSchedule if evidence.path.pinned.contains(&root.node) => {
            format!("{name} is pinned: every run reads its pinned result")
        }
        RootKind::NoSchedule if evidence.path.paths.is_manual(&root.node) => {
            match about.is_some_and(|n| n.health == Health::NeverRun) {
                true => format!("{name} is Manual and has not run yet: no tick computes it"),
                false => format!("{name} is Manual: no tick computes it"),
            }
        }
        RootKind::NoSchedule if about.is_some_and(|n| n.kind == "task") => {
            match about.is_some_and(|n| n.health == Health::NeverRun) {
                true => format!(
                    "{name} is a task with no schedule and has not run yet: it runs when someone runs it"
                ),
                false => format!("{name} is a task with no schedule: it runs when someone runs it"),
            }
        }
        RootKind::NoSchedule => format!("no tick reaches {name}"),
        RootKind::SchedulePaused if evidence.path.paused.contains(&root.node) => {
            format!("{name} is paused: every tick skips it")
        }
        RootKind::SchedulePaused => format!("{name}'s schedule is paused"),
        RootKind::SchedulerOff => scheduler_detail(evidence),
        RootKind::Queue => {
            let slots = match evidence.timing.max_runs {
                Some(n) => format!("max_runs is {n}"),
                None => "max_runs limits the runs at once".to_string(),
            };
            match standing {
                Some(st) if st.queue_bound => format!(
                    "{name}'s ticks wait about {} for a run slot, every {}: {slots}",
                    span(st.typical_queue_wait_seconds.ceil() as i64),
                    span(st.interval_seconds.unwrap_or(0)),
                ),
                _ => format!("a tick of {name} is waiting for a run slot: {slots}"),
            }
        }
        RootKind::Undecided => format!("barca cannot decide {name} until a run reports"),
    };
    (line, None)
}

/// The scheduler root's fact: that no scheduler is running and since when, how many
/// schedules that leaves unfired and how many of them have already missed a slot. Where a
/// scheduler runs and does not serve some schedules, those.
fn scheduler_detail(evidence: Evidence<'_>) -> String {
    use barca_store::text::span;
    let schedules = evidence.path.schedules;
    let off: Vec<(&String, &crate::refresh_path::PathSchedule)> =
        schedules.iter().filter(|(_, s)| s.off()).collect();
    let count = |n: usize| format!("{n} schedule{}", if n == 1 { "" } else { "s" });
    let missed = off.iter().filter(|(_, s)| s.unserved()).count();
    let unfired = match missed {
        0 => format!("{} will not fire", count(off.len())),
        n if n == off.len() => format!("{} missed a slot", count(n)),
        n => format!("{} will not fire, {n} missed a slot", count(off.len())),
    };
    // A scheduler fires other schedules: these are ones it does not serve.
    if schedules.values().any(|s| s.live) {
        let mut names: Vec<&str> = off
            .iter()
            .map(|(id, _)| barca_compile::targets::short_name(id))
            .collect();
        names.sort_unstable();
        let more = names.len().saturating_sub(3);
        let mut list = names.into_iter().take(3).collect::<Vec<_>>().join(", ");
        if more > 0 {
            list.push_str(&format!(" and {more} more"));
        }
        return format!("the running scheduler does not fire {list}: {unfired}");
    }
    match off.iter().filter_map(|(_, s)| s.off_since).max() {
        Some(since) => format!(
            "the scheduler is not running: no sign of it for {}, {unfired}",
            span(evidence.now - since)
        ),
        None => format!("no scheduler has run for this project: {unfired}"),
    }
}

/// A failing node's error in a line, and the group it shares with errors that differ only in
/// their numbers. A node whose keys failed with no error of its own says how many keys.
fn failure_detail(node: &NodeStatus) -> (String, Option<String>) {
    let error = node
        .last_materialization
        .as_ref()
        .filter(|m| m.status == "failed")
        .and_then(|m| m.error.as_deref())
        .unwrap_or("");
    if let Some(line) = headline(error) {
        let group = error_group(&line);
        return (line, Some(group));
    }
    match node.partitions.as_ref().filter(|p| p.failed > 0) {
        Some(p) => (format!("{} of {} keys failed", p.failed, p.total), None),
        None => ("failed, with no error recorded".to_string(), None),
    }
}

/// An error's one line: its first, or a bare traceback's last; no frames. `None` for an empty
/// error.
pub fn headline(error: &str) -> Option<String> {
    let mut lines = error.lines().map(str::trim).filter(|l| !l.is_empty());
    let first = lines.next()?;
    // A bare traceback says what went wrong on its last line, not its first.
    let bare =
        first.starts_with("Traceback (most recent call last)") || first.starts_with("File \"");
    Some(
        if bare {
            lines.next_back().unwrap_or(first)
        } else {
            first
        }
        .to_string(),
    )
}

/// `headline` with each number replaced by `#`, so `row count fell 64% day over day` and
/// `… 12% …` are one group. A number is a run of digits with `,`, `.` or `_` inside it.
pub fn error_group(headline: &str) -> String {
    let chars: Vec<char> = headline.chars().collect();
    let mut out = String::with_capacity(headline.len());
    let mut i = 0;
    while i < chars.len() {
        if !chars[i].is_ascii_digit() {
            out.push(chars[i]);
            i += 1;
            continue;
        }
        let mut end = i;
        let mut j = i;
        while j < chars.len() && (chars[j].is_ascii_digit() || matches!(chars[j], ',' | '.' | '_'))
        {
            if chars[j].is_ascii_digit() {
                end = j;
            }
            j += 1;
        }
        out.push('#');
        i = end + 1;
    }
    out
}

#[cfg(test)]
mod tests;
