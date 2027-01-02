//! Freshness at run time (RFC-0008): what `Always` and `Manual` do.
//!
//! - A scheduled tick brings its node up to date and then, in the same run, every `Always` node
//!   below it and below every unscheduled sensor the run polls ([`tick_targets`],
//!   [`followers`]).
//! - `Manual` pins itself: a `Manual` asset or task that a run reads but was not asked for is
//!   served from its latest successful result, not recomputed ([`walk_with`], [`load_pins`]). One
//!   that has never been computed blocks what reads it.
//! - Under a tick, a task other than the scheduled one fires only when it is out of date: when
//!   its last successful run used other versions of its inputs, or a task it reads has run
//!   successfully since ([`crate::cache::decide_step`]).

use crate::cache::{CachePolicy, compute_run_hash_with};
use barca_compile::targets::{refresh_name_matches, short_name};
use barca_db::db;
use barca_model::Freshness;
use barca_model::NodeKind;
use barca_model::dag::Dag;
use std::collections::{HashMap, HashSet, VecDeque};

mod planned;
pub(crate) use crate::pin::pins_itself;
pub use crate::pin::{Pin, pin_lost};
pub use planned::{Planned, pin_manual};
pub(crate) use planned::{capture_pins, pin_manual_with_snapshot};

/// `Schedule(cron)` without `max_failures=`: consecutive failed ticks before the schedule is
/// skipped and reported `failing`.
pub(crate) const DEFAULT_MAX_FAILURES: u32 = 5;

/// The freshness rules a run follows, besides its cache policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunRules {
    /// Read a `Manual` asset or task that is not a target and not named in `--refresh` as it
    /// is, instead of recomputing it (`barca get`, `barca run` and ticks).
    pub pin_manual: bool,
    /// Hold paused nodes even outside a scheduled tick (server requests).
    pub hold_paused: bool,
    /// Explicit server request may run paused targets, while still holding paused inputs.
    pub allow_paused_targets: bool,
    /// A tick of this scheduled node: every other task fires only when it is out of date.
    pub tick: Option<String>,
    /// `barca status` and `GET /state` ([`RunRules::status`]): decide every node on its own,
    /// held ones included, and decide what reads a held node (a `Manual` asset or task, an
    /// asset pinned with `barca pin`) against the result a run would read: its latest
    /// successful one, or its pinned one (#985).
    pub status: bool,
}

impl RunRules {
    /// `barca get` / `barca run`: a stale `Manual` upstream is read as it is.
    pub fn request() -> Self {
        RunRules {
            pin_manual: true,
            hold_paused: false,
            allow_paused_targets: false,
            tick: None,
            status: false,
        }
    }

    /// `barca status` and `GET /state`: every node is decided, nothing is skipped because a
    /// run would not walk past a held node, and what is below a held node is decided as
    /// [`RunRules::request`] decides it. So the held node reads `stale` when its own code or
    /// inputs moved on, and what reads it reads the state a `get` or a tick would find.
    pub fn status() -> Self {
        RunRules {
            pin_manual: false,
            hold_paused: false,
            allow_paused_targets: false,
            tick: None,
            status: true,
        }
    }

    /// A tick of `scheduled` under `barca serve`.
    pub fn tick(scheduled: &str) -> Self {
        RunRules {
            pin_manual: true,
            hold_paused: false,
            allow_paused_targets: false,
            tick: Some(scheduled.to_string()),
            status: false,
        }
    }
}

/// The `Always` nodes below `from`, in dependency order: what a tick brings up to date because
/// it is below its scheduled node, or below a sensor the tick polls ([`tick_targets`]). The walk
/// goes on past a `Manual` asset or task, which is not reconciled (it is refreshed by hand) but
/// does not wall off what is below it: that is reconciled against the `Manual` node's current
/// result, so it is recomputed (or fires) once the `Manual` node is refreshed. A `Schedule`
/// node stops the walk: it is updated on its own ticks. So does a `Manual` sensor that is below
/// `from`: nothing is reached through it (it is a start of its own when the tick polls it). It
/// depends on the DAG alone.
pub fn followers(dag: &Dag, from: &str) -> Vec<String> {
    let mut reached: Vec<&str> = Vec::new();
    follow(dag, from, &mut HashSet::new(), &mut reached);
    dag.order_for(reached.iter().copied())
        .into_iter()
        .map(str::to_string)
        .collect()
}

/// Push onto `reached` the `Always` nodes below `from` ([`followers`]) that no earlier call
/// with the same `seen` went through. `seen` are the nodes already looked at going down: what
/// is below one of them was reached then, by the same rules.
fn follow<'a>(
    dag: &'a Dag,
    from: &'a str,
    seen: &mut HashSet<&'a str>,
    reached: &mut Vec<&'a str>,
) {
    let mut queue: VecDeque<&str> = VecDeque::from([from]);
    while let Some(id) = queue.pop_front() {
        for down in dag.downstream(id) {
            let Some(node) = dag.get_node(down) else {
                continue;
            };
            if down == from || !seen.insert(down) {
                continue;
            }
            match node.decl.freshness {
                Freshness::Always => {
                    reached.push(down);
                    queue.push_back(down);
                }
                Freshness::Manual if node.kind() != NodeKind::Sensor => queue.push_back(down),
                Freshness::Manual | Freshness::Schedule(_) => {}
            }
        }
    }
}

/// How the ticks of one schedule reach a node ([`tick_reach`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reach {
    /// A target of the tick ([`tick_targets`]): the scheduled node, an `Always` node below it,
    /// or an `Always` node below an unscheduled sensor the tick polls. Every tick brings it up
    /// to date.
    Target,
    /// Not a target, but something a target reads ([`walk_with`] from the targets): a sensor
    /// is polled, an asset is computed when it has no cached result for its current run hash,
    /// a task fires when it is out of date. An input that is not a sensor does not carry the
    /// tick to what else reads it.
    Input,
}

/// The targets of a tick of `scheduled`, in the order the run names them: the scheduled node,
/// then, in dependency order, the `Always` nodes below it and below every unscheduled sensor
/// the run polls ([`followers`] of each). This is the scheduler's own list
/// (`ScheduledJob::targets`).
///
/// A run polls every sensor in its targets' input cone ([`walk_with`]), whatever the sensor's
/// freshness, and a poll that returns a new value changes the run hash of everything below the
/// sensor. So the `Always` nodes below a polled `Manual` or `Always` sensor are targets too
/// (#978): no tick is started for such a sensor, and without this nothing would ever bring
/// them up to date. Those targets have inputs of their own, whose sensors are polled and
/// followed in turn, until the set stops growing. A polled sensor with a `Schedule` of its own
/// is not followed: what is below it is a target of the sensor's own ticks, so it is out of
/// date for at most one of the sensor's intervals, and two schedules do not both compute it.
/// The set is static: it is the same whether or not a sensor's value changed, and an unchanged
/// value costs cache checks.
///
/// The cone here is the DAG's: at run time a pinned asset and a paused node also stop the
/// upstream walk, so a tick can poll fewer sensors than this follows. Every unscheduled sensor
/// it does poll is one of these.
pub fn tick_targets(dag: &Dag, scheduled: &str) -> Vec<String> {
    let Some(start) = dag.get_node(scheduled).map(|n| n.id.as_str()) else {
        return vec![scheduled.to_string()];
    };
    // One pass, each node looked at once going down (`seen`) and once going up (`cone`):
    // `reached` are the targets found, `up` the nodes whose inputs are still to be walked.
    let mut seen: HashSet<&str> = HashSet::new();
    let mut reached: Vec<&str> = Vec::new();
    let mut cone: HashSet<&str> = HashSet::from([start]);
    let mut up: Vec<&str> = vec![start];
    let mut walked = 0;
    follow(dag, start, &mut seen, &mut reached);
    loop {
        // Every target found so far is planned, with its inputs.
        for &id in &reached[walked..] {
            if cone.insert(id) {
                up.push(id);
            }
        }
        walked = reached.len();
        let Some(id) = up.pop() else {
            break;
        };
        // The upstream walk of a run ([`walk_with`]): a `Manual` asset or task is read as it
        // is, and what is above it is not planned. (No target is one: the scheduled node has a
        // `Schedule` and the rest are `Always`.)
        if pins_itself(dag, id) {
            continue;
        }
        for input in dag.upstream(id) {
            if !cone.insert(input) {
                continue;
            }
            up.push(input);
            // Polled by the run. A sensor with a `Schedule` of its own is followed by its own
            // ticks.
            if dag.get_node(input).is_some_and(|n| {
                n.kind() == NodeKind::Sensor && !matches!(n.decl.freshness, Freshness::Schedule(_))
            }) {
                follow(dag, input, &mut seen, &mut reached);
            }
        }
    }
    std::iter::once(start)
        .chain(
            dag.order_for(reached.iter().copied())
                .into_iter()
                .filter(|id| *id != start),
        )
        .map(str::to_string)
        .collect()
}

/// For each node some tick reaches, the schedules whose ticks do, and how ([`Reach`]), sorted
/// by schedule. `scheduled` are the scheduled nodes (the jobs of
/// [`crate::schedule::jobs_from_dag`]). A node that is not a key, or is one only as an
/// [`Reach::Input`], has no refresh path: no tick brings it up to date. That is a `Manual`
/// asset or task (a tick reads it as it is), and an `Always` node that is neither below a
/// scheduled node nor below an unscheduled sensor some tick polls.
///
/// It depends on the DAG alone. At run time a pinned asset (`barca pin`) and a paused node are
/// also read as they are, and what is above them is not walked.
pub fn tick_reach<'a>(
    dag: &Dag,
    scheduled: impl IntoIterator<Item = &'a str>,
) -> std::collections::BTreeMap<String, Vec<(String, Reach)>> {
    let mut reach: std::collections::BTreeMap<String, Vec<(String, Reach)>> = Default::default();
    let mut scheduled: Vec<&str> = scheduled.into_iter().collect();
    scheduled.sort_unstable();
    scheduled.dedup();
    let none = HashSet::new();
    for job in scheduled {
        let targets = tick_targets(dag, job);
        let refs: Vec<&str> = targets.iter().map(String::as_str).collect();
        let walk = walk_with(dag, &refs, &CachePolicy::CacheAware, &none, true, &none);
        let refs: HashSet<&str> = refs.into_iter().collect();
        let stops: HashSet<&str> = walk.stops.iter().map(String::as_str).collect();
        for id in walk.cone {
            let how = if refs.contains(id) {
                Reach::Target
            } else if stops.contains(id) {
                continue;
            } else {
                Reach::Input
            };
            reach
                .entry(id.to_string())
                .or_default()
                .push((job.to_string(), how));
        }
    }
    reach
}

/// Whether `policy` recomputes `id` whatever its cache (`--refresh-all`, or named in
/// `--refresh`).
fn refreshed(policy: &CachePolicy, id: &str) -> bool {
    match policy {
        CachePolicy::CacheAware => false,
        CachePolicy::RefreshAll { .. } => true,
        CachePolicy::RefreshSelective { names, .. } => {
            names.iter().any(|name| refresh_name_matches(id, name))
        }
    }
}

/// What a request for `targets` reads: its cone, walking upstream from the targets but not past
/// a `Manual` node that is not named in `--refresh` (`stops`, which are in the cone). A `Manual`
/// asset is read as it is even when it is the target: only `--refresh` (or `--refresh-all`)
/// recomputes it. A `Manual` task named as the target of `barca run` runs: that is how a task is
/// refreshed by hand (`--refresh` names assets only).
pub(crate) struct Walk<'a> {
    /// Every node the run plans, in dependency order.
    pub(crate) cone: Vec<&'a str>,
    /// The `Manual` nodes read as they are.
    pub(crate) stops: Vec<String>,
}

#[cfg(test)]
pub(crate) fn walk<'a>(dag: &'a Dag, targets: &[&str], policy: &CachePolicy) -> Walk<'a> {
    walk_with(dag, targets, policy, &HashSet::new(), true, &HashSet::new())
}

/// The walk of `targets`, stopping also at every node in `user` (pinned with `barca pin`), whatever the
/// policy and even as a target: a pinned asset is never computed. `manual`: stop at `Manual`
/// nodes too ([`RunRules::pin_manual`]). `paused`: under a tick, the paused nodes
/// (`barca_store::pauses`); one that is not a target is a stop, read as it is like a `Manual` one.
pub(crate) fn walk_with<'a>(
    dag: &'a Dag,
    targets: &[&str],
    policy: &CachePolicy,
    user: &HashSet<String>,
    manual: bool,
    paused: &HashSet<String>,
) -> Walk<'a> {
    let mut visited: HashSet<&str> = HashSet::new();
    let mut stops: HashSet<&str> = HashSet::new();
    let mut queue: VecDeque<&str> = VecDeque::new();
    // A tick can name most of the graph as targets: looked up, not scanned, per visited node.
    let targets: HashSet<&str> = targets.iter().copied().collect();
    for id in &targets {
        if let Some(node) = dag.get_node(id)
            && visited.insert(node.id.as_str())
        {
            queue.push_back(node.id.as_str());
        }
    }
    while let Some(id) = queue.pop_front() {
        let target = targets.contains(id);
        let task_target = target && dag.get_node(id).is_some_and(|n| n.kind() == NodeKind::Task);
        let held = paused.contains("*") || (!target && paused.contains(id));
        if user.contains(id)
            || held
            || (manual && !task_target && pins_itself(dag, id) && !refreshed(policy, id))
        {
            stops.insert(id);
            continue;
        }
        for up in dag.upstream(id) {
            if visited.insert(up) {
                queue.push_back(up);
            }
        }
    }
    let order = dag.order_for(visited.iter().copied());
    Walk {
        cone: order
            .iter()
            .copied()
            .filter(|id| visited.contains(id))
            .collect(),
        stops: order
            .iter()
            .filter(|id| stops.contains(*id))
            .map(|id| id.to_string())
            .collect(),
    }
}

/// The `Manual` nodes of a [`Walk`], with what each is read as.
#[derive(Debug, Default)]
pub(crate) struct Pins {
    pub(crate) pinned: HashMap<String, Pin>,
    /// `Manual` nodes that have never been computed: nothing below them can run.
    pub(crate) never: Vec<String>,
    /// Pinned assets whose pinned materialization can no longer be read: nothing below them
    /// can run until they are unpinned or pinned again.
    pub(crate) lost: Vec<String>,
}

/// Look up each stop's latest successful result. `cache` is `None` when there is no metadata
/// database yet (nothing was ever computed).
pub(crate) async fn load_pins(
    cache: Option<&crate::cache::CacheReader>,
    dag: &Dag,
    stops: &[String],
    user: &std::collections::BTreeMap<String, db::AssetPin>,
    snapshot: &barca_store::pins::Snapshot,
) -> Result<Pins, barca_model::BarcaError> {
    let mut pins = Pins::default();
    for id in stops {
        if let Some(pin) = user.get(id) {
            let found = crate::pin::materialization(cache, snapshot, pin).await?;
            match found {
                Some(output) => {
                    pins.pinned.insert(
                        id.clone(),
                        Pin {
                            run_hash: pin.run_hash.clone(),
                            output,
                            stale: false,
                            paused: false,
                            user: Some(pin.clone()),
                        },
                    );
                }
                None => pins.lost.push(id.clone()),
            }
            continue;
        }
        let latest = match cache {
            Some(cache) => db::latest_success(cache, id).await,
            None => None,
        };
        match (cache, latest) {
            (Some(cache), Some(row)) => {
                let none = HashMap::new();
                let stale = is_stale(cache, dag, id, &row.run_hash, &none, &none).await;
                pins.pinned.insert(
                    id.clone(),
                    Pin {
                        run_hash: row.run_hash,
                        output: row.output,
                        stale,
                        paused: false,
                        user: None,
                    },
                );
            }
            _ => pins.never.push(id.clone()),
        }
    }
    Ok(pins)
}

/// Whether the `Manual` node `id`, last computed with `run_hash`, would hash differently against
/// its inputs' current versions and its current code. An input's version is its run hash in
/// `run_hashes` (and a sensor's output in `outputs`) when this run computed or polled it, else
/// its latest recorded result. `false` when that cannot be told (an input is partitioned or has
/// no result).
pub async fn is_stale(
    cache: &crate::cache::CacheReader,
    dag: &Dag,
    id: &str,
    run_hash: &str,
    run_hashes: &HashMap<String, String>,
    outputs: &HashMap<String, String>,
) -> bool {
    let Some(node) = dag.get_node(id) else {
        return false;
    };
    let inputs: Vec<&String> = node
        .resolved_inputs
        .values()
        .chain(node.resolved_collected.values())
        .collect();
    let mut hashes: HashMap<String, String> = HashMap::new();
    let mut input_outputs = HashMap::new();
    let mut sensors: Vec<&str> = Vec::new();
    for up in &inputs {
        let Some(up_node) = dag.get_node(up) else {
            return false;
        };
        if !up_node.decl.partitions.is_empty() {
            return false;
        }
        match run_hashes.get(up.as_str()) {
            Some(h) => {
                hashes.insert(up.to_string(), h.clone());
            }
            None => {
                let Some(latest) = db::latest_success(cache, up).await else {
                    return false;
                };
                hashes.insert(up.to_string(), latest.run_hash);
            }
        }
        if let Some(output) = outputs.get(up.as_str()) {
            input_outputs.insert(up.to_string(), output.clone());
        } else if crate::cache::folds_output(dag, up) {
            sensors.push(up.as_str());
        }
    }
    input_outputs.extend(
        db::last_output_hashes(cache, &sensors)
            .await
            .unwrap_or_default(),
    );
    let env = barca_model::envdeps::hash_input(&barca_model::envdeps::resolve(&node.decl.env));
    let current = compute_run_hash_with(
        &node.fingerprint.definition_hash,
        None,
        inputs.iter(),
        &hashes,
        &input_outputs,
        env.as_deref(),
        Vec::new(),
        Some(dag),
    );
    current != run_hash
}

#[cfg(test)]
/// The `Manual` node that blocks `target`: one in its walk that has never been computed.
pub(crate) fn blocked_on(
    dag: &Dag,
    target: &str,
    policy: &CachePolicy,
    never: &[String],
) -> Option<String> {
    if never.is_empty() {
        return None;
    }
    walk(dag, &[target], policy)
        .stops
        .into_iter()
        .find(|stop| never.contains(stop))
}

/// The command that recomputes the `Manual` node `id`.
pub fn refresh_command(dag: &Dag, id: &str, file_args: &[String]) -> String {
    let name = short_name(id);
    let files = file_args.join(" ");
    let files = if files.is_empty() {
        String::new()
    } else {
        format!(" {files}")
    };
    match dag.get_node(id).map(|n| n.kind()) {
        Some(NodeKind::Task) => format!("barca run {name}{files}"),
        _ => format!("barca get {name}{files} --refresh {name}"),
    }
}

/// The note printed when a request reads a stale `Manual` node as it is.
pub fn stale_note(dag: &Dag, id: &str, file_args: &[String]) -> String {
    format!(
        "[barca] note: {} is Manual and stale; {} to recompute",
        short_name(id),
        refresh_command(dag, id, file_args)
    )
}

/// The usage error for a request that reads a `Manual` node that has never been computed.
pub(crate) fn never_computed(dag: &Dag, id: &str, file_args: &[String]) -> barca_model::BarcaError {
    barca_model::BarcaError::Usage(format!(
        "'{}' is Manual and has never been computed; a Manual node is computed only when \
         named in --refresh\nCompute it first: {}",
        short_name(id),
        refresh_command(dag, id, file_args)
    ))
}

#[cfg(test)]
mod tests;
