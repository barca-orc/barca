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
use barca_model::step_result::OutputRef;
use std::collections::{HashMap, HashSet, VecDeque};

mod planned;
pub use planned::{Planned, pin_manual};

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

/// Whether `id` pins itself: a `Manual` asset or task. Sensors are polled whenever a run needs
/// them, whatever their freshness. A partitioned node is not pinned (it is computed as before).
pub(crate) fn pins_itself(dag: &Dag, id: &str) -> bool {
    dag.get_node(id).is_some_and(|n| {
        n.decl.freshness == Freshness::Manual
            && matches!(n.kind(), NodeKind::Asset | NodeKind::Task)
            && n.decl.partitions.is_empty()
    })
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
        let held = !target && paused.contains(id);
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

/// A `Manual` node read as it is: its latest successful result.
#[derive(Debug, Clone)]
pub struct Pin {
    /// The run hash of that result. Nodes below hash it and the result's content hash
    /// (`output`), so a refresh of the `Manual` node that gives new bytes changes their run
    /// hashes and they are recomputed (#548).
    pub run_hash: String,
    pub(crate) output: OutputRef,
    /// Its inputs' latest results or its code differ from the ones it was computed with.
    pub(crate) stale: bool,
    pub(crate) paused: bool,
    /// Set for an asset pinned with `barca pin` (not a `Manual` node): the pin it is read by.
    pub user: Option<db::AssetPin>,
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
) -> Pins {
    let mut pins = Pins::default();
    for id in stops {
        if let Some(pin) = user.get(id) {
            let found = match cache {
                Some(cache) => db::success_at(cache, id, &pin.run_hash).await,
                None => None,
            };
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
    pins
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
        if crate::cache::folds_output(dag, up) && !outputs.contains_key(up.as_str()) {
            sensors.push(up.as_str());
        }
    }
    let mut outputs = outputs.clone();
    outputs.extend(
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
        &outputs,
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

/// The error for a pinned asset whose pinned materialization is gone.
pub fn pin_lost(id: &str) -> String {
    let name = short_name(id);
    format!(
        "'{name}' is pinned, but its pinned materialization is no longer recorded with a \
         readable artifact\nRun `barca unpin {name}`, or pin another version \
         (`barca pin {name} --versions`)."
    )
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
mod tests {
    use super::*;

    /// A node: `kind` is `a`sset, `s`ensor or `t`ask; `fresh` is `always`, `manual` or a cron.
    fn node(name: &str, kind: char, fresh: &str, inputs: &[&str]) -> String {
        let decorator = match kind {
            's' => "sensor",
            't' => "task",
            _ => "asset",
        };
        let freshness = match fresh {
            "always" => "Always".to_string(),
            "manual" => "Manual".to_string(),
            cron => format!("Schedule({cron:?})"),
        };
        let inputs: Vec<String> = inputs.iter().map(|up| format!("{up:?}: {up}")).collect();
        let params = inputs
            .iter()
            .map(|i| i.split(':').next().unwrap().trim_matches('"').to_string())
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "@{decorator}(inputs={{{}}}, freshness={freshness})\ndef {name}({params}):\n    return 1\n",
            inputs.join(", ")
        )
    }

    fn dag(nodes: &[String]) -> Dag {
        let src = format!(
            "from barca import asset, sensor, task, Always, Manual, Schedule\n{}",
            nodes.join("")
        );
        barca_python::link::build(&barca_python::parse::extract_nodes(&src, "p.py").unwrap())
            .expect("valid dag")
    }

    fn names(ids: &[String]) -> Vec<&str> {
        ids.iter().map(|id| short_name(id)).collect()
    }

    fn id(dag: &Dag, name: &str) -> String {
        dag.topo_order()
            .into_iter()
            .find(|id| short_name(id) == name)
            .unwrap()
            .to_string()
    }

    #[test]
    fn a_paused_node_upstream_of_a_target_is_read_as_it_is() {
        let d = dag(&[
            node("raw", 'a', "always", &[]),
            node("clean", 'a', "always", &["raw"]),
            node("report", 'a', "always", &["clean"]),
        ]);
        let report = id(&d, "report");
        let none = HashSet::new();
        let paused: HashSet<String> = [id(&d, "clean")].into_iter().collect();
        let w = walk_with(
            &d,
            &[&report],
            &CachePolicy::CacheAware,
            &none,
            true,
            &paused,
        );
        assert_eq!(w.stops, [id(&d, "clean")]);
        assert!(!w.cone.contains(&id(&d, "raw").as_str()));
        // A paused target is not a stop: the tick removes it before walking.
        let clean = id(&d, "clean");
        let w = walk_with(
            &d,
            &[&clean],
            &CachePolicy::CacheAware,
            &none,
            true,
            &paused,
        );
        assert!(w.stops.is_empty());
    }

    #[test]
    fn a_chain_of_always_nodes_follows_the_scheduled_node() {
        let d = dag(&[
            node("inbox", 's', "*/5 * * * *", &[]),
            node("orders", 'a', "always", &["inbox"]),
            node("summary", 'a', "always", &["orders"]),
            node("report", 't', "always", &["orders"]),
        ]);
        let f = followers(&d, &id(&d, "inbox"));
        assert_eq!(names(&f)[0], "orders", "upstream first: {f:?}");
        let mut all = names(&f);
        all.sort();
        assert_eq!(all, ["orders", "report", "summary"]);
    }

    #[test]
    fn a_diamond_is_reached_once() {
        let d = dag(&[
            node("src", 's', "* * * * *", &[]),
            node("left", 'a', "always", &["src"]),
            node("right", 'a', "always", &["src"]),
            node("join", 'a', "always", &["left", "right"]),
        ]);
        let f = followers(&d, &id(&d, "src"));
        assert_eq!(f.len(), 3);
        assert_eq!(short_name(f.last().unwrap()), "join");
    }

    #[test]
    fn a_schedule_in_the_middle_stops_the_walk_and_a_manual_node_is_not_reconciled() {
        let d = dag(&[
            node("src", 's', "* * * * *", &[]),
            node("model", 'a', "manual", &["src"]),
            node("scored", 'a', "always", &["model"]),
            node("hourly", 'a', "0 * * * *", &["src"]),
            node("after_hourly", 'a', "always", &["hourly"]),
        ]);
        // `model` is not reconciled; `scored` below it is, against its current result.
        assert_eq!(names(&followers(&d, &id(&d, "src"))), ["scored"]);
        assert_eq!(
            names(&followers(&d, &id(&d, "hourly"))),
            ["after_hourly"],
            "a scheduled node in the middle has its own followers"
        );
    }

    #[test]
    fn what_is_below_a_manual_node_is_reconciled_by_a_tick_above_it() {
        // RFC-0008 section 3.3: `report` and `publish` are checked at each tick of `prices`;
        // whether they run is the up-to-date rule, not reachability.
        let d = dag(&[
            node("prices", 's', "*/5 * * * *", &[]),
            node("baseline", 'a', "manual", &["prices"]),
            node("report", 'a', "always", &["baseline", "prices"]),
            node("publish", 't', "always", &["baseline"]),
        ]);
        let found = followers(&d, &id(&d, "prices"));
        let mut f = names(&found);
        f.sort();
        assert_eq!(f, ["publish", "report"]);
    }

    #[test]
    fn a_node_under_two_scheduled_nodes_follows_each() {
        let d = dag(&[
            node("a", 's', "* * * * *", &[]),
            node("b", 's', "0 * * * *", &[]),
            node("both", 'a', "always", &["a", "b"]),
        ]);
        assert_eq!(names(&followers(&d, &id(&d, "a"))), ["both"]);
        assert_eq!(names(&followers(&d, &id(&d, "b"))), ["both"]);
    }

    #[test]
    fn a_node_under_no_scheduled_node_follows_nothing() {
        let d = dag(&[
            node("raw", 'a', "always", &[]),
            node("clean", 'a', "always", &["raw"]),
            node("tick", 's', "* * * * *", &[]),
        ]);
        let all: Vec<String> = ["raw", "clean", "tick"]
            .iter()
            .flat_map(|n| followers(&d, &id(&d, n)))
            .collect();
        // Only an unscheduled node's own walk reaches `clean`, and the scheduler never walks
        // from an unscheduled node.
        assert_eq!(names(&followers(&d, &id(&d, "tick"))), Vec::<&str>::new());
        assert_eq!(names(&all), ["clean"]);
    }

    /// `tick_reach` by node name: the schedules that reach it and how.
    fn reach(d: &Dag, scheduled: &[&str]) -> HashMap<String, Vec<(String, Reach)>> {
        let ids: Vec<String> = scheduled.iter().map(|n| id(d, n)).collect();
        tick_reach(d, ids.iter().map(String::as_str))
            .into_iter()
            .map(|(node, by)| {
                let by = by
                    .into_iter()
                    .map(|(job, how)| (short_name(&job).to_string(), how))
                    .collect();
                (short_name(&node).to_string(), by)
            })
            .collect()
    }

    #[test]
    fn always_nodes_below_a_sensor_a_tick_polls_are_its_targets() {
        // #978 (was #952). `fast` ticks; its run polls `feed` because `fast` reads it. `side`
        // and `below` are `Always` and below `feed`: the poll can change their run hashes, so
        // the tick that polls targets them, whatever the sensor's freshness.
        for sensor in ["manual", "always"] {
            let d = dag(&[
                node("feed", 's', sensor, &[]),
                node("fast", 'a', "*/5 * * * *", &["feed"]),
                node("after", 'a', "always", &["fast"]),
                node("side", 'a', "always", &["feed"]),
                node("below", 't', "always", &["side"]),
            ]);
            let targets = tick_targets(&d, &id(&d, "fast"));
            assert_eq!(names(&targets)[0], "fast", "the scheduled node is first");
            let mut rest = names(&targets[1..]);
            rest.sort();
            assert_eq!(rest, ["after", "below", "side"]);
            let pos = |n: &str| names(&targets).iter().position(|t| *t == n).unwrap();
            assert!(pos("side") < pos("below"), "dependency order: {targets:?}");
            let r = reach(&d, &["fast"]);
            for name in ["fast", "after", "side", "below"] {
                assert_eq!(r[name], [("fast".to_string(), Reach::Target)], "{name}");
            }
            assert_eq!(r["feed"], [("fast".to_string(), Reach::Input)], "polled");
        }
    }

    /// #1160: a sensor some schedule's ticks poll has the latest instant one was due; a
    /// sensor no schedule polls, and a node that is not a sensor, have none.
    #[test]
    fn a_polled_sensor_has_the_latest_instant_a_tick_that_polls_it_was_due() {
        use chrono::TimeZone;
        let d = dag(&[
            node("feed", 's', "manual", &[]),
            node("fast", 'a', "*/5 * * * *", &["feed"]),
            node("hourly", 'a', "0 * * * *", &["feed"]),
            node("own", 's', "0 0 * * *", &[]),
            node("loose", 's', "manual", &[]),
            node("beside", 'a', "always", &["loose"]),
        ]);
        let now = chrono::Utc
            .with_ymd_and_hms(2026, 12, 2, 10, 7, 30)
            .unwrap();
        let due = crate::schedule::last_due(
            &d,
            &crate::schedule::Polling {
                zone: crate::schedule::Zone::Utc,
                now,
            },
        );
        let at = |h, m| chrono::Utc.with_ymd_and_hms(2026, 12, 2, h, m, 0).unwrap();
        let mut got: Vec<(&str, chrono::DateTime<chrono::Utc>)> =
            due.iter().map(|(k, v)| (short_name(k), *v)).collect();
        got.sort();
        // `feed` is polled every five minutes and every hour: the later of the two.
        assert_eq!(got, [("feed", at(10, 5)), ("own", at(0, 0))]);
    }

    #[test]
    fn the_walk_from_a_polled_sensor_passes_manual_nodes_and_stops_at_a_schedule() {
        let d = dag(&[
            node("feed", 's', "manual", &[]),
            node("fast", 'a', "*/5 * * * *", &["feed"]),
            node("model", 'a', "manual", &["feed"]),
            node("scored", 'a', "always", &["model"]),
            node("ship", 't', "manual", &["feed"]),
            node("hourly", 'a', "0 * * * *", &["feed"]),
            node("after_hourly", 'a', "always", &["hourly"]),
        ]);
        // `model` and `ship` are passed, not targeted; `hourly` and what is below it follow
        // `hourly`'s own ticks.
        assert_eq!(
            names(&tick_targets(&d, &id(&d, "fast"))),
            ["fast", "scored"]
        );
        let r = reach(&d, &["fast", "hourly"]);
        // `hourly` polls `feed` too, so its ticks also bring `scored` up to date.
        assert_eq!(
            r["scored"],
            [
                ("fast".to_string(), Reach::Target),
                ("hourly".to_string(), Reach::Target)
            ]
        );
        assert_eq!(r["hourly"], [("hourly".to_string(), Reach::Target)]);
        assert_eq!(r["after_hourly"], [("hourly".to_string(), Reach::Target)]);
        assert!(!r.contains_key("model") && !r.contains_key("ship"), "{r:?}");
        let targets = tick_targets(&d, &id(&d, "hourly"));
        assert_eq!(names(&targets)[0], "hourly");
        let mut rest = names(&targets[1..]);
        rest.sort();
        assert_eq!(rest, ["after_hourly", "scored"]);
    }

    #[test]
    fn a_sensor_polled_for_a_target_below_another_sensor_is_followed_too() {
        // `side` is a target because `fast` polls `feed`; `side` reads `rates`, so the run
        // polls `rates` as well, and `other` below it is a target in turn.
        let d = dag(&[
            node("feed", 's', "manual", &[]),
            node("rates", 's', "manual", &[]),
            node("fast", 'a', "*/5 * * * *", &["feed"]),
            node("side", 'a', "always", &["feed", "rates"]),
            node("other", 'a', "always", &["rates"]),
            node("apart", 's', "manual", &[]),
            node("alone", 'a', "always", &["apart"]),
        ]);
        let targets = tick_targets(&d, &id(&d, "fast"));
        let mut all = names(&targets);
        all.sort();
        assert_eq!(all, ["fast", "other", "side"]);
        let r = reach(&d, &["fast"]);
        assert_eq!(r["rates"], [("fast".to_string(), Reach::Input)]);
        // A sensor no target reads is not polled, and what is below it has no refresh path.
        assert!(
            !r.contains_key("apart") && !r.contains_key("alone"),
            "{r:?}"
        );
    }

    #[test]
    fn an_asset_input_does_not_carry_the_tick_to_what_else_reads_it() {
        // Only a polled sensor does: an asset input is computed when it has no cached result,
        // and what else reads it is not a target.
        let d = dag(&[
            node("raw", 'a', "always", &[]),
            node("fast", 'a', "*/5 * * * *", &["raw"]),
            node("beside", 'a', "always", &["raw"]),
        ]);
        assert_eq!(names(&tick_targets(&d, &id(&d, "fast"))), ["fast"]);
        let r = reach(&d, &["fast"]);
        assert_eq!(r["raw"], [("fast".to_string(), Reach::Input)]);
        assert!(!r.contains_key("beside"), "{r:?}");
    }

    #[test]
    fn a_node_below_a_sensor_with_a_slower_schedule_follows_the_sensors_own_ticks() {
        // The five-minute tick polls `feed`, which has a schedule of its own: only the daily
        // tick of `feed` targets `side`.
        let d = dag(&[
            node("feed", 's', "0 5 * * *", &[]),
            node("fast", 'a', "*/5 * * * *", &["feed"]),
            node("side", 'a', "always", &["feed"]),
        ]);
        assert_eq!(names(&tick_targets(&d, &id(&d, "fast"))), ["fast"]);
        let r = reach(&d, &["feed", "fast"]);
        assert_eq!(
            r["feed"],
            [
                ("fast".to_string(), Reach::Input),
                ("feed".to_string(), Reach::Target)
            ]
        );
        assert_eq!(r["side"], [("feed".to_string(), Reach::Target)]);
        assert_eq!(r["fast"], [("fast".to_string(), Reach::Target)]);
    }

    #[test]
    fn inputs_of_a_target_are_reached_and_a_manual_node_is_not() {
        let d = dag(&[
            node("src", 's', "* * * * *", &[]),
            node("plain", 'a', "always", &[]),
            node("held", 'a', "manual", &["src"]),
            node("above_held", 'a', "always", &[]),
            node("pinned", 'a', "manual", &["above_held"]),
            node("out", 'a', "always", &["src", "plain", "held", "pinned"]),
        ]);
        let r = reach(&d, &["src"]);
        assert_eq!(r["out"], [("src".to_string(), Reach::Target)]);
        assert_eq!(r["plain"], [("src".to_string(), Reach::Input)]);
        // A `Manual` node is read as it is, and what is above it is not walked.
        for name in ["held", "pinned", "above_held"] {
            assert!(!r.contains_key(name), "{name}: {r:?}");
        }
    }

    #[test]
    fn the_walk_stops_at_a_pinned_asset_whatever_the_policy() {
        let d = dag(&[
            node("raw", 'a', "always", &[]),
            node("model", 'a', "manual", &["raw"]),
            node("scored", 'a', "always", &["model"]),
        ]);
        let (raw, scored) = (id(&d, "raw"), id(&d, "scored"));
        let user: HashSet<String> = [raw.clone()].into();
        for policy in [
            CachePolicy::CacheAware,
            CachePolicy::RefreshAll {
                since: barca_model::time::now_secs_f64(),
            },
        ] {
            // Without `pin_manual`, only the pin stops the walk.
            let w = walk_with(&d, &[&scored], &policy, &user, false, &HashSet::new());
            assert_eq!(names(&w.stops), ["raw"]);
            assert_eq!(w.cone.len(), 3);
            // A pinned target is read as it is too, even when refreshed.
            let w = walk_with(&d, &[&raw], &policy, &user, true, &HashSet::new());
            assert_eq!(names(&w.stops), ["raw"]);
        }
        let named = CachePolicy::RefreshSelective {
            since: barca_model::time::now_secs_f64(),
            names: vec!["raw".into()],
            cascade: true,
        };
        let w = walk_with(&d, &[&raw], &named, &user, true, &HashSet::new());
        assert_eq!(
            names(&w.stops),
            ["raw"],
            "--refresh does not recompute a pinned asset"
        );
        // With `pin_manual`, the Manual node stops the walk before the pin is reached.
        let w = walk_with(
            &d,
            &[&scored],
            &CachePolicy::CacheAware,
            &user,
            true,
            &HashSet::new(),
        );
        assert_eq!(names(&w.stops), ["model"]);
    }

    #[test]
    fn the_walk_stops_at_a_manual_node_target_or_not_unless_refreshed() {
        let d = dag(&[
            node("raw", 'a', "always", &[]),
            node("model", 'a', "manual", &["raw"]),
            node("scored", 'a', "always", &["model"]),
        ]);
        let scored = id(&d, "scored");
        let w = walk(&d, &[&scored], &CachePolicy::CacheAware);
        assert_eq!(names(&w.stops), ["model"]);
        assert_eq!(w.cone.len(), 2, "raw is not planned: {:?}", w.cone);

        // `barca get model` without `--refresh model` reads it as it is too.
        let model = id(&d, "model");
        let w = walk(&d, &[&model], &CachePolicy::CacheAware);
        assert_eq!(names(&w.stops), ["model"]);
        assert_eq!(w.cone.len(), 1);
        let named = CachePolicy::RefreshSelective {
            since: barca_model::time::now_secs_f64(),
            names: vec!["model".into()],
            cascade: true,
        };
        let w = walk(&d, &[&model], &named);
        assert!(w.stops.is_empty());
        assert_eq!(w.cone.len(), 2);
    }

    #[test]
    fn a_manual_task_named_as_the_target_runs() {
        let d = dag(&[
            node("raw", 'a', "always", &[]),
            node("ship", 't', "manual", &["raw"]),
        ]);
        let ship = id(&d, "ship");
        let w = walk(&d, &[&ship], &CachePolicy::CacheAware);
        assert!(w.stops.is_empty());
        assert_eq!(w.cone.len(), 2);
    }

    #[test]
    fn refresh_of_the_manual_node_recomputes_it_and_its_cone() {
        let d = dag(&[
            node("raw", 'a', "always", &[]),
            node("model", 'a', "manual", &["raw"]),
            node("scored", 'a', "always", &["model"]),
        ]);
        let scored = id(&d, "scored");
        for policy in [
            CachePolicy::RefreshAll {
                since: barca_model::time::now_secs_f64(),
            },
            CachePolicy::RefreshSelective {
                since: barca_model::time::now_secs_f64(),
                names: vec!["model".into()],
                cascade: true,
            },
        ] {
            let w = walk(&d, &[&scored], &policy);
            assert!(w.stops.is_empty());
            assert_eq!(w.cone.len(), 3);
        }
    }

    #[test]
    fn sensors_are_never_pinned() {
        // Sensors default to Manual; a run that needs one polls it.
        let d = dag(&[
            node("poll", 's', "manual", &[]),
            node("use", 'a', "always", &["poll"]),
        ]);
        let target = id(&d, "use");
        let w = walk(&d, &[&target], &CachePolicy::CacheAware);
        assert!(w.stops.is_empty());
        assert_eq!(w.cone.len(), 2);
    }

    #[test]
    fn a_never_computed_manual_node_blocks_only_what_reads_it() {
        let d = dag(&[
            node("src", 's', "* * * * *", &[]),
            node("model", 'a', "manual", &[]),
            node("scored", 'a', "always", &["model", "src"]),
            node("count", 'a', "always", &["src"]),
        ]);
        let never = vec![id(&d, "model")];
        let policy = CachePolicy::CacheAware;
        assert_eq!(
            blocked_on(&d, &id(&d, "scored"), &policy, &never).as_deref(),
            Some(never[0].as_str())
        );
        assert_eq!(blocked_on(&d, &id(&d, "count"), &policy, &never), None);
    }
}
