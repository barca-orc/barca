use super::*;
use crate::health::{Checks, classify};
use crate::refresh_path::{PathEvidence, PathSchedule, PathSchedules, Paths};
use crate::status::ScheduleStatus;
use barca_decide::schedule::{Zone, jobs_from_dag};
use barca_model::dag::Dag;

/// 2026-11-17T14:57:00Z.
const NOW: i64 = 1_794_927_420;
/// The next slot of `*/5`.
const TICK: i64 = NOW + 180;

const PIPELINE: &str = r#"
from barca import asset, sensor, Always, Manual, Schedule

@sensor(freshness=Schedule("*/5 * * * *"))
def inbox(): ...

@asset(inputs={"inbox": inbox}, freshness=Always)
def orders(inbox): ...

@asset(inputs={"orders": orders}, freshness=Always)
def clean(orders): ...

@asset(inputs={"orders": orders}, freshness=Always)
def side(orders): ...

@asset(inputs={"clean": clean, "side": side}, freshness=Always)
def report(clean, side): ...

@asset(inputs={"orders": orders}, freshness=Manual)
def reviewed(orders): ...

@asset(inputs={"reviewed": reviewed}, freshness=Always)
def summary(reviewed): ...

@asset(freshness=Always)
def loose(): ...
"#;

fn dag() -> Dag {
    barca_python::link::build(&barca_python::parse::extract_nodes(PIPELINE, "p.py").unwrap())
        .expect("valid dag")
}

fn id(name: &str) -> String {
    format!("p.py:{name}")
}

/// Every schedule firing as of `NOW`, its typical queue wait `wait` seconds.
fn firing(dag: &Dag, wait: f64) -> PathSchedules {
    let now = chrono::DateTime::from_timestamp(NOW, 0).unwrap();
    jobs_from_dag(dag)
        .iter()
        .map(|job| {
            let ticks = crate::schedule_standing::Ticks {
                queue_waits: vec![wait],
                ..Default::default()
            };
            let standing =
                crate::schedule_standing::standing(&job.cron, &Zone::Utc, now, false, Some(&ticks));
            let mut block = ScheduleStatus::of(job, standing.clone(), (0, 5), None);
            block.live = true;
            (
                job.id.clone(),
                PathSchedule::of(job, &Zone::Utc, &standing, &block),
            )
        })
        .collect()
}

/// The rows of the graph in dependency order, each in `state` (by name; `cached`
/// otherwise), a sensor `always_runs`.
fn rows(dag: &Dag, states: &[(&str, &str)]) -> Vec<NodeStatus> {
    dag.topo_order()
        .into_iter()
        .map(|node_id| {
            let name = barca_compile::targets::short_name(node_id);
            let node = dag.get_node(node_id).unwrap();
            let sensor = node.kind() == barca_model::NodeKind::Sensor;
            let state = states
                .iter()
                .find(|(n, _)| *n == name)
                .map_or(if sensor { "always_runs" } else { "cached" }, |(_, s)| s);
            let mut inputs: Vec<&str> = dag.upstream(node_id);
            inputs.sort_unstable();
            serde_json::from_value(serde_json::json!({
                "id": node_id, "name": name,
                "kind": if sensor { "sensor" } else { "asset" },
                "inputs": inputs, "partitioned": false,
                "cache": {"state": state, "reason": "", "detail": ""},
                "last_materialization": if sensor {
                    serde_json::json!({"status": "success", "created_at": "2026-11-17 14:55:00"})
                } else {
                    serde_json::Value::Null
                },
                "shape": null, "env": [],
            }))
            .unwrap()
        })
        .collect()
}

struct World {
    dag: Dag,
    paths: Paths,
    schedules: PathSchedules,
    ages: HashMap<String, barca_db::db::NodeAge>,
    checks: Checks,
    durations: HashMap<String, f64>,
    runs: Vec<PlannedRun>,
    queue_clear_at: Option<i64>,
    queue_open: bool,
    workers: usize,
    source_times: HashMap<String, i64>,
}

impl World {
    fn new() -> Self {
        let dag = dag();
        Self {
            paths: Paths::of(&dag),
            schedules: firing(&dag, 0.0),
            dag,
            ages: HashMap::new(),
            checks: Checks::default(),
            // Every step takes 10 seconds, the sensor's poll 2.
            durations: ["orders", "clean", "side", "report", "reviewed", "summary"]
                .iter()
                .map(|name| (id(name), 10.0))
                .chain([(id("inbox"), 2.0)])
                .collect(),
            runs: Vec::new(),
            queue_clear_at: None,
            queue_open: true,
            workers: 4,
            source_times: HashMap::new(),
        }
    }

    fn classified(&self, states: &[(&str, &str)]) -> Vec<NodeStatus> {
        let mut nodes = rows(&self.dag, states);
        self.classify(&mut nodes);
        nodes
    }

    fn classify(&self, nodes: &mut [NodeStatus]) {
        let none = HashSet::new();
        classify(
            nodes,
            Evidence {
                ages: &self.ages,
                pinned: &none,
                late: &none,
                checks: &self.checks,
                path: PathEvidence {
                    paths: &self.paths,
                    schedules: &self.schedules,
                    paused: &none,
                    pinned: &none,
                },
                timing: Timing {
                    durations: &self.durations,
                    runs: &self.runs,
                    queue_clear_at: self.queue_clear_at,
                    queue_open: self.queue_open,
                    workers: self.workers,
                    max_runs: None,
                    source_times: &self.source_times,
                },
                now: NOW,
            },
        );
    }
}

fn of<'a>(nodes: &'a [NodeStatus], name: &str) -> &'a NodeStatus {
    nodes.iter().find(|n| n.name == name).expect("a row")
}

/// `expected_fresh_at` of `name`, seconds after the tick.
fn fresh_after_tick(nodes: &[NodeStatus], name: &str) -> Option<i64> {
    of(nodes, name)
        .expected_fresh_at
        .as_deref()
        .and_then(barca_model::time::parse_rfc3339)
        .map(|at| at - TICK)
}

const ALL_STALE: [(&str, &str); 4] = [
    ("orders", "stale"),
    ("clean", "stale"),
    ("side", "stale"),
    ("report", "stale"),
];

#[test]
fn a_node_is_expected_fresh_after_the_next_tick_and_the_steps_before_it() {
    let world = World::new();
    let nodes = world.classified(&ALL_STALE);
    // The tick polls the sensor (2s), then the chain: 10s a step, the two branches at once.
    assert_eq!(fresh_after_tick(&nodes, "orders"), Some(15));
    assert_eq!(fresh_after_tick(&nodes, "clean"), Some(25));
    assert_eq!(fresh_after_tick(&nodes, "side"), Some(25));
    assert_eq!(fresh_after_tick(&nodes, "report"), Some(35));
    // Every node with a path is rechecked at its next tick, fresh or not.
    let tick = barca_model::time::rfc3339_secs(TICK);
    assert_eq!(of(&nodes, "report").recheck_at, tick);
    assert_eq!(of(&nodes, "inbox").recheck_at, tick);
    // A fresh node has no estimate, and one no tick reaches has neither time.
    assert_eq!(of(&nodes, "inbox").expected_fresh_at, None);
    let loose = world.classified(&[("loose", "stale")]);
    assert_eq!(of(&loose, "loose").expected_fresh_at, None);
    assert_eq!(of(&loose, "loose").recheck_at, None);
}

#[test]
fn branches_run_side_by_side_only_as_far_as_the_workers_reach() {
    let mut world = World::new();
    world.workers = 1;
    let nodes = world.classified(&ALL_STALE);
    // One worker: the sensor, then one step after another.
    assert_eq!(fresh_after_tick(&nodes, "orders"), Some(15));
    let mut branches = [
        fresh_after_tick(&nodes, "clean"),
        fresh_after_tick(&nodes, "side"),
    ];
    branches.sort();
    assert_eq!(branches, [Some(25), Some(35)]);
    assert_eq!(fresh_after_tick(&nodes, "report"), Some(45));
}

#[test]
fn the_start_is_the_tick_plus_the_typical_queue_wait_or_when_the_queue_clears() {
    let mut world = World::new();
    world.schedules = firing(&world.dag, 60.0);
    let nodes = world.classified(&[("orders", "stale")]);
    assert_eq!(fresh_after_tick(&nodes, "orders"), Some(75));
    // The runs ahead take until five minutes after the tick.
    world.queue_clear_at = Some(TICK + 300);
    let nodes = world.classified(&[("orders", "stale")]);
    assert_eq!(fresh_after_tick(&nodes, "orders"), Some(315));
    // A queue that starts nothing gives no start to estimate from.
    world.queue_open = false;
    let nodes = world.classified(&[("orders", "stale")]);
    assert_eq!(of(&nodes, "orders").expected_fresh_at, None);
    assert!(of(&nodes, "orders").recheck_at.is_some());
}

#[test]
fn a_node_without_samples_takes_the_projects_median_and_a_key_counts_each_time() {
    let mut world = World::new();
    world.durations.remove(&id("orders"));
    let mut nodes = rows(&world.dag, &[("orders", "partial")]);
    let orders = nodes.iter_mut().find(|n| n.name == "orders").unwrap();
    orders.partitioned = true;
    orders.partitions = Some(
        serde_json::from_value(
            serde_json::json!({"total": 5, "cached": 2, "missing": 3, "missing_keys": []}),
        )
        .unwrap(),
    );
    world.classify(&mut nodes);
    // Three keys to compute at the project's median of 10s, after the 2s poll.
    assert_eq!(fresh_after_tick(&nodes, "orders"), Some(35));
}

#[test]
fn a_typical_run_is_the_median_once_per_key_and_null_without_a_sample() {
    let mut world = World::new();
    let mut nodes = rows(&world.dag, &[("orders", "partial")]);
    let orders = nodes.iter_mut().find(|n| n.name == "orders").unwrap();
    orders.partitioned = true;
    orders.partitions = Some(
        serde_json::from_value(
            serde_json::json!({"total": 5, "cached": 2, "missing": 3, "missing_keys": []}),
        )
        .unwrap(),
    );
    let one = world.durations[&id("orders")];
    world.classify(&mut nodes);
    // Every key counts, cached or not: a run over the whole node.
    assert_eq!(of(&nodes, "orders").typical_run_seconds, Some(one * 5.0));
    // A node without keys: its median as it is.
    let other = nodes.iter().find(|n| !n.partitioned).unwrap();
    assert_eq!(
        other.typical_run_seconds,
        world.durations.get(&other.id).copied()
    );
    // No sample, no figure: the project's median stands in for an estimate, never here.
    world.durations.remove(&id("orders"));
    world.classify(&mut nodes);
    assert_eq!(of(&nodes, "orders").typical_run_seconds, None);
}

#[test]
fn only_a_recheck_where_a_tick_cannot_promise_fresh() {
    let mut world = World::new();
    // Undecided, and what is below an undecided node.
    let nodes = world.classified(&[("orders", "unknown"), ("clean", "stale")]);
    for name in ["orders", "clean"] {
        assert_eq!(of(&nodes, name).expected_fresh_at, None, "{name}");
        assert!(of(&nodes, name).recheck_at.is_some(), "{name}");
    }
    // Undecided has no `stale_since` either.
    assert_eq!(of(&nodes, "orders").stale_since, None);
    // Below a `Manual` node that is out of date: the tick reads it as it is.
    let nodes = world.classified(&[("reviewed", "stale"), ("summary", "stale")]);
    assert_eq!(
        of(&nodes, "reviewed").recheck_at,
        None,
        "no tick reaches it"
    );
    assert_eq!(of(&nodes, "summary").expected_fresh_at, None);
    assert!(of(&nodes, "summary").recheck_at.is_some());
    // A failing node, and what it blocks: the cause is the failure.
    let mut nodes = rows(&world.dag, &[("orders", "stale"), ("clean", "stale")]);
    nodes
        .iter_mut()
        .find(|n| n.name == "orders")
        .unwrap()
        .last_materialization = Some(
        serde_json::from_value(
            serde_json::json!({"status": "failed", "created_at": "2026-11-17 14:00:00"}),
        )
        .unwrap(),
    );
    world.classify(&mut nodes);
    for name in ["orders", "clean"] {
        assert_eq!(of(&nodes, name).expected_fresh_at, None, "{name}");
    }
    // A tick already missed it: its estimate failed.
    world.checks.misses = HashMap::from([(id("orders"), vec![(id("inbox"), 400.0)])]);
    let nodes = world.classified(&[("orders", "stale"), ("clean", "stale")]);
    assert_eq!(of(&nodes, "orders").expected_fresh_at, None);
    assert_eq!(
        fresh_after_tick(&nodes, "clean"),
        Some(25),
        "the miss is the node's own"
    );
}

#[test]
fn a_run_in_flight_is_the_start_before_the_next_tick() {
    let mut world = World::new();
    // The tick's run is executing; its last step ended 5 seconds ago.
    world.runs = vec![PlannedRun {
        run_id: "r1".into(),
        schedule: Some(id("inbox")),
        nodes: None,
        running: true,
        start: Some(NOW - 5),
    }];
    let nodes = world.classified(&[("clean", "stale"), ("report", "stale")]);
    let after = |name: &str| {
        of(&nodes, name)
            .expected_fresh_at
            .as_deref()
            .and_then(barca_model::time::parse_rfc3339)
            .map(|at| at - NOW)
    };
    // The poll (2s) and the step (10s) from the anchor, rounded up to 5 seconds.
    assert_eq!(after("clean"), Some(10));
    assert_eq!(after("report"), Some(20));
    // A run someone asked for waits in the queue: from its estimated start.
    world.runs = vec![PlannedRun {
        run_id: "r2".into(),
        schedule: None,
        nodes: Some([id("orders"), id("clean")].into()),
        running: false,
        start: Some(NOW + 60),
    }];
    let nodes = world.classified(&[("clean", "stale"), ("report", "stale")]);
    let after = |name: &str| {
        of(&nodes, name)
            .expected_fresh_at
            .as_deref()
            .and_then(barca_model::time::parse_rfc3339)
            .map(|at| at - NOW)
    };
    assert_eq!(after("clean"), Some(70));
    // `report` is not in that run: the next tick computes it.
    assert_eq!(fresh_after_tick(&nodes, "report"), Some(25));
    // An estimate that has passed is never in the past.
    world.runs = vec![PlannedRun {
        run_id: "r3".into(),
        schedule: Some(id("inbox")),
        nodes: None,
        running: true,
        start: Some(NOW - 600),
    }];
    let nodes = world.classified(&[("clean", "stale")]);
    assert_eq!(
        of(&nodes, "clean").expected_fresh_at,
        barca_model::time::rfc3339_secs(NOW)
    );
}

#[test]
fn stale_since_is_the_earliest_record_of_what_made_it_stale() {
    let mut world = World::new();
    let at = |time: &str| barca_db::db::NodeAge {
        last_success_at: Some(time.to_string()),
        ..Default::default()
    };
    // The sensor observed a new value at 14:55; `orders` last succeeded at 14:00.
    world.ages = HashMap::from([
        (id("inbox"), at("2026-11-17 14:55:00")),
        (id("orders"), at("2026-11-17 14:00:00")),
        (id("clean"), at("2026-11-17 14:00:10")),
    ]);
    let mut nodes = rows(&world.dag, &[("orders", "stale"), ("clean", "stale")]);
    let causes = |nodes: &mut [NodeStatus], name: &str, causes: &[&str]| {
        nodes
            .iter_mut()
            .find(|n| n.name == name)
            .unwrap()
            .cache
            .change_causes = Some(causes.iter().map(|c| c.to_string()).collect());
    };
    causes(&mut nodes, "orders", &["inputs_changed"]);
    causes(&mut nodes, "clean", &["upstream_stale"]);
    world.classify(&mut nodes);
    let since = Some("2026-11-17T14:55:00Z".to_string());
    assert_eq!(of(&nodes, "orders").stale_since, since);
    // What is below has been out of date as long.
    assert_eq!(of(&nodes, "clean").stale_since, since);
    assert_eq!(behind_seconds(of(&nodes, "clean"), NOW), 120);
    assert_eq!(ahead_seconds(of(&nodes, "clean"), NOW), 205);
    // A code change: the source file's modification time, when after its newest result.
    let mut nodes = rows(&world.dag, &[("orders", "stale")]);
    causes(&mut nodes, "orders", &["code_changed"]);
    world.classify(&mut nodes);
    assert_eq!(of(&nodes, "orders").stale_since, None, "no record");
    world.source_times = HashMap::from([("p.py".to_string(), NOW - 30)]);
    world.classify(&mut nodes);
    assert_eq!(
        of(&nodes, "orders").stale_since,
        barca_model::time::rfc3339_secs(NOW - 30)
    );
    // A file last modified before the node's newest result does not date the change.
    world.source_times = HashMap::from([("p.py".to_string(), 1_000)]);
    world.classify(&mut nodes);
    assert_eq!(of(&nodes, "orders").stale_since, None);
    // An environment change has no record at all.
    causes(&mut nodes, "orders", &["env_changed"]);
    world.source_times = HashMap::from([("p.py".to_string(), NOW - 30)]);
    world.classify(&mut nodes);
    assert_eq!(of(&nodes, "orders").stale_since, None);
    // Never run: since the file was last modified.
    let nodes = world.classified(&[("loose", "never_run")]);
    assert_eq!(
        of(&nodes, "loose").stale_since,
        barca_model::time::rfc3339_secs(NOW - 30)
    );
    // A failure: its first failed attempt.
    world.ages.insert(
        id("orders"),
        barca_db::db::NodeAge {
            failing_since: Some("2026-11-17 13:00:00".to_string()),
            ..Default::default()
        },
    );
    let mut nodes = rows(&world.dag, &[("orders", "stale"), ("clean", "stale")]);
    nodes
        .iter_mut()
        .find(|n| n.name == "orders")
        .unwrap()
        .last_materialization = Some(
        serde_json::from_value(
            serde_json::json!({"status": "failed", "created_at": "2026-11-17 14:30:00"}),
        )
        .unwrap(),
    );
    world.classify(&mut nodes);
    let since = Some("2026-11-17T13:00:00Z".to_string());
    assert_eq!(of(&nodes, "orders").stale_since, since);
    assert_eq!(of(&nodes, "clean").stale_since, since, "what it blocks");
}

#[test]
fn the_line_keeps_fresh_and_rechecked_apart() {
    let world = World::new();
    let mut nodes = world.classified(&[("orders", "stale"), ("clean", "unknown")]);
    assert_eq!(
        line(of(&nodes, "orders"), NOW).as_deref(),
        Some("fresh ~15:01 UTC")
    );
    assert_eq!(
        line(of(&nodes, "clean"), NOW).as_deref(),
        Some("rechecked 15:00 UTC")
    );
    assert_eq!(line(of(&nodes, "inbox"), NOW), None, "fresh");
    // Missed by a tick, out of date for 16 hours.
    let orders = nodes.iter_mut().find(|n| n.name == "orders").unwrap();
    orders.expected_fresh_at = None;
    orders.stale_since = barca_model::time::rfc3339_secs(NOW - 16 * 3600 - 5);
    orders.refresh_path.as_mut().unwrap().missed_ticks = 2;
    assert_eq!(
        line(of(&nodes, "orders"), NOW).as_deref(),
        Some("overdue 16h")
    );
}

#[test]
fn a_waiting_run_starts_when_a_slot_frees() {
    let run = |id: &str, started_at: Option<i64>, typical: f64| QueueRun {
        run_id: id.into(),
        started_at,
        typical_seconds: typical,
    };
    // One slot: a run 20s into its typical 60s, two waiting behind it.
    let runs = [
        run("a", Some(NOW - 20), 60.0),
        run("b", None, 30.0),
        run("c", None, 30.0),
    ];
    let (starts, clear) = queue_starts(&runs, 1, NOW);
    assert_eq!(starts["b"], NOW + 40);
    assert_eq!(starts["c"], NOW + 70);
    assert_eq!(clear, NOW + 100);
    // Two slots: `b` starts at once, `c` when the first of them ends.
    let (starts, clear) = queue_starts(&runs, 2, NOW);
    assert_eq!(starts["b"], NOW);
    assert_eq!(starts["c"], NOW + 30);
    assert_eq!(clear, NOW + 40);
    // A run past its typical time frees its slot no earlier than now.
    let (starts, _) = queue_starts(
        &[run("a", Some(NOW - 600), 60.0), run("b", None, 1.0)],
        1,
        NOW,
    );
    assert_eq!(starts["b"], NOW);
    // A typical run time: the schedule's own, else the median of the others, else 0.
    let ticks = HashMap::from([(
        "s".to_string(),
        crate::schedule_standing::Ticks {
            run_seconds: vec![10.0, 30.0, 20.0],
            ..Default::default()
        },
    )]);
    assert_eq!(typical_run_seconds(&ticks, Some("s")), 20.0);
    assert_eq!(typical_run_seconds(&ticks, Some("other")), 20.0);
    assert_eq!(typical_run_seconds(&ticks, None), 20.0);
    assert_eq!(typical_run_seconds(&HashMap::new(), None), 0.0);
}
