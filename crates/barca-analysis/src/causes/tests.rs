use super::*;
use crate::health::{Checks, classify};
use crate::refresh_path::{PathSchedules, Paths};
use crate::rollup::{ActionKind, Rollup};
use crate::schedule_standing::{TickRun, Ticks};
use crate::status::ScheduleStatus;
use barca_db::db::NodeAge;
use barca_decide::schedule::Zone;
use barca_model::dag::Dag;
use std::collections::HashSet;

// 2026-11-17 14:57:00 UTC.
const NOW: i64 = 1_794_927_420;

/// A project as classification reads it: the graph, one status row per node, and the
/// evidence. Every node starts fresh, every schedule fired by a scheduler here.
struct World {
    dag: Dag,
    nodes: Vec<NodeStatus>,
    paths: Paths,
    schedules: PathSchedules,
    ages: HashMap<String, NodeAge>,
    checks: Checks,
    paused: HashSet<String>,
    pinned: HashSet<String>,
    durations: HashMap<String, f64>,
    runs: Vec<PlannedRun>,
    max_runs: Option<usize>,
}

impl World {
    fn new(source: &str) -> Self {
        let dag =
            barca_python::link::build(&barca_python::parse::extract_nodes(source, "p.py").unwrap())
                .expect("valid dag");
        let nodes = barca_store::results::list_assets_from_dag(&dag)
            .into_iter()
            .map(|n| {
                let kind = match n.kind {
                    barca_model::NodeKind::Asset => "asset",
                    barca_model::NodeKind::Sensor => "sensor",
                    barca_model::NodeKind::Task => "task",
                };
                serde_json::from_value(serde_json::json!({
                    "id": n.id, "name": barca_compile::targets::short_name(&n.id), "kind": kind,
                    "inputs": n.inputs, "partitioned": false,
                    "cache": {
                        "state": if kind == "asset" { "cached" } else { "always_runs" },
                        "reason": "", "detail": "",
                    },
                    "last_materialization":
                        {"status": "success", "created_at": "2026-11-17 10:00:00"},
                    "shape": null, "env": [],
                }))
                .unwrap()
            })
            .collect();
        let paths = Paths::of(&dag);
        let mut world = World {
            dag,
            nodes,
            paths,
            schedules: PathSchedules::new(),
            ages: HashMap::new(),
            checks: Checks::default(),
            paused: HashSet::new(),
            pinned: HashSet::new(),
            durations: HashMap::new(),
            runs: Vec::new(),
            max_runs: Some(1),
        };
        for job in barca_decide::schedule::jobs_from_dag(&world.dag) {
            world.schedule(
                barca_compile::targets::short_name(&job.id),
                true,
                false,
                None,
            );
        }
        world
    }

    fn id(&self, name: &str) -> String {
        self.nodes
            .iter()
            .find(|n| n.name == name)
            .unwrap_or_else(|| panic!("no node {name}"))
            .id
            .clone()
    }

    /// The schedule of `name` as of [`NOW`]: fired by a scheduler here (`live`) or only
    /// recorded, paused until resumed or not, over the recorded `ticks`.
    fn schedule(&mut self, name: &str, live: bool, paused: bool, ticks: Option<Ticks>) {
        let now = chrono::DateTime::from_timestamp(NOW, 0).unwrap();
        let job = barca_decide::schedule::jobs_from_dag(&self.dag)
            .into_iter()
            .find(|job| barca_compile::targets::short_name(&job.id) == name)
            .unwrap_or_else(|| panic!("no schedule {name}"));
        let pause = paused.then_some(barca_db::db::SchedulePause {
            paused_at: 0,
            until: None,
        });
        let standing =
            crate::schedule_standing::standing(&job.cron, &Zone::Utc, now, paused, ticks.as_ref());
        let mut block = ScheduleStatus::of(&job, standing.clone(), (0, 5), pause.as_ref());
        block.live = live;
        self.schedules.insert(
            job.id.clone(),
            PathSchedule::of(&job, &Zone::Utc, &standing, &block),
        );
    }

    /// Give `name` a cache state and what changed in its run hash.
    fn set(&mut self, name: &str, state: &str, changed: &[&str]) {
        let node = self
            .nodes
            .iter_mut()
            .find(|n| n.name == name)
            .unwrap_or_else(|| panic!("no node {name}"));
        node.cache.state = serde_json::from_value(serde_json::json!(state)).unwrap();
        if matches!(state, "never_run") || (state == "always_runs" && changed == ["never"]) {
            node.last_materialization = None;
            return;
        }
        if !changed.is_empty() {
            let changed: Vec<String> = changed.iter().map(|c| c.to_string()).collect();
            node.cache.change_causes = Some(barca_decide::changes::causes(&changed));
            node.cache.changed = Some(changed);
        }
    }

    fn fail(&mut self, name: &str) {
        let node = self.nodes.iter_mut().find(|n| n.name == name).unwrap();
        node.last_materialization.as_mut().unwrap().status = "failed".into();
    }

    fn evidence(&self) -> Evidence<'_> {
        static NONE: std::sync::LazyLock<HashSet<String>> = std::sync::LazyLock::new(HashSet::new);
        Evidence {
            ages: &self.ages,
            pinned: &self.pinned,
            late: &NONE,
            checks: &self.checks,
            path: PathEvidence {
                paths: &self.paths,
                schedules: &self.schedules,
                paused: &self.paused,
                pinned: &self.pinned,
            },
            timing: crate::estimates::Timing {
                durations: &self.durations,
                runs: &self.runs,
                max_runs: self.max_runs,
                ..crate::estimates::Timing::none()
            },
            now: NOW,
        }
    }

    fn classify(&mut self) {
        let mut nodes = std::mem::take(&mut self.nodes);
        classify(&mut nodes, self.evidence());
        self.nodes = nodes;
    }

    fn node(&self, name: &str) -> &NodeStatus {
        self.nodes.iter().find(|n| n.name == name).unwrap()
    }

    /// `(cause, root id)` of `name`, with the file prefix of the root's node dropped.
    fn why(&self, name: &str) -> (Option<&'static str>, Option<String>) {
        let node = self.node(name);
        (
            node.cause.map(Cause::as_str),
            node.root.as_ref().map(|r| r.id.replace("p.py:", "")),
        )
    }

    fn rollup(&self, server: bool) -> Rollup {
        crate::rollup::build(
            &self.nodes,
            &self.dag.groups,
            &HashSet::new(),
            chrono::DateTime::from_timestamp(NOW, 0).unwrap(),
            self.evidence(),
            server,
        )
    }
}

fn is(cause: &'static str, root: &str) -> (Option<&'static str>, Option<String>) {
    (Some(cause), Some(root.to_string()))
}

/// INV-HEALTH-01 and INV-HEALTH-04: a cause and a root exactly on the rows that are not
/// fresh, every such row under one root of the list, and the roots' counts adding up.
fn assert_held(world: &World) -> Rollup {
    let rollup = world.rollup(false);
    let mut behind = 0;
    for node in &world.nodes {
        let fresh = node.health.is_fresh();
        assert_eq!(node.cause.is_none(), fresh, "{}: cause", node.id);
        assert_eq!(node.root.is_none(), fresh, "{}: root", node.id);
        if fresh {
            assert_eq!(node.gap_seconds, 0, "{}", node.id);
            continue;
        }
        behind += 1;
        let root = node.root.as_ref().unwrap();
        if root.kind == RootKind::SchedulerOff {
            assert_eq!(root, &Root::scheduler_off());
        } else {
            assert_eq!(root.id, format!("{}:{}", root.kind.as_str(), root.node));
        }
        assert_eq!(
            rollup.roots.iter().filter(|r| r.id == root.id).count(),
            1,
            "{}: one root",
            node.id
        );
    }
    let total = rollup.root();
    assert_eq!(total.causes.total(), behind);
    assert_eq!(rollup.roots.iter().map(|r| r.nodes).sum::<usize>(), behind);
    assert_eq!(
        rollup.roots.iter().map(|r| r.gap_seconds).sum::<i64>(),
        total.gap_seconds
    );
    assert_eq!(
        rollup.roots.iter().map(|r| r.unbounded).sum::<usize>(),
        total.unbounded
    );
    assert_eq!(
        total.gap_seconds,
        world.nodes.iter().map(|n| n.gap_seconds).sum::<i64>()
    );
    for root in &rollup.roots {
        assert_eq!(root.causes.total(), root.nodes, "{}", root.id);
    }
    rollup
}

const SHAPES: &str = r#"
from barca import asset, sensor, task, Always, Manual, Schedule

@sensor(freshness=Schedule("*/5 * * * *"))
def inbox(): ...

@asset(inputs={"inbox": inbox}, freshness=Always)
def orders(inbox): ...

@asset(inputs={"orders": orders}, freshness=Always)
def clean(orders): ...

@asset(inputs={"clean": clean}, freshness=Always)
def report(clean): ...

@asset(inputs={"orders": orders}, freshness=Manual)
def reviewed(orders): ...

@asset(inputs={"reviewed": reviewed}, freshness=Manual)
def signed(reviewed): ...

@asset(freshness=Always)
def loose(): ...

@asset(inputs={"loose": loose}, freshness=Always)
def below_loose(loose): ...

@asset(inputs={"below_loose": below_loose}, freshness=Schedule("0 * * * *"))
def hourly(below_loose): ...
"#;

#[test]
fn a_fresh_node_has_no_cause_no_root_and_no_gap() {
    let mut world = World::new(SHAPES);
    world.classify();
    for node in &world.nodes {
        assert_eq!((node.cause, &node.root, node.gap_seconds), (None, &None, 0));
    }
    let rollup = assert_held(&world);
    assert!(rollup.roots.is_empty());
    assert_eq!(rollup.root().gap_line(NOW), "every node is fresh");
}

#[test]
fn the_first_matching_row_of_the_cause_table_decides() {
    let stale = |world: &mut World| {
        world.set("orders", "stale", &["sensor p.py:inbox"]);
        world.set("clean", "stale", &[]);
        world.set("report", "unknown", &[]);
    };
    // Row 7: a live path whose next tick will compute it.
    let mut world = World::new(SHAPES);
    stale(&mut world);
    world.classify();
    assert_eq!(world.why("orders"), is("catching_up", "sensor_value:inbox"));
    assert_eq!(world.why("clean"), is("catching_up", "sensor_value:inbox"));
    // Row 2: the read path cannot decide it; the change above still explains it.
    assert_eq!(world.why("report"), is("undecided", "sensor_value:inbox"));
    assert_held(&world);

    // Row 4: a finished tick had it as a target and did not leave it fresh.
    let mut world = World::new(SHAPES);
    stale(&mut world);
    let inbox = world.id("inbox");
    world.checks.misses = HashMap::from([(world.id("clean"), vec![(inbox.clone(), 400.0)])]);
    world.classify();
    assert_eq!(world.why("clean"), is("overdue", "sensor_value:inbox"));
    assert_eq!(world.why("orders"), is("catching_up", "sensor_value:inbox"));

    // Row 3 comes before row 4: a running run computes it.
    let mut world = World::new(SHAPES);
    stale(&mut world);
    world.checks.misses = HashMap::from([(world.id("clean"), vec![(inbox.clone(), 400.0)])]);
    world.runs = vec![PlannedRun {
        run_id: "r1".into(),
        schedule: Some(inbox.clone()),
        nodes: None,
        running: true,
        start: Some(NOW - 5),
    }];
    world.classify();
    assert_eq!(world.why("clean"), is("catching_up", "sensor_value:inbox"));

    // Row 5: the run that computes it waits for a run slot. The root stays the change
    // that made it out of date, for a tick's run and a run someone asked for alike: a
    // wait for a slot is a moment (#1040). Only a queue-bound schedule names the queue.
    let mut world = World::new(SHAPES);
    stale(&mut world);
    world.runs = vec![PlannedRun {
        run_id: "r1".into(),
        schedule: Some(inbox.clone()),
        nodes: None,
        running: false,
        start: Some(NOW + 30),
    }];
    world.classify();
    assert_eq!(world.why("clean"), is("queued", "sensor_value:inbox"));
    let mut world = World::new(SHAPES);
    stale(&mut world);
    world.runs = vec![PlannedRun {
        run_id: "r1".into(),
        schedule: None,
        nodes: Some(HashSet::from([world.id("orders"), world.id("clean")])),
        running: false,
        start: Some(NOW + 30),
    }];
    world.classify();
    assert_eq!(world.why("clean"), is("queued", "sensor_value:inbox"));
    // Row 2 comes before rows 3 and 5: an undecided node stays undecided.
    assert_eq!(world.why("report"), is("undecided", "sensor_value:inbox"));

    // Row 1 comes first: its own failure, a failing node above it, a schedule held
    // after `max_failures` failed ticks.
    let mut world = World::new(SHAPES);
    stale(&mut world);
    world.fail("orders");
    world.runs = vec![PlannedRun {
        run_id: "r1".into(),
        schedule: Some(inbox.clone()),
        nodes: None,
        running: true,
        start: Some(NOW - 5),
    }];
    world.classify();
    assert_eq!(world.why("orders"), is("failing", "failure:orders"));
    assert_eq!(world.why("clean"), is("failing", "failure:orders"));
    assert_eq!(world.why("report"), is("failing", "failure:orders"));
    assert_held(&world);
    let mut world = World::new(SHAPES);
    stale(&mut world);
    world.schedules.get_mut(&inbox).unwrap().failing = true;
    world.schedules.get_mut(&inbox).unwrap().next_tick = None;
    world.classify();
    assert_eq!(world.why("clean"), is("failing", "failure:inbox"));
    let rollup = assert_held(&world);
    assert_eq!(
        rollup.roots[0].detail,
        "inbox's schedule is held after repeated failed ticks"
    );
}

#[test]
fn a_root_is_the_change_the_walk_up_stops_at() {
    // Code: the node whose definition changed, for it and what is stale below it.
    let mut world = World::new(SHAPES);
    world.set("orders", "stale", &["code", "sensor p.py:inbox"]);
    // What reads a node names its function as a helper: that is the node's change, not
    // the reader's own.
    world.set(
        "clean",
        "stale",
        &["helper p.py:orders", "input p.py:orders"],
    );
    world.set("report", "unknown", &[]);
    world.classify();
    for name in ["orders", "clean"] {
        assert_eq!(world.why(name), is("catching_up", "code:orders"));
    }
    assert_eq!(world.why("report"), is("undecided", "code:orders"));
    // A declared environment variable.
    let mut world = World::new(SHAPES);
    world.set("clean", "stale", &["env TOKEN"]);
    world.set("report", "stale", &[]);
    world.classify();
    assert_eq!(world.why("report"), is("catching_up", "env:clean"));
    // An input with a newer result than what the node read: the input, which is fresh.
    let mut world = World::new(SHAPES);
    world.set("clean", "stale", &["input p.py:orders"]);
    world.set("report", "stale", &["input p.py:clean"]);
    world.classify();
    assert_eq!(world.why("clean"), is("catching_up", "input:orders"));
    // `clean` is not fresh itself, so `report` reads through it to the same change.
    assert_eq!(world.why("report"), is("catching_up", "input:orders"));
    // Never run: the topmost never-run node of the chain.
    let mut world = World::new(SHAPES);
    for name in ["orders", "clean", "report"] {
        world.set(name, "never_run", &[]);
    }
    world.classify();
    assert_eq!(world.why("report"), is("catching_up", "never_run:orders"));
    // Undecided with nothing above that explains it: the topmost undecided node.
    let mut world = World::new(SHAPES);
    world.set("clean", "unknown", &[]);
    world.set("report", "unknown", &[]);
    world.classify();
    assert_eq!(world.why("report"), is("undecided", "undecided:clean"));
    let rollup = assert_held(&world);
    assert_eq!(rollup.roots[0].action.kind, ActionKind::Wait);
    assert_eq!(rollup.roots[0].unbounded, 2);
    // A node that changed itself is its own root, whatever is stale above it.
    let mut world = World::new(SHAPES);
    world.set("orders", "stale", &["sensor p.py:inbox"]);
    world.set("clean", "stale", &["code"]);
    world.classify();
    assert_eq!(world.why("clean"), is("catching_up", "code:clean"));
}

#[test]
fn a_node_nothing_refreshes_roots_where_a_schedule_is_missing_paused_or_not_fired() {
    // No schedule above: the topmost not-fresh node no tick reaches. `hourly` below it
    // is scheduled, so its own tick computes it: the chain's top explains it.
    let mut world = World::new(SHAPES);
    for name in ["loose", "below_loose", "hourly"] {
        world.set(name, "never_run", &[]);
    }
    world.classify();
    assert_eq!(
        world.why("loose"),
        is("no_refresh_path", "no_schedule:loose")
    );
    assert_eq!(
        world.why("below_loose"),
        is("no_refresh_path", "no_schedule:loose")
    );
    assert_eq!(world.why("hourly"), is("catching_up", "never_run:loose"));
    let rollup = assert_held(&world);
    let root = rollup
        .roots
        .iter()
        .find(|r| r.id == "no_schedule:p.py:loose")
        .unwrap();
    assert_eq!(root.detail, "no tick reaches loose");
    assert_eq!((root.nodes, root.unbounded), (2, 2));
    assert_eq!(
        (root.action.kind, root.action.command.as_deref()),
        (ActionKind::AddSchedule, None)
    );

    // A `Manual` node below a live chain: no tick computes it, someone runs it. What
    // is `Manual` below it hangs on the same root, and one command computes both.
    let mut world = World::new(SHAPES);
    world.set("reviewed", "stale", &["input p.py:orders"]);
    world.set("signed", "stale", &[]);
    world.durations = HashMap::from([(world.id("reviewed"), 40.0), (world.id("signed"), 20.2)]);
    world.classify();
    assert_eq!(
        world.why("reviewed"),
        is("no_refresh_path", "no_schedule:reviewed")
    );
    assert_eq!(
        world.why("signed"),
        is("no_refresh_path", "no_schedule:reviewed")
    );
    let rollup = assert_held(&world);
    let root = &rollup.roots[0];
    assert_eq!(root.detail, "reviewed is Manual: no tick computes it");
    assert_eq!(
        (
            root.action.kind,
            root.action.command.as_deref(),
            root.action.estimated_seconds
        ),
        (
            ActionKind::RunByHand,
            Some("barca get signed --refresh reviewed"),
            Some(61)
        )
    );
    // Answered by a server, the command goes to it.
    assert_eq!(
        world.rollup(true).roots[0].action.command.as_deref(),
        Some("barca get signed --refresh reviewed --server")
    );

    // A paused node (`barca pause`) is skipped by every tick: it is its own root, and
    // resuming it is the action. What is below it keeps its path, and no tick leaves it
    // fresh while the node above is read as it is: it roots at the paused node (#1040).
    let mut world = World::new(SHAPES);
    world.set("orders", "stale", &["sensor p.py:inbox"]);
    world.set("clean", "stale", &[]);
    world.paused = HashSet::from([world.id("orders")]);
    world.classify();
    assert_eq!(
        world.why("orders"),
        is("no_refresh_path", "schedule_paused:orders")
    );
    assert_eq!(
        world.why("clean"),
        is("no_refresh_path", "schedule_paused:orders")
    );
    let rollup = assert_held(&world);
    let root = rollup
        .roots
        .iter()
        .find(|r| r.kind == RootKind::SchedulePaused)
        .unwrap();
    assert_eq!(root.nodes, 2);
    assert_eq!(root.detail, "orders is paused: every tick skips it");
    assert_eq!(
        (root.action.kind, root.action.command.as_deref()),
        (
            ActionKind::ResumeSchedule,
            Some("barca resume orders --server")
        )
    );

    // A pinned asset is read as its pinned result: a root of its own, cleared by
    // unpinning it.
    let mut world = World::new(SHAPES);
    world.set("orders", "stale", &["sensor p.py:inbox"]);
    world.pinned = HashSet::from([world.id("orders")]);
    world.classify();
    assert_eq!(
        world.why("orders"),
        is("no_refresh_path", "no_schedule:orders")
    );
    let rollup = assert_held(&world);
    assert_eq!(
        (
            rollup.roots[0].detail.as_str(),
            rollup.roots[0].action.command.as_deref()
        ),
        (
            "orders is pinned: every run reads its pinned result",
            Some("barca unpin orders")
        )
    );

    // A paused schedule: the scheduled node, for everything its ticks would reach.
    let mut world = World::new(SHAPES);
    world.set("orders", "stale", &["sensor p.py:inbox"]);
    world.set("clean", "stale", &[]);
    world.schedule("inbox", true, true, None);
    world.classify();
    assert_eq!(
        world.why("clean"),
        is("no_refresh_path", "schedule_paused:inbox")
    );
    let rollup = assert_held(&world);
    assert_eq!(rollup.roots[0].detail, "inbox's schedule is paused");
    assert_eq!(
        (
            rollup.roots[0].action.kind,
            rollup.roots[0].action.command.as_deref()
        ),
        (
            ActionKind::ResumeSchedule,
            Some("barca resume --schedule inbox --server")
        )
    );
}

/// A tick of `*/5` that fired at `at` and ended well.
fn fired(at: i64) -> Ticks {
    Ticks {
        newest: Some(TickRun {
            task_skip_reason: None,
            run_id: "r1".into(),
            scheduled_at: at,
            status: "success".into(),
            queued_at: None,
            started_at: Some(at),
            finished_at: Some(at + 20),
        }),
        queue_waits: vec![0.0],
        run_seconds: vec![20.0],
        decisions: Vec::new(),
    }
}

#[test]
fn the_tick_record_says_whether_a_scheduler_is_firing_where_none_runs_here() {
    // 14:55, the slot before now.
    let last_slot = NOW - 120;
    let stale = |world: &mut World| {
        world.set("orders", "stale", &["sensor p.py:inbox"]);
        world.set("hourly", "stale", &["code"]);
    };
    // No scheduler here and no tick on record: nothing fires the schedules.
    let mut world = World::new(SHAPES);
    stale(&mut world);
    world.set("clean", "unknown", &[]);
    world.set("reviewed", "unknown", &[]);
    world.schedule("inbox", false, false, None);
    world.schedule("hourly", false, false, None);
    world.classify();
    assert!(!world.node("orders").refresh_path.as_ref().unwrap().live);
    assert_eq!(world.why("orders"), is("no_refresh_path", "scheduler_off"));
    // An undecided node stays undecided, but what holds it is the tick that will not
    // come, not the change above it: waiting clears nothing.
    assert_eq!(world.why("clean"), is("undecided", "scheduler_off"));
    assert_eq!(
        world.why("reviewed"),
        is("undecided", "no_schedule:reviewed")
    );
    assert_eq!(world.why("hourly"), is("no_refresh_path", "scheduler_off"));
    let rollup = assert_held(&world);
    assert_eq!(
        (
            rollup.roots[0].detail.as_str(),
            rollup.roots[0].action.kind,
            rollup.roots[0].action.command.as_deref()
        ),
        (
            "no scheduler has run for this project: 2 schedules will not fire",
            ActionKind::StartServer,
            Some("barca serve")
        )
    );

    // One live schedule does not vouch for a second schedule.
    world.schedule("inbox", true, false, Some(fired(last_slot)));
    world.classify();
    assert!(world.node("orders").refresh_path.as_ref().unwrap().live);
    assert_eq!(world.why("orders"), is("catching_up", "sensor_value:inbox"));
    assert_eq!(world.why("hourly"), is("no_refresh_path", "scheduler_off"));
}

const QUEUE: &str = r#"
from barca import asset, sensor, Always, Schedule

@sensor(freshness=Schedule("* * * * *"))
def pulse(): ...

@asset(inputs={"pulse": pulse}, freshness=Always)
def beat(pulse): ...

@sensor(freshness=Schedule("* * * * *"))
def feed(): ...

@asset(inputs={"feed": feed}, freshness=Always)
def rows(feed): ...
"#;

/// #973: one run slot and two schedules ticking every minute, whose runs take longer
/// than a minute together. The queue is the cause, and the root says the wait.
#[test]
fn ticks_that_wait_longer_than_they_are_apart_name_the_queue() {
    let mut world = World::new(QUEUE);
    world.set("beat", "stale", &["sensor p.py:pulse"]);
    world.set("rows", "stale", &["sensor p.py:feed"]);
    // `pulse` typically waits 2m10s for the slot: queue-bound. `feed` does not, but its
    // newest tick is waiting for the slot now.
    let slot = NOW - NOW.rem_euclid(60);
    world.schedule(
        "pulse",
        true,
        false,
        Some(Ticks {
            queue_waits: vec![120.0, 130.0, 140.0],
            ..fired(slot)
        }),
    );
    world.schedule(
        "feed",
        true,
        false,
        Some(Ticks {
            newest: Some(TickRun {
                task_skip_reason: None,
                run_id: "r2".into(),
                scheduled_at: slot,
                status: "pending".into(),
                queued_at: Some(slot),
                started_at: None,
                finished_at: None,
            }),
            queue_waits: vec![5.0],
            run_seconds: vec![20.0],
            decisions: Vec::new(),
        }),
    );
    world.durations = HashMap::from([(world.id("beat"), 45.0)]);
    world.classify();
    assert_eq!(world.why("beat"), is("queued", "queue:pulse"));
    // A tick that only waits now is queued, and keeps what made it out of date as its
    // root: the queue root is for a schedule whose ticks wait longer than they are apart.
    assert_eq!(world.why("rows"), is("queued", "sensor_value:feed"));
    let rollup = assert_held(&world);
    assert_eq!(rollup.root().causes.queued, 2);
    let root = |id: &str| rollup.roots.iter().find(|r| r.id == id).unwrap();
    let pulse = root("queue:p.py:pulse");
    assert_eq!(
        pulse.detail,
        "pulse's ticks wait about 2m for a run slot, every 1m: max_runs is 1"
    );
    assert_eq!(
        (
            pulse.action.kind,
            pulse.action.command.as_deref(),
            pulse.action.estimated_seconds
        ),
        (ActionKind::RaiseMaxRuns, None, Some(45))
    );
    assert!(rollup.roots.iter().all(|r| r.id != "queue:p.py:feed"));
    assert_eq!(root("sensor_value:p.py:feed").action.kind, ActionKind::Wait);
    // Where the answering process does not know the setting, it is named without a number.
    world.max_runs = None;
    assert!(
            world.rollup(false).roots.iter().any(|r| r.detail
                == "pulse's ticks wait about 2m for a run slot, every 1m: max_runs limits the runs at once")
        );
    // A paused schedule is not waiting for a slot: nothing will fire it.
    world.schedule("pulse", true, true, None);
    world.classify();
    assert_eq!(
        world.why("beat"),
        is("no_refresh_path", "schedule_paused:pulse")
    );
}

#[test]
fn ticks_that_missed_what_a_root_holds_make_its_action_a_run() {
    let mut world = World::new(SHAPES);
    world.set("orders", "stale", &["code"]);
    world.set("clean", "stale", &[]);
    world.set("report", "stale", &[]);
    let inbox = world.id("inbox");
    world.checks.misses = HashMap::from([
        (world.id("clean"), vec![(inbox.clone(), 400.0)]),
        (world.id("report"), vec![(inbox, 400.0)]),
    ]);
    world.classify();
    let rollup = assert_held(&world);
    let root = &rollup.roots[0];
    assert_eq!((root.id.as_str(), root.nodes), ("code:p.py:orders", 3));
    assert_eq!((root.causes.overdue, root.causes.catching_up), (2, 1));
    // One command computes everything it holds: the held node nothing held reads.
    assert_eq!(
        (root.action.kind, root.action.command.as_deref()),
        (ActionKind::Run, Some("barca get report"))
    );
    // An overdue node's estimate already failed: it has none, so the root is unbounded.
    assert_eq!(root.unbounded, 2);
}

#[test]
fn the_gap_is_what_is_behind_plus_what_is_ahead_read_at_the_minute() {
    let mut world = World::new(SHAPES);
    world.set("orders", "stale", &["sensor p.py:inbox"]);
    world.set("clean", "unknown", &[]);
    // `orders` last succeeded at 10:00; `inbox` observed a new value at 14:00.
    let at = |time: &str| NodeAge {
        last_success_at: Some(format!("2026-11-17 {time}")),
        ..NodeAge::default()
    };
    world.ages = HashMap::from([
        (world.id("orders"), at("10:00:00")),
        (world.id("inbox"), at("14:00:00")),
    ]);
    world.durations = HashMap::from([(world.id("inbox"), 1.0), (world.id("orders"), 30.0)]);
    world.classify();
    let orders = world.node("orders");
    assert_eq!(orders.stale_since.as_deref(), Some("2026-11-17T14:00:00Z"));
    // The next tick is 15:00; the poll takes 1s and `orders` 30s: 15:00:35, rounded up.
    assert_eq!(
        orders.expected_fresh_at.as_deref(),
        Some("2026-11-17T15:00:35Z")
    );
    // 57 minutes behind at 14:57:00, 3m35s ahead.
    assert_eq!(orders.gap_seconds, 57 * 60 + 215);
    // Undecided: no gap, whatever the times.
    assert_eq!(world.node("clean").gap_seconds, 0);
    // Within the minute the answer does not move with the clock.
    let mut later = World::new(SHAPES);
    later.nodes = world.nodes.clone();
    let mut nodes = std::mem::take(&mut later.nodes);
    classify(
        &mut nodes,
        Evidence {
            now: NOW + 40,
            ..world.evidence()
        },
    );
    assert_eq!(
        nodes
            .iter()
            .find(|n| n.name == "orders")
            .unwrap()
            .gap_seconds,
        57 * 60 + 215
    );
    let rollup = assert_held(&world);
    assert_eq!(
        (rollup.root().gap_seconds, rollup.root().unbounded),
        (57 * 60 + 215, 1)
    );
    assert_eq!(
        rollup.root().gap_line(NOW),
        "1 undecided · 1 catching up (nodes); about 1 fresh within 4m, 1 with no estimate; 1h of gap across nodes (node-time)"
    );
}

#[test]
fn a_manual_task_has_no_result_due_before_its_first_request() {
    let mut world =
        World::new("from barca import task, Manual\n@task(freshness=Manual)\ndef release(): ...\n");
    let previous_run = world.node("release").last_materialization.clone();
    world.set("release", "never_run", &[]);
    world.classify();
    let node = world.node("release");
    assert_eq!(node.health_reason, crate::health::HealthReason::OnDemand);
    assert!(assert_held(&world).roots.is_empty());
    world.nodes[0].last_materialization = previous_run;
    world.fail("release");
    world.classify();
    assert_eq!(
        assert_held(&world).roots[0].action.kind,
        ActionKind::FixFailure
    );
}

/// The audit's shape (#963): three upstream changes fanning out to a few stale nodes
/// and a few hundred the read path cannot decide, a chain no schedule reaches, and a
/// queue-bound schedule, among nodes that are fresh. 698 nodes.
fn audit() -> World {
    audit_with(0)
}

/// [`audit`], and with `blocked > 0` a failing node `load` that blocks so many nodes.
fn audit_with(blocked: usize) -> World {
    use std::fmt::Write;
    let mut source = String::from(
        r#"
from barca import asset, sensor, Always, Schedule

@sensor(freshness=Schedule("*/5 * * * *"))
def inbox(): ...

@sensor(freshness=Schedule("0 * * * *"))
def feed(): ...

@sensor(freshness=Schedule("* * * * *"))
def pulse(): ...
"#,
    );
    let mut asset = |name: &str, input: Option<&str>| match input {
        Some(input) => writeln!(
            source,
            "@asset(inputs={{\"{input}\": {input}}}, freshness=Always)\ndef {name}({input}): ...\n"
        )
        .unwrap(),
        None => writeln!(source, "@asset(freshness=Always)\ndef {name}(): ...\n").unwrap(),
    };
    // (the node that changed, what it reads, stale nodes below it, undecided below those)
    let changes = [
        ("orders", "inbox", 9, 170),
        ("prices", "feed", 3, 56),
        ("rates", "feed", 2, 21),
    ];
    for (top, input, stale, undecided) in changes {
        asset(top, Some(input));
        for i in 0..stale {
            asset(&format!("{top}_stage_{i}"), Some(top));
        }
        for i in 0..undecided {
            asset(
                &format!("{top}_out_{i}"),
                Some(&format!("{top}_stage_{}", i % stale)),
            );
        }
    }
    // A chain nothing schedules: 152 nodes that never ran.
    asset("ledger", None);
    for i in 0..151 {
        let above = if i < 8 {
            "ledger".to_string()
        } else {
            format!("ledger_{}", i % 8)
        };
        asset(&format!("ledger_{i}"), Some(&above));
    }
    // A schedule whose ticks wait for the one run slot.
    asset("beat", Some("pulse"));
    for i in 0..5 {
        asset(&format!("beat_{i}"), Some("beat"));
    }
    // A failing node and what it blocks.
    if blocked > 0 {
        asset("load", Some("inbox"));
        for i in 0..blocked {
            asset(&format!("load_{i}"), Some("load"));
        }
    }
    // And what is fresh.
    for i in 0..273 {
        asset(&format!("ok_{i}"), Some(["inbox", "feed"][i % 2]));
    }
    let mut world = World::new(&source);
    world.set("orders", "stale", &["sensor p.py:inbox"]);
    world.set("prices", "stale", &["code"]);
    world.set("rates", "stale", &["env RATES_URL"]);
    world.set("beat", "stale", &["sensor p.py:pulse"]);
    if blocked > 0 {
        world.set("load", "stale", &["sensor p.py:inbox"]);
        world.fail("load");
    }
    let names: Vec<String> = world.nodes.iter().map(|n| n.name.clone()).collect();
    for name in &names {
        if name.contains("_stage_") || name.starts_with("beat_") || name.starts_with("load_") {
            world.set(name, "stale", &[]);
        } else if name.contains("_out_") {
            world.set(name, "unknown", &[]);
        } else if name.starts_with("ledger") {
            world.set(name, "never_run", &[]);
        }
    }
    let slot = NOW - NOW.rem_euclid(60);
    world.schedule(
        "pulse",
        true,
        false,
        Some(Ticks {
            queue_waits: vec![120.0, 130.0, 140.0],
            ..fired(slot)
        }),
    );
    world.durations = names.iter().map(|name| (world.id(name), 3.0)).collect();
    world.ages = HashMap::from([
        (
            world.id("inbox"),
            NodeAge {
                last_success_at: Some("2026-11-17 14:40:00".into()),
                ..NodeAge::default()
            },
        ),
        (
            world.id("orders"),
            NodeAge {
                last_success_at: Some("2026-11-17 10:00:00".into()),
                ..NodeAge::default()
            },
        ),
    ]);
    world.classify();
    world
}

#[test]
fn on_the_audit_shape_actionable_roots_lead() {
    let world = audit();
    assert_eq!(world.nodes.len(), 698);
    let rollup = assert_held(&world);
    let behind = rollup.root().causes.total();
    assert_eq!(behind, 422);
    let seen: Vec<(&str, usize, ActionKind)> = rollup
        .roots
        .iter()
        .map(|r| (r.id.as_str(), r.nodes, r.action.kind))
        .collect();
    assert_eq!(
        seen,
        [
            ("no_schedule:p.py:ledger", 152, ActionKind::AddSchedule),
            ("queue:p.py:pulse", 6, ActionKind::RaiseMaxRuns),
            ("sensor_value:p.py:inbox", 180, ActionKind::Wait),
            ("code:p.py:prices", 60, ActionKind::Wait),
            ("env:p.py:rates", 24, ActionKind::Wait),
        ]
    );
    // The scope's own list says the same, and how much its head explains (#967).
    let root = rollup.root();
    assert_eq!(root.not_fresh, 422);
    assert_eq!(
        root.held_by
            .iter()
            .map(|h| (h.root.as_str(), h.nodes, h.cumulative_nodes))
            .collect::<Vec<_>>(),
        [
            ("no_schedule:p.py:ledger", 152, 152),
            ("queue:p.py:pulse", 6, 158),
            ("sensor_value:p.py:inbox", 180, 338),
            ("code:p.py:prices", 60, 398),
            ("env:p.py:rates", 24, 422),
        ]
    );
    let top: usize = rollup.roots.iter().take(3).map(|r| r.nodes).sum();
    assert_eq!(top, 338);
    let causes = rollup.root().causes;
    assert_eq!(
        (
            causes.catching_up,
            causes.undecided,
            causes.no_refresh_path,
            causes.queued
        ),
        (17, 247, 152, 6)
    );
    // What clearing a root costs: the typical compute time of what it holds.
    assert_eq!(rollup.roots[0].action.estimated_seconds, Some(456));
    // The order is the weight held (#1028): 152 nodes nothing refreshes weigh 6 each,
    // 180 that a tick will decide or compute 2 each.
    assert_eq!(
        rollup.roots.iter().map(|r| r.weight).collect::<Vec<_>>(),
        [912, 12, 360, 120, 48]
    );
    assert_eq!(
        rollup.roots.iter().map(|r| r.weight).sum::<usize>() + 276,
        rollup.root().weight,
        "the roots' weights and one per fresh node are the scope's"
    );
    // The whole to-do list, as `barca status --rollup` prints it, is asserted where the
    // renderer is (`report::audit_rollup_tests`, in the service crate), over this rollup as
    // recorded here, without the node entries (the text goes down to groups and files; a
    // node's own row is `barca status`). `BARCA_UPDATE_SNAPSHOTS=1` writes the record.
    let recorded =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/audit_rollup.json");
    let mut printed = rollup.clone();
    printed
        .entries
        .retain(|e| e.kind != crate::views::EntryKind::Node);
    let json = serde_json::to_string_pretty(&printed).unwrap() + "\n";
    if std::env::var("BARCA_UPDATE_SNAPSHOTS").is_ok_and(|v| !v.is_empty() && v != "0") {
        std::fs::create_dir_all(recorded.parent().unwrap()).unwrap();
        std::fs::write(&recorded, &json).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(&recorded).unwrap_or_default(),
        json,
        "the audit shape's rollup changed: review it, then record it with \
             BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca-analysis on_the_audit_shape"
    );
}

/// #1041: a failure and a queue-bound schedule both outrank a larger waiting chain.
#[test]
fn roots_rank_by_weight_and_a_failure_with_blocked_nodes_is_among_the_first_three() {
    let world = audit_with(20);
    let rollup = assert_held(&world);
    let behind = rollup.root().not_fresh;
    assert_eq!(behind, 443);
    let seen: Vec<(&str, usize, usize)> = rollup
        .roots
        .iter()
        .map(|r| (r.id.as_str(), r.nodes, r.weight))
        .collect();
    assert_eq!(
        seen,
        [
            ("no_schedule:p.py:ledger", 152, 912),
            ("failure:p.py:load", 21, 126),
            ("queue:p.py:pulse", 6, 12),
            ("sensor_value:p.py:inbox", 180, 360),
            ("code:p.py:prices", 60, 120),
            ("env:p.py:rates", 24, 48),
        ]
    );
    let third = &rollup.root().held_by[2];
    assert!(rollup.roots[..3].iter().all(|r| r.needs_someone));
    assert_eq!(third.root, "queue:p.py:pulse");
    assert_eq!(third.cumulative_nodes, 179);
    assert_eq!(rollup.root().split.need_someone, 3);
}

/// #968: a node that is not fresh and has no `expected_fresh_at` says why in one word;
/// a fresh node and one with an estimate say nothing.
#[test]
fn a_node_with_no_estimate_says_why() {
    use crate::health::NoEstimate;
    let world = audit_with(20);
    let why = |name: &str| {
        let node = world.node(name);
        (node.expected_fresh_at.is_some(), node.no_estimate)
    };
    // Nothing scheduled reaches the ledger chain; a failure holds what it blocks.
    assert_eq!(why("ledger_7"), (false, Some(NoEstimate::NoPath)));
    assert_eq!(why("load"), (false, Some(NoEstimate::Failing)));
    assert_eq!(why("load_3"), (false, Some(NoEstimate::Failing)));
    // Only a run decides a node the read path cannot.
    assert_eq!(why("orders_out_4"), (false, Some(NoEstimate::Undecided)));
    // A fresh node, and a node the next tick computes, have no reason to give.
    assert_eq!(why("ok_1"), (false, None));
    assert_eq!(why("orders_stage_1"), (true, None));
    // Every not-fresh node has an estimate or a reason, never neither or both.
    for node in &world.nodes {
        assert_eq!(
            node.no_estimate.is_some(),
            node.cause.is_some() && node.expected_fresh_at.is_none(),
            "{}",
            node.id
        );
    }
    // The words a surface prints after "no estimate: ".
    assert_eq!(NoEstimate::NoPath.word(), "no refresh path");
    assert_eq!(
        serde_json::to_value(NoEstimate::NoSchedulerHere).unwrap(),
        "no_scheduler_here"
    );
}

/// `at` (unix seconds) as a materialization records it.
fn stamp(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .unwrap()
        .format("%Y-%m-%d %H:%M:%S")
        .to_string()
}

/// #1040: a paused node that is out of date, the nodes below it, and the tick of its
/// path's schedule in every state (to come, waiting for a run slot, running). No tick
/// computes the paused node, so none leaves it or what is below it fresh: no estimate is
/// given and then withdrawn, and all of it roots at the paused node, cleared by resuming it.
#[test]
fn nothing_is_promised_through_a_paused_node_and_what_is_below_it_roots_at_it() {
    let tick_run = |running: bool| PlannedRun {
        run_id: "r1".into(),
        schedule: Some("p.py:inbox".into()),
        nodes: None,
        running,
        start: Some(if running { NOW - 5 } else { NOW + 10 }),
    };
    for runs in [vec![], vec![tick_run(false)], vec![tick_run(true)]] {
        let mut world = World::new(SHAPES);
        world.set("orders", "stale", &["sensor p.py:inbox"]);
        world.set("clean", "stale", &[]);
        world.set("report", "stale", &[]);
        world.paused = HashSet::from([world.id("orders")]);
        world.durations = HashMap::from([(world.id("orders"), 10.0)]);
        let waits = runs.iter().any(|r| !r.running);
        if waits {
            // The tick's run waits for a run slot: the schedule's newest tick is pending.
            let slot = NOW - NOW.rem_euclid(300);
            world.schedule(
                "inbox",
                true,
                false,
                Some(Ticks {
                    newest: Some(TickRun {
                        task_skip_reason: None,
                        run_id: "r1".into(),
                        scheduled_at: slot,
                        status: "pending".into(),
                        queued_at: Some(slot),
                        started_at: None,
                        finished_at: None,
                    }),
                    ..Default::default()
                }),
            );
        }
        world.runs = runs;
        world.classify();
        for name in ["orders", "clean", "report"] {
            let node = world.node(name);
            assert_eq!(node.expected_fresh_at, None, "{name}: {:?}", world.runs);
            assert_eq!(
                world.why(name),
                is("no_refresh_path", "schedule_paused:orders"),
                "{name}: {:?}",
                world.runs
            );
            assert_eq!(node.no_estimate, Some(crate::health::NoEstimate::Paused));
        }
        let rollup = assert_held(&world);
        assert_eq!(rollup.roots.len(), 1);
        assert_eq!(
            (
                rollup.roots[0].nodes,
                rollup.roots[0].action.kind,
                rollup.roots[0].action.command.as_deref()
            ),
            (
                3,
                ActionKind::ResumeSchedule,
                Some("barca resume orders --server")
            )
        );
    }
    // A run someone asked for computes a paused node: it clears all three.
    let mut world = World::new(SHAPES);
    world.set("orders", "stale", &["sensor p.py:inbox"]);
    world.set("clean", "stale", &[]);
    world.paused = HashSet::from([world.id("orders")]);
    world.runs = vec![PlannedRun {
        run_id: "r2".into(),
        schedule: None,
        nodes: None,
        running: true,
        start: Some(NOW - 5),
    }];
    world.classify();
    assert_eq!(world.why("clean"), is("catching_up", "sensor_value:inbox"));
    assert!(world.node("clean").expected_fresh_at.is_some());
}

/// #1040: `stale_since` is when the input first changed after the node's own result, and
/// stays there however often the sensor is polled with the same observation afterwards.
#[test]
fn out_of_date_since_is_the_inputs_first_change_however_often_it_is_polled() {
    let since = |polled: i64, changes: &[i64]| {
        let mut world = World::new(SHAPES);
        world.set("orders", "stale", &["sensor p.py:inbox"]);
        world.set("clean", "stale", &[]);
        world.ages = HashMap::from([
            (
                world.id("inbox"),
                NodeAge {
                    last_success_at: Some(stamp(polled)),
                    changed_at: std::sync::Arc::new(changes.iter().map(|at| stamp(*at)).collect()),
                    ..Default::default()
                },
            ),
            (
                world.id("orders"),
                NodeAge {
                    last_success_at: Some(stamp(NOW - 3600)),
                    ..Default::default()
                },
            ),
        ]);
        world.classify();
        assert_eq!(
            world.node("clean").stale_since,
            world.node("orders").stale_since
        );
        world
            .node("orders")
            .stale_since
            .as_deref()
            .and_then(barca_model::time::parse_rfc3339)
            .map(|at| at - NOW)
    };
    // The observation changed 20 minutes ago (and once, long before the node's own
    // result); the sensor has been polled every minute since, without a change.
    let changes = [NOW - 7200, NOW - 1200];
    assert_eq!(since(NOW - 1200, &changes), Some(-1200));
    assert_eq!(since(NOW - 60, &changes), Some(-1200));
    assert_eq!(since(NOW, &changes), Some(-1200));
    // It changed again: still the first change after the node's result.
    assert_eq!(since(NOW, &[NOW - 7200, NOW - 1200, NOW - 30]), Some(-1200));
    // No change on record (results that recorded no digest): the newest result.
    assert_eq!(since(NOW - 60, &[]), Some(-60));
}

/// #1040: ticks could not compute what is below a failing node. Once that node is fixed
/// and run by hand, those ticks are not misses of the nodes below it: they could not
/// have made them fresh, and no tick has yet had the chance to since.
#[test]
fn a_tick_that_could_not_reach_a_node_is_not_a_miss_once_what_is_above_it_succeeds_again() {
    let after = |fixed: Option<i64>| {
        let mut world = World::new(SHAPES);
        world.set("clean", "stale", &["input p.py:orders"]);
        world.set("report", "stale", &[]);
        let inbox = world.id("inbox");
        let misses = vec![
            (inbox.clone(), (NOW - 300) as f64),
            (inbox, (NOW - 600) as f64),
        ];
        world.checks.misses = HashMap::from([
            (world.id("clean"), misses.clone()),
            (world.id("report"), misses),
        ]);
        if let Some(at) = fixed {
            world.ages.insert(
                world.id("orders"),
                NodeAge {
                    last_success_at: Some(stamp(NOW - 1)),
                    recovered_at: Some(stamp(at)),
                    ..Default::default()
                },
            );
        }
        world.classify();
        let node = world.node("report");
        (
            world.why("report").0,
            node.refresh_path.as_ref().unwrap().missed_ticks,
            node.expected_fresh_at.is_some(),
        )
    };
    // Nothing above it succeeded since: two ticks reached it and left it out of date.
    assert_eq!(after(None), (Some("overdue"), 2, false));
    assert_eq!(after(Some(NOW - 900)), (Some("overdue"), 2, false));
    // `orders` succeeded between the two: the older tick is from before that.
    assert_eq!(after(Some(NOW - 400)), (Some("overdue"), 1, false));
    // `orders` was fixed and run a minute ago: no tick has missed it since, and the
    // next one is expected to leave it fresh.
    assert_eq!(after(Some(NOW - 60)), (Some("catching_up"), 0, true));
}

/// #1040: a tick waiting for a run slot does not replace a code change as the root; a
/// queue-bound schedule does.
#[test]
fn a_tick_waiting_for_a_run_slot_keeps_the_change_as_the_root() {
    let slot = NOW - NOW.rem_euclid(300);
    let why = |waits: Vec<f64>| {
        let mut world = World::new(SHAPES);
        world.set("orders", "stale", &["code"]);
        world.set("clean", "stale", &[]);
        world.schedule(
            "inbox",
            true,
            false,
            Some(Ticks {
                newest: Some(TickRun {
                    task_skip_reason: None,
                    run_id: "r1".into(),
                    scheduled_at: slot,
                    status: "pending".into(),
                    queued_at: Some(slot),
                    started_at: None,
                    finished_at: None,
                }),
                queue_waits: waits,
                ..Default::default()
            }),
        );
        world.runs = vec![PlannedRun {
            run_id: "r1".into(),
            schedule: Some(world.id("inbox")),
            nodes: None,
            running: false,
            start: Some(NOW + 20),
        }];
        world.classify();
        (world.why("orders"), world.why("clean"))
    };
    assert_eq!(
        why(vec![2.0, 3.0]),
        (is("queued", "code:orders"), is("queued", "code:orders"))
    );
    assert_eq!(
        why(vec![400.0, 500.0]),
        (is("queued", "queue:inbox"), is("queued", "queue:inbox"))
    );
}
