use super::*;
use barca_decide::schedule::jobs_from_dag;

fn dag(source: &str) -> Dag {
    barca_python::link::build(&barca_python::parse::extract_nodes(source, "p.py").unwrap())
        .expect("valid dag")
}

fn id(dag: &Dag, name: &str) -> String {
    dag.topo_order()
        .into_iter()
        .find(|id| barca_compile::targets::short_name(id) == name)
        .unwrap_or_else(|| panic!("no node {name}"))
        .to_string()
}

/// Every schedule of `dag` firing, as of `now`, with the given ones paused until a time
/// (`Some`) or until resumed (`None`).
fn firing(dag: &Dag, now: i64, paused: &[(&str, Option<i64>)]) -> PathSchedules {
    let now = chrono::DateTime::from_timestamp(now, 0).unwrap();
    jobs_from_dag(dag)
        .iter()
        .map(|job| {
            let pause = paused
                .iter()
                .find(|(name, _)| barca_compile::targets::short_name(&job.id) == *name)
                .map(|(_, until)| barca_db::db::SchedulePause {
                    paused_at: 0,
                    until: *until,
                });
            let standing = crate::schedule_standing::standing(
                &job.cron,
                &Zone::Utc,
                now,
                pause.is_some(),
                None,
            );
            let mut block = ScheduleStatus::of(job, standing.clone(), (0, 5), pause.as_ref());
            block.live = true;
            (
                job.id.clone(),
                PathSchedule::of(job, &Zone::Utc, &standing, &block),
            )
        })
        .collect()
}

/// A path as the tests read it: `(schedule name, next tick, paused, live)`.
type Seen = (String, Option<i64>, bool, bool);

/// The path of each named node.
fn paths_of(
    dag: &Dag,
    schedules: &PathSchedules,
    held: (&[&str], &[&str]),
    names: &[&str],
) -> Vec<Option<Seen>> {
    let paths = Paths::of(dag);
    let ids =
        |names: &[&str]| -> HashSet<String> { names.iter().map(|name| id(dag, name)).collect() };
    let (paused, pinned) = (ids(held.0), ids(held.1));
    let evidence = PathEvidence {
        paths: &paths,
        schedules,
        paused: &paused,
        pinned: &pinned,
    };
    names
        .iter()
        .map(|name| {
            refresh_path(&id(dag, name), 0, evidence).map(|path| {
                (
                    barca_compile::targets::short_name(&path.schedule).to_string(),
                    path.next_tick
                        .as_deref()
                        .and_then(barca_model::time::parse_rfc3339),
                    path.paused,
                    path.live,
                )
            })
        })
        .collect()
}

// 2026-11-17 14:57:00 UTC.
const NOW: i64 = 1_794_927_420;
const AT_15_00: i64 = NOW + 180;

const SHAPES: &str = r#"
from barca import asset, sensor, task, Always, Manual, Schedule

@sensor(freshness=Schedule("*/5 * * * *"))
def inbox(): ...

@asset(inputs={"inbox": inbox}, freshness=Always)
def orders(inbox): ...

@asset(inputs={"orders": orders}, freshness=Manual)
def reviewed(orders): ...

@asset(inputs={"reviewed": reviewed}, freshness=Always)
def report(reviewed): ...

@sensor
def feed(): ...

@asset(inputs={"feed": feed}, freshness=Schedule("0 * * * *"))
def hourly(feed): ...

@asset(inputs={"feed": feed}, freshness=Always)
def feed_rows(feed): ...

@sensor(freshness=Schedule("0 6 * * *"))
def daily(): ...

@asset(inputs={"daily": daily}, freshness=Always)
def daily_rows(daily): ...

@asset(inputs={"daily": daily}, freshness=Schedule("*/10 * * * *"))
def reads_daily(daily): ...

@asset(freshness=Always)
def loose(): ...

@asset(inputs={"loose": loose}, freshness=Always)
def below_loose(loose): ...
"#;

#[test]
fn a_path_is_a_schedule_whose_tick_has_the_node_as_a_target() {
    let d = dag(SHAPES);
    let schedules = firing(&d, NOW, &[]);
    let path = |name: &str| paths_of(&d, &schedules, (&[], &[]), &[name]).remove(0);
    let on = |schedule: &str, at: i64| Some((schedule.to_string(), Some(at), false, true));
    // A scheduled sensor: its own schedule, and the `Always` asset below it.
    assert_eq!(path("inbox"), on("inbox", AT_15_00));
    assert_eq!(path("orders"), on("inbox", AT_15_00));
    // A `Manual` asset in between: a tick reads it as it is, so it has no path; the
    // `Always` asset below it is still a target of the tick.
    assert_eq!(path("reviewed"), None);
    assert_eq!(path("report"), on("inbox", AT_15_00));
    // An unscheduled sensor polled as an input of a scheduled node: what is below it is a
    // target of the schedule that polls it (#978). The sensor itself is only an input.
    assert_eq!(path("feed"), None);
    assert_eq!(path("hourly"), on("hourly", AT_15_00));
    assert_eq!(path("feed_rows"), on("hourly", AT_15_00));
    // A sensor with its own, slower schedule: what is below it follows that schedule, not
    // the faster one that polls the sensor.
    let at_six = NOW + 15 * 3600 + 180;
    assert_eq!(path("daily_rows"), on("daily", at_six));
    assert_eq!(path("reads_daily"), on("reads_daily", AT_15_00));
    // No scheduled node above, and no polled sensor: nothing reaches it.
    assert_eq!(path("loose"), None);
    assert_eq!(path("below_loose"), None);
}

#[test]
fn membership_is_the_schedulers_own_target_list() {
    let d = dag(SHAPES);
    let paths = Paths::of(&d);
    let jobs = jobs_from_dag(&d);
    for node in d.topo_order() {
        let mut by: Vec<String> = jobs
            .iter()
            .filter(|job| job.targets().iter().any(|target| target == node))
            .map(|job| job.id.clone())
            .collect();
        by.sort();
        assert_eq!(paths.schedules(node), by, "{node}");
    }
}

#[test]
fn a_graph_with_no_schedule_has_no_path() {
    let d = dag(r#"
from barca import asset, sensor, Always

@sensor
def feed(): ...

@asset(inputs={"feed": feed}, freshness=Always)
def rows(feed): ...

@asset(inputs={"rows": rows})
def plain(rows): ...
"#);
    let schedules = firing(&d, NOW, &[]);
    assert_eq!(
        paths_of(&d, &schedules, (&[], &[]), &["feed", "rows", "plain"]),
        [None, None, None]
    );
}

#[test]
fn a_paused_schedule_is_a_path_that_says_so() {
    let d = dag(SHAPES);
    // Until resumed: no next tick.
    let schedules = firing(&d, NOW, &[("inbox", None)]);
    assert_eq!(
        paths_of(&d, &schedules, (&[], &[]), &["orders"]),
        [Some(("inbox".to_string(), None, true, true))]
    );
    // Until 15:02: the first slot after it.
    let schedules = firing(&d, NOW, &[("inbox", Some(NOW + 300))]);
    assert_eq!(
        paths_of(&d, &schedules, (&[], &[]), &["orders"]),
        [Some(("inbox".to_string(), Some(NOW + 480), true, true))]
    );
}

#[test]
fn a_schedule_no_scheduler_fires_is_a_path_with_no_next_tick() {
    let d = dag(SHAPES);
    // No scheduler published anything (this machine, a read-only server).
    let recorded = path_schedules(&schedule_views(ScheduleInputs {
        jobs: &jobs_from_dag(&d),
        zone: &Zone::Utc,
        now: chrono::DateTime::from_timestamp(NOW, 0).unwrap(),
        ticks: &HashMap::new(),
        failures: &HashMap::new(),
        pauses: &HashMap::new(),
        firing: &HashMap::new(),
        observed: &crate::liveness::Observed::default(),
    }));
    assert_eq!(
        paths_of(&d, &recorded, (&[], &[]), &["orders", "loose"]),
        [Some(("inbox".to_string(), None, false, false)), None]
    );
    // Held after `max_failures` failed ticks: published, and not firing.
    let mut schedules = firing(&d, NOW, &[]);
    let inbox = schedules.get_mut(&id(&d, "inbox")).unwrap();
    *inbox = PathSchedule {
        next_tick: None,
        live: false,
        failing: true,
        ..inbox.clone()
    };
    assert_eq!(
        paths_of(&d, &schedules, (&[], &[]), &["orders"]),
        [Some(("inbox".to_string(), None, false, false))]
    );
}

#[test]
fn a_paused_or_pinned_node_has_no_path_and_what_is_below_it_keeps_its_own() {
    let d = dag(SHAPES);
    let schedules = firing(&d, NOW, &[]);
    let on = Some(("inbox".to_string(), Some(AT_15_00), false, true));
    assert_eq!(
        paths_of(&d, &schedules, (&["orders"], &[]), &["orders", "report"]),
        [None, on.clone()]
    );
    assert_eq!(
        paths_of(&d, &schedules, (&[], &["orders"]), &["orders", "report"]),
        [None, on]
    );
}

#[test]
fn of_several_schedules_the_earliest_next_tick_is_the_path() {
    let d = dag(r#"
from barca import asset, sensor, Always, Schedule

@sensor(freshness=Schedule("0 * * * *"))
def slow(): ...

@sensor(freshness=Schedule("*/5 * * * *"))
def fast(): ...

@asset(inputs={"slow": slow, "fast": fast}, freshness=Always)
def both(slow, fast): ...
"#);
    // 14:57: fast fires at 15:00, and so does slow; the tie goes to the id.
    assert_eq!(
        paths_of(&d, &firing(&d, NOW, &[]), (&[], &[]), &["both"]),
        [Some(("fast".to_string(), Some(AT_15_00), false, true))]
    );
    // 15:01: fast at 15:05, slow at 16:00.
    assert_eq!(
        paths_of(&d, &firing(&d, NOW + 240, &[]), (&[], &[]), &["both"]),
        [Some(("fast".to_string(), Some(NOW + 480), false, true))]
    );
    // A paused schedule has no next tick: the one that fires is the path.
    assert_eq!(
        paths_of(
            &d,
            &firing(&d, NOW + 240, &[("fast", None)]),
            (&[], &[]),
            &["both"]
        ),
        [Some(("slow".to_string(), Some(NOW + 3780), false, true))]
    );
}

#[test]
fn missed_ticks_are_the_paths_misses_since_the_newest_success() {
    let d = dag(SHAPES);
    let paths = Paths::of(&d);
    let (orders, inbox, hourly) = (id(&d, "orders"), id(&d, "inbox"), id(&d, "hourly"));
    let misses = [
        (inbox.clone(), 400.0),
        // A schedule that no longer has the node as a target.
        (hourly, 350.0),
        (inbox.clone(), 300.0),
        (inbox, 200.0),
    ];
    assert_eq!(missed_ticks(&orders, &paths, &misses, None, None), 3);
    // A run nobody scheduled succeeded at 250: the misses before it were made good.
    assert_eq!(missed_ticks(&orders, &paths, &misses, Some(250), None), 2);
    assert_eq!(missed_ticks(&orders, &paths, &misses, Some(400), None), 0);
    assert_eq!(missed_ticks(&orders, &paths, &[], None, None), 0);
}

#[test]
fn classification_counts_the_ticks_that_missed_a_node_that_is_not_fresh() {
    use crate::health::{Checks, Evidence, classify};
    let d = dag(SHAPES);
    let paths = Paths::of(&d);
    let schedules = firing(&d, NOW, &[]);
    let (orders, inbox) = (id(&d, "orders"), id(&d, "inbox"));
    let checks = Checks {
        misses: HashMap::from([(
            orders.clone(),
            vec![(inbox.clone(), 400.0), (inbox.clone(), 300.0)],
        )]),
        ..Checks::default()
    };
    let none = HashSet::new();
    let path = |state: &str, last_success: Option<&str>| {
        let mut nodes: Vec<crate::status::NodeStatus> = vec![
            serde_json::from_value(serde_json::json!({
                "id": orders, "name": "orders", "kind": "asset", "inputs": [],
                "partitioned": false,
                "cache": {"state": state, "reason": "", "detail": ""},
                "last_materialization": null, "shape": null, "env": [],
            }))
            .unwrap(),
        ];
        let ages = HashMap::from([(
            orders.clone(),
            barca_db::db::NodeAge {
                last_success_at: last_success.map(str::to_string),
                ..Default::default()
            },
        )]);
        classify(
            &mut nodes,
            Evidence {
                ages: &ages,
                pinned: &none,
                late: &none,
                checks: &checks,
                path: PathEvidence {
                    paths: &paths,
                    schedules: &schedules,
                    paused: &none,
                    pinned: &none,
                },
                timing: crate::estimates::Timing::none(),
                now: NOW,
            },
        );
        let path = nodes.remove(0).refresh_path.expect("a path");
        assert_eq!(path.schedule, inbox);
        path.missed_ticks
    };
    // Out of date, and two finished ticks did not leave it fresh.
    assert_eq!(path("stale", None), 2);
    // It succeeded at 00:05:50 (350), by a run no tick started: one miss since.
    assert_eq!(path("stale", Some("1970-01-01 00:05:50")), 1);
    // Fresh: no tick missed it, whatever the record holds.
    assert_eq!(path("cached", None), 0);
}

#[test]
fn the_line_says_what_will_refresh_it() {
    let path = |next: Option<&str>, paused, live, missed| RefreshPath {
        schedule: "pipeline.py:inbox".to_string(),
        next_tick: next.map(str::to_string),
        paused,
        live,
        state: Default::default(),
        missed_ticks: missed,
    };
    let line = |p: RefreshPath| p.line(NOW);
    assert_eq!(
        line(path(Some("2026-11-17T15:00:00Z"), false, true, 0)),
        "next tick 15:00 UTC by inbox"
    );
    assert_eq!(
        line(path(Some("2026-11-18T06:00:00Z"), false, true, 2)),
        "next tick 2026-11-18 06:00 UTC by inbox, missed 2 ticks"
    );
    assert_eq!(line(path(None, true, true, 0)), "inbox is paused");
    assert_eq!(
        line(path(Some("2026-11-17T15:05:00Z"), true, true, 0)),
        "inbox is paused, next tick 15:05 UTC"
    );
    assert_eq!(
        line(path(None, false, false, 1)),
        "inbox is not firing, missed 1 tick"
    );
}

/// `pause_cover` of `target`: its downstream by name and its schedules as `(name, word)`.
fn cover(d: &Dag, target: &str, downstream: bool) -> (Vec<String>, Vec<(String, String)>) {
    let cover = pause_cover(d, target, downstream).unwrap();
    let name = |id: &String| barca_compile::targets::short_name(id).to_string();
    (
        cover.downstream.iter().map(name).collect(),
        cover
            .schedules
            .iter()
            .map(|s| {
                let word = serde_json::to_value(s.relation).unwrap();
                (name(&s.id), word.as_str().unwrap().to_string())
            })
            .collect(),
    )
}

fn pairs(of: &[(&str, &str)]) -> Vec<(String, String)> {
    of.iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

#[test]
fn a_pause_covers_the_schedules_whose_ticks_reach_it_by_the_schedulers_walk() {
    let d = dag(SHAPES);
    // An `Always` asset below a scheduled sensor is a target of its ticks.
    let (below, schedules) = cover(&d, "orders", true);
    assert_eq!(below, ["reviewed", "report"]);
    assert_eq!(schedules, pairs(&[("inbox", "target")]));
    // The scheduled node itself, and a schedule whose tick polls it.
    let (below, schedules) = cover(&d, "daily", true);
    assert_eq!(below, ["reads_daily", "daily_rows"]);
    assert_eq!(
        schedules,
        pairs(&[("daily", "self"), ("reads_daily", "input")])
    );
    // Without `downstream` nothing below is covered; the reading schedule still reads it.
    let (below, schedules) = cover(&d, "feed", false);
    assert!(below.is_empty());
    assert_eq!(schedules, pairs(&[("hourly", "input")]));
    // A `Manual` asset is read as it is: the tick above does not plan it, only what is
    // below it. A walk of the graph alone would call the schedule above "upstream".
    let (below, schedules) = cover(&d, "reviewed", true);
    assert_eq!(below, ["report"]);
    assert_eq!(schedules, pairs(&[("inbox", "downstream")]));
    assert_eq!(cover(&d, "reviewed", false).1, pairs(&[]));
    // No tick reaches it or what is below it.
    assert_eq!(cover(&d, "loose", true).1, pairs(&[]));
    // A file: every node of it, each schedule of it its own.
    let all = pause_cover(&d, "p.py", false).unwrap();
    assert_eq!(all.targets.len(), d.topo_order().len());
    assert!(all.downstream.is_empty());
    assert!(
        all.schedules
            .iter()
            .all(|s| s.relation == PauseRelation::Itself)
    );
    assert_eq!(all.schedules.len(), 4);
    assert!(pause_cover(&d, "no_such_node", true).is_err());
}
