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
