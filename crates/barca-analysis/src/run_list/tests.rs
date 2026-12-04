use super::*;

#[test]
fn queue_slots_name_the_requested_run_using_the_extra_slot() {
    assert_eq!(queue_slots_line(1, 1), "1 of 1 running");
    assert_eq!(
        queue_slots_line(2, 1),
        "1 of 1 running, plus 1 requested run"
    );
}

fn facts(status: &'static str) -> RunLineFacts<'static> {
    RunLineFacts {
        status,
        steps_total: Some(12),
        steps_executed: 8,
        steps_cached: 3,
        steps_failed: Some(1),
        steps_skipped: Some(0),
        target: None,
        error: None,
        first_failure: None,
    }
}

#[test]
fn a_successful_run_counts_its_steps_and_says_nothing_went_wrong() {
    let line = run_line(RunLineFacts {
        steps_failed: Some(0),
        steps_skipped: Some(0),
        ..facts("success")
    });
    assert_eq!(line.steps, "8 ok · 3 cached · 1 not reached");
    assert_eq!(
        line.steps_detail,
        "A step is one node, or one key of a partitioned node · 12 steps planned"
    );
    assert_eq!((line.failure, line.failure_detail), (None, None));
}

#[test]
fn a_failed_run_says_where_it_stopped_and_why() {
    let line = run_line(RunLineFacts {
        first_failure: Some((
            "billing.py:orders",
            "KeyError: 'region'\n  File \"billing.py\"",
        )),
        ..facts("failed")
    });
    assert_eq!(line.steps, "7 ok · 1 failed · 3 cached · 1 not reached");
    assert_eq!(
        line.failure.as_deref(),
        Some("stopped at orders · KeyError: 'region'")
    );
    assert_eq!(
        line.failure_detail.as_deref(),
        Some("billing.py:orders: KeyError: 'region'\n  File \"billing.py\"")
    );
    assert!(line.steps_detail.ends_with("stopped at billing.py:orders"));
}

#[test]
fn a_partitioned_failure_counts_its_keys() {
    let line = run_line(RunLineFacts {
        steps_failed: Some(7),
        steps_skipped: Some(0),
        first_failure: Some(("m.py:forecast[day=1]", "BatchKeyFailed: 7 keys")),
        ..facts("failed")
    });
    assert_eq!(
        line.failure.as_deref(),
        Some("forecast: 7 keys failed · BatchKeyFailed: 7 keys")
    );
}

#[test]
fn a_run_that_did_not_finish_says_what_it_started() {
    let line = run_line(facts("cancelled"));
    assert_eq!(line.steps, "8 started · 3 cached · 1 not reached");
    assert_eq!(line.failure, None);
}

#[test]
fn a_failed_run_with_no_failed_step_says_so_and_the_runs_own_error_leads() {
    let line = run_line(facts("failed"));
    assert_eq!(
        line.failure.as_deref(),
        Some("No failed step recorded: open the run")
    );
    let own = run_line(RunLineFacts {
        error: Some("worker pool exited\nmore"),
        ..facts("running")
    });
    assert_eq!(own.failure.as_deref(), Some("worker pool exited"));
    assert_eq!(
        own.failure_detail.as_deref(),
        Some("worker pool exited\nmore")
    );
}

fn group(id: &str, name: &str, members: &[&str]) -> NodeGroup {
    NodeGroup {
        id: id.to_string(),
        name: name.to_string(),
        description: String::new(),
        members: members.iter().map(|m| m.to_string()).collect(),
        output: members.last().unwrap_or(&"").to_string(),
    }
}

#[test]
fn nodes_in_flight_are_listed_furthest_from_done_first_and_counted_by_group() {
    let active = [
        ActiveNodeFacts {
            node_id: "p.py:a",
            running: true,
            keys: None,
        },
        ActiveNodeFacts {
            node_id: "p.py:b",
            running: true,
            keys: Some((3120, 5000)),
        },
        ActiveNodeFacts {
            node_id: "p.py:c",
            running: false,
            keys: Some((0, 1)),
        },
    ];
    // `p.py:b` is declared in two groups: it is counted once, under the first by id, as
    // the rollup places it.
    let groups = [
        group("group:p.py:ingest", "ingest", &["p.py:a", "p.py:b"]),
        group("group:p.py:model", "model", &["p.py:b", "p.py:c"]),
    ];
    let now = run_now(&active, &groups);
    assert_eq!(
        now.running
            .iter()
            .map(|n| (n.node_id.as_str(), n.keys.as_deref()))
            .collect::<Vec<_>>(),
        vec![("p.py:b", Some("3,120 of 5,000 keys")), ("p.py:a", None)]
    );
    assert_eq!(now.queued, 1);
    assert_eq!(now.line, "executing 2: b, a · 1 waiting · 3,120/5,001 keys");
    assert_eq!(
        now.keys,
        Some(KeysDone {
            done: 3120,
            total: 5001
        })
    );
    assert_eq!(
        now.groups
            .iter()
            .map(|g| (g.group.as_str(), g.running, g.queued))
            .collect::<Vec<_>>(),
        vec![("ingest", 2, 0), ("model", 0, 1)]
    );
}

#[test]
fn the_line_names_the_first_executing_nodes_and_counts_the_rest() {
    let ids: Vec<String> = (0..7).map(|i| format!("p.py:n{i}")).collect();
    let active: Vec<ActiveNodeFacts<'_>> = ids
        .iter()
        .map(|id| ActiveNodeFacts {
            node_id: id,
            running: true,
            keys: None,
        })
        .collect();
    assert_eq!(
        run_now(&active, &[]).line,
        "executing 7: n0, n1, n2, n3, n4, +2 more"
    );
    // Nothing executing yet: the run waits for a slot.
    let waiting = [ActiveNodeFacts {
        node_id: "p.py:a",
        running: false,
        keys: None,
    }];
    assert_eq!(run_now(&waiting, &[]).line, "1 waiting");
    assert_eq!(run_now(&[], &[]).line, "0 waiting");
}

fn at(text: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

fn counted(
    hour: &str,
    status: &str,
    triggered_by: Option<TriggeredBy>,
    runs: usize,
) -> barca_db::db::ActivityRow {
    barca_db::db::ActivityRow {
        hour: hour.into(),
        status: status.into(),
        triggered_by,
        runs,
    }
}

#[test]
fn activity_is_24_utc_hours_ending_with_the_current_one() {
    use TriggeredBy::{Api, Manual, Schedule};
    // 14:25 UTC: the window is 15:00 the day before up to 15:00 today.
    let now = at("2026-10-22T14:25:10Z");
    assert_eq!(
        activity_since(now).to_string(),
        "2026-10-21 15:00:00",
        "what the database is asked for"
    );
    let counts = [
        // The hour before the window (a `T`-form row sorts after the window's start).
        counted("2026-10-21 14", "success", Some(Schedule), 9),
        counted("2026-10-21 15", "success", Some(Schedule), 60),
        counted("2026-10-21 15", "failed", Some(Schedule), 2),
        counted("2026-10-22 00", "cancelled", Some(Api), 1),
        counted("2026-10-22 14", "running", Some(Manual), 1),
        counted("2026-10-22 14", "interrupted", None, 1),
        counted("2026-10-22 14", "error", Some(Api), 1),
        // A clock ahead of this one: past the window.
        counted("2026-10-22 15", "success", Some(Schedule), 5),
    ];
    let facts = barca_db::db::RunActivityFacts {
        counts: counts.to_vec(),
        durations: [
            ("2026-10-21 15", 1.0),
            ("2026-10-21 15", 3.0),
            ("2026-10-22 00", 90.0),
        ]
        .iter()
        .map(|(hour, seconds)| barca_db::db::ActivityDuration {
            hour: hour.to_string(),
            status: "success".into(),
            triggered_by: Some(Schedule),
            seconds: *seconds,
        })
        .collect(),
        failures: [
            (
                "2026-10-21 15",
                "failed",
                Some(("p.py:orders[day=1]", "KeyError: 'region'")),
            ),
            (
                "2026-10-21 15",
                "failed",
                Some(("p.py:orders[day=2]", "KeyError: 'region'")),
            ),
            ("2026-10-22 14", "interrupted", None),
            ("2026-10-22 14", "error", None),
        ]
        .iter()
        .map(|(hour, status, failure)| barca_db::db::ActivityFailure {
            hour: hour.to_string(),
            status: status.to_string(),
            triggered_by: Some(Schedule),
            failure: failure.map(|(node, error)| barca_db::db::RunFailure {
                node: node.into(),
                error: error.into(),
            }),
        })
        .collect(),
    };
    let activity = run_activity(&facts, &ActivityFilter::default(), now);
    assert_eq!(activity.since, "2026-10-21T15:00:00Z");
    assert_eq!(activity.until, "2026-10-22T15:00:00Z");
    assert_eq!(activity.hours.len(), ACTIVITY_HOURS);
    assert_eq!(activity.hours[0].at, "2026-10-21T15:00:00Z");
    assert_eq!(activity.hours[23].at, "2026-10-22T14:00:00Z");
    let first = &activity.hours[0];
    assert_eq!(
        (
            first.runs,
            first.ok,
            first.not_successful,
            first.in_progress
        ),
        (62, 60, 2, 0)
    );
    assert_eq!(first.by_trigger.schedule, 62);
    assert_eq!(first.until, "2026-10-21T16:00:00Z");
    // The median of its finished runs, and what most of its unsuccessful ones say: the
    // keys of one node count together.
    assert_eq!(first.median_seconds, Some(2.0));
    assert_eq!(
        first.failure,
        Some(LeadingFailure {
            text: "orders: KeyError: 'region'".into(),
            runs: 2
        })
    );
    // On a tie, the latest.
    assert_eq!(
        activity.hours[23].failure,
        Some(LeadingFailure {
            text: "error".into(),
            runs: 1
        })
    );
    assert_eq!(activity.hours[1].median_seconds, None);
    assert_eq!(activity.hours[1].failure, None);
    assert_eq!(activity.total.median_seconds, Some(3.0));
    // Midnight UTC is the tenth hour, whatever zone the server shows times in.
    assert_eq!(activity.hours[9].at, "2026-10-22T00:00:00Z");
    assert_eq!(activity.hours[9].by_status.cancelled, 1);
    let last = &activity.hours[23];
    assert_eq!(
        (last.runs, last.ok, last.not_successful, last.in_progress),
        (3, 0, 2, 1)
    );
    assert_eq!(
        last.by_status,
        StatusCounts {
            running: 1,
            interrupted: 1,
            failed: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        last.by_trigger,
        TriggerCounts {
            manual: 1,
            api: 1,
            unknown: 1,
            ..Default::default()
        }
    );
    assert_eq!(activity.total.runs, 66);
    assert_eq!(
        activity.hours.iter().map(|h| h.runs).sum::<usize>(),
        activity.total.runs
    );
    assert_eq!(
        activity.summary,
        "66 runs in the last 24 hours · 5 not successful · 1 in progress · median 3.0s · \
             62 schedule, 2 api, 1 manual, 1 unknown"
    );
    assert_eq!(activity.excluded, None);
    // By status: only those runs, their times and their failures.
    let failed = run_activity(
        &facts,
        &ActivityFilter {
            statuses: vec!["failed".into(), "error".into()],
            ..Default::default()
        },
        now,
    );
    assert_eq!(failed.total.runs, 3);
    assert_eq!(failed.total.median_seconds, None);
    assert_eq!(failed.statuses, ["failed", "error"]);
    assert_eq!(seconds_text(0.04), "0.0s");
    assert_eq!(seconds_text(90.0), "1.5m");
    assert_eq!(seconds_text(5400.0), "1.5h");
}

#[test]
fn activity_without_the_schedules_runs_counts_the_rest() {
    use TriggeredBy::{Api, Client, Manual, Schedule};
    let now = at("2026-10-22T14:00:00Z");
    let counts = [
        counted("2026-10-22 13", "success", Some(Schedule), 1_440),
        counted("2026-10-22 13", "success", Some(Api), 1),
        counted("2026-10-22 13", "success", None, 4),
    ];
    let facts = barca_db::db::RunActivityFacts {
        counts: counts.to_vec(),
        ..Default::default()
    };
    let only = ActivityFilter {
        triggered_by: vec![Manual, Api, Client],
        ..Default::default()
    };
    let activity = run_activity(&facts, &only, now);
    assert_eq!(activity.triggered_by, vec![Manual, Api, Client]);
    assert_eq!(activity.total.runs, 1);
    assert_eq!(activity.summary, "1 run in the last 24 hours · 1 api");
    assert_eq!(
        run_activity(&facts, &ActivityFilter::default(), now).summary,
        "1,445 runs in the last 24 hours · 1,440 schedule, 1 api, 4 unknown"
    );
    assert_eq!(
        run_activity(&Default::default(), &ActivityFilter::default(), now).summary,
        "0 runs in the last 24 hours"
    );
    // #969: leaving the schedule's runs out keeps the runs that recorded no trigger, and
    // says what it left out.
    let hidden = run_activity(
        &facts,
        &ActivityFilter {
            not_triggered_by: vec![Schedule],
            ..Default::default()
        },
        now,
    );
    assert_eq!(hidden.total.runs, 5);
    assert_eq!(hidden.total.by_trigger.unknown, 4);
    assert_eq!(hidden.not_triggered_by, vec![Schedule]);
    let left_out = hidden.excluded.expect("what was left out");
    assert_eq!(
        (left_out.runs, left_out.by_trigger.schedule),
        (1_440, 1_440)
    );
    assert_eq!(
        hidden.summary,
        "5 runs in the last 24 hours · 1 api, 4 unknown"
    );
}
