use super::*;

const NOW: f64 = 1794830400.0;

fn facts<'a>() -> RunFacts<'a> {
    RunFacts {
        status: "success",
        target: None,
        job: None,
        triggered_by: None,
        principal: None,
        attempts: None,
        retries: None,
        steps_total: None,
        steps_executed: 0,
        steps_cached: 0,
        steps_failed: None,
        steps_skipped: None,
        started_at: "",
        plan_reasons: None,
        cancellation: None,
    }
}

fn reason(
    category: ReasonCategory,
    subject: Option<&str>,
    nodes: u64,
    steps: u64,
    example: &str,
) -> PlanReason {
    PlanReason {
        category,
        subject: subject.map(str::to_string),
        nodes,
        steps,
        example: example.to_string(),
    }
}

fn plan() -> PlanReasons {
    PlanReasons {
        nodes: 469,
        steps: 5_492,
        omitted: 2,
        reasons: vec![
            reason(
                ReasonCategory::NewKeys,
                None,
                1,
                5_000,
                "billing.py:invoices_by_account",
            ),
            reason(
                ReasonCategory::CodeChanged,
                Some("helper billing.py:_n"),
                29,
                29,
                "billing.py:dunning_05",
            ),
            reason(
                ReasonCategory::InputsChanged,
                Some("input billing.py:dunning_05"),
                3,
                3,
                "billing.py:marts_01",
            ),
            reason(
                ReasonCategory::CodeChanged,
                Some("code"),
                2,
                2,
                "crm.py:owners_00",
            ),
        ],
    }
}

fn node(id: &str, keys: usize, failed: usize, seconds: f64) -> RunNodeSummary {
    RunNodeSummary {
        skipped: 0,
        node_id: id.into(),
        keys,
        failed,
        elapsed_seconds: seconds,
        calls: 0,
        status: None,
        blocked_by: None,
    }
}

fn planned(id: &str, status: &str, blocked_by: Option<&str>) -> RunNodeSummary {
    RunNodeSummary {
        status: Some(status.into()),
        blocked_by: blocked_by.map(str::to_string),
        ..node(id, 0, 0, 0.0)
    }
}

fn step(id: &str, seconds: f64) -> RunStep {
    RunStep {
        node_id: id.into(),
        status: "success".into(),
        elapsed_seconds: Some(seconds),
        ..Default::default()
    }
}

#[test]
fn steps_are_grouped_by_the_reason_they_ran_most_steps_first() {
    let plan = plan();
    let why = why_ran(Some(&plan), false, 5_492, false, false);
    assert_eq!(
        why.headline,
        "5,492 steps ran: 5,000 new partition keys, 31 code changed, 3 input changed"
    );
    let categories: Vec<_> = why.groups.iter().map(|g| g.category).collect();
    assert_eq!(
        categories,
        [
            ReasonCategory::NewKeys,
            ReasonCategory::CodeChanged,
            ReasonCategory::InputsChanged
        ]
    );
    let subjects: Vec<_> = why.groups[1]
        .rows
        .iter()
        .map(|r| r.subject.as_deref())
        .collect();
    assert_eq!(subjects, [Some("helper billing.py:_n"), Some("code")]);
    // The input's word is the category's; the subject names the node.
    assert_eq!(
        why.groups[2].rows[0].subject.as_deref(),
        Some("billing.py:dunning_05")
    );
    let keys = &why.groups[0].rows[0];
    assert_eq!(keys.counts, "5,000 steps of 1 node");
    assert_eq!(keys.line, "5,000 steps of 1 node: invoices_by_account");
    assert!((keys.share - 5_000.0 / 5_492.0).abs() < 1e-9);
    assert_eq!(why.groups[1].rows[0].line, "29 nodes: helper billing.py:_n");
    assert_eq!(why.omitted, 2);
    assert!(!why.partial);
}

/// The audit of 2026-11-17: 29 steps, 27 of them sensors, read as `29 steps of 29 nodes
/// were not cache hits` and as one sensor of 27 steps.
#[test]
fn a_group_of_sensors_is_a_count_of_nodes_with_an_example() {
    let plan = PlanReasons {
        nodes: 29,
        steps: 29,
        omitted: 0,
        reasons: vec![
            reason(ReasonCategory::Sensor, None, 27, 27, "feeds.py:poll_inbox"),
            reason(ReasonCategory::NeverRun, None, 2, 2, "feeds.py:orders"),
        ],
    };
    let why = why_ran(Some(&plan), false, 29, false, false);
    assert_eq!(
        why.headline,
        "29 steps ran: 27 sensors (always run), 2 never run"
    );
    assert_eq!(why.groups[0].label, "sensors (always run)");
    let row = &why.groups[0].rows[0];
    assert_eq!(row.counts, "27 nodes");
    assert_eq!(row.example_text, "e.g. poll_inbox");
    assert_eq!(row.line, "27 nodes, e.g. poll_inbox");
    assert_eq!(
        why_lines(&why, 8),
        [
            "why: 29 steps ran: 27 sensors (always run), 2 never run",
            "  sensors (always run)",
            "    27 nodes, e.g. poll_inbox",
            "  never run",
            "    2 nodes, e.g. orders",
        ]
    );
    let one = PlanReasons {
        nodes: 1,
        steps: 1,
        omitted: 0,
        reasons: vec![reason(
            ReasonCategory::Sensor,
            None,
            1,
            1,
            "feeds.py:poll_inbox",
        )],
    };
    let why = why_ran(Some(&one), false, 1, false, false);
    assert_eq!(why.headline, "1 step ran: 1 sensor (always runs)");
    assert_eq!(why.groups[0].rows[0].line, "1 node: poll_inbox");
}

#[test]
fn a_step_counted_under_several_subjects_never_exceeds_the_runs_steps() {
    let plan = PlanReasons {
        nodes: 2,
        steps: 2,
        omitted: 0,
        reasons: vec![
            reason(ReasonCategory::CodeChanged, Some("code"), 2, 2, "a.py:x"),
            reason(
                ReasonCategory::CodeChanged,
                Some("helper a.py:f"),
                2,
                2,
                "a.py:x",
            ),
        ],
    };
    let why = why_ran(Some(&plan), false, 2, false, false);
    assert_eq!(why.groups[0].steps, 2);
    assert_eq!(why.headline, "2 steps ran: 2 code changed");
}

#[test]
fn many_groups_are_summed_up_and_long_groups_cut_in_the_lines() {
    let categories = [
        ReasonCategory::NeverRun,
        ReasonCategory::Failed,
        ReasonCategory::Evicted,
        ReasonCategory::Task,
        ReasonCategory::RefreshAll,
    ];
    let plan = PlanReasons {
        nodes: 5,
        steps: 15,
        omitted: 1,
        reasons: categories
            .iter()
            .enumerate()
            .map(|(i, c)| reason(*c, None, 1, 5 - i as u64, "a.py:x"))
            .collect(),
    };
    let why = why_ran(Some(&plan), true, 0, false, false);
    assert_eq!(
        why.headline,
        "15 steps decided to run so far: 5 never run, 4 failed in an earlier run, \
             3 artifact evicted, and 2 more reasons"
    );
    assert!(why.partial);
    assert_eq!(
        why_lines(&why, 8).last().unwrap(),
        "  not listed: 1 smaller reason"
    );
    let subjects = PlanReasons {
        nodes: 3,
        steps: 3,
        omitted: 0,
        reasons: (0..3)
            .map(|i| {
                reason(
                    ReasonCategory::EnvChanged,
                    Some(&format!("env VAR_{i}")),
                    1,
                    1,
                    "a.py:x",
                )
            })
            .collect(),
    };
    let lines = why_lines(&why_ran(Some(&subjects), false, 3, false, false), 2);
    assert_eq!(
        lines[1..],
        [
            "  environment changed",
            "    1 node: VAR_0",
            "    1 node: VAR_1",
            "    and 1 more (--json lists them)"
        ]
    );
}

#[test]
fn a_run_that_decided_nothing_says_so_in_a_sentence() {
    let none = |live, executed, never| why_ran(None, live, executed, true, never);
    assert_eq!(none(true, 0, false).headline, "No step decided to run yet.");
    assert_eq!(
        none(false, 0, false).headline,
        "Every step was served from cache."
    );
    assert_eq!(
        none(false, 4_976, false).headline,
        "4,976 steps ran, but this run recorded no reasons (barca records them from 0.43)."
    );
    assert_eq!(
        none(false, 0, true).headline,
        "It was cancelled before it decided what to run."
    );
    let empty = PlanReasons::default();
    assert!(
        why_ran(Some(&empty), false, 0, false, false)
            .groups
            .is_empty()
    );
}

#[test]
fn every_category_has_its_own_words() {
    let all = [
        ReasonCategory::NeverRun,
        ReasonCategory::NewKeys,
        ReasonCategory::Failed,
        ReasonCategory::CodeChanged,
        ReasonCategory::InputsChanged,
        ReasonCategory::EnvChanged,
        ReasonCategory::Changed,
        ReasonCategory::Refresh,
        ReasonCategory::RefreshCascade,
        ReasonCategory::RefreshAll,
        ReasonCategory::ArtifactMissing,
        ReasonCategory::Evicted,
        ReasonCategory::Task,
        ReasonCategory::Sensor,
        ReasonCategory::NotExamined,
    ];
    let labels: std::collections::HashSet<_> = all.iter().map(|c| reason_label(*c)).collect();
    assert_eq!(labels.len(), all.len());
    let clauses: std::collections::HashSet<_> = all.iter().map(|c| reason_clause(*c, 1)).collect();
    assert_eq!(clauses.len(), all.len());
}

#[test]
fn the_token_that_asked_for_a_run_is_named() {
    assert_eq!(
        requested_by(Some(TriggeredBy::Api), Some("token:ci-bot")),
        "api · token:ci-bot"
    );
    assert_eq!(requested_by(Some(TriggeredBy::Schedule), None), "schedule");
    assert_eq!(requested_by(None, None), "unknown");
}

/// The audit of 2026-11-17: 29 steps with no retries read `29 attempts`.
#[test]
fn retries_are_counted_apart_from_first_attempts() {
    assert_eq!(
        attempts_label(Some(29), Some(0)).as_deref(),
        Some("29 attempts: one per step, none retried")
    );
    assert_eq!(
        attempts_label(Some(19_461), Some(62)).as_deref(),
        Some("19,461 attempts: 19,399 steps, 62 retries")
    );
    assert_eq!(
        attempts_label(Some(3), Some(1)).as_deref(),
        Some("3 attempts: 2 steps, 1 retry")
    );
    assert_eq!(
        attempts_label(Some(1), Some(0)).as_deref(),
        Some("1 attempt: one per step, none retried")
    );
    // A run recorded before barca counted retries.
    assert_eq!(attempts_label(Some(3), None).as_deref(), Some("3 attempts"));
    assert_eq!(attempts_label(None, None), None);
    assert_eq!(attempts_label(Some(0), Some(0)), None);
}

#[test]
fn a_run_cancelled_in_the_queue_never_started_and_says_what_it_waited_for() {
    let cancel = |by, principal: Option<&str>, started, behind: &[&str], same: Option<&str>| {
        cancellation_notice(&Cancellation {
            by,
            principal: principal.map(str::to_string),
            started,
            waiting_behind: behind.iter().map(|r| r.to_string()).collect(),
            same_as: same.map(str::to_string),
        })
    };
    assert_eq!(
        cancel(
            CancelledBy::Request,
            Some("token:ops"),
            false,
            &["a", "b"],
            Some("b")
        ),
        CancellationNotice {
            headline: "Not started: the same target was already running as run b.".into(),
            detail: Some(
                "Cancelled by token:ops while it waited in the queue; it executed nothing.".into()
            ),
            run: Some("b".into()),
        }
    );
    let behind = cancel(CancelledBy::Request, None, false, &["a"], None);
    assert_eq!(
        behind.headline,
        "Not started: cancelled while it waited in the queue."
    );
    assert_eq!(
        behind.detail.as_deref(),
        Some("It waited behind run a. Cancelled.")
    );
    assert_eq!(behind.run.as_deref(), Some("a"));
    let stopped = cancel(CancelledBy::Shutdown, None, true, &[], None);
    assert_eq!(
        stopped.headline,
        "Cancelled by the server stopping while it ran."
    );
    assert_eq!(stopped.run, None);
    // A run that kept a step for another run finished it after the cancel (#654): the
    // detail does not say "before the cancel".
    assert_eq!(
        stopped.detail.as_deref(),
        Some(
            "The steps it finished are cached, any it went on with after the cancel for \
             another run that was waiting for them included."
        )
    );
}

#[test]
fn targets_are_a_list_the_jobs_node_ids_when_recorded() {
    let of = |target, job| {
        targets(RunFacts {
            target,
            job,
            ..facts()
        })
    };
    assert_eq!(
        of(Some("orders, daily_report"), None),
        ["orders", "daily_report"]
    );
    assert_eq!(
        of(Some("orders"), Some("p.py:daily_report,p.py:orders")),
        ["p.py:daily_report", "p.py:orders"]
    );
    assert!(of(None, Some("all")).is_empty());
    assert!(of(None, None).is_empty());
}

#[test]
fn steps_are_counted_by_outcome_and_a_run_that_did_not_finish_says_what_it_started() {
    let of = |status, total, executed, cached, failed| {
        step_counts(StepFacts {
            status,
            steps_total: total,
            steps_executed: executed,
            steps_cached: cached,
            steps_failed: failed,
            steps_skipped: 0,
        })
    };
    assert_eq!(of("success", Some(8), 8, 0, 0).outcome, "8 ok · 0 cached");
    assert_eq!(
        of("success", None, 0, 9_236, 0).outcome,
        "0 ok · 9,236 cached"
    );
    assert_eq!(
        of("failed", Some(10), 8, 0, 1).outcome,
        "7 ok · 1 failed · 0 cached · 2 not reached"
    );
    let cancelled = of("cancelled", Some(4), 1, 0, 0);
    assert_eq!(cancelled.outcome, "1 started · 0 cached · 3 not reached");
    // A live run includes decided cache hits, leaving only undecided or unfinished work.
    let live = of("running", Some(1_000), 12, 980, 0);
    assert_eq!(live.outcome, "12 ok · 980 cached · 8 left");
    assert_eq!(live.not_reached_line, None);
}

/// A partitioned plan can leave both keys and whole nodes unreached.
#[test]
fn a_runs_numbers_add_up_and_say_their_units() {
    let run = RunFacts {
        status: "failed",
        steps_total: Some(48),
        steps_executed: 38,
        steps_cached: 0,
        attempts: Some(38),
        retries: Some(0),
        ..facts()
    };
    let mut nodes: Vec<RunNodeSummary> = (0..5)
        .map(|i| planned(&format!("p.py:n{i}"), "ran", None))
        .collect();
    nodes.push(RunNodeSummary {
        status: Some("ran".into()),
        ..node("p.py:left_input", 23, 4, 40.0)
    });
    nodes.push(RunNodeSummary {
        status: Some("ran".into()),
        ..node("p.py:right_input", 8, 2, 0.1)
    });
    nodes.push(planned(
        "p.py:left_output",
        "skipped",
        Some("p.py:left_input"),
    ));
    nodes.push(planned(
        "p.py:right_output",
        "skipped",
        Some("p.py:right_input"),
    ));
    let c = explain(run, &nodes, &[], NOW).counts;
    assert_eq!((c.steps, c.nodes), (48, Some(9)));
    assert_eq!(
        (c.ran, c.ok, c.failed, c.cached, c.not_reached),
        (38, 32, 6, 0, 10)
    );
    assert_eq!(c.ok + c.failed + c.cached + c.not_reached, c.steps);
    assert_eq!(c.ok + c.failed, c.ran);
    assert_eq!(c.attempts, Some(c.ran + c.retries.unwrap()));
    assert_eq!(c.outcome, "32 ok · 6 failed · 0 cached · 10 not reached");
    assert_eq!(c.planned, "48 steps planned over 9 nodes");
    assert_eq!(
        c.not_reached_line.as_deref(),
        Some("10 steps not reached, 2 nodes never started: left_output, right_output")
    );
    assert_eq!(
        c.attempts_line.as_deref(),
        Some("38 attempts: one per step, none retried")
    );
    assert_eq!(c.not_reached_nodes, Some(2));
}

/// A step that runs because an earlier run's attempt failed is a reason, not a retry: the
/// two sentences cannot contradict each other (#1042).
#[test]
fn a_step_that_failed_in_an_earlier_run_is_not_called_a_retry() {
    let plan = PlanReasons {
        nodes: 2,
        steps: 4,
        omitted: 0,
        reasons: vec![
            reason(ReasonCategory::Failed, None, 1, 3, "p.py:right_input"),
            reason(ReasonCategory::Sensor, None, 1, 1, "p.py:clock"),
        ],
    };
    let run = RunFacts {
        status: "failed",
        steps_total: Some(42),
        steps_executed: 4,
        steps_cached: 37,
        steps_failed: Some(3),
        steps_skipped: Some(0),
        attempts: Some(4),
        retries: Some(0),
        plan_reasons: Some(&plan),
        ..facts()
    };
    let e = explain(run, &[], &[], NOW);
    assert_eq!(
        e.why.headline,
        "4 steps ran: 3 failed in an earlier run, 1 sensor (always runs)"
    );
    assert_eq!(
        e.attempts.as_deref(),
        Some("4 attempts: one per step, none retried")
    );
    assert!(!format!("{:?}", e.why).contains("retry"));
    assert_eq!(e.steps, "1 ok · 3 failed · 37 cached · 1 not reached");
    assert_eq!(
        e.counts.not_reached_line.as_deref(),
        Some("1 step not reached")
    );
}

/// A run that stopped early had reasons for more steps than it ran: the headline says both.
#[test]
fn the_headline_never_claims_steps_the_run_did_not_run() {
    let plan = plan();
    let run = RunFacts {
        status: "failed",
        steps_executed: 5_000,
        plan_reasons: Some(&plan),
        ..facts()
    };
    assert!(
        explain(run, &[], &[], NOW)
            .why
            .headline
            .starts_with("5,492 steps were due to run, 5,000 ran: "),
    );
}

fn pointer(format: &str, size: u64) -> serde_json::Value {
    serde_json::json!({"_barca_artifact": {"path": format!("a.{format}"), "format": format, "size_bytes": size}})
}

/// A run's outputs are rows of served fields, never the raw pointer (#1042).
#[test]
fn outputs_are_rows_from_the_outcome_or_the_listed_steps() {
    let targets = vec!["p.py:feed".to_string(), "p.py:orders".to_string()];
    let outcome = serde_json::json!({"status": "success", "targets": {
        "p.py:orders": {"status": "success", "final_output": pointer("parquet", 2_833)},
        "p.py:feed": {"status": "success", "final_output": pointer("json", 4)},
    }});
    let steps = [RunStep {
        node_id: "p.py:orders".into(),
        status: "success".into(),
        rows: Some(50),
        ..Default::default()
    }];
    let rows = run_outputs("success", Some(&outcome), &targets, &steps);
    assert_eq!(
        rows.iter().map(|r| r.line.as_str()).collect::<Vec<_>>(),
        ["feed  json · 4 B", "orders  parquet · 2.8 KB · 50 rows"]
    );
    assert_eq!(rows[1].rows, Some(50));
    assert!(
        !serde_json::to_string(&rows)
            .unwrap()
            .contains("_barca_artifact")
    );
    // One target: its `final_output`.
    let single = serde_json::json!({"status": "success", "final_output": pointer("json", 28)});
    let one = run_outputs("success", Some(&single), &targets[..1], &[]);
    assert_eq!(one[0].line, "feed  json · 28 B");
    // A partitioned target: keys, and their sizes summed.
    let keyed = serde_json::json!({"status": "success", "final_output": {
        "day=1": pointer("json", 10), "day=2": pointer("json", 12),
    }});
    let keys = run_outputs("success", Some(&keyed), &targets[..1], &[]);
    assert_eq!(keys[0].line, "feed  json · 2 keys · 22 B");
    // No outcome (a local run): the steps it listed.
    let listed = [RunStep {
        node_id: "p.py:orders".into(),
        status: "success".into(),
        artifact_path: Some("a.parquet".into()),
        artifact_format: Some("parquet".into()),
        artifact_size_bytes: Some(2_833),
        rows: Some(50),
        ..Default::default()
    }];
    let local = run_outputs("success", None, &targets, &listed);
    assert_eq!(local.len(), 1);
    assert_eq!(local[0].line, "orders  parquet · 2.8 KB · 50 rows");
    // A task's value is not an artifact, and a failed run returned nothing.
    let value = serde_json::json!({"status": "success", "final_output": {"sent": 3}});
    assert!(run_outputs("success", Some(&value), &targets[..1], &[]).is_empty());
    assert!(run_outputs("failed", Some(&outcome), &targets, &steps).is_empty());
}

#[test]
fn what_became_of_each_target_is_one_line() {
    let forecast = RunNodeSummary {
        status: Some("ran".into()),
        ..node("p.py:demand_forecast", 3_077, 7, 2.0)
    };
    let nodes = vec![
        planned("p.py:retailer_accounts", "cached", None),
        forecast.clone(),
        planned("p.py:promo_plan", "skipped", Some("p.py:demand_forecast")),
        planned("p.py:publish_plan", "skipped", Some("p.py:demand_forecast")),
    ];
    let of = |target, job, nodes: &[RunNodeSummary]| {
        target_outcomes(
            RunFacts {
                target,
                job,
                ..facts()
            },
            nodes,
        )
    };
    assert_eq!(
        of(Some("publish_plan"), Some("p.py:publish_plan"), &nodes),
        ["publish_plan did not run: upstream demand_forecast failed 7 keys"]
    );
    assert_eq!(
        of(
            Some("demand_forecast"),
            Some("p.py:demand_forecast"),
            &nodes
        ),
        ["demand_forecast failed: 7 of 3,077 keys"]
    );
    assert_eq!(
        of(Some("retailer_accounts"), None, &nodes),
        ["retailer_accounts was cached: nothing to do"]
    );
    let mut late = nodes.clone();
    late.push(planned("p.py:late", "skipped", None));
    assert_eq!(
        of(Some("late"), Some("p.py:late"), &late),
        ["late did not run: the run stopped before it"]
    );
    // The server could not rebuild the plan: the nodes carry no status.
    let unplanned = [RunNodeSummary {
        status: None,
        ..forecast
    }];
    assert!(of(Some("publish_plan"), Some("p.py:publish_plan"), &unplanned).is_empty());
    assert!(of(None, Some("all"), &nodes).is_empty());
}

#[test]
fn a_run_in_progress_says_how_far_and_an_eta_from_the_rate_so_far() {
    let run = RunFacts {
        status: "running",
        started_at: "2026-11-16 11:50:00",
        steps_total: Some(23_278),
        steps_executed: 9_000,
        ..facts()
    };
    let p = progress(run, NOW);
    assert_eq!(
        (p.done, p.total, p.percent),
        (9_000, Some(23_278), Some(38))
    );
    // 14,278 steps left at 15 a second.
    assert_eq!(p.eta.as_deref(), Some("about 16m left"));
    let rfc = RunFacts {
        started_at: "2026-11-16T11:50:00.000Z",
        ..run
    };
    assert_eq!(progress(rfc, NOW).eta_seconds, p.eta_seconds);
    // No ETA before a step executed; cached steps are done.
    let cached = RunFacts {
        status: "running",
        started_at: "2026-11-16 11:59:55",
        steps_total: Some(10),
        steps_cached: 4,
        ..facts()
    };
    let p = progress(cached, NOW);
    assert_eq!((p.percent, p.eta), (Some(40), None));
    assert_eq!(left_label(30.0), "under a minute left");
    assert_eq!(left_label(2.0 * 3600.0 + 300.0), "about 2h 5m left");
}

#[test]
fn only_a_run_in_progress_has_progress() {
    let live = explain(
        RunFacts {
            status: "running",
            ..facts()
        },
        &[],
        &[],
        NOW,
    );
    assert!(live.progress.is_some());
    assert!(live.why.partial);
    let done = explain(facts(), &[], &[], NOW);
    assert_eq!(done.progress, None);
    assert_eq!(done.requested_by, "unknown");
    assert_eq!(done.steps, "0 ok · 0 cached");
}

#[test]
fn the_slowest_nodes_are_ranked_by_their_summed_time_the_summary_first() {
    let nodes = [
        node("a", 10, 0, 3.0),
        node("b", 1, 0, 9.0),
        node("c", 1, 0, 0.0),
    ];
    let steps: Vec<RunStep> = (0..7)
        .map(|i| step(&format!("p.py:n{i}"), i as f64 + 1.0))
        .collect();
    let ids = |rows: Vec<SlowNode>| rows.into_iter().map(|r| r.node_id).collect::<Vec<_>>();
    assert_eq!(ids(slowest_nodes(&nodes, &steps, 5)), ["b", "a"]);
    assert_eq!(ids(slowest_nodes(&[], &steps, 2)), ["p.py:n6", "p.py:n5"]);
}

#[test]
fn counts_are_grouped_in_thousands() {
    assert_eq!(count(0), "0");
    assert_eq!(count(999), "999");
    assert_eq!(count(1_000), "1,000");
    assert_eq!(count(19_461), "19,461");
    assert_eq!(count(1_234_567), "1,234,567");
}
