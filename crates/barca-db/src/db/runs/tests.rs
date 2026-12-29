use super::*;

#[tokio::test]
async fn cached_progress_replaces_counts_and_never_changes_a_terminal_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&path).await.unwrap();
    create_run(&path, "r", "run", "[]", None, Some(3))
        .await
        .unwrap();
    for cached in [2, 2, 1] {
        set_cached_progress(&path, "r", cached, 3).await.unwrap();
        let run = get_run(&path, "r").await.unwrap().unwrap();
        assert_eq!(run.steps_cached, cached as i64);
        assert_eq!(run.steps_executed, 0);
        assert_eq!(run.steps_total, Some(3));
    }
    finish_run(&path, "r", "success", 2, 1, 1.0).await.unwrap();
    set_cached_progress(&path, "r", 99, 100).await.unwrap();
    let run = get_run(&path, "r").await.unwrap().unwrap();
    assert_eq!(
        (run.steps_cached, run.steps_executed, run.steps_total),
        (1, 2, Some(3))
    );
}

#[tokio::test]
async fn a_run_records_its_trigger_and_a_served_run_its_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&db_path).await.unwrap();
    let trigger = barca_model::trigger::Trigger::schedule("p.py:a", 0);
    create_run_with(
        &db_path,
        NewRun {
            run_id: "tick",
            command: "get",
            files: "[]",
            target: Some("p.py:a"),
            steps_total: Some(1),
            job: Some("p.py:a"),
            trigger: &trigger,
            traced: false,
            sinks: None,
            scope: None,
        },
    )
    .await
    .unwrap();
    let run = get_run(&db_path, "tick").await.unwrap().unwrap();
    assert_eq!(
        run.triggered_by,
        Some(barca_model::trigger::TriggeredBy::Schedule)
    );
    assert_eq!(run.scheduled_at.as_deref(), Some("1970-01-01T00:00:00Z"));
    assert_eq!(run.schedule_id.as_deref(), Some("p.py:a"));
    assert!(get_run_outcome(&db_path, "tick").await.unwrap().is_none());
    assert!(
        set_run_outcome(&db_path, "tick", "success", r#"{"status":"success"}"#)
            .await
            .unwrap()
    );
    assert_eq!(
        get_run(&db_path, "tick").await.unwrap().unwrap().status,
        "success"
    );
    assert_eq!(
        get_run_outcome(&db_path, "tick").await.unwrap().as_deref(),
        Some(r#"{"status":"success"}"#)
    );
    // A run that never started still has a row, with its outcome.
    record_unstarted_run(
        &db_path,
        NewRun {
            run_id: "queued",
            command: "run",
            files: "[]",
            target: Some("t"),
            steps_total: None,
            job: None,
            trigger: &barca_model::trigger::Trigger::api(),
            traced: false,
            sinks: None,
            scope: None,
        },
        "cancelled",
        r#"{"status":"cancelled"}"#,
    )
    .await
    .unwrap();
    let run = get_run(&db_path, "queued").await.unwrap().unwrap();
    assert_eq!(run.status, "cancelled");
    assert_eq!(
        run.triggered_by,
        Some(barca_model::trigger::TriggeredBy::Api)
    );
    assert!(run.finished_at.is_some());
    // An ordinary run is recorded as started by hand.
    create_run(&db_path, "cli", "get", "[]", None, Some(1))
        .await
        .unwrap();
    assert_eq!(
        get_run(&db_path, "cli")
            .await
            .unwrap()
            .unwrap()
            .triggered_by,
        Some(barca_model::trigger::TriggeredBy::Manual)
    );
}

/// The runs list reads each run's first failure from `idx_mat_failed`: the plan names it,
/// and the answer is the one a scan of the run's rows gives.
#[tokio::test]
async fn a_runs_first_failure_is_read_from_its_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    init_db(&path).await.unwrap();
    create_run(&path, "r", "get", "[]", None, Some(3))
        .await
        .unwrap();
    {
        let _g = db_guard().await;
        let (_db, conn) = open_conn(&path).await.unwrap();
        for (node, status, error) in [
            ("p.py:ok", "success", ""),
            ("p.py:first", "failed", "first bad"),
            ("p.py:second", "failed", "second bad"),
        ] {
            conn.execute(
                "INSERT INTO materializations (run_id, node_id, status, error_type, \
                 error_message) VALUES ('r', ?1, ?2, 'ValueError', NULLIF(?3, ''))",
                [node, status, error],
            )
            .await
            .unwrap();
        }
        let mut plan = conn
            .query(
                &format!("EXPLAIN QUERY PLAN SELECT {FAILURE_INDEXED} FROM runs"),
                (),
            )
            .await
            .unwrap();
        let mut details = Vec::new();
        while let Some(row) = plan.next().await.unwrap() {
            details.push(row.get::<String>(3).unwrap());
        }
        assert!(
            details.iter().any(|d| d.contains("idx_mat_failed")),
            "{details:?}"
        );
    }
    let run = get_run(&path, "r").await.unwrap().unwrap();
    let failure = run.failure.expect("the run has a failed step");
    assert_eq!(failure.node, "p.py:first");
    assert_eq!(failure.error, "ValueError: first bad");
}

/// Rows of `runs` as an hour of every-minute ticks and a few other runs leave them.
async fn seed_runs(path: &str, rows: &[(&str, &str, Option<&str>, &str)]) {
    let (_db, conn) = open_conn(path).await.unwrap();
    for (run_id, status, trigger, started_at) in rows {
        conn.execute(
            "INSERT INTO runs (run_id, command, files, status, triggered_by, started_at) \
             VALUES (?1, 'get', '[]', ?2, NULLIF(?3, ''), ?4)",
            [*run_id, *status, trigger.unwrap_or_default(), *started_at],
        )
        .await
        .unwrap();
    }
}

async fn plan_of(path: &str, sql: &str) -> Vec<String> {
    let (_db, conn) = open_conn(path).await.unwrap();
    let mut plan = conn
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), ())
        .await
        .unwrap();
    let mut details = Vec::new();
    while let Some(row) = plan.next().await.unwrap() {
        details.push(row.get::<String>(3).unwrap());
    }
    details
}

#[tokio::test]
async fn legacy_errors_are_failed_in_history_filters_and_activity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&path).await.unwrap();
    seed_runs(
        &path,
        &[
            ("legacy", "error", Some("api"), "2026-10-22 08:00:00"),
            ("new", "failed", Some("api"), "2026-10-22 08:01:00"),
            ("ok", "success", Some("api"), "2026-10-22 08:02:00"),
        ],
    )
    .await;
    let filter = RunFilter {
        statuses: vec!["failed".into()],
        ..Default::default()
    };
    let runs = get_runs_filtered(&path, 10, &filter).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|r| r.status == "failed"));
    assert_eq!(
        get_run(&path, "legacy").await.unwrap().unwrap().status,
        "failed"
    );
    assert_eq!(listed(&path, 10, &filter).await.1, 2);
    let facts = run_activity(&path, "2026-10-22 08:00:00", &RunFilter::default())
        .await
        .unwrap();
    assert_eq!(
        facts.counts.iter().filter(|r| r.status == "failed").count(),
        1
    );
    assert_eq!(
        facts
            .counts
            .iter()
            .find(|r| r.status == "failed")
            .unwrap()
            .runs,
        2
    );
    assert!(facts.failures.iter().all(|r| r.status == "failed"));
    let (_db, conn) = open_conn(&path).await.unwrap();
    let mut rows = conn
        .query("SELECT status FROM runs WHERE run_id = 'legacy'", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        "error"
    );
}

#[tokio::test]
async fn activity_counts_the_runs_of_the_window_by_hour_status_and_trigger() {
    use barca_model::trigger::TriggeredBy::{Api, Schedule};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&path).await.unwrap();
    seed_runs(
        &path,
        &[
            // Before the window: its last second, written both ways.
            ("old", "success", Some("schedule"), "2026-10-22 07:59:59"),
            ("old_t", "success", Some("schedule"), "2026-10-22T07:59:59Z"),
            // The window's first second, and the same hour written with a `T`.
            ("edge", "success", Some("schedule"), "2026-10-22 08:00:00"),
            ("t", "success", Some("schedule"), "2026-10-22T08:30:00"),
            ("failed", "failed", Some("schedule"), "2026-10-22 08:59:59"),
            ("api", "success", Some("api"), "2026-10-22 09:00:00"),
            // A row from a barca that did not record what started it.
            ("unknown", "cancelled", None, "2026-10-22 09:10:00"),
        ],
    )
    .await;
    {
        let (_db, conn) = open_conn(&path).await.unwrap();
        conn.execute(
            "UPDATE runs SET elapsed_seconds = 2.5, target = 'daily_report' WHERE run_id IN ('edge', 'failed')",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO materializations (node_id, run_id, status, error_type, error_message) \
             VALUES ('p.py:orders', 'failed', 'failed', 'KeyError', 'region')",
            (),
        )
        .await
        .unwrap();
    }
    let row = |hour: &str, status: &str, triggered_by, runs| ActivityRow {
        hour: hour.into(),
        status: status.into(),
        triggered_by,
        runs,
    };
    let facts = run_activity(&path, "2026-10-22 08:00:00", &RunFilter::default())
        .await
        .unwrap();
    assert_eq!(
        facts.counts,
        vec![
            row("2026-10-22 08", "failed", Some(Schedule), 1),
            row("2026-10-22 08", "success", Some(Schedule), 2),
            row("2026-10-22 09", "cancelled", None, 1),
            row("2026-10-22 09", "success", Some(Api), 1),
        ]
    );
    let mut times: Vec<(String, f64)> = facts
        .durations
        .iter()
        .map(|d| (d.status.clone(), d.seconds))
        .collect();
    times.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        times,
        vec![("failed".to_string(), 2.5), ("success".to_string(), 2.5)]
    );
    // The runs that did not succeed, each with its first failed step when it has one.
    let failures: Vec<(String, Option<String>)> = facts
        .failures
        .iter()
        .map(|f| {
            (
                f.status.clone(),
                f.failure.as_ref().map(|f| f.error.clone()),
            )
        })
        .collect();
    assert_eq!(
        failures,
        vec![
            ("failed".to_string(), Some("KeyError: region".to_string())),
            ("cancelled".to_string(), None),
        ]
    );
    // With a search: only the runs whose id, target or job holds the text.
    let searched = run_activity(
        &path,
        "2026-10-22 08:00:00",
        &RunFilter {
            search: Some("DAILY".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        searched.counts,
        vec![
            row("2026-10-22 08", "failed", Some(Schedule), 1),
            row("2026-10-22 08", "success", Some(Schedule), 1),
        ]
    );
    // Answered from the index alone: ranges of it, never the runs table.
    let plan = plan_of(
        &path,
        &format!(
            "SELECT replace(substr(started_at, 1, 13), 'T', ' '), status, triggered_by, COUNT(*) \
             FROM runs WHERE {} GROUP BY 1, 2, 3 ORDER BY 1",
            RunFilter::since_sql("2026-10-22 08:00:00")
        ),
    )
    .await;
    assert!(
        plan.iter()
            .any(|d| d.contains("COVERING INDEX idx_runs_started")),
        "{plan:?}"
    );
    assert!(!plan.iter().any(|d| d.starts_with("SCAN")), "{plan:?}");
    // So are the runs that did not succeed: never a walk of the table.
    let plan = plan_of(
        &path,
        &activity_failures_sql(
            FAILURE_INDEXED,
            "triggered_by",
            &RunFilter::since_sql("2026-10-22 08:00:00"),
            "",
        ),
    )
    .await;
    assert!(
        plan.iter().any(|d| d.contains("idx_runs_started"))
            && !plan.iter().any(|d| d.starts_with("SCAN")),
        "{plan:?}"
    );
}

#[tokio::test]
async fn activity_counts_a_run_whose_process_died_as_interrupted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&path).await.unwrap();
    let mut child =
        barca_model::spawn_lock::spawn_std(&mut std::process::Command::new("true")).unwrap();
    let dead_pid = child.id();
    child.wait().unwrap();
    create_run(&path, "alive", "get", "[]", None, Some(1))
        .await
        .unwrap();
    create_run(&path, "dead", "get", "[]", None, Some(1))
        .await
        .unwrap();
    {
        let (_db, conn) = open_conn(&path).await.unwrap();
        conn.execute(
            "UPDATE runs SET pid = ?1, owner = NULL WHERE run_id = 'dead'",
            [dead_pid as i64],
        )
        .await
        .unwrap();
    }
    let facts = run_activity(&path, "2000-01-01 00:00:00", &RunFilter::default())
        .await
        .unwrap();
    let mut by_status: Vec<(String, usize)> = facts
        .counts
        .into_iter()
        .map(|r| (r.status, r.runs))
        .collect();
    by_status.sort();
    assert_eq!(
        by_status,
        vec![("interrupted".to_string(), 1), ("running".to_string(), 1)]
    );
    assert_eq!(facts.failures.len(), 1);
    assert_eq!(facts.failures[0].status, "interrupted");
    // The list says the same of each: the filter reads a dead owner's row as interrupted.
    for (statuses, expected) in [
        (vec!["running"], vec!["alive"]),
        (vec!["interrupted"], vec!["dead"]),
        (vec!["running", "interrupted"], vec!["dead", "alive"]),
    ] {
        let filter = RunFilter {
            statuses: statuses.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        };
        assert_eq!(
            listed(&path, 10, &filter).await,
            (
                expected.iter().map(|s| s.to_string()).collect(),
                expected.len()
            ),
            "{statuses:?}"
        );
    }
}

/// 40 scheduled ticks among a few runs someone started, one of them from before barca
/// recorded what started a run.
async fn ticks_and_others(path: &str) {
    init_db(path).await.unwrap();
    let ticks: Vec<String> = (0..40).map(|i| format!("tick{i:02}")).collect();
    let mut rows: Vec<(&str, &str, Option<&str>, &str)> = vec![
        ("manual1", "success", Some("manual"), "2026-10-22 08:00:00"),
        ("legacy", "success", None, "2026-10-22 08:00:01"),
        ("api1", "failed", Some("api"), "2026-10-22 08:00:02"),
    ];
    rows.extend(ticks.iter().map(|id| {
        (
            id.as_str(),
            if id == "tick07" { "failed" } else { "success" },
            Some("schedule"),
            "2026-10-22 09:00:00",
        )
    }));
    rows.push(("manual2", "success", Some("manual"), "2026-10-22T10:00:00Z"));
    seed_runs(path, &rows).await;
    let (_db, conn) = open_conn(path).await.unwrap();
    conn.execute(
        "UPDATE runs SET target = 'daily_report', job = 'p.py:daily_report' WHERE run_id IN ('api1', 'manual2')",
        (),
    )
    .await
    .unwrap();
}

async fn listed(path: &str, limit: usize, filter: &RunFilter) -> (Vec<String>, usize) {
    let runs = get_runs_filtered(path, limit, filter).await.unwrap();
    let total = count_runs_filtered(path, filter).await.unwrap();
    (runs.into_iter().map(|r| r.run_id).collect(), total)
}

/// The plan of the list's id query for `filter`.
async fn list_plan(path: &str, filter: &RunFilter) -> Vec<String> {
    let shape = {
        let (_db, conn) = open_conn(path).await.unwrap();
        super::super::run_filter::RunsShape::of(&conn)
            .await
            .unwrap()
    };
    let w = filter.sql(&shape, &[]).unwrap();
    plan_of(
        path,
        &format!(
            "SELECT id FROM runs{} WHERE {} ORDER BY id DESC LIMIT 100",
            w.index, w.condition
        ),
    )
    .await
}

#[tokio::test]
async fn the_run_list_by_trigger_reads_the_newest_of_those_runs_from_the_index() {
    use barca_model::trigger::TriggeredBy::{Api, Manual, Schedule};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db").to_string_lossy().to_string();
    ticks_and_others(&path).await;
    let by = |triggers: &[barca_model::trigger::TriggeredBy]| RunFilter {
        triggers: triggers.to_vec(),
        ..Default::default()
    };
    let others = by(&[Manual, Api]);
    assert_eq!(
        listed(&path, 2, &others).await,
        (vec!["manual2".to_string(), "api1".to_string()], 3)
    );
    assert_eq!(
        listed(&path, 100, &others).await.0,
        vec!["manual2", "api1", "manual1"]
    );
    assert_eq!(listed(&path, 1, &by(&[Schedule])).await.1, 40);
    // No filter: every run, the one that recorded no trigger included.
    assert_eq!(listed(&path, 100, &RunFilter::default()).await.0.len(), 44);
    assert_eq!(listed(&path, 100, &RunFilter::default()).await.1, 44);
    let plan = list_plan(&path, &others).await;
    assert!(
        plan.iter()
            .any(|d| d.contains("COVERING INDEX idx_runs_trigger")),
        "{plan:?}"
    );
    assert!(!plan.iter().any(|d| d.starts_with("SCAN")), "{plan:?}");
}

/// Evaluations are left out of the list and of its count by a test of each row read, not by
/// a list of every evaluation's id: the default page reads the newest rows and stops, and a
/// run that recorded no trigger (written by an older barca) is still listed and counted.
#[tokio::test]
async fn the_default_list_leaves_out_evaluations_without_reading_them_and_keeps_legacy_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&path).await.unwrap();
    let evaluations: Vec<String> = (0..30).map(|i| format!("eval{i:02}")).collect();
    let mut rows: Vec<(&str, &str, Option<&str>, &str)> = vec![
        ("legacy1", "success", None, "2026-10-22 08:00:00"),
        ("api1", "failed", Some("api"), "2026-10-22 08:00:01"),
    ];
    rows.extend(evaluations.iter().map(|id| {
        (
            id.as_str(),
            "success",
            Some("evaluation"),
            "2026-10-22 09:00:00",
        )
    }));
    rows.push(("legacy2", "success", None, "2026-10-22 10:00:00"));
    rows.push(("manual1", "success", Some("manual"), "2026-10-22 10:00:01"));
    seed_runs(&path, &rows).await;
    let names = |ids: &[&str]| ids.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let all = RunFilter::default();
    assert_eq!(
        listed(&path, 100, &all).await,
        (names(&["manual1", "legacy2", "api1", "legacy1"]), 4)
    );
    assert_eq!(
        listed(&path, 2, &all).await.0,
        names(&["manual1", "legacy2"])
    );
    assert_eq!(count_runs(&path).await.unwrap(), 4, "the count agrees");
    // With another part of the filter, and with a text.
    let succeeded = RunFilter {
        statuses: vec!["success".into()],
        ..Default::default()
    };
    assert_eq!(
        listed(&path, 100, &succeeded).await,
        (names(&["manual1", "legacy2", "legacy1"]), 3)
    );
    let text = RunFilter {
        search: Some("l".into()),
        ..Default::default()
    };
    assert_eq!(
        listed(&path, 100, &text).await,
        (names(&["manual1", "legacy2", "legacy1"]), 3)
    );
    // Asked for, they are the list.
    let asked = RunFilter {
        triggers: vec![barca_model::trigger::TriggeredBy::Evaluation],
        ..Default::default()
    };
    assert_eq!(listed(&path, 100, &asked).await.1, 30);
    // No list of the evaluations is built: the plan has no subquery over the trigger index.
    let plan = list_plan(&path, &all).await;
    assert!(
        !plan.iter().any(|d| d.contains("idx_runs_trigger")),
        "{plan:?}"
    );
    let shape = {
        let (_db, conn) = open_conn(&path).await.unwrap();
        super::super::run_filter::RunsShape::of(&conn)
            .await
            .unwrap()
    };
    let w = all.sql(&shape, &[]).unwrap();
    let plan = plan_of(
        &path,
        &format!("SELECT COUNT(*) FROM runs WHERE {}", w.condition),
    )
    .await;
    assert!(
        !plan
            .iter()
            .any(|d| d.contains("LIST SUBQUERY") && d.contains("trigger"))
            && !plan
                .iter()
                .any(|d| d.contains("idx_runs_trigger (triggered_by=?)")),
        "{plan:?}"
    );
}

/// #969: hiding the schedule's runs is an exclusion, so a run from before barca recorded
/// what started it stays listed; and each filter is read from an index.
#[tokio::test]
async fn the_run_list_filters_in_the_database_each_from_an_index() {
    use barca_model::trigger::TriggeredBy::Schedule;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db").to_string_lossy().to_string();
    ticks_and_others(&path).await;
    let names = |ids: &[&str]| ids.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let no_schedule = RunFilter {
        not_triggers: vec![Schedule],
        ..Default::default()
    };
    assert_eq!(
        listed(&path, 100, &no_schedule).await,
        (names(&["manual2", "api1", "legacy", "manual1"]), 4)
    );
    let plan = list_plan(&path, &no_schedule).await;
    assert!(
        plan.iter().any(|d| d.contains("idx_runs_trigger"))
            && !plan.iter().any(|d| d.starts_with("SCAN")),
        "{plan:?}"
    );

    let failed = RunFilter {
        statuses: vec!["failed".into(), "error".into()],
        ..Default::default()
    };
    assert_eq!(listed(&path, 1, &failed).await, (names(&["tick07"]), 2));
    let plan = list_plan(&path, &failed).await;
    assert!(
        plan.iter().any(|d| d.contains("idx_runs_status"))
            && !plan.iter().any(|d| d.starts_with("SCAN")),
        "{plan:?}"
    );

    // An hour: its first second is in, its last is the next hour's. Both spellings.
    let hour = |since: &str, until: &str| RunFilter {
        since: Some(since.into()),
        until: Some(until.into()),
        ..Default::default()
    };
    let eight = hour("2026-10-22 08:00:00", "2026-10-22 09:00:00");
    assert_eq!(
        listed(&path, 100, &eight).await,
        (names(&["api1", "legacy", "manual1"]), 3)
    );
    assert_eq!(
        listed(
            &path,
            100,
            &hour("2026-10-22 10:00:00", "2026-10-22 11:00:00")
        )
        .await,
        (names(&["manual2"]), 1)
    );
    assert_eq!(
        listed(
            &path,
            100,
            &hour("2026-10-22 09:00:01", "2026-10-22 10:00:00")
        )
        .await
        .1,
        0
    );
    let plan = list_plan(&path, &eight).await;
    assert!(
        plan.iter().any(|d| d.contains("idx_runs_started"))
            && !plan.iter().any(|d| d.starts_with("SCAN")),
        "{plan:?}"
    );

    // Text: in a run's id, target or job, whatever its case; never the table's rows.
    let search = |text: &str| RunFilter {
        search: Some(text.into()),
        ..Default::default()
    };
    assert_eq!(
        listed(&path, 100, &search("Daily_Rep")).await,
        (names(&["manual2", "api1"]), 2)
    );
    assert_eq!(listed(&path, 100, &search("tick0")).await.1, 10);
    assert_eq!(listed(&path, 100, &search("%")).await.1, 0);
    let plan = list_plan(&path, &search("daily")).await;
    assert!(
        plan.iter()
            .any(|d| d.contains("COVERING INDEX idx_runs_search")),
        "{plan:?}"
    );

    // Together: the failed runs nobody scheduled, in that hour.
    let all = RunFilter {
        statuses: vec!["failed".into()],
        not_triggers: vec![Schedule],
        search: Some("daily".into()),
        ..eight
    };
    assert_eq!(listed(&path, 100, &all).await, (names(&["api1"]), 1));
    let plan = list_plan(&path, &all).await;
    assert!(!plan.iter().any(|d| d.starts_with("SCAN")), "{plan:?}");
}

/// #1357: the run a client's post was recorded as is found by an index seek. The lookup runs
/// on every `POST /ledger/runs`, and scanned the runs table.
#[tokio::test]
async fn a_posted_run_is_found_by_its_client_run_id_through_an_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    crate::db::init_db(&path).await.unwrap();
    let (_db, conn) = crate::db::open_conn(&path).await.unwrap();
    let mut plan = conn
        .query(
            "EXPLAIN QUERY PLAN SELECT run_id FROM runs WHERE client_run_id = ?1 LIMIT 1",
            ["laptop-run"],
        )
        .await
        .unwrap();
    let mut detail = String::new();
    while let Some(row) = plan.next().await.unwrap() {
        detail.push_str(&row.get::<String>(3).unwrap());
    }
    assert!(detail.contains("idx_runs_client"), "{detail}");
    assert!(!detail.contains("SCAN"), "{detail}");
}
