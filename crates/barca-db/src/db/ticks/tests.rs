use super::*;

async fn fresh() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&db_path).await.unwrap();
    (dir, db_path)
}

fn tick<'a>(
    schedule_id: &'a str,
    scheduled_at: i64,
    action: TickDecision,
    skipped_for: Option<&'a str>,
    run_id: Option<&'a str>,
) -> NewTick<'a> {
    NewTick {
        schedule_id,
        scheduled_at,
        action,
        skipped_for,
        run_id,
    }
}

const JOB: &str = "pipeline.py:inbox";

#[tokio::test]
async fn explicit_skips_keep_counts_when_target_details_are_trimmed() {
    let (_dir, db) = fresh().await;
    for slot in 0..=TICKS_WITH_TARGETS {
        let run = format!("skip-{slot}");
        record_tick(&db, tick(JOB, slot, TickDecision::Fired, None, Some(&run)))
            .await
            .unwrap();
        record_tick_finished(
            &db,
            JOB,
            slot,
            &run,
            slot as f64 + 0.1,
            "skipped",
            &[(JOB.to_string(), TickTargetOutcome::Skipped)],
        )
        .await
        .unwrap();
    }
    let rows = ticks_for_schedule(&db, JOB, 100).await.unwrap();
    assert!(rows.last().unwrap().targets.is_none());
    for row in rows {
        assert_eq!(row.run_status.as_deref(), Some("skipped"));
        let counts = row.counts.unwrap();
        assert_eq!(
            (
                counts.skipped,
                counts.rebuilt,
                counts.failed,
                counts.not_reached
            ),
            (1, 0, 0, 0)
        );
    }
}

#[tokio::test]
async fn every_schedules_ticks_are_read_newest_first_with_their_count() {
    let (_dir, db) = fresh().await;
    use TickDecision::*;
    assert_eq!(recent_ticks(&db, 10).await.unwrap(), (Vec::new(), 0));
    record_tick(&db, tick(JOB, 100, Fired, None, Some("run-1")))
        .await
        .unwrap();
    record_tick(&db, tick("pipeline.py:pulse", 130, Paused, None, None))
        .await
        .unwrap();
    record_tick(&db, tick(JOB, 160, Skipped, Some("run-1"), None))
        .await
        .unwrap();
    let (ticks, total) = recent_ticks(&db, 2).await.unwrap();
    assert_eq!(total, 3);
    let slots: Vec<(&str, i64)> = ticks
        .iter()
        .map(|t| (t.schedule_id.as_str(), t.scheduled_at))
        .collect();
    assert_eq!(slots, [(JOB, 160), ("pipeline.py:pulse", 130)]);
    let missing = _dir.path().join("none.db").to_string_lossy().to_string();
    assert_eq!(recent_ticks(&missing, 10).await.unwrap(), (Vec::new(), 0));
}

#[tokio::test]
async fn each_decision_is_one_row_read_newest_first() {
    let (_dir, db) = fresh().await;
    use TickDecision::*;
    record_tick(&db, tick(JOB, 100, Fired, None, Some("run-1")))
        .await
        .unwrap();
    record_tick(&db, tick(JOB, 160, Skipped, Some("run-1"), None))
        .await
        .unwrap();
    record_tick(&db, tick(JOB, 220, Paused, None, None))
        .await
        .unwrap();
    record_tick(&db, tick(JOB, 280, Failing, None, None))
        .await
        .unwrap();
    record_tick(&db, tick("pipeline.py:other", 280, Fired, None, None))
        .await
        .unwrap();

    let ticks = ticks_for_schedule(&db, JOB, 10).await.unwrap();
    let seen: Vec<_> = ticks
        .iter()
        .map(|t| {
            (
                t.scheduled_at,
                t.action,
                t.skipped_for.as_deref(),
                t.run_id.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        vec![
            (280, Failing, None, None),
            (220, Paused, None, None),
            (160, Skipped, Some("run-1"), None),
            (100, Fired, None, Some("run-1")),
        ]
    );
    // Nothing about a run until it starts and ends.
    assert!(ticks.iter().all(|t| t.started_at.is_none()
        && t.finished_at.is_none()
        && t.run_status.is_none()
        && t.queue_wait_seconds.is_none()
        && t.counts.is_none()
        && t.targets.is_none()));
    assert_eq!(ticks_for_schedule(&db, JOB, 2).await.unwrap().len(), 2);
    // A fired tick whose run could not join the queue has no run.
    let other = ticks_for_schedule(&db, "pipeline.py:other", 10)
        .await
        .unwrap();
    assert_eq!((other.len(), other[0].run_id.clone()), (1, None));
}

#[tokio::test]
async fn a_run_adds_its_start_its_end_and_each_targets_outcome() {
    let (_dir, db) = fresh().await;
    record_tick(
        &db,
        tick(JOB, 100, TickDecision::Fired, None, Some("run-1")),
    )
    .await
    .unwrap();
    record_tick_started(&db, JOB, 100, "run-1", 104.5, 4.5)
        .await
        .unwrap();
    let started = &ticks_for_schedule(&db, JOB, 1).await.unwrap()[0];
    assert_eq!(started.started_at, Some(104.5));
    assert_eq!(started.queue_wait_seconds, Some(4.5));
    assert_eq!(started.finished_at, None, "started, not finished");

    let targets = vec![
        (JOB.to_string(), TickTargetOutcome::Rebuilt),
        (
            "pipeline.py:orders".to_string(),
            TickTargetOutcome::UpToDate,
        ),
        ("pipeline.py:report".to_string(), TickTargetOutcome::Failed),
        (
            "pipeline.py:export".to_string(),
            TickTargetOutcome::NotReached,
        ),
    ];
    record_tick_finished(&db, JOB, 100, "run-1", 110.0, "failed", &targets)
        .await
        .unwrap();
    let done = &ticks_for_schedule(&db, JOB, 1).await.unwrap()[0];
    assert_eq!(done.finished_at, Some(110.0));
    assert_eq!(done.run_status.as_deref(), Some("failed"));
    assert_eq!(
        done.counts,
        Some(TickCounts {
            rebuilt: 1,
            up_to_date: 1,
            failed: 1,
            not_reached: 1,
            skipped: 0,
        })
    );
    assert_eq!(done.targets.as_ref(), Some(&targets));

    // Another run's end does not touch the tick, nor does a tick that was never recorded.
    record_tick_finished(&db, JOB, 100, "run-other", 999.0, "success", &[])
        .await
        .unwrap();
    record_tick_finished(&db, JOB, 5_000, "run-1", 999.0, "success", &[])
        .await
        .unwrap();
    record_tick_started(&db, JOB, 100, "run-other", 999.0, 1.0)
        .await
        .unwrap();
    assert_eq!(
        &ticks_for_schedule(&db, JOB, 10).await.unwrap(),
        std::slice::from_ref(done)
    );
}

#[tokio::test]
async fn a_nodes_outcomes_come_from_every_schedule_that_reaches_it() {
    let (_dir, db) = fresh().await;
    let orders = "pipeline.py:orders";
    // A node whose id is a prefix of another's is not confused with it.
    let longer = "pipeline.py:orders_daily";
    for (schedule, at, run, outcome) in [
        (JOB, 100, "run-1", TickTargetOutcome::Rebuilt),
        (
            "pipeline.py:nightly",
            150,
            "run-2",
            TickTargetOutcome::UpToDate,
        ),
        (JOB, 200, "run-3", TickTargetOutcome::Failed),
    ] {
        record_tick(
            &db,
            tick(schedule, at, TickDecision::Fired, None, Some(run)),
        )
        .await
        .unwrap();
        record_tick_finished(
            &db,
            schedule,
            at,
            run,
            at as f64 + 5.0,
            "success",
            &[
                (schedule.to_string(), TickTargetOutcome::Rebuilt),
                (orders.to_string(), outcome),
            ],
        )
        .await
        .unwrap();
    }
    // A fired tick still running, a skipped one and one that never had the node: no answer.
    record_tick(
        &db,
        tick(JOB, 300, TickDecision::Fired, None, Some("run-4")),
    )
    .await
    .unwrap();
    record_tick(
        &db,
        tick(JOB, 360, TickDecision::Skipped, Some("run-4"), None),
    )
    .await
    .unwrap();
    record_tick(
        &db,
        tick(
            "pipeline.py:hourly",
            400,
            TickDecision::Fired,
            None,
            Some("run-5"),
        ),
    )
    .await
    .unwrap();
    record_tick_finished(
        &db,
        "pipeline.py:hourly",
        400,
        "run-5",
        401.0,
        "success",
        &[(longer.to_string(), TickTargetOutcome::Rebuilt)],
    )
    .await
    .unwrap();

    let got = tick_outcomes_for_node(&db, orders, 10).await.unwrap();
    let seen: Vec<_> = got
        .iter()
        .map(|o| (o.schedule_id.as_str(), o.scheduled_at, o.outcome))
        .collect();
    assert_eq!(
        seen,
        vec![
            (JOB, 200, TickTargetOutcome::Failed),
            ("pipeline.py:nightly", 150, TickTargetOutcome::UpToDate),
            (JOB, 100, TickTargetOutcome::Rebuilt),
        ]
    );
    assert_eq!(got[0].run_id.as_deref(), Some("run-3"));
    assert_eq!(got[0].finished_at, Some(205.0));
    assert_eq!(
        tick_outcomes_for_node(&db, orders, 2).await.unwrap().len(),
        2
    );
    assert_eq!(
        tick_outcomes_for_node(&db, longer, 10).await.unwrap().len(),
        1
    );
    assert!(
        tick_outcomes_for_node(&db, "pipeline.py:absent", 10)
            .await
            .unwrap()
            .is_empty()
    );
}

async fn count(db: &str, schedule: &str) -> usize {
    ticks_for_schedule(db, schedule, usize::MAX)
        .await
        .unwrap()
        .len()
}

#[tokio::test]
async fn a_schedule_keeps_its_newest_thousand_ticks_and_none_older_than_fourteen_days() {
    let (_dir, db) = fresh().await;
    // An every-minute schedule: 1,005 ticks.
    for i in 0..1_005 {
        record_tick(&db, tick(JOB, i * 60, TickDecision::Paused, None, None))
            .await
            .unwrap();
    }
    let ticks = ticks_for_schedule(&db, JOB, usize::MAX).await.unwrap();
    assert_eq!(ticks.len(), 1_000);
    assert_eq!(ticks[0].scheduled_at, 1_004 * 60);
    assert_eq!(ticks[999].scheduled_at, 5 * 60, "the oldest five are gone");

    // A daily schedule: the fifteenth tick drops the first, exactly 14 days is kept.
    let daily = "pipeline.py:daily";
    for day in 0..=14 {
        record_tick(
            &db,
            tick(daily, day * 86_400, TickDecision::Paused, None, None),
        )
        .await
        .unwrap();
    }
    assert_eq!(count(&db, daily).await, 15);
    record_tick(
        &db,
        tick(daily, 14 * 86_400 + 1, TickDecision::Paused, None, None),
    )
    .await
    .unwrap();
    assert_eq!(count(&db, daily).await, 15, "day 0 went, the new one came");
    // Trimming one schedule leaves the other alone.
    assert_eq!(count(&db, JOB).await, 1_000);

    // A schedule that no longer ticks is trimmed by age across the table.
    trim_ticks(&db, 1_004 * 60 + TICK_MAX_AGE_SECONDS - 60)
        .await
        .unwrap();
    assert_eq!(
        count(&db, JOB).await,
        2,
        "the two newest are within 14 days"
    );
    trim_ticks(&db, i64::MAX / 2).await.unwrap();
    assert_eq!(count(&db, JOB).await + count(&db, daily).await, 0);
}

#[tokio::test]
async fn target_lists_are_kept_for_the_newest_twenty_fired_ticks() {
    let (_dir, db) = fresh().await;
    let targets = vec![(JOB.to_string(), TickTargetOutcome::Rebuilt)];
    for i in 0..25_i64 {
        let run = format!("run-{i}");
        record_tick(
            &db,
            tick(JOB, i * 120, TickDecision::Fired, None, Some(&run)),
        )
        .await
        .unwrap();
        // A skipped tick between fired ones does not count toward the twenty.
        record_tick(
            &db,
            tick(JOB, i * 120 + 60, TickDecision::Skipped, Some(&run), None),
        )
        .await
        .unwrap();
        record_tick_finished(
            &db,
            JOB,
            i * 120,
            &run,
            i as f64 * 120.0 + 90.0,
            "success",
            &targets,
        )
        .await
        .unwrap();
    }
    let fired: Vec<TickRecord> = ticks_for_schedule(&db, JOB, usize::MAX)
        .await
        .unwrap()
        .into_iter()
        .filter(|t| t.action == TickDecision::Fired)
        .collect();
    assert_eq!(fired.len(), 25);
    assert!(fired[..20].iter().all(|t| t.targets.is_some()));
    assert!(fired[20..].iter().all(|t| t.targets.is_none()));
    // The counts stay.
    assert!(
        fired
            .iter()
            .all(|t| t.counts.is_some_and(|c| c.rebuilt == 1))
    );
    assert_eq!(
        tick_outcomes_for_node(&db, JOB, 100).await.unwrap().len(),
        20
    );
}

#[tokio::test]
async fn a_database_without_the_table_has_no_ticks() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("none.db").to_string_lossy().to_string();
    assert!(
        ticks_for_schedule(&missing, JOB, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        tick_outcomes_for_node(&missing, JOB, 10)
            .await
            .unwrap()
            .is_empty()
    );
    let (_dir, db) = fresh().await;
    {
        let _g = db_guard_for(&db).await;
        let (_db, conn) = open_conn(&db).await.unwrap();
        conn.execute("DROP TABLE schedule_ticks", ()).await.unwrap();
    }
    assert!(ticks_for_schedule(&db, JOB, 10).await.unwrap().is_empty());
    assert!(
        tick_outcomes_for_node(&db, JOB, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

/// One read answers for every node: its newest finished outcome across schedules, and
/// the runs of ticks still in flight.
#[tokio::test]
async fn the_timings_of_every_schedule_are_read_at_once() {
    let (_dir, db) = fresh().await;
    assert!(tick_timings(&db).await.unwrap().is_empty());
    // Three fired ticks: one finished, one failed, one still running; and one that waits.
    for (slot, run, wait, end) in [
        (100, "run-1", 4.5, Some(("success", 110.0))),
        (160, "run-2", 0.0, Some(("failed", 163.0))),
        (220, "run-3", 2.0, None),
    ] {
        record_tick(&db, tick(JOB, slot, TickDecision::Fired, None, Some(run)))
            .await
            .unwrap();
        record_tick_started(&db, JOB, slot, run, slot as f64 + wait, wait)
            .await
            .unwrap();
        if let Some((status, at)) = end {
            record_tick_finished(&db, JOB, slot, run, at, status, &[])
                .await
                .unwrap();
        }
    }
    record_tick(
        &db,
        tick(JOB, 280, TickDecision::Fired, None, Some("run-4")),
    )
    .await
    .unwrap();
    record_tick(&db, tick(JOB, 340, TickDecision::Paused, None, None))
        .await
        .unwrap();
    record_tick(
        &db,
        tick(JOB, 400, TickDecision::Skipped, Some("run-4"), None),
    )
    .await
    .unwrap();
    let timings = tick_timings(&db).await.unwrap();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[JOB].decisions[0], (400, TickDecision::Skipped));
    // Newest first; a tick whose run has not started has no wait yet.
    assert_eq!(timings[JOB].queue_waits, [2.0, 0.0, 4.5]);
    // Only a run that succeeded says how long a run takes.
    assert_eq!(timings[JOB].run_seconds, [5.5]);
}

#[tokio::test]
async fn the_newest_outcome_of_every_node_is_read_at_once() {
    let (_dir, db) = fresh().await;
    let (orders, report) = ("pipeline.py:orders", "pipeline.py:report");
    use TickTargetOutcome::*;
    for (job, slot, run, finished, targets) in [
        (
            JOB,
            100,
            "run-1",
            105.0,
            vec![(orders, Rebuilt), (report, Rebuilt)],
        ),
        (
            "pipeline.py:nightly",
            150,
            "run-2",
            190.0,
            vec![(orders, UpToDate)],
        ),
        (
            JOB,
            160,
            "run-3",
            170.0,
            vec![(orders, Failed), (report, NotReached)],
        ),
    ] {
        record_tick(&db, tick(job, slot, TickDecision::Fired, None, Some(run)))
            .await
            .unwrap();
        let targets: Vec<(String, TickTargetOutcome)> = targets
            .into_iter()
            .map(|(n, o)| (n.to_string(), o))
            .collect();
        record_tick_finished(&db, job, slot, run, finished, "success", &targets)
            .await
            .unwrap();
    }
    // A tick still running, one that was skipped, and one that never joined the queue.
    record_tick(
        &db,
        tick(JOB, 220, TickDecision::Fired, None, Some("run-4")),
    )
    .await
    .unwrap();
    record_tick(
        &db,
        tick(JOB, 280, TickDecision::Skipped, Some("run-4"), None),
    )
    .await
    .unwrap();
    record_tick(
        &db,
        tick("pipeline.py:nightly", 300, TickDecision::Fired, None, None),
    )
    .await
    .unwrap();

    let got = latest_ticks(&db).await.unwrap();
    // Newest by when the run ended, not by slot: the nightly tick ended last.
    let seen = |node: &str| {
        let o = &got.outcomes[node];
        (
            o.schedule_id.clone(),
            o.scheduled_at,
            o.finished_at,
            o.outcome,
        )
    };
    assert_eq!(
        seen(orders),
        (
            "pipeline.py:nightly".to_string(),
            150,
            Some(190.0),
            UpToDate
        )
    );
    assert_eq!(
        seen(report),
        (JOB.to_string(), 160, Some(170.0), NotReached)
    );
    assert_eq!(got.outcomes.len(), 2);
    assert_eq!(got.in_flight, vec!["run-4".to_string()]);
    // The ticks that did not leave a node fresh, back to the last one that did: `orders`
    // failed at 170 and was found up to date at 190; `report` was not reached at 170, after
    // the tick that rebuilt it.
    assert_eq!(
        got.misses,
        HashMap::from([(report.to_string(), vec![(JOB.to_string(), 170.0)])])
    );

    let (_dir, empty) = fresh().await;
    assert_eq!(latest_ticks(&empty).await.unwrap(), LatestTicks::default());
    assert_eq!(
        latest_ticks("/nonexistent/metadata.db").await.unwrap(),
        LatestTicks::default()
    );
}
