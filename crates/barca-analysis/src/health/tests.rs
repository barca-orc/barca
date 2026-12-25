use super::*;
use crate::status::{LastMaterialization, PartitionState};
use barca_db::db::{RowChange, RowFacts};

fn node(id: &str, inputs: &[&str], state: CacheState) -> NodeStatus {
    let mut n: NodeStatus = serde_json::from_value(serde_json::json!({
        "id": id, "name": id, "kind": "asset", "inputs": inputs, "partitioned": false,
        "cache": {"state": "unknown", "reason": "", "detail": ""},
        "last_materialization": null, "shape": null, "env": [],
    }))
    .unwrap();
    n.cache.state = state;
    n
}

fn last(status: &str) -> Option<LastMaterialization> {
    Some(LastMaterialization {
        skip_reason: None,
        content_hash: None,
        status: status.to_string(),
        created_at: "2026-11-16 10:00:00".to_string(),
        elapsed_seconds: None,
        run_hash: None,
        artifact: None,
        format: None,
        size_bytes: None,
        rows: None,
        partition: None,
        error: (status == "failed").then(|| "boom".to_string()),
    })
}

fn failed(mut n: NodeStatus) -> NodeStatus {
    n.last_materialization = last("failed");
    n
}

fn keys(mut n: NodeStatus, total: usize, missing: usize, failed: usize) -> NodeStatus {
    n.partitioned = true;
    n.partitions = Some(PartitionState {
        total,
        cached: total - missing,
        missing,
        missing_keys: Vec::new(),
        failed,
        failed_keys: Vec::new(),
        changed: None,
        empty: 0,
        blocked: 0,
        blocked_on: None,
        behind: missing - failed,
    });
    n
}

#[test]
fn the_last_attempt_is_a_fact_of_the_row_whatever_its_health() {
    use crate::views::LastAttempt;
    let word = |mut n: NodeStatus| {
        classify(std::slice::from_mut(&mut n), Evidence::none(0));
        n.last_attempt
    };
    // No execution on record: a task that always runs reads `never_run`, as an asset does.
    assert_eq!(
        word(node("p.py:t", &[], CacheState::AlwaysRuns)),
        LastAttempt::NeverRun
    );
    assert_eq!(
        word(node("p.py:a", &[], CacheState::NeverRun)),
        LastAttempt::NeverRun
    );
    // It ran, and went well: `success`, though the node is stale now.
    let mut stale = node("p.py:a", &[], CacheState::Stale);
    stale.last_materialization = last("success");
    assert_eq!(word(stale), LastAttempt::Success);
    assert_eq!(
        word(failed(node("p.py:a", &[], CacheState::Stale))),
        LastAttempt::Failed
    );
    // A partitioned node's last materialization is one key: a failed key elsewhere counts.
    let mut some = keys(node("p.py:k", &[], CacheState::Partial), 4, 2, 1);
    some.last_materialization = last("success");
    assert_eq!(word(some), LastAttempt::Failed);
    let mut none = keys(node("p.py:k", &[], CacheState::Partial), 4, 2, 0);
    none.last_materialization = last("success");
    assert_eq!(word(none), LastAttempt::Success);
}

fn age(newest: (i64, &str), at: &str, rows: RowFacts) -> NodeAge {
    NodeAge {
        last_success_at: Some(at.to_string()),
        rows: Some(RowFacts {
            newest: (newest.0, Some(newest.1.to_string())),
            ..rows
        }),
        ..NodeAge::default()
    }
}

fn none() -> (HashMap<String, NodeAge>, HashSet<String>, HashSet<String>) {
    Default::default()
}

fn classified(mut nodes: Vec<NodeStatus>) -> Vec<NodeStatus> {
    let (ages, pinned, late) = none();
    classify(
        &mut nodes,
        Evidence {
            ages: &ages,
            pinned: &pinned,
            late: &late,
            checks: &Checks::default(),
            path: crate::refresh_path::PathEvidence::none(),
            timing: crate::estimates::Timing::none(),
            now: 0,
        },
    );
    nodes
}

/// The fixture of the TypeScript tests this module replaces: a failing source, a chain
/// below it, and one node of each resting state.
fn fixture() -> Vec<NodeStatus> {
    vec![
        failed(keys(
            node("a.py:raw", &[], CacheState::Partial),
            1205,
            100,
            100,
        )),
        node("a.py:clean", &["a.py:raw"], CacheState::Unknown),
        node("a.py:report", &["a.py:clean"], CacheState::Stale),
        {
            let mut n = node("b.py:orders", &[], CacheState::Cached);
            n.last_materialization = last("success");
            n
        },
        node("b.py:new", &[], CacheState::NeverRun),
        node("b.py:old", &[], CacheState::Stale),
    ]
}

fn word(nodes: &[NodeStatus], id: &str) -> (Health, HealthReason) {
    let n = nodes.iter().find(|n| n.id == id).unwrap();
    (n.health, n.health_reason)
}

#[test]
fn the_twelve_rows_each_decide_a_health_and_name_themselves() {
    use HealthReason as R;
    let ok = last("success");
    let row = |n: &NodeStatus, blocked, signals: &[DataSignal], late| {
        decide(n, blocked, signals, late, false)
    };
    let empty = DataSignal::Empty {
        empty_keys: 1,
        keys: 1,
        previous_empty_keys: None,
    };
    let changed = DataSignal::RowsChanged {
        changed_keys: 1,
        key: None,
        rows: 3,
        previous_rows: 300,
    };
    let behind = DataSignal::BehindInput {
        input: "p.py:in".into(),
        input_success_at: "2026-11-16 09:00:00".into(),
        last_success_at: "2026-11-14 10:00:00".into(),
    };
    let cached = {
        let mut n = node("p.py:a", &[], CacheState::Cached);
        n.last_materialization = ok.clone();
        n
    };
    // 1: its own failure outranks everything, a failed key included.
    assert_eq!(
        row(
            &failed(cached.clone()),
            true,
            std::slice::from_ref(&empty),
            true
        ),
        (Health::Failing, R::LastAttemptFailed)
    );
    assert_eq!(
        row(&keys(cached.clone(), 10, 2, 2), false, &[], false),
        (Health::Failing, R::KeysFailed)
    );
    // 2, 3: a failing node upstream, then the cache state's own word for it.
    let stale = node("p.py:a", &[], CacheState::Stale);
    assert_eq!(
        row(&stale, true, std::slice::from_ref(&empty), true),
        (Health::Blocked, R::UpstreamFailing)
    );
    let blocked = node("p.py:a", &[], CacheState::Blocked);
    assert_eq!(
        row(&blocked, false, &[], false),
        (Health::Blocked, R::CacheBlocked)
    );
    let mut waits = node("p.py:a", &[], CacheState::Stale);
    waits.cache.reason = "upstream_failed".into();
    assert_eq!(
        row(&waits, false, &[], false),
        (Health::Blocked, R::CacheBlocked)
    );
    // 4: suspect data, `empty` before `rows_changed`.
    assert_eq!(
        row(&cached, false, &[empty.clone(), changed.clone()], true),
        (Health::Suspect, R::Empty)
    );
    assert_eq!(
        row(&cached, false, &[changed, behind.clone()], true),
        (Health::Suspect, R::RowsChanged)
    );
    // 5, 6: behind an input, then a late schedule.
    let unknown = node("p.py:a", &[], CacheState::Unknown);
    assert_eq!(
        row(&unknown, false, &[behind], true),
        (Health::Behind, R::BehindInput)
    );
    assert_eq!(
        row(&cached, false, &[], true),
        (Health::Behind, R::ScheduleLate)
    );
    // 7 to 12: the cache state.
    for (state, expected) in [
        (CacheState::Stale, (Health::Behind, R::Stale)),
        (CacheState::Partial, (Health::Behind, R::Partial)),
        (CacheState::Unsynced, (Health::Behind, R::Unsynced)),
        (CacheState::Unknown, (Health::Undecided, R::Unknown)),
        (CacheState::NeverRun, (Health::NeverRun, R::NeverRun)),
        (
            CacheState::AlwaysRuns,
            (Health::NeverRun, R::NoSuccessfulRun),
        ),
        (CacheState::Cached, (Health::Ok, R::Cached)),
    ] {
        assert_eq!(
            row(&node("p.py:a", &[], state), false, &[], false),
            expected
        );
    }
    let mut task = node("t.py:t", &[], CacheState::AlwaysRuns);
    task.kind = "task".into();
    task.last_materialization = ok;
    assert_eq!(
        row(&task, false, &[], false),
        (Health::Ok, R::LastRunSucceeded)
    );
}

#[test]
fn every_cache_state_has_a_health_without_evidence() {
    for state in CacheState::ALL {
        let nodes = classified(vec![node("p.py:a", &[], state)]);
        assert_ne!(
            (state, nodes[0].health),
            (CacheState::Cached, Health::Undecided)
        );
        assert_eq!(nodes[0].measured, Some(false));
        assert!(nodes[0].signals.is_empty());
    }
}

#[test]
fn a_nodes_health_is_one_word_from_its_state_and_the_facts_around_it() {
    let nodes = classified(fixture());
    assert_eq!(
        word(&nodes, "a.py:raw"),
        (Health::Failing, HealthReason::LastAttemptFailed)
    );
    // Blocked passes through an `unknown` node to the node below it.
    assert_eq!(
        word(&nodes, "a.py:clean"),
        (Health::Blocked, HealthReason::UpstreamFailing)
    );
    assert_eq!(
        word(&nodes, "a.py:report"),
        (Health::Blocked, HealthReason::UpstreamFailing)
    );
    assert_eq!(
        word(&nodes, "b.py:orders"),
        (Health::Ok, HealthReason::Cached)
    );
    assert_eq!(
        word(&nodes, "b.py:new"),
        (Health::NeverRun, HealthReason::NeverRun)
    );
    assert_eq!(
        word(&nodes, "b.py:old"),
        (Health::Behind, HealthReason::Stale)
    );
    // On its own, the `unknown` node is undecided.
    let alone = classified(vec![node("a.py:clean", &[], CacheState::Unknown)]);
    assert_eq!(
        word(&alone, "a.py:clean"),
        (Health::Undecided, HealthReason::Unknown)
    );
    // Most severe first: the order sorts.
    assert_eq!(
        [Health::Ok, Health::Behind, Health::Undecided]
            .into_iter()
            .min(),
        Some(Health::Behind)
    );
    assert!(Health::ALL.is_sorted());
}

#[test]
fn blocked_names_the_nearest_failing_node_and_a_pin_stops_it() {
    let nodes = fixture();
    assert_eq!(
        blocked_by(&nodes, &HashSet::new()),
        HashMap::from([
            ("a.py:clean".to_string(), "a.py:raw".to_string()),
            ("a.py:report".to_string(), "a.py:raw".to_string()),
        ])
    );
    // A pinned asset is never blocked, and the failure above it does not pass it.
    assert_eq!(
        blocked_by(&nodes, &HashSet::from(["a.py:clean".to_string()])),
        HashMap::new()
    );
    // A fresh node between them stops it too; a failing node is failing, not blocked.
    let mut fresh = fixture();
    fresh[1].cache.state = CacheState::Cached;
    assert_eq!(blocked_by(&fresh, &HashSet::new()), HashMap::new());
    let mut both = fixture();
    both[2] = failed(both[2].clone());
    assert_eq!(
        blocked_by(&both, &HashSet::new()),
        HashMap::from([("a.py:clean".to_string(), "a.py:raw".to_string())])
    );
    // The first failing input, in the order `inputs` lists them; a cycle ends.
    let two = vec![
        failed(node("p.py:x", &[], CacheState::Stale)),
        failed(node("p.py:y", &[], CacheState::Stale)),
        node("p.py:z", &["p.py:x", "p.py:y"], CacheState::Stale),
    ];
    assert_eq!(blocked_by(&two, &HashSet::new())["p.py:z"], "p.py:x");
    let cycle = vec![
        node("p.py:a", &["p.py:b"], CacheState::Stale),
        node("p.py:b", &["p.py:a"], CacheState::Stale),
    ];
    assert_eq!(blocked_by(&cycle, &HashSet::new()), HashMap::new());
}

#[test]
fn empty_and_changed_counts_become_signals_with_both_numbers() {
    let ages = HashMap::from([(
        "p.py:a".to_string(),
        age(
            (5, "r2"),
            "2026-11-16 10:00:00",
            RowFacts {
                partitioned: true,
                counted: 10,
                empty: 3,
                previous_empty: Some(0),
                changed: 4,
                largest_change: Some(RowChange {
                    key: Some("k=a".into()),
                    rows: 0,
                    previous_rows: 120,
                }),
                ..RowFacts::default()
            },
        ),
    )]);
    let a = node("p.py:a", &[], CacheState::Cached);
    assert_eq!(
        signals(&a, &ages, |_| true, false),
        vec![
            DataSignal::Empty {
                empty_keys: 3,
                keys: 10,
                previous_empty_keys: Some(0)
            },
            DataSignal::RowsChanged {
                changed_keys: 4,
                key: Some("k=a".into()),
                rows: 0,
                previous_rows: 120
            },
        ]
    );
    // Facts without an empty key or a change say nothing; a task says nothing.
    let quiet = HashMap::from([(
        "p.py:a".to_string(),
        age((5, "r2"), "2026-11-16 10:00:00", RowFacts::default()),
    )]);
    assert!(signals(&a, &quiet, |_| true, false).is_empty());
    let mut task = node("p.py:a", &[], CacheState::AlwaysRuns);
    task.kind = "task".into();
    assert!(signals(&task, &ages, |_| true, false).is_empty());
}

#[test]
fn an_unknown_fan_in_older_than_its_input_is_behind_it() {
    let ages = HashMap::from([
        (
            "p.py:all".to_string(),
            age((10, "r1"), "2026-11-14 10:00:00", RowFacts::default()),
        ),
        (
            "p.py:keys".to_string(),
            age((40, "r3"), "2026-11-16 09:00:00", RowFacts::default()),
        ),
        (
            "p.py:old".to_string(),
            age((4, "r0"), "2026-11-13 09:00:00", RowFacts::default()),
        ),
        (
            "p.py:sensor".to_string(),
            age((50, "r4"), "2026-11-16 09:30:00", RowFacts::default()),
        ),
    ]);
    let inputs = ["p.py:keys", "p.py:old", "p.py:sensor"];
    let is_asset = |id: &str| id != "p.py:sensor";
    assert_eq!(
        signals(
            &node("p.py:all", &inputs, CacheState::Unknown),
            &ages,
            is_asset,
            false
        ),
        vec![DataSignal::BehindInput {
            input: "p.py:keys".into(),
            input_success_at: "2026-11-16 09:00:00".into(),
            last_success_at: "2026-11-14 10:00:00".into(),
        }]
    );
    // A state that already says what to do, or that it is current, raises nothing.
    for state in [CacheState::Stale, CacheState::Cached, CacheState::Partial] {
        assert!(signals(&node("p.py:all", &inputs, state), &ages, is_asset, false).is_empty());
    }
    // An input written later in the same run is not newer data.
    let same_run = HashMap::from([
        (
            "p.py:all".to_string(),
            age((10, "r1"), "2026-11-14 10:00:00", RowFacts::default()),
        ),
        (
            "p.py:keys".to_string(),
            age((12, "r1"), "2026-11-14 10:00:01", RowFacts::default()),
        ),
    ]);
    assert!(
        signals(
            &node("p.py:all", &inputs, CacheState::Unknown),
            &same_run,
            is_asset,
            false
        )
        .is_empty()
    );
}

#[test]
fn coverage_counts_what_was_measured_and_an_unmeasured_asset_is_not_ok_for_data() {
    let counted = |empty| RowFacts {
        counted: 1,
        empty,
        ..RowFacts::default()
    };
    let ages = HashMap::from([
        (
            "p.py:a".to_string(),
            age((1, "r1"), "2026-11-16 10:00:00", counted(0)),
        ),
        (
            "p.py:b".to_string(),
            age((2, "r1"), "2026-11-16 10:00:00", counted(1)),
        ),
        // A result no worker counted: recorded, not measured.
        (
            "p.py:c".to_string(),
            age((3, "r1"), "2026-11-16 10:00:00", RowFacts::default()),
        ),
    ]);
    let mut task = node("p.py:t", &[], CacheState::AlwaysRuns);
    task.kind = "task".into();
    let mut result = StatusResult {
        disk_usage: Default::default(),
        target: None,
        targets: Vec::new(),
        nodes: vec![
            node("p.py:a", &[], CacheState::Cached),
            node("p.py:b", &[], CacheState::Cached),
            node("p.py:c", &[], CacheState::Cached),
            node("p.py:d", &[], CacheState::NeverRun),
            task,
        ],
        summary: Default::default(),
        data_coverage: Default::default(),
        as_of: None,
        rollup: None,
        filter: None,
        sinks_mode: None,
    };
    let (_, pinned, late) = none();
    attach(
        &mut result,
        Evidence {
            ages: &ages,
            pinned: &pinned,
            late: &late,
            checks: &Checks::default(),
            path: crate::refresh_path::PathEvidence::none(),
            timing: crate::estimates::Timing::none(),
            now: 0,
        },
        &HashSet::new(),
    );
    assert_eq!(
        result.data_coverage,
        DataCoverage {
            assets: 4,
            measured: 2,
            suspect: 1
        }
    );
    assert_eq!(
        result.data_coverage.line(),
        "2 of 4 assets measured, 1 suspect"
    );
    let measured: Vec<Option<bool>> = result.nodes.iter().map(|n| n.measured).collect();
    assert_eq!(
        measured,
        [Some(true), Some(true), Some(false), Some(false), None]
    );
    assert_eq!(result.nodes[1].health, Health::Suspect);
    // 7 of 556: the unmeasured ones are counted as assets and nothing else.
    let many = DataCoverage {
        assets: 556,
        measured: 7,
        suspect: 0,
    };
    assert_eq!(many.line(), "7 of 556 assets measured");
}

#[test]
fn the_enum_words_are_the_ones_the_wire_carries() {
    for health in Health::ALL {
        assert_eq!(
            serde_json::to_value(health).unwrap(),
            serde_json::json!(health.as_str())
        );
    }
    for reason in [
        HealthReason::LastAttemptFailed,
        HealthReason::KeysFailed,
        HealthReason::UpstreamFailing,
        HealthReason::CacheBlocked,
        HealthReason::Empty,
        HealthReason::RowsChanged,
        HealthReason::BehindInput,
        HealthReason::ScheduleLate,
        HealthReason::Stale,
        HealthReason::Partial,
        HealthReason::Unsynced,
        HealthReason::Unknown,
        HealthReason::NeverRun,
        HealthReason::NoSuccessfulRun,
        HealthReason::LastRunSucceeded,
        HealthReason::Cached,
    ] {
        assert_eq!(
            serde_json::to_value(reason).unwrap(),
            serde_json::json!(reason.as_str())
        );
    }
    assert_eq!(Health::Suspect.word(), "suspect data");
    assert_eq!(Health::NeverRun.word(), "never run");
    assert!(Health::Suspect.is_fresh() && !Health::Behind.is_fresh());
}

/// A check of `id` that ended at `finished_at`, trusted for ten minutes after.
fn check(outcome: TickTargetOutcome, finished_at: i64) -> Check {
    Check {
        last: LastCheck {
            at: chrono::DateTime::from_timestamp(finished_at, 0)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            outcome,
            schedule: "p.py:clock".to_string(),
        },
        finished_at: finished_at as f64 + 0.5,
        trusted_until: Some(finished_at as f64 + 600.0),
    }
}

/// A sensor every tick polls, a cutoff asset below it the read path says would run, and
/// a report below that it cannot decide: the audit case. Rows recorded at `window_at`
/// (the cutoff asset's newest) and long ago (the report's last success).
fn undecided_below_a_cutoff(window_at: &str) -> Vec<NodeStatus> {
    let at = |mut n: NodeStatus, created_at: &str| {
        n.last_materialization = last("success");
        n.last_materialization.as_mut().unwrap().created_at = created_at.to_string();
        n
    };
    let mut clock = at(node("p.py:clock", &[], CacheState::AlwaysRuns), window_at);
    clock.kind = "sensor".into();
    vec![
        clock,
        at(
            node("p.py:window", &["p.py:clock"], CacheState::Stale),
            window_at,
        ),
        at(
            node("p.py:report", &["p.py:window"], CacheState::Unknown),
            "2026-11-10 08:00:00",
        ),
    ]
}

// 2026-11-16 10:00:00 UTC.
const TICK_ENDED: i64 = 1_794_823_200;

fn classified_with(mut nodes: Vec<NodeStatus>, checks: &Checks, now: i64) -> Vec<NodeStatus> {
    let (ages, pinned, late) = none();
    classify(
        &mut nodes,
        Evidence {
            ages: &ages,
            pinned: &pinned,
            late: &late,
            checks,
            path: crate::refresh_path::PathEvidence::none(),
            timing: crate::estimates::Timing::none(),
            now,
        },
    );
    nodes
}

fn checked(outcome: TickTargetOutcome) -> Checks {
    Checks {
        by_node: HashMap::from([
            ("p.py:report".to_string(), check(outcome, TICK_ENDED)),
            (
                "p.py:clock".to_string(),
                check(TickTargetOutcome::Rebuilt, TICK_ENDED),
            ),
        ]),
        ..Checks::default()
    }
}

#[test]
fn a_node_the_read_path_cannot_decide_takes_the_verdict_of_the_tick_that_checked_it() {
    use TickTargetOutcome::*;
    assert_eq!(
        chrono::DateTime::from_timestamp(TICK_ENDED, 0)
            .unwrap()
            .to_rfc3339(),
        "2026-11-16T10:00:00+00:00"
    );
    let report = |nodes: &[NodeStatus]| word(nodes, "p.py:report");
    // The tick polled the sensor and rebuilt the cutoff asset a second before it ended.
    let rows = || undecided_below_a_cutoff("2026-11-16 09:59:59");
    let now = TICK_ENDED + 180;

    // No tick record: as before.
    let none = classified_with(rows(), &Checks::default(), now);
    assert_eq!(report(&none), (Health::Undecided, HealthReason::Unknown));
    assert_eq!(none[2].last_check, None);

    // Found up to date, or rebuilt: ok, and every node says what its last check did.
    for outcome in [UpToDate, Rebuilt] {
        let got = classified_with(rows(), &checked(outcome), now);
        assert_eq!(report(&got), (Health::Ok, HealthReason::CheckedUpToDate));
        let last = got[2].last_check.as_ref().unwrap();
        assert_eq!(
            (last.at.as_str(), last.outcome, last.schedule.as_str()),
            ("2026-11-16T10:00:00Z", outcome, "p.py:clock")
        );
        // A sensor's check is carried too, and decides nothing: it is not undecided.
        assert_eq!(got[0].last_check.as_ref().unwrap().outcome, Rebuilt);
        assert_eq!(got[0].health_reason, HealthReason::LastRunSucceeded);
        // The cutoff asset is decided by the read path: its check changes nothing.
        assert_eq!(
            word(&got, "p.py:window"),
            (Health::Behind, HealthReason::Stale)
        );
    }
    assert_eq!(
        checked(UpToDate).by_node["p.py:report"].last.line(now),
        "checked 3m ago, up to date"
    );
    assert_eq!(
        checked(Rebuilt).by_node["p.py:report"]
            .last
            .line(now + 3600),
        "checked 1h ago, rebuilt"
    );

    // A newer check that failed, or did not reach it, decides nothing.
    for outcome in [Failed, NotReached] {
        let got = classified_with(rows(), &checked(outcome), now);
        assert_eq!(report(&got), (Health::Undecided, HealthReason::Unknown));
        assert_eq!(got[2].last_check.as_ref().unwrap().outcome, outcome);
    }

    // Something above it was recorded after the tick ended: changed since.
    let later = classified_with(
        undecided_below_a_cutoff("2026-11-16 10:01:00"),
        &checked(UpToDate),
        now,
    );
    assert_eq!(report(&later), (Health::Undecided, HealthReason::Unknown));
    // Unless a tick's run still in flight recorded it: its verdict is on its way.
    let ages = HashMap::from(["p.py:clock", "p.py:window"].map(|id| {
        (
            id.to_string(),
            NodeAge {
                last_run: Some(barca_db::db::RunTotals {
                    run_id: "run-next".to_string(),
                    elapsed_seconds: None,
                    keys: 1,
                    calls: 0,
                    failed: 0,
                }),
                ..NodeAge::default()
            },
        )
    }));
    let in_flight = Checks {
        in_flight: HashSet::from(["run-next".to_string()]),
        ..checked(UpToDate)
    };
    let (pinned, late) = (HashSet::new(), HashSet::new());
    let mut running = undecided_below_a_cutoff("2026-11-16 10:01:00");
    classify(
        &mut running,
        Evidence {
            ages: &ages,
            pinned: &pinned,
            late: &late,
            checks: &in_flight,
            path: crate::refresh_path::PathEvidence::none(),
            timing: crate::estimates::Timing::none(),
            now,
        },
    );
    assert_eq!(
        report(&running),
        (Health::Ok, HealthReason::CheckedUpToDate)
    );

    // Its definition is not the one its last success recorded: edited since.
    let edited = Checks {
        redefined: HashSet::from(["p.py:report".to_string()]),
        ..checked(UpToDate)
    };
    assert_eq!(
        report(&classified_with(rows(), &edited, now)),
        (Health::Undecided, HealthReason::Unknown)
    );

    // The verdict expires, and one of a schedule that is gone never stands.
    let expired = classified_with(rows(), &checked(UpToDate), TICK_ENDED + 601);
    assert_eq!(report(&expired), (Health::Undecided, HealthReason::Unknown));
    assert!(expired[2].last_check.is_some());
    let mut gone = checked(UpToDate);
    gone.by_node.get_mut("p.py:report").unwrap().trusted_until = None;
    assert_eq!(
        report(&classified_with(rows(), &gone, now)),
        (Health::Undecided, HealthReason::Unknown)
    );

    // Only `unknown` asks: a failure, or a state the read path decided, keeps its row.
    let mut failing = rows();
    failing[2].last_materialization = last("failed");
    assert_eq!(
        report(&classified_with(failing, &checked(UpToDate), now)).0,
        Health::Failing
    );
    let mut stale = rows();
    stale[2].cache.state = CacheState::Stale;
    assert_eq!(
        report(&classified_with(stale, &checked(UpToDate), now)),
        (Health::Behind, HealthReason::Stale)
    );
}

/// A node whose verdict stands is not behind an input the tick rebuilt: the tick read
/// that result and found the node up to date.
#[test]
fn a_standing_verdict_silences_behind_input() {
    let ages = HashMap::from([
        (
            "p.py:window".to_string(),
            age((9, "r9"), "2026-11-16 09:59:59", RowFacts::default()),
        ),
        (
            "p.py:report".to_string(),
            age((4, "r1"), "2026-11-10 08:00:00", RowFacts::default()),
        ),
    ]);
    let (pinned, late) = (HashSet::new(), HashSet::new());
    let run = |checks: &Checks| {
        let mut nodes = undecided_below_a_cutoff("2026-11-16 09:59:59");
        classify(
            &mut nodes,
            Evidence {
                ages: &ages,
                pinned: &pinned,
                late: &late,
                checks,
                path: crate::refresh_path::PathEvidence::none(),
                timing: crate::estimates::Timing::none(),
                now: TICK_ENDED + 180,
            },
        );
        nodes.remove(2)
    };
    let before = run(&Checks::default());
    assert_eq!(
        (before.health, before.health_reason),
        (Health::Behind, HealthReason::BehindInput)
    );
    let after = run(&checked(TickTargetOutcome::UpToDate));
    assert_eq!(
        (after.health, after.health_reason),
        (Health::Ok, HealthReason::CheckedUpToDate)
    );
    assert!(after.signals.is_empty());
}

#[test]
fn a_recorded_definition_is_compared_by_hash_or_by_its_components() {
    let components = vec![
        ("code".to_string(), "c1".to_string()),
        ("kind".to_string(), "k1".to_string()),
    ];
    let same = |recorded: &str| same_definition(recorded, "abc", &components);
    assert!(same(r#"{"@definition":"abc","input p.py:x":"i"}"#));
    assert!(!same(r#"{"@definition":"abd"}"#));
    // A row from before definitions were named lists every digest.
    assert!(same(r#"{"code":"c1","kind":"k1","input p.py:x":"i"}"#));
    assert!(!same(r#"{"code":"c2","kind":"k1"}"#));
    assert!(!same(r#"{"code":"c1","kind":"k1","helper p.py:f":"h"}"#));
    assert!(!same(r#"{"input p.py:x":"i"}"#));
    assert!(!same(""));
}
