use super::*;

fn node(state: &str, run_hash: Option<&str>) -> NodeStatus {
    NodeStatus {
        id: "p.py:a".into(),
        name: "a".into(),
        kind: "asset".into(),
        inputs: vec![],
        partitioned: false,
        cache: CacheStatus {
            state: state.parse().unwrap(),
            reason: "no_record".into(),
            detail: String::new(),
            run_hash: run_hash.map(String::from),
            artifact: None,
            changed: None,
            change_causes: None,
        },
        health: Default::default(),
        health_reason: Default::default(),
        signals: Vec::new(),
        measured: None,
        cause: None,
        root: None,
        gap_seconds: 0,
        last_check: None,
        refresh_path: None,
        stale_since: None,
        expected_fresh_at: None,
        recheck_at: None,
        no_estimate: None,
        last_attempt: Default::default(),
        typical_run_seconds: None,
        partitions: None,
        last_materialization: None,
        last_bytes_change: None,
        shape: None,
        env: vec![],
        undeclared_env: vec![],
        local: Some(false),
        schedule: None,
    }
}

#[test]
fn a_pending_post_is_unsynced_not_in_ledger_unless_the_ledger_has_it() {
    let pending = vec![PendingPost {
        node_id: "p.py:a".into(),
        run_hash: "h1".into(),
        error: None,
    }];
    let mut n = node("never_run", Some("h1"));
    assert!(not_in_ledger(&mut n, &pending));
    assert_eq!(
        (n.cache.state.as_str(), n.cache.reason.as_str()),
        ("unsynced", "not_in_ledger")
    );
    assert_eq!(n.local, Some(true));
    assert_eq!(StatusSummary::of(std::slice::from_ref(&n)).unsynced, 1);
    // The ledger already has a result, or the server's code hashes differently.
    assert!(!not_in_ledger(&mut node("cached", Some("h1")), &pending));
    assert!(!not_in_ledger(&mut node("stale", Some("h2")), &pending));
    assert!(!not_in_ledger(&mut node("never_run", Some("h1")), &[]));
}

fn report(action: &str, reason: Option<&str>) -> StepReport {
    StepReport {
        id: "p.py:a".into(),
        kind: "asset".into(),
        action: Some(action.into()),
        reason: reason.map(String::from),
        run_hash: Some("h1".into()),
        ..Default::default()
    }
}

fn history(latest_status: Option<&str>, ever: bool) -> db::NodeHistory {
    db::NodeHistory {
        last_bytes_change: None,
        latest: latest_status.map(|s| db::MaterializationRecord {
            skip_reason: None,
            content_hash: None,
            node_id: "p.py:a".into(),
            run_hash: Some("h1".into()),
            artifact_path: None,
            artifact_format: None,
            artifact_size_bytes: None,
            elapsed_seconds: None,
            status: s.into(),
            error_message: Some("boom".into()),
            created_at: String::new(),
            rows: None,
        }),
        ever_succeeded: ever,
        ..Default::default()
    }
}

#[test]
fn states_and_reasons() {
    let none = HashMap::new();
    let no_held = barca_decide::predict::HeldNodes::new();
    let h = history(None, false);
    let c = cache_status(
        Some(&report("run", Some("not_materialized"))),
        &[],
        &none,
        &h,
        &no_held,
        None,
    );
    assert_eq!(
        (c.state.as_str(), c.reason.as_str()),
        ("never_run", "no_record")
    );

    let h = history(Some("success"), true);
    let c = cache_status(
        Some(&report("run", Some("not_materialized"))),
        &[],
        &none,
        &h,
        &no_held,
        None,
    );
    assert_eq!((c.state.as_str(), c.reason.as_str()), ("stale", "changed"));

    // The split by cause, for a stale node and for a failed one (#742).
    let mut changed = report("run", Some("not_materialized"));
    changed.changed = Some(vec!["input p.py:b".into()]);
    changed.run_hash = None;
    let c = cache_status(Some(&changed), &[], &none, &h, &no_held, None);
    assert_eq!(c.change_causes.unwrap(), ["inputs_changed"]);
    let c = cache_status(
        Some(&changed),
        &["p.py:b".to_string()],
        &HashMap::from([("p.py:b".to_string(), CacheState::Stale)]),
        &h,
        &no_held,
        None,
    );
    assert_eq!(c.reason, "upstream_stale");
    assert_eq!(
        c.change_causes.unwrap(),
        ["inputs_changed", "upstream_stale"]
    );
    let mut failed = history(Some("failed"), true);
    failed.latest.as_mut().unwrap().error_message = Some("boom".into());
    let c = cache_status(Some(&changed), &[], &none, &failed, &no_held, None);
    assert_eq!(c.reason, "failed");
    assert_eq!(c.change_causes.unwrap(), ["inputs_changed"]);
    // A node that never succeeded has nothing to compare with.
    assert!(c.detail.contains("boom"));

    // Its result is recorded and its run hash is unchanged, but the artifact is gone and a
    // run needs it: that is not "changed" (#252).
    let mut missing = report("run", Some("artifact_missing"));
    missing.detail = Some("the artifact file is missing".into());
    let c = cache_status(Some(&missing), &[], &none, &h, &no_held, None);
    assert_eq!(
        (c.state.as_str(), c.reason.as_str(), c.detail.as_str()),
        ("stale", "artifact_missing", "the artifact file is missing")
    );

    let up: HashMap<String, CacheState> = [("p.py:u".to_string(), CacheState::Stale)].into();
    let c = cache_status(
        Some(&report("run", Some("not_materialized"))),
        &["p.py:u".to_string()],
        &up,
        &h,
        &no_held,
        None,
    );
    assert_eq!(
        (c.state.as_str(), c.reason.as_str()),
        ("stale", "upstream_stale")
    );

    let h = history(Some("failed"), false);
    let c = cache_status(
        Some(&report("run", Some("not_materialized"))),
        &[],
        &none,
        &h,
        &no_held,
        None,
    );
    assert_eq!(
        (c.state.as_str(), c.reason.as_str()),
        ("never_run", "failed")
    );
    assert!(c.detail.contains("boom"));

    let c = cache_status(
        Some(&report("run", Some("task"))),
        &[],
        &none,
        &h,
        &no_held,
        None,
    );
    assert_eq!(c.state, CacheState::AlwaysRuns);
    let c = cache_status(
        Some(&report("cached", None)),
        &[],
        &none,
        &h,
        &no_held,
        None,
    );
    assert_eq!(c.state, CacheState::Cached);

    // A held input (a `Manual` or pinned node a run reads as it is) is not what makes a
    // node stale, whatever its own state (#985): the node reads its current result.
    let h = history(Some("success"), true);
    let held: barca_decide::predict::HeldNodes = [(
        "p.py:u".to_string(),
        barca_decide::cache::ReadAsIs {
            pinned: false,
            stale: true,
        },
    )]
    .into();
    let c = cache_status(
        Some(&report("run", Some("not_materialized"))),
        &["p.py:u".to_string()],
        &up,
        &h,
        &held,
        None,
    );
    assert_eq!((c.state.as_str(), c.reason.as_str()), ("stale", "changed"));
    // And a cached node below one says what it is up to date against.
    let c = cache_status(
        Some(&report("cached", None)),
        &["p.py:u".to_string()],
        &up,
        &h,
        &held,
        Some("up to date against 'u' as it is".to_string()),
    );
    assert_eq!(
        (c.state.as_str(), c.reason.as_str(), c.detail.as_str()),
        ("cached", "materialized", "up to date against 'u' as it is")
    );
}

#[test]
fn partition_suffix() {
    assert_eq!(partition_of("p.py:x[k=a]").as_deref(), Some("k=a"));
    assert_eq!(partition_of("p.py:x"), None);
}

fn failed(mut n: NodeStatus, error: &str) -> NodeStatus {
    n.last_materialization = Some(LastMaterialization {
        skip_reason: None,
        content_hash: None,
        status: "failed".into(),
        created_at: "2026-10-22 06:00:00".into(),
        elapsed_seconds: None,
        run_hash: None,
        artifact: None,
        format: None,
        size_bytes: None,
        rows: None,
        partition: None,
        error: Some(error.into()),
    });
    n
}

/// Every reason this file writes into a `CacheStatus` is one of [`CACHE_REASONS`], and the
/// TypeScript type of `reason` lists exactly them: `cache(<state>, "<reason>", ...)` calls,
/// `.reason = "<reason>"` assignments and `reason: "<reason>"` fields, read from the source
/// with whitespace collapsed so a call split over lines counts.
#[test]
fn every_cache_reason_written_here_is_listed() {
    let src = concat!(include_str!("../status.rs"), include_str!("tests.rs"));
    let flat = src.split_whitespace().collect::<Vec<_>>().join(" ");
    let literal = |rest: &str| -> Option<String> {
        let rest = rest.trim_start().strip_prefix('"')?;
        let end = rest.find('"')?;
        let name = &rest[..end];
        (!name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))
            .then(|| name.to_string())
    };
    let mut found = std::collections::BTreeSet::new();
    for (at, _) in flat.match_indices("cache(") {
        let before = flat[..at].chars().last();
        if before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_') {
            continue; // `cache_status(`, `remote_cache(`, ...
        }
        let args = &flat[at + "cache(".len()..];
        if let Some(comma) = args.find(',')
            && let Some(reason) = literal(&args[comma + 1..])
        {
            found.insert(reason);
        }
    }
    for needle in [".reason = ", "cache.reason = ", " reason: "] {
        for (at, _) in flat.match_indices(needle) {
            if let Some(reason) = literal(&flat[at + needle.len()..]) {
                found.insert(reason);
            }
        }
    }
    assert!(
        found.contains("not_planned") && found.len() > 10,
        "{found:?}"
    );
    let unlisted: Vec<_> = found
        .iter()
        .filter(|r| !CACHE_REASONS.contains(&r.as_str()))
        .collect();
    assert!(
        unlisted.is_empty(),
        "add to CACHE_REASONS and the OpenAPI Cache.reason enum: {unlisted:?}"
    );

    let ts = include_str!("../views/node.rs")
        .split("pub reason: String")
        .next()
        .and_then(|head| head.rsplit("type = \"").next())
        .and_then(|t| t.split("\"\n").next())
        .unwrap();
    let ts: Vec<String> = ts
        .split(" | ")
        .map(|r| r.trim_matches(|c| c == '\\' || c == '"').to_string())
        .collect();
    assert_eq!(ts, CACHE_REASONS, "the ts(type) of CacheStatus::reason");
}

#[test]
fn problems_are_every_state_but_cached_and_always_runs() {
    for state in STATES {
        let fine = matches!(state, CacheState::Cached | CacheState::AlwaysRuns);
        assert_eq!(
            needs_attention(&node(state.as_str(), None)),
            !fine,
            "{state}"
        );
    }
}

#[test]
fn a_task_whose_last_run_failed_and_a_paused_or_failing_schedule_are_problems() {
    assert!(needs_attention(&failed(node("always_runs", None), "boom")));
    let mut scheduled = node("cached", None);
    scheduled.schedule = Some(ScheduleStatus {
        cron: "0 6 * * *".into(),
        max_failures: 5,
        failures: 2,
        ..Default::default()
    });
    assert!(!needs_attention(&scheduled), "failures below max_failures");
    scheduled.schedule.as_mut().unwrap().paused = true;
    assert!(needs_attention(&scheduled));
    let schedule = scheduled.schedule.as_mut().unwrap();
    schedule.paused = false;
    schedule.failing = true;
    assert!(needs_attention(&scheduled));
}

#[test]
fn a_filter_keeps_matching_nodes_and_leaves_the_summary_alone() {
    let nodes = vec![
        node("cached", None),
        node("stale", None),
        node("never_run", None),
    ];
    let mut result = StatusResult {
        disk_usage: Default::default(),
        target: None,
        targets: vec![],
        summary: StatusSummary::of(&nodes),
        data_coverage: Default::default(),
        as_of: None,
        rollup: None,
        nodes,
        filter: None,
        sinks_mode: None,
    };
    let summary = result.summary.clone();
    StatusFilter {
        states: StatusFilter::parse_states(&["never-run,stale".into()]).unwrap(),
        ..Default::default()
    }
    .apply(&mut result);
    assert_eq!(result.nodes.len(), 2);
    assert_eq!(result.summary, summary);
    let filter = result.filter.as_ref().unwrap();
    assert_eq!(filter.states, [CacheState::NeverRun, CacheState::Stale]);
    assert_eq!(filter.matched, 2);
    assert_eq!(filter.describe(), "--state never_run,stale");
    let json = serde_json::to_value(&result).unwrap();
    assert_eq!(
        json["filter"],
        serde_json::json!({"states": ["never_run", "stale"]})
    );
}

#[test]
fn an_unknown_state_names_the_valid_ones_and_failed_points_at_problems() {
    let err = StatusFilter::parse_states(&["bogus".into()]).unwrap_err();
    assert!(
        err.contains("unknown state 'bogus'\nUse one of cached,"),
        "{err}"
    );
    let err = StatusFilter::parse_states(&["failed".into()]).unwrap_err();
    assert!(err.contains("--problems"), "{err}");
}

#[test]
fn short_error_takes_the_exception_line() {
    assert_eq!(
        short_error(
            "ZeroDivisionError: division by zero\n  File \"p.py\", line 3",
            80
        ),
        "ZeroDivisionError: division by zero"
    );
    assert_eq!(
        short_error(
            "Traceback (most recent call last):\n  File \"p.py\"\nValueError: bad",
            80
        ),
        "ValueError: bad"
    );
    assert_eq!(short_error(&"x".repeat(100), 10), "xxxxxxx...");
}

#[test]
fn schedule_cells() {
    let mut s = ScheduleStatus {
        cron: "*/5 * * * *".into(),
        next_fire: Some("2026-10-23T06:00:00Z".into()),
        max_failures: 3,
        ..Default::default()
    };
    assert_eq!(s.cell(), "*/5 * * * *; next 2026-10-23 06:00:00 UTC");
    s.failures = 1;
    assert_eq!(
        s.cell(),
        "*/5 * * * *; 1 failure, next 2026-10-23 06:00:00 UTC"
    );
    s.paused = true;
    s.paused_until = Some("2026-10-24T00:00:00Z".into());
    assert_eq!(
        s.cell(),
        "*/5 * * * *; paused until 2026-10-24 00:00:00 UTC"
    );
    // A pause comes first: resuming it is what the schedule waits for.
    s.failures = 3;
    s.failing = true;
    assert_eq!(
        s.cell(),
        "*/5 * * * *; paused until 2026-10-24 00:00:00 UTC"
    );
    s.paused = false;
    assert_eq!(s.cell(), "*/5 * * * *; held, failing 3/3");
    // Its runs outlast its interval: said beside the next slot.
    let s = ScheduleStatus {
        cron: "*/5 * * * *".into(),
        next_fire: Some("2026-10-23T06:00:00Z".into()),
        state: crate::schedule_standing::ScheduleState::Overrunning,
        ..Default::default()
    };
    assert_eq!(
        s.cell(),
        "*/5 * * * *; overrunning, next 2026-10-23 06:00:00 UTC"
    );
}
