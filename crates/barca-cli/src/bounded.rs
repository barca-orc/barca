//! Bounded output: `--limit`/`--all` truncation envelopes and `--fields` projection.
//!
//! List-shaped JSON (`list`, `history`) is an envelope `{<key>: [...], total, truncated, hint?}`
//! so a reader always knows whether it saw everything. `--fields` keeps only the named keys on
//! each item; the valid names per command are the constants below, which clap enforces (an
//! unknown name is a usage error, exit 2, that lists them). Field *values* are never shortened:
//! limits bound how many items are printed, not what an item says (error messages and
//! tracebacks are always complete).

#[cfg(test)]
use serde_json::Value;

/// Default number of nodes in a human `list` or `status` table. JSON is unlimited.
pub const LIST_DEFAULT_LIMIT: usize = 100;

/// Explicit limits apply to either format; JSON otherwise returns every item.
/// `barca history RUN_ID`: how many of the run's steps to list (`None`: every one).
pub fn steps_limit(limit: Option<usize>, all: bool) -> Option<usize> {
    if all {
        None
    } else {
        Some(limit.unwrap_or(barca_service::db::RUN_STEPS_LIMIT))
    }
}

pub fn inspection_limit(
    limit: Option<usize>,
    all: bool,
    json: bool,
    human_default: usize,
) -> Option<usize> {
    if all {
        None
    } else {
        limit.or_else(|| (!json).then_some(human_default))
    }
}

/// Item fields of `barca list --json` (`nodes[]`). `next_fire` appears only on scheduled nodes.
pub const LIST_FIELDS: &[&str] = &[
    "id",
    "kind",
    "freshness",
    "schedule",
    "inputs",
    "env",
    "next_fire",
    "file",
    "line",
];

/// Item fields of `barca history --json` (`runs[]`).
pub const HISTORY_FIELDS: &[&str] = &[
    "run_id",
    "command",
    "files",
    "target",
    "job",
    "status",
    "steps_total",
    "steps_executed",
    "steps_cached",
    "attempts",
    "started_at",
    "finished_at",
    "elapsed_seconds",
    "triggered_by",
    "scheduled_at",
    "schedule_id",
    "client_run_id",
    "failure",
    "failed_node",
    "error",
    "principal",
    "trigger_reason",
    "cancellation",
    "sinks_mode",
    "line",
    "now",
];

/// Item fields of `steps[]` in `get`/`run` JSON (real and `--dry-run`). Optional fields only
/// appear on steps where they apply.
pub const STEP_FIELDS: &[&str] = &[
    "id",
    "kind",
    "action",
    "status",
    "reason",
    "detail",
    "changed",
    "run_hash",
    "artifact",
    "warning",
    "artifact_mismatch",
    "bytes_changed",
    "elapsed_seconds",
    "attempts",
    "import_seconds",
    "sink_seconds",
    "partitions",
    "env",
    "undeclared_env",
    "weight",
    "batch",
    "batch_execution",
];

/// Item fields of `recent_runs[]` in `barca stats --json`.
pub const STATS_FIELDS: &[&str] = &[
    "elapsed_seconds",
    "status",
    "created_at",
    "error_message",
    "attempts",
    "run_id",
    "cpu_seconds",
    "max_rss_bytes",
    "rows",
    "empty_keys",
    "keys",
    "failed_keys",
];

/// Item fields of `barca status --json` (`nodes[]`). `partitions` appears only on partitioned
/// nodes.
pub const STATUS_FIELDS: &[&str] = &[
    "id",
    "name",
    "kind",
    "inputs",
    "partitioned",
    "cache",
    "health",
    "health_reason",
    "signals",
    "measured",
    "cause",
    "root",
    "gap_seconds",
    "last_check",
    "refresh_path",
    "stale_since",
    "expected_fresh_at",
    "recheck_at",
    "no_estimate",
    "last_attempt",
    "typical_run_seconds",
    "partitions",
    "last_materialization",
    "last_bytes_change",
    "shape",
    "env",
    "undeclared_env",
    "local",
    "schedule",
];

/// Fields of `barca docs --json`: `topics[]` items, or the single topic object.
pub const DOCS_FIELDS: &[&str] = &["name", "summary", "content"];

#[cfg(test)]
mod tests {
    use super::*;
    use barca_service::report::{Page, project};
    use serde_json::json;
    use std::collections::BTreeSet;

    fn keys(v: &Value) -> BTreeSet<String> {
        v.as_object().unwrap().keys().cloned().collect()
    }

    fn set(fields: &[&str]) -> BTreeSet<String> {
        fields.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn project_keeps_only_named_fields() {
        let mut items = vec![json!({"id": "a", "kind": "asset", "inputs": []}), json!(3)];
        project(&mut items, &["id".into(), "missing".into()]);
        assert_eq!(items, vec![json!({"id": "a"}), json!(3)]);
    }

    #[test]
    fn envelope_reports_truncation_with_a_hint() {
        let page = Page::new(2, 5);
        let v = page.envelope("runs", vec![json!(1), json!(2)], "runs");
        assert_eq!(v["total"], 5);
        assert_eq!(v["truncated"], true);
        assert!(v["hint"].as_str().unwrap().contains("--all"));
        assert_eq!(
            page.note(2, "runs").unwrap(),
            "showing 2 of 5 runs; pass --limit N for more, or --all for all 5 runs"
        );

        let full = Page::new(5, 5);
        assert_eq!(
            full.envelope("runs", vec![], "runs"),
            json!({"runs": [], "total": 5, "truncated": false})
        );
        assert!(full.note(5, "runs").is_none());
    }

    // The field lists drive `--fields` validation, so they must match what is serialized.

    #[test]
    fn list_fields_match_the_serialized_node() {
        let node = barca_service::results::AssetSummary {
            id: "p.py:a".into(),
            kind: barca_service::NodeKind::Asset,
            freshness: barca_service::Freshness::Schedule(barca_service::CronExpr(
                "0 6 * * *".into(),
            )),
            inputs: vec![],
            env: vec![],
            file: "p.py".into(),
            line: 3,
        };
        let next = "2026-01-01 06:00".to_string();
        let v = barca_service::report::list_node_json(&node, Some(&next));
        assert_eq!(v["freshness"], "schedule");
        assert_eq!(v["schedule"], "0 6 * * *");
        assert_eq!(keys(&v), set(LIST_FIELDS));
    }

    #[test]
    fn history_fields_match_the_serialized_run() {
        let run = barca_service::db::RunRecord {
            run_id: String::new(),
            command: String::new(),
            files: vec![],
            target: None,
            job: None,
            status: String::new(),
            steps_total: None,
            steps_executed: 0,
            steps_cached: 0,
            steps_failed: None,
            attempts: Some(0),
            started_at: String::new(),
            finished_at: None,
            elapsed_seconds: None,
            triggered_by: None,
            scheduled_at: None,
            schedule_id: None,
            client_run_id: None,
            failure: None,
            ..Default::default()
        };
        // `now` is added to a run in progress listed with `--status running`.
        let mut item = keys(&barca_service::report::history_json(&run));
        item.insert("now".to_string());
        // `sinks_mode` is on a run whose sinks were off or redirected.
        item.insert("sinks_mode".to_string());
        assert_eq!(item, set(HISTORY_FIELDS));
    }

    #[test]
    fn step_fields_match_a_fully_populated_step() {
        let s = || Some(String::new());
        let step = barca_service::results::StepReport {
            skip_reason: None,
            id: String::new(),
            kind: String::new(),
            action: s(),
            status: s(),
            reason: s(),
            detail: s(),
            changed: Some(Vec::new()),
            run_hash: s(),
            artifact: s(),
            artifact_mismatch: Some(true),
            bytes_changed: Some(true),
            elapsed_seconds: Some(0.0),
            attempts: Some(1),
            import_seconds: Some(1.25),
            sink_seconds: Some(0.5),
            warning: s(),
            partitions: Some(Default::default()),
            env: Some(Default::default()),
            undeclared_env: Some(vec![String::new()]),
            weight: Some(2),
            memory: None,
            batch: Some(Default::default()),
            batch_execution: Some(Default::default()),
        };
        assert_eq!(keys(&serde_json::to_value(step).unwrap()), set(STEP_FIELDS));
    }

    #[test]
    fn stats_fields_match_the_serialized_entry() {
        let e = barca_service::db::AssetRunEntry {
            elapsed_seconds: None,
            status: String::new(),
            created_at: String::new(),
            error_message: None,
            attempts: 0,
            run_id: None,
            cpu_seconds: None,
            max_rss_bytes: None,
            rows: None,
            empty_keys: Some(0),
            keys: Some(0),
            failed_keys: Some(0),
        };
        assert_eq!(keys(&serde_json::to_value(e).unwrap()), set(STATS_FIELDS));
    }

    #[test]
    fn status_fields_match_a_fully_populated_node() {
        use barca_service::status::{CacheStatus, NodeStatus, PartitionState};
        let node = NodeStatus {
            id: String::new(),
            name: String::new(),
            kind: String::new(),
            inputs: vec![],
            partitioned: true,
            cache: CacheStatus {
                state: barca_service::cache_state::CacheState::Cached,
                reason: String::new(),
                detail: String::new(),
                run_hash: None,
                artifact: None,
                changed: None,
                change_causes: None,
            },
            health: Default::default(),
            health_reason: Default::default(),
            signals: vec![],
            measured: Some(true),
            cause: Some(barca_service::health::Cause::Failing),
            root: Some(barca_service::health::Root::failure("p.py:a")),
            gap_seconds: 0,
            last_check: None,
            refresh_path: None,
            stale_since: None,
            expected_fresh_at: None,
            recheck_at: None,
            no_estimate: None,
            last_attempt: Default::default(),
            typical_run_seconds: None,
            partitions: Some(PartitionState {
                total: 0,
                cached: 0,
                missing: 0,
                missing_keys: vec![],
                failed: 0,
                failed_keys: vec![],
                blocked: 0,
                blocked_on: None,
                behind: 0,
                changed: None,
                empty: 0,
            }),
            last_materialization: None,
            last_bytes_change: Some(barca_service::db::BytesChange {
                node_id: String::new(),
                run_hash: String::new(),
                content_hash: String::new(),
                created_at: String::new(),
            }),
            shape: None,
            env: vec![],
            undeclared_env: vec![String::new()],
            local: Some(true),
            schedule: Some(Default::default()),
        };
        assert_eq!(
            keys(&serde_json::to_value(node).unwrap()),
            set(STATUS_FIELDS)
        );
    }

    #[test]
    fn docs_fields_match_the_topic_json() {
        let all = crate::docs::all_json();
        assert_eq!(keys(&all["topics"][0]), set(DOCS_FIELDS));
    }
}
