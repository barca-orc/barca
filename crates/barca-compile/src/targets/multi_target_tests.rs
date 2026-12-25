use super::*;
use crate::planner::ResourceConfig;
use barca_model::reports::{
    ExplainResult, ExplainSummary, PartitionSummary, StepReport, TargetPrediction,
};

const SRC: &str = r#"
from barca import asset, task


@asset()
def src() -> int:
    return 1


@asset(inputs={"s": src})
def left(s: int) -> int:
    return s


@asset(inputs={"l": left})
def deeper(l: int) -> int:
    return l


@task(inputs={"s": src})
def check_a(s: int) -> None:
    pass


@task(inputs={"d": deeper})
def check_b(d: int) -> None:
    pass


@asset()
def lone() -> int:
    return 2
"#;

fn dag() -> Dag {
    let nodes = barca_python::parse::extract_nodes(SRC, "p.py").unwrap();
    barca_python::link::build(&nodes).unwrap()
}

fn names(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

fn failure(node_id: &str, message: &str) -> step_result::StepFailure {
    step_result::StepFailure {
        node_id: node_id.to_string(),
        error: step_result::StepError {
            error_type: "WorkerError".to_string(),
            message: message.to_string(),
            traceback: String::new(),
            phase: None,
            attempts: 1,
            started_unix_ns: None,
            elapsed_seconds: None,
        },
    }
}

fn oref(path: &str) -> OutputRef {
    OutputRef {
        path: path.to_string(),
        format: "json".to_string(),
        size_bytes: 1,
        elapsed_seconds: None,
        content_hash: None,
    }
}

#[test]
fn every_name_resolves_and_repeats_collapse() {
    let dag = dag();
    let got = resolve_targets(&dag, &names(&["check_a", "check_b", "check_a"]), "run").unwrap();
    assert_eq!(
        got,
        vec![
            ("check_a".to_string(), "p.py:check_a".to_string()),
            ("check_b".to_string(), "p.py:check_b".to_string()),
        ]
    );
    assert!(resolve_targets(&dag, &[], "get").unwrap().is_empty());
}

#[test]
fn one_bad_name_fails_the_whole_list() {
    let dag = dag();
    let err = resolve_targets(&dag, &names(&["check_a", "nope"]), "run").unwrap_err();
    assert!(err.to_string().contains("nope"), "{err}");
    let err = resolve_targets(&dag, &names(&["left", "check_a"]), "get").unwrap_err();
    assert!(err.to_string().contains("barca run"), "{err}");
}

#[test]
fn the_plan_is_the_union_of_cones_with_shared_upstream_once() {
    let dag = dag();
    let config = ResourceConfig {
        pool_size: 4,
        concurrency_groups: HashMap::new(),
    };
    let plan = plan_for_targets(
        &dag,
        &["p.py:check_a", "p.py:check_b"],
        &config,
        "run",
        None,
    );
    let ids: Vec<String> = plan
        .phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
        .map(|s| s.step_id.display())
        .collect();
    assert_eq!(ids.iter().filter(|i| *i == "p.py:src").count(), 1);
    for want in ["p.py:left", "p.py:deeper", "p.py:check_a", "p.py:check_b"] {
        assert!(ids.iter().any(|i| i == want), "{want} missing from {ids:?}");
    }
    assert!(!ids.iter().any(|i| i == "p.py:lone"));
}

fn planned_ids(plan: &ExecutionPlan) -> Vec<String> {
    plan.phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
        .map(|s| s.step_id.display())
        .collect()
}

#[test]
fn bare_get_plans_every_asset_and_no_task() {
    let dag = dag();
    let config = ResourceConfig {
        pool_size: 4,
        concurrency_groups: HashMap::new(),
    };
    let mut got = planned_ids(&plan_for_targets(&dag, &[], &config, "get", None));
    got.sort();
    assert_eq!(got, ["p.py:deeper", "p.py:left", "p.py:lone", "p.py:src"]);
    // status (inspection) still covers the whole file, tasks included.
    let all = planned_ids(&plan_for_targets(&dag, &[], &config, "status", None));
    assert!(all.iter().any(|i| i == "p.py:check_a"), "{all:?}");
}

#[test]
fn skipped_tasks_note_names_the_tasks_and_the_run_command() {
    let files = names(&["p.py"]);
    let note = skipped_tasks_note(&dag(), &files).unwrap();
    assert!(
        note.contains("skipped 2 tasks (check_a, check_b)"),
        "{note}"
    );
    assert!(note.contains("barca run check_a p.py"), "{note}");

    let only = "from barca import task\n\n@task()\ndef deploy() -> None:\n    pass\n";
    let only =
        barca_python::link::build(&barca_python::parse::extract_nodes(only, "t.py").unwrap())
            .unwrap();
    let note = skipped_tasks_note(&only, &names(&["t.py"])).unwrap();
    assert!(note.contains("nothing to get"), "{note}");
    assert!(note.contains("barca run deploy t.py"), "{note}");

    let assets = "from barca import asset\n\n@asset()\ndef a() -> int:\n    return 1\n";
    let assets =
        barca_python::link::build(&barca_python::parse::extract_nodes(assets, "a.py").unwrap())
            .unwrap();
    assert!(skipped_tasks_note(&assets, &names(&["a.py"])).is_none());
}

#[test]
fn skipped_tasks_note_stays_one_short_line_in_a_large_project() {
    let kinds: Vec<(String, barca_model::NodeKind)> =
        std::iter::once(("a.py:src".to_string(), barca_model::NodeKind::Asset))
            .chain((0..42).map(|i| {
                (
                    format!("checks.py:validate_{i}"),
                    barca_model::NodeKind::Task,
                )
            }))
            .collect();
    let kinds: Vec<(&str, barca_model::NodeKind)> =
        kinds.iter().map(|(id, k)| (id.as_str(), *k)).collect();
    let files = names(&["a.py", "checks.py", "helpers.py"]);
    let note = skipped_tasks_note_among(&kinds, &files).unwrap();
    assert!(note.starts_with("[barca] skipped 42 tasks (validate_0, validate_1, validate_2, validate_3, validate_4 and 37 more; barca list shows them)"), "{note}");
    assert!(
        note.ends_with("Run a task with: barca run validate_0"),
        "{note}"
    );
    assert!(note.len() < 250, "{note}");
}

#[test]
fn refresh_names_may_come_from_any_targets_cone() {
    let dag = dag();
    let both = ["p.py:check_a", "p.py:check_b"];
    validate_refresh_names(&dag, &both, &names(&["src", "deeper"]), false, None).unwrap();
    let msg = validate_refresh_names(&dag, &both, &names(&["lone"]), false, None)
        .unwrap_err()
        .to_string();
    assert!(
        msg.contains("in the cones of 'check_a', 'check_b'"),
        "{msg}"
    );
    assert!(
        validate_refresh_names(&dag, &["p.py:check_a"], &names(&["deeper"]), false, None).is_err()
    );
}

#[test]
fn a_mistyped_refresh_name_suggests_the_closest_upstream_asset() {
    let dag = dag();
    let msg = validate_refresh_names(&dag, &["p.py:check_a"], &names(&["sorc"]), false, None)
        .unwrap_err()
        .to_string();
    assert!(
        msg.contains("\nDid you mean 'src'?\nUpstream assets"),
        "{msg}"
    );
    let msg = validate_refresh_names(&dag, &["p.py:check_a"], &names(&["zzzzzz"]), false, None)
        .unwrap_err()
        .to_string();
    assert!(!msg.contains("Did you mean"), "{msg}");
}

#[test]
fn an_unknown_target_suggests_by_function_name_or_full_id() {
    let ids = ["p.py:raw", "p.py:amounts", "q.py:amounts", "p.py:report"];
    assert_eq!(
        target_suggestion("amount", &ids).as_deref(),
        Some("Did you mean 'amounts'?")
    );
    assert_eq!(
        target_suggestion("q.py:amount", &ids).as_deref(),
        Some("Did you mean 'q.py:amounts'?")
    );
    assert_eq!(target_suggestion("orders", &ids), None);
    let err = resolve_target_among(
        [("p.py:amounts", barca_model::NodeKind::Asset)],
        "amount",
        "get",
    )
    .unwrap_err();
    assert!(matches!(err, TargetError::NotFound { .. }));
}

#[test]
fn a_failure_blocks_only_what_depends_on_it() {
    let dag = dag();
    let failed: std::collections::HashSet<String> = ["p.py:left".to_string()].into();
    assert_eq!(
        blocking_failure(&dag, "p.py:check_b", &failed),
        Some("p.py:left")
    );
    assert_eq!(blocking_failure(&dag, "p.py:check_a", &failed), None);
    assert_eq!(blocking_failure(&dag, "p.py:left", &failed), None);
}

#[test]
fn each_target_reports_its_own_outcome() {
    let dag = dag();
    let targets = vec![
        ("check_a".to_string(), "p.py:check_a".to_string()),
        ("check_b".to_string(), "p.py:check_b".to_string()),
        ("lone".to_string(), "p.py:lone".to_string()),
    ];
    let outputs: HashMap<String, OutputRef> = [("p.py:check_a".to_string(), oref("a.json"))].into();
    let failures = vec![failure("p.py:left", "boom")];
    let out = target_outcomes(
        &dag,
        &targets,
        &outputs,
        &failures,
        None,
        &Default::default(),
    );
    assert_eq!(out[0].0, "check_a");
    assert_eq!(out[0].1.status, "success");
    assert_eq!(out[0].1.final_output.as_ref().unwrap().path, "a.json");
    assert_eq!(out[1].1.status, "failed");
    assert_eq!(out[1].1.failed_node.as_deref(), Some("p.py:left"));
    assert_eq!(out[1].1.error.as_deref(), Some("boom"));
    assert_eq!(out[2].1.status, "failed");
    assert_eq!(out[2].1.error.as_deref(), Some("did not run"));
}

#[test]
fn summary_add_counts_like_the_dry_run() {
    let line = |action: &str, p: Option<(usize, usize)>| StepReport {
        action: Some(action.to_string()),
        partitions: p.map(|(cached, will_run)| PartitionSummary {
            total: cached + will_run,
            cached,
            will_run,
            will_run_keys: Vec::new(),
            changed: None,
        }),
        ..Default::default()
    };
    let mut s = ExplainSummary::default();
    for r in [
        line("cached", None),
        line("run", None),
        line("unknown", None),
        line("partial", Some((2, 3))),
        line("run", Some((0, 4))),
    ] {
        s.add(&r);
    }
    assert_eq!(
        s,
        ExplainSummary {
            will_run: 8,
            cached: 3,
            unknown: 1
        }
    );
}

#[test]
fn dry_run_json_names_one_target_or_lists_several() {
    let mut r = ExplainResult {
        dry_run: true,
        command: "run".to_string(),
        target: Some("a".to_string()),
        targets: Vec::new(),
        steps: Vec::new(),
        summary: ExplainSummary::default(),
        warnings: Vec::new(),
        uploads: None,
        uploads_before_steps: false,
        capacity: 4,
        memory_budget: None,
        memory_default: None,
        partition_selection: None,
        sensors: None,
        sinks_mode: None,
    };
    let one = serde_json::to_value(&r).unwrap();
    assert_eq!(one["target"], "a");
    assert!(one.get("targets").is_none());
    r.target = None;
    let predicted = |will_run| TargetPrediction {
        summary: ExplainSummary {
            will_run,
            cached: 1,
            unknown: 0,
        },
        up_to_date: Some(false),
    };
    r.targets = vec![
        ("b".to_string(), predicted(2)),
        ("a".to_string(), predicted(0)),
    ];
    assert_eq!(r.target_names(), names(&["b", "a"]));
    let many = serde_json::to_value(&r).unwrap();
    assert_eq!(
        many["targets"],
        serde_json::json!({
            "b": {"summary": {"will_run": 2, "cached": 1, "unknown": 0}, "up_to_date": false},
            "a": {"summary": {"will_run": 0, "cached": 1, "unknown": 0}, "up_to_date": false},
        })
    );
    assert!(many.get("target").is_none());
    // Keyed in the order given, like a real multi-target run.
    let s = serde_json::to_string(&r).unwrap();
    assert!(s.find("\"b\"").unwrap() < s.find("\"a\"").unwrap(), "{s}");
}
