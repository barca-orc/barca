//! The order inside `barca-run` (#1056, #1239; `docs/engineering/crate-split-2.md`). Cargo keeps
//! this crate off the read models and below the service layer; it checks nothing between the
//! modules of one crate, so this test does. A module names only the modules of the rows before
//! its own, never its own row or a later one, so the run orchestrator has no cycle and no
//! exception: an edge this order forbids fails. Moving the item to a row before both of its
//! users, or passing it in as a value, is the fix.

use barca_model::source_scan::module_graph::rows_problems;
use std::path::Path;

/// First row first. A new module gets a row here.
const ROWS: &[&[&str]] = &[
    // No module of this crate below them: a run's report and the integrations it is handed
    // to, the artifact mismatch check, a dry run's sensors.
    &["mismatch", "poll", "telemetry"],
    // A run's rows and its report; publication and freshness proofs.
    &["incremental", "persist"],
    // What a run's steps resolved to, from its proofs and its decisions.
    &["resolutions"],
    // Prepare, decide, dispatch a phase, finalize.
    &["execution"],
    // The get and run entry points.
    &["commands"],
];

#[test]
fn modules_name_only_the_rows_before_their_own() {
    let problems = rows_problems(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), ROWS);
    assert!(
        problems.is_empty(),
        "the order inside barca-run (ROWS in crates/barca-run/src/layering_tests.rs). Move the \
         item to a row before both of its users, or pass it in:\n{}",
        problems.join("\n")
    );
}
