//! The order inside `barca-decide` (#1056, #1239; `docs/engineering/crate-split-2.md`). Cargo
//! keeps this crate below the run orchestrator and the read models and off `barca-engine`; it
//! checks nothing between the modules of one crate, so this test does. A module names only the
//! modules of the rows before its own, never its own row or a later one, so the decisions have
//! no cycle and no exception: an edge this order forbids fails. Moving the item to a row before
//! both of its users, or passing it in as a value, is the fix.

use barca_model::source_scan::module_graph::rows_problems;
use std::path::Path;

/// First row first. A new module gets a row here.
const ROWS: &[&[&str]] = &[
    // Values with no module of this crate below them: a node read as it is, the count of a
    // run's reasons, the pool size and capacity.
    &["pin", "plan_tally", "sizing"],
    // The run hash and the cache verdict.
    &["cache"],
    // What is decided with that verdict: what changed since the last success, the proof a
    // compact prediction needs, freshness.
    &["changes", "evidence", "freshness"],
    // Why a step runs, what is computed again because an artifact is gone, when a schedule
    // fires.
    &["plan_reasons", "recover", "schedule"],
    // The compact status prediction, which marks a missing artifact as `recover` does.
    &["inspection"],
    // A partitioned node predicted a window of keys at a time, with what `recover` computes
    // again followed by key position.
    &["stream"],
    // What a run would do (the dry run).
    &["predict"],
];

#[test]
fn modules_name_only_the_rows_before_their_own() {
    let problems = rows_problems(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), ROWS);
    assert!(
        problems.is_empty(),
        "the order inside barca-decide (ROWS in crates/barca-decide/src/layering_tests.rs). Move \
         the item to a row before both of its users, or pass it in:\n{}",
        problems.join("\n")
    );
}
