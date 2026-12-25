//! A run that explains itself, in words (#956): what `GET /runs/{run_id}` and
//! `barca history RUN_ID` say about why a run executed the steps it did, who asked for it, how
//! many of its attempts were retries, why it was cancelled, what became of its targets and, while
//! it runs, how far it is. One implementation: the CLI prints it and the web UI renders it, and
//! neither derives it again.
//!
//! It is derived from what the run recorded ([`barca_model::run_explain::PlanReasons`],
//! [`barca_model::run_explain::Cancellation`], its counters and its per-node summary); nothing here is
//! recorded, so the wording can change without a migration. Experimental.

use barca_compile::targets::short_name;
use barca_db::db::{RunNodeSummary, RunRecord, RunStep};
use barca_model::run_explain::{
    Cancellation, CancelledBy, PlanReason, PlanReasons, ReasonCategory,
};
use barca_model::step_status::StepStatus;
use barca_model::trigger::TriggeredBy;
use serde::{Deserialize, Serialize};

/// How many nodes [`RunExplanation::slowest`] lists.
pub const SLOWEST_SHOWN: usize = 5;

/// How many reasons the headline of [`WhyRan`] names before `and N more reasons`.
const HEADLINE_REASONS: usize = 3;

/// What a run says about itself. Experimental.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct RunExplanation {
    /// Each original worker-fatal cause and whether its step recovered after replacement.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(
        feature = "ts",
        ts(as = "Option<Vec<barca_model::run_explain::WorkerFailure>>", optional)
    )]
    pub worker_failures: Vec<barca_model::run_explain::WorkerFailure>,
    /// The run's targets, one each: its job's node ids, else the targets as given. Empty for a
    /// run of every asset.
    pub targets: Vec<String>,
    /// What started the run and, when the server knows, who: `api · token:ci-bot`.
    pub requested_by: String,
    /// The run's attempts and how many of them retried a step within this run
    /// ([`RunCounts::attempts_line`]): `29 attempts: one per step, none retried`,
    /// `19,461 attempts: 19,399 steps, 62 retries`. `null` before the run recorded an attempt.
    pub attempts: Option<String>,
    /// The run's steps by outcome ([`RunCounts::outcome`]): `7 ok · 1 failed · 0 cached · 2 not
    /// reached`, or `3 started · 0 cached` for a run that did not finish.
    pub steps: String,
    /// The run's numbers, each counted once with its unit: steps planned, ran, ok, failed,
    /// cached and not reached (which add up), the nodes they belong to, attempts and retries.
    #[serde(default)]
    pub counts: RunCounts,
    /// The run's targets in a few words ([`crate::run_list::target_line`]):
    /// `billing.py:orders +21 more`. `targets` is the full list.
    #[serde(default)]
    pub target_line: String,
    /// What the run's targets returned, one row each ([`RunOutput`]): the artifact's format,
    /// size and rows instead of the raw pointer. Empty when the run returned no artifact (a
    /// run of every asset, a task's value, a run that did not succeed).
    #[serde(default)]
    pub outputs: Vec<RunOutput>,
    /// What became of each target, one line each: `publish_plan did not run: upstream
    /// demand_forecast failed 7 keys`. Empty for a run of every asset, or when the run's plan
    /// could not be rebuilt.
    pub target_outcomes: Vec<String>,
    /// For a cancelled run: why, in words.
    pub cancellation: Option<CancellationNotice>,
    /// Why the run executed what it did, steps grouped by the reason they ran.
    pub why: WhyRan,
    /// For a run in progress: how far it is.
    pub progress: Option<RunProgress>,
    /// The nodes that took longest, slowest first, at most [`SLOWEST_SHOWN`].
    pub slowest: Vec<SlowNode>,
}

/// A run's numbers (#1042), each counted once here so no surface counts them again. The unit
/// is the step: one node, or one key of a partitioned node. They add up:
/// `steps = ok + failed + skipped + cached + not_reached` and `ran = ok + failed + skipped`; with retries recorded,
/// `attempts = ran + retries`. Experimental.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct RunCounts {
    /// Steps the run planned. A dynamic `partitions_from` node adds its keys once they are
    /// known, so a run in progress can still grow.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub steps: u64,
    /// Nodes of the run's plan; `null` when the plan could not be rebuilt (a run in progress,
    /// a local `barca history RUN_ID`, sources that no longer plan what it ran).
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub nodes: Option<u64>,
    /// Steps the run executed, failed ones included.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub ran: u64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub ok: u64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub failed: u64,
    #[serde(default, skip_serializing_if = "is_zero_count")]
    #[cfg_attr(feature = "ts", ts(type = "number", optional))]
    pub skipped: u64,
    /// Steps served from cache, recorded as phases are decided.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub cached: u64,
    /// Planned steps the run did not get to: downstream of a failure, or after it stopped.
    /// For a run in progress, the steps it has left.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub not_reached: u64,
    /// Of `not_reached`, the nodes that never started (some of a partitioned node's keys may
    /// also be not reached while the node itself ran); `null` with `nodes`.
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub not_reached_nodes: Option<u64>,
    /// Recorded attempts: `ran` plus `retries`. `null` before the run recorded one.
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub attempts: Option<u64>,
    /// Attempts after a step's first, within this run; `null` when not recorded (before 0.43).
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub retries: Option<u64>,
    /// The steps by outcome: `32 ok · 6 failed · 0 cached · 10 not reached`;
    /// `3 started · 0 cached · 2 not reached` for a run that did not finish; `12 ok · 988
    /// left` for a run in progress.
    pub outcome: String,
    /// What was planned, with its units: `48 steps planned over 9 nodes`.
    pub planned: String,
    /// For a run that left steps undone: `10 steps not reached, 2 nodes never started:
    /// left_output, right_output`. `null` when it reached everything, and while it runs.
    pub not_reached_line: Option<String>,
    /// `29 attempts: one per step, none retried`; `null` with `attempts`.
    pub attempts_line: Option<String>,
    /// What a step is, for a tooltip or a footnote.
    pub units: String,
}

/// What a step is, as every surface that prints step counts says it.
pub const STEP_UNITS: &str = "A step is one node, or one key of a partitioned node";

/// What one target of a run returned (#1042): the artifact in a few served fields, so no
/// surface prints the raw `_barca_artifact` pointer. Experimental.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct RunOutput {
    pub node_id: String,
    /// `json`, `parquet`, `pickle`, …; `null` when the pointer does not say.
    pub format: Option<String>,
    /// The artifact's size; for a partitioned node, the sum over the keys the run returned.
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub size_bytes: Option<u64>,
    /// Rows of a tabular artifact, when the run recorded them (a step it executed).
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub rows: Option<u64>,
    /// For a partitioned node: how many keys.
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub keys: Option<u64>,
    /// The artifact's path (one key's is left out).
    pub path: Option<String>,
    /// The row in one line: `orders  parquet · 2.8 KB · 50 rows`.
    pub line: String,
}

/// Why a cancelled run was cancelled, as a sentence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct CancellationNotice {
    pub headline: String,
    pub detail: Option<String>,
    /// A run to open: the one that was doing the same work, else the first it waited behind.
    pub run: Option<String>,
}

/// Why a run executed what it did: its steps grouped by the reason they ran.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct WhyRan {
    /// `29 steps ran: 27 sensors (always run), 2 never run`; with no `groups`, what there is to
    /// say instead (`Every step was served from cache.`).
    pub headline: String,
    /// By reason category, most steps first. Empty when the run decided to execute nothing, or
    /// recorded no reasons.
    pub groups: Vec<ReasonGroup>,
    /// How many `(category, subject)` reasons the run left out of its record.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub omitted: u64,
    /// The run is still deciding phases: these are the reasons so far.
    pub partial: bool,
}

/// The steps a run executed for one reason category.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct ReasonGroup {
    pub category: ReasonCategory,
    /// The category in words: `code changed`, `sensors (always run)`.
    pub label: String,
    /// The steps executed for it. A step with several changed components counts under each of
    /// them, so this is at most the run's steps, and groups can add up to more.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub steps: u64,
    /// One row per subject (what changed, the refreshed node), or one row when the category
    /// says it all.
    pub rows: Vec<ReasonRow>,
}

/// One reason of a [`ReasonGroup`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct ReasonRow {
    /// What changed, without the word the category already says (`billing.py:orders`, not
    /// `input billing.py:orders`); `null` when the category says it all.
    pub subject: Option<String>,
    /// `27 nodes` when each node ran one step, else `5,000 steps of 1 node`.
    pub counts: String,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub nodes: u64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub steps: u64,
    /// Of the steps the run decided to execute, this reason's share (0 to 1).
    pub share: f64,
    /// The first node executed for it (a full node id), to link to.
    pub example: String,
    /// How to name that node beside the counts: `poll_inbox` when it is the only one,
    /// `e.g. poll_inbox` when it is one of several.
    pub example_text: String,
    /// The row in one line: `27 nodes, e.g. poll_inbox`, `29 nodes: helper billing.py:_n`.
    pub line: String,
}

/// How far a run in progress is.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct RunProgress {
    /// Steps with a result (executed or cached).
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub done: u64,
    /// The steps planned so far; `null` before the run recorded its plan.
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub total: Option<u64>,
    /// 0 to 100, `null` without a total.
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub percent: Option<u64>,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub executed: u64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub cached: u64,
    /// Seconds left at the rate the run has executed steps so far (cached steps take no time
    /// and are left out of the rate); `null` when it cannot be told yet.
    pub eta_seconds: Option<f64>,
    /// `eta_seconds` in words: `about 4m left`.
    pub eta: Option<String>,
}

/// A node and the time its steps took in one run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct SlowNode {
    pub node_id: String,
    /// Summed over its keys, which may have overlapped.
    pub seconds: f64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub keys: u64,
}

/// What [`explain`] reads of a run: the same fields of a recorded run ([`RunRecord`]) and of
/// one `GET /runs/{run_id}` shows (`RunView`, which converts into this where it is defined).
#[derive(Clone, Copy, Debug)]
pub struct RunFacts<'a> {
    pub status: &'a str,
    pub target: Option<&'a str>,
    pub job: Option<&'a str>,
    pub triggered_by: Option<TriggeredBy>,
    pub principal: Option<&'a str>,
    pub attempts: Option<i64>,
    pub retries: Option<i64>,
    pub steps_total: Option<i64>,
    pub steps_executed: i64,
    pub steps_cached: i64,
    /// Recorded steps that failed, each key counted; `None` when the caller has no count.
    pub steps_failed: Option<i64>,
    pub steps_skipped: Option<i64>,
    /// As recorded (`YYYY-MM-DD HH:MM:SS`, UTC) or RFC 3339.
    pub started_at: &'a str,
    pub plan_reasons: Option<&'a PlanReasons>,
    pub cancellation: Option<&'a Cancellation>,
}

impl<'a> From<&'a RunRecord> for RunFacts<'a> {
    fn from(r: &'a RunRecord) -> Self {
        RunFacts {
            status: &r.status,
            target: r.target.as_deref(),
            job: r.job.as_deref(),
            triggered_by: r.triggered_by,
            principal: r.principal.as_deref(),
            attempts: r.attempts,
            retries: r.retries,
            steps_total: r.steps_total,
            steps_executed: r.steps_executed,
            steps_cached: r.steps_cached,
            steps_failed: r.steps_failed,
            steps_skipped: r.steps_skipped,
            started_at: &r.started_at,
            plan_reasons: r.plan_reasons.as_ref(),
            cancellation: r.cancellation.as_ref(),
        }
    }
}

/// A run's explanation. `nodes` is its per-node summary (`steps_page.nodes`), `steps` the steps
/// listed, and `now` the time in unix seconds, which only a run in progress reads (its ETA).
pub fn explain(
    run: RunFacts<'_>,
    nodes: &[RunNodeSummary],
    steps: &[RunStep],
    now: f64,
) -> RunExplanation {
    let live = matches!(run.status, "pending" | "running");
    let counts = run_counts(run, nodes, steps);
    RunExplanation {
        worker_failures: Vec::new(),
        targets: targets(run),
        requested_by: requested_by(run.triggered_by, run.principal),
        attempts: counts.attempts_line.clone(),
        steps: counts.outcome.clone(),
        target_line: target_line(run.target),
        outputs: Vec::new(),
        target_outcomes: target_outcomes(run, nodes),
        cancellation: run.cancellation.map(cancellation_notice),
        why: why_ran(
            run.plan_reasons,
            live,
            counts.ran,
            counts.cached > 0 && counts.cached == counts.steps,
            // A run cancelled in the queue decided nothing: its cancellation says so.
            run.cancellation.is_some_and(|c| !c.started),
        ),
        progress: live.then(|| progress(run, now)),
        slowest: slowest_nodes(nodes, steps, SLOWEST_SHOWN),
        counts,
    }
}

/// `n` with thousands separators: `19,461`.
pub fn count(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `1 step`, `5,000 steps`.
fn plural(n: u64, one: &str, many: &str) -> String {
    format!("{} {}", count(n), if n == 1 { one } else { many })
}

fn steps_of(n: u64) -> String {
    plural(n, "step", "steps")
}

fn nodes_of(n: u64) -> String {
    plural(n, "node", "nodes")
}

fn keys_of(n: u64) -> String {
    plural(n, "key", "keys")
}

/// The run's targets as a list: its job's node ids, else the targets as given.
fn targets(run: RunFacts<'_>) -> Vec<String> {
    let ids = match run.job {
        Some(job) if job != "all" => Some(job),
        Some(_) => None,
        None => run.target,
    };
    ids.map(|ids| {
        ids.split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty() && *id != "all")
            .map(str::to_string)
            .collect()
    })
    .unwrap_or_default()
}

/// `api · token:ci-bot`: what started the run and, when the server knows, who.
fn requested_by(triggered_by: Option<TriggeredBy>, principal: Option<&str>) -> String {
    let what = triggered_by.map_or("unknown", TriggeredBy::as_str);
    match principal {
        Some(principal) => format!("{what} · {principal}"),
        None => what.to_string(),
    }
}

/// A run's attempts beside its steps: each step that ran has one attempt, and each attempt
/// after a step's first is a retry within this run. (A step that runs because an earlier run's
/// attempt failed is not a retry of this run: that is a reason it ran, [`reason_label`].) A run
/// that did not record its retries (before 0.43) says only its attempts.
fn attempts_label(attempts: Option<u64>, retries: Option<u64>) -> Option<String> {
    let attempts = attempts.filter(|n| *n > 0)?;
    Some(match retries {
        None => plural(attempts, "attempt", "attempts"),
        Some(0) => format!(
            "{}: one per step, none retried",
            plural(attempts, "attempt", "attempts")
        ),
        Some(retries) => format!(
            "{}: {}, {}",
            plural(attempts, "attempt", "attempts"),
            steps_of(attempts.saturating_sub(retries)),
            plural(retries, "retry", "retries")
        ),
    })
}

/// What [`step_counts`] reads of a run.
#[derive(Clone, Copy, Debug)]
pub struct StepFacts<'a> {
    pub status: &'a str,
    pub steps_total: Option<i64>,
    pub steps_executed: i64,
    pub steps_cached: i64,
    /// Steps that failed, each key counted.
    pub steps_failed: u64,
    pub steps_skipped: u64,
}

/// A run's steps by outcome, counted once: what a run's panel, a row of the run list and
/// `barca history` all print. `nodes`, `not_reached_nodes`, attempts and their lines are left
/// for [`run_counts`], which has the run's per-node summary.
pub fn step_counts(run: StepFacts<'_>) -> RunCounts {
    let ran = run.steps_executed.max(0) as u64;
    let cached = run.steps_cached.max(0) as u64;
    let failed = run.steps_failed.min(ran);
    let skipped = run.steps_skipped.min(ran - failed);
    let ok = ran - failed - skipped;
    let steps = (run.steps_total.unwrap_or(0).max(0) as u64).max(ran + cached);
    let not_reached = steps - ran - cached;
    let live = matches!(run.status, "pending" | "running");
    let mut parts = Vec::new();
    if matches!(run.status, "cancelled" | "interrupted" | "error") {
        // What it started may not have finished, so none of it is called ok.
        parts.push(format!("{} started", count(ran)));
    } else {
        parts.push(format!("{} ok", count(ok)));
        if skipped > 0 {
            parts.push(format!("{} skipped", count(skipped)));
        }
        if failed > 0 {
            parts.push(format!("{} failed", count(failed)));
        }
    }
    parts.push(format!("{} cached", count(cached)));
    if live {
        if not_reached > 0 {
            parts.push(format!("{} left", count(not_reached)));
        }
    } else if not_reached > 0 {
        parts.push(format!("{} not reached", count(not_reached)));
    }
    RunCounts {
        steps,
        nodes: None,
        ran,
        ok,
        failed,
        skipped,
        cached,
        not_reached,
        not_reached_nodes: None,
        attempts: None,
        retries: None,
        outcome: parts.join(" · "),
        planned: format!("{} planned", steps_of(steps)),
        not_reached_line: (!live && not_reached > 0)
            .then(|| format!("{} not reached", steps_of(not_reached))),
        attempts_line: None,
        units: STEP_UNITS.to_string(),
    }
}

/// How many nodes [`RunCounts::not_reached_line`] names.
const NOT_REACHED_NAMES: usize = 3;

/// A run's numbers: its steps by outcome ([`step_counts`]), then what its per-node summary
/// adds (the nodes of its plan, those that never started) and its attempts.
fn run_counts(run: RunFacts<'_>, nodes: &[RunNodeSummary], steps: &[RunStep]) -> RunCounts {
    // A local `barca history RUN_ID` has no per-node summary (only a server rebuilds the run's
    // plan), so the failed steps it lists are counted too: a failed step is never "ok".
    let listed_failed = steps
        .iter()
        .filter(|s| StepStatus::Failed.is(Some(s.status.as_str())))
        .count();
    let failed = nodes
        .iter()
        .map(|n| n.failed)
        .sum::<usize>()
        .max(listed_failed)
        .max(run.steps_failed.unwrap_or(0).max(0) as usize);
    let mut counts = step_counts(StepFacts {
        status: run.status,
        steps_total: run.steps_total,
        steps_executed: run.steps_executed,
        steps_cached: run.steps_cached,
        steps_failed: failed as u64,
        steps_skipped: run.steps_skipped.unwrap_or(0).max(0) as u64,
    });
    if nodes.iter().any(|n| n.status.is_some()) {
        let skipped: Vec<&str> = nodes
            .iter()
            .filter(|n| StepStatus::Skipped.is(n.status.as_deref()))
            .map(|n| short_name(&n.node_id))
            .collect();
        counts.nodes = Some(nodes.len() as u64);
        counts.not_reached_nodes = Some(skipped.len() as u64);
        counts.planned = format!(
            "{} planned over {}",
            steps_of(counts.steps),
            nodes_of(nodes.len() as u64)
        );
        if counts.not_reached_line.is_some() && !skipped.is_empty() {
            let mut names: Vec<String> = skipped
                .iter()
                .take(NOT_REACHED_NAMES)
                .map(|n| (*n).to_string())
                .collect();
            if skipped.len() > NOT_REACHED_NAMES {
                names.push(format!(
                    "+{} more",
                    count((skipped.len() - NOT_REACHED_NAMES) as u64)
                ));
            }
            counts.not_reached_line = Some(format!(
                "{} not reached, {} never started: {}",
                steps_of(counts.not_reached),
                nodes_of(skipped.len() as u64),
                names.join(", ")
            ));
        }
    }
    counts.attempts = run.attempts.filter(|n| *n > 0).map(|n| n as u64);
    counts.retries = counts.attempts.and(run.retries).map(|n| n.max(0) as u64);
    counts.attempts_line = match (counts.attempts, counts.retries) {
        (Some(attempts), Some(retries)) if attempts != counts.ran + retries => Some(format!(
            "{} recorded, including {}",
            plural(attempts, "attempt", "attempts"),
            plural(retries, "retry", "retries")
        )),
        _ => attempts_label(counts.attempts, counts.retries),
    };
    counts
}

/// The size of an artifact in words, as `barca status` prints sizes.
fn size_label(bytes: u64) -> String {
    barca_store::text::human(bytes)
}

/// One target's output from the pointer its run returned. `value`: the target's
/// `final_output`. `None` when it is not an artifact (a task's value, nothing).
fn output_of(node_id: &str, value: &serde_json::Value, steps: &[RunStep]) -> Option<RunOutput> {
    const POINTER: &str = "_barca_artifact";
    let object = value.as_object()?;
    let pointer = |v: &serde_json::Value| -> Option<(Option<String>, Option<u64>, Option<String>)> {
        let p = v.get(POINTER)?;
        Some((
            p.get("format").and_then(|f| f.as_str()).map(str::to_string),
            p.get("size_bytes").and_then(|n| n.as_u64()),
            p.get("path").and_then(|f| f.as_str()).map(str::to_string),
        ))
    };
    let rows_of = |id: &str| {
        steps
            .iter()
            .find(|s| s.node_id == id)
            .and_then(|s| s.rows)
            .map(|n| n.max(0) as u64)
    };
    let (format, size_bytes, path, keys, rows) = if let Some((format, size, path)) = pointer(value)
    {
        (format, size, path, None, rows_of(node_id))
    } else {
        // A partitioned target: pointers by key, or the summary of a node with many keys.
        let summary = object.get(barca_store::results::KEY_SUMMARY);
        let listed = match summary {
            Some(s) => s.get("outputs").and_then(|o| o.as_object())?,
            None => object,
        };
        let pointers: Vec<_> = listed.values().filter_map(pointer).collect();
        if summary.is_none() && (pointers.is_empty() || pointers.len() != listed.len()) {
            return None;
        }
        let keys = summary
            .and_then(|s| s.get("keys"))
            .and_then(|n| n.as_u64())
            .unwrap_or(pointers.len() as u64);
        // The summary lists some keys only: their sizes are not the node's.
        let size = if keys == pointers.len() as u64 {
            pointers.iter().map(|p| p.1).sum::<Option<u64>>()
        } else {
            None
        };
        (
            pointers.first().and_then(|p| p.0.clone()),
            size,
            None,
            Some(keys),
            None,
        )
    };
    Some(output_row(node_id, format, size_bytes, rows, keys, path))
}

/// The run's targets as node ids, in the order they were given when they were given as node
/// ids; else its job's (sorted). Empty for a run of everything.
pub fn output_targets(target: Option<&str>, job: Option<&str>) -> Vec<String> {
    let given = target_ids(target);
    let ids = if !given.is_empty() && given.iter().all(|id| id.contains(':')) {
        given
    } else {
        target_ids(job)
    };
    ids.into_iter().map(str::to_string).collect()
}

/// One target's output from the steps the run listed for it: its own step, or the keys of a
/// partitioned node. `None` when the run executed nothing of it (it was cached).
fn output_of_steps(node_id: &str, steps: &[RunStep]) -> Option<RunOutput> {
    let mine: Vec<&RunStep> = steps
        .iter()
        .filter(|s| barca_model::StepId::parse(&s.node_id).base_id() == node_id)
        .filter(|s| StepStatus::Success.is(Some(s.status.as_str())) && s.artifact_path.is_some())
        .collect();
    let first = mine.first()?;
    let partitioned = mine.len() > 1 || first.node_id != node_id;
    let sum = |f: fn(&RunStep) -> Option<i64>| -> Option<u64> {
        let values: Vec<i64> = mine.iter().filter_map(|s| f(s)).collect();
        (!values.is_empty()).then(|| values.iter().map(|n| (*n).max(0) as u64).sum())
    };
    let format = first.artifact_format.clone();
    let size_bytes = sum(|s| s.artifact_size_bytes);
    let rows = sum(|s| s.rows);
    let keys = partitioned.then_some(mine.len() as u64);
    Some(output_row(
        node_id,
        format,
        size_bytes,
        rows,
        keys,
        (!partitioned)
            .then(|| first.artifact_path.clone())
            .flatten(),
    ))
}

/// A [`RunOutput`] with its line.
fn output_row(
    node_id: &str,
    format: Option<String>,
    size_bytes: Option<u64>,
    rows: Option<u64>,
    keys: Option<u64>,
    path: Option<String>,
) -> RunOutput {
    let mut about: Vec<String> = format.iter().cloned().collect();
    if let Some(keys) = keys {
        about.push(keys_of(keys));
    }
    if let Some(size) = size_bytes {
        about.push(size_label(size));
    }
    if let Some(rows) = rows {
        about.push(plural(rows, "row", "rows"));
    }
    RunOutput {
        node_id: node_id.to_string(),
        line: format!("{}  {}", short_name(node_id), about.join(" · ")),
        format,
        size_bytes,
        rows,
        keys,
        path,
    }
}

/// What a successful run's targets returned ([`RunExplanation::outputs`]): from its recorded
/// outcome when it has one (`outcome`: the JSON of `barca get --json`, with one `final_output`
/// or several `targets`; a run a server started), which also has the targets served from
/// cache; else from the steps it listed. `targets`: [`output_targets`]. Rows come from the
/// listed steps either way.
pub fn run_outputs(
    status: &str,
    outcome: Option<&serde_json::Value>,
    targets: &[String],
    steps: &[RunStep],
) -> Vec<RunOutput> {
    if status != "success" {
        return Vec::new();
    }
    let of_outcome = outcome
        .filter(|o| o.get("status").and_then(|s| s.as_str()) == Some("success"))
        .map(|outcome| {
            if let Some(per_target) = outcome.get("targets").and_then(|t| t.as_object()) {
                // In the order the targets were given, then any the list does not name.
                let named: std::collections::HashSet<&str> =
                    targets.iter().map(String::as_str).collect();
                return targets
                    .iter()
                    .map(String::as_str)
                    .chain(
                        per_target
                            .keys()
                            .map(String::as_str)
                            .filter(|id| !named.contains(id)),
                    )
                    .filter_map(|id| output_of(id, per_target.get(id)?.get("final_output")?, steps))
                    .collect();
            }
            match (outcome.get("final_output"), targets) {
                (Some(value), [target]) => output_of(target, value, steps).into_iter().collect(),
                _ => Vec::new(),
            }
        })
        .unwrap_or_default();
    if !of_outcome.is_empty() {
        return of_outcome;
    }
    targets
        .iter()
        .filter_map(|id| output_of_steps(id, steps))
        .collect()
}

/// What became of each target, from the run's planned nodes.
fn target_outcomes(run: RunFacts<'_>, nodes: &[RunNodeSummary]) -> Vec<String> {
    if !nodes.iter().any(|n| n.status.is_some()) {
        return Vec::new();
    }
    targets(run)
        .iter()
        .filter_map(|id| {
            let name = short_name(id);
            let node = nodes
                .iter()
                .find(|n| n.node_id == *id)
                .or_else(|| nodes.iter().find(|n| short_name(&n.node_id) == name))?;
            let keys = node.keys as u64;
            let status = node.status.as_deref();
            Some(
                if node.skipped > 0 && node.skipped == node.keys && node.failed == 0 {
                    format!("{name} skipped: no result produced")
                } else if StepStatus::Skipped.is(status) {
                    match &node.blocked_by {
                        None => format!("{name} did not run: the run stopped before it"),
                        Some(blocked_by) => {
                            let failed = nodes
                                .iter()
                                .find(|n| n.node_id == *blocked_by)
                                .filter(|up| up.keys > 1)
                                .map(|up| format!(" {}", keys_of(up.failed as u64)))
                                .unwrap_or_default();
                            format!(
                                "{name} did not run: upstream {} failed{failed}",
                                short_name(blocked_by)
                            )
                        }
                    }
                } else if StepStatus::Cached.is(status) {
                    format!("{name} was cached: nothing to do")
                } else if node.failed > 0 && keys > 1 {
                    format!(
                        "{name} failed: {} of {}",
                        count(node.failed as u64),
                        keys_of(keys)
                    )
                } else if node.failed > 0 {
                    format!("{name} failed")
                } else if keys > 1 {
                    format!("{name} ran: {}", keys_of(keys))
                } else {
                    format!("{name} ran")
                },
            )
        })
        .collect()
}

/// Why a cancelled run was cancelled, as the run's panel and `barca history RUN_ID` say it.
pub fn cancellation_notice(c: &Cancellation) -> CancellationNotice {
    let how = match (c.by, &c.principal) {
        (CancelledBy::Request, Some(principal)) => format!("Cancelled by {principal}"),
        (CancelledBy::Request, None) => "Cancelled".to_string(),
        (CancelledBy::Shutdown, _) => "Cancelled by the server stopping".to_string(),
    };
    if c.started {
        return CancellationNotice {
            headline: format!("{how} while it ran."),
            // True of a run of a server that kept a step for another run too (#654): that
            // step finished after the cancel, and which steps those were is not recorded.
            detail: Some(
                "The steps it finished are cached, any it went on with after the cancel for \
                 another run that was waiting for them included."
                    .to_string(),
            ),
            run: None,
        };
    }
    if let Some(same) = &c.same_as {
        return CancellationNotice {
            headline: format!("Not started: the same target was already running as run {same}."),
            detail: Some(format!(
                "{how} while it waited in the queue; it executed nothing."
            )),
            run: Some(same.clone()),
        };
    }
    let behind: Vec<String> = c
        .waiting_behind
        .iter()
        .map(|r| format!("run {r}"))
        .collect();
    CancellationNotice {
        headline: "Not started: cancelled while it waited in the queue.".to_string(),
        detail: Some(if behind.is_empty() {
            format!("{how}.")
        } else {
            format!("It waited behind {}. {how}.", behind.join(", "))
        }),
        run: c.waiting_behind.first().cloned(),
    }
}

/// A reason category in words, as a heading over the steps that ran for it.
pub fn reason_label(category: ReasonCategory) -> &'static str {
    match category {
        ReasonCategory::NeverRun => "never run",
        ReasonCategory::NewKeys => "new partition keys",
        ReasonCategory::Failed => "failed in an earlier run",
        ReasonCategory::CodeChanged => "code changed",
        ReasonCategory::InputsChanged => "input changed",
        ReasonCategory::EnvChanged => "environment changed",
        ReasonCategory::Changed => "changed (what was not recorded)",
        ReasonCategory::Refresh => "named in --refresh",
        ReasonCategory::RefreshCascade => "downstream of a refresh",
        ReasonCategory::RefreshAll => "--refresh-all",
        ReasonCategory::ArtifactMissing => "artifact missing",
        ReasonCategory::Evicted => "artifact evicted",
        ReasonCategory::Task => "tasks (always run)",
        ReasonCategory::Sensor => "sensors (always run)",
        ReasonCategory::NotExamined => "not examined",
    }
}

/// `steps` steps of a category as a clause of the headline: `27 sensors (always run)`,
/// `5,000 new partition keys`, `2 never run`.
fn reason_clause(category: ReasonCategory, steps: u64) -> String {
    let one = steps == 1;
    match category {
        ReasonCategory::NewKeys if one => "1 new partition key".to_string(),
        ReasonCategory::Task if one => "1 task (always runs)".to_string(),
        ReasonCategory::Sensor if one => "1 sensor (always runs)".to_string(),
        ReasonCategory::Changed => format!("{} changed", count(steps)),
        _ => format!("{} {}", count(steps), reason_label(category)),
    }
}

/// What a reason's subject names, without the component word the category already says.
fn subject_text(reason: &PlanReason) -> Option<String> {
    let subject = reason.subject.as_deref()?;
    Some(
        match reason.category {
            // `input a.py:x` is `a.py:x`; `sensor` and `value` keep their word.
            ReasonCategory::InputsChanged => subject.strip_prefix("input ").unwrap_or(subject),
            ReasonCategory::EnvChanged => subject.strip_prefix("env ").unwrap_or(subject),
            _ => subject,
        }
        .to_string(),
    )
}

/// One reason as a row. Its counts name what was counted: nodes when each ran one step (27
/// sensors are `27 nodes`, never one sensor of 27 steps), else steps of nodes.
fn reason_row(reason: &PlanReason, run_steps: u64) -> ReasonRow {
    let counts = if reason.steps == reason.nodes {
        nodes_of(reason.nodes)
    } else {
        format!("{} of {}", steps_of(reason.steps), nodes_of(reason.nodes))
    };
    let name = short_name(&reason.example);
    let example_text = if reason.nodes > 1 {
        format!("e.g. {name}")
    } else {
        name.to_string()
    };
    let subject = subject_text(reason);
    let line = match &subject {
        Some(subject) => format!("{counts}: {subject}"),
        None if reason.nodes > 1 => format!("{counts}, {example_text}"),
        None => format!("{counts}: {example_text}"),
    };
    ReasonRow {
        subject,
        counts,
        nodes: reason.nodes,
        steps: reason.steps,
        share: (reason.steps as f64 / run_steps.max(1) as f64).min(1.0),
        example: reason.example.clone(),
        example_text,
        line,
    }
}

/// A run's recorded reasons grouped by category, most steps first. `live`: the run is still
/// deciding phases. `executed`: the steps it executed, for a run that recorded no reasons.
/// `never_started`: it was cancelled in the queue.
fn why_ran(
    plan: Option<&PlanReasons>,
    live: bool,
    executed: u64,
    all_cached: bool,
    never_started: bool,
) -> WhyRan {
    let Some(plan) = plan.filter(|p| p.steps > 0) else {
        let headline = if never_started {
            "It was cancelled before it decided what to run.".to_string()
        } else if live {
            "No step decided to run yet.".to_string()
        } else if executed > 0 {
            format!(
                "{} ran, but this run recorded no reasons (barca records them from 0.43).",
                steps_of(executed)
            )
        } else if all_cached {
            "Every step was served from cache.".to_string()
        } else {
            "No step executed.".to_string()
        };
        return WhyRan {
            headline,
            groups: Vec::new(),
            omitted: 0,
            partial: live,
        };
    };
    let mut groups: Vec<ReasonGroup> = Vec::new();
    for reason in &plan.reasons {
        let row = reason_row(reason, plan.steps);
        match groups.iter_mut().find(|g| g.category == reason.category) {
            Some(group) => {
                group.steps = (group.steps + reason.steps).min(plan.steps);
                group.rows.push(row);
            }
            None => groups.push(ReasonGroup {
                category: reason.category,
                label: reason_label(reason.category).to_string(),
                steps: reason.steps.min(plan.steps),
                rows: vec![row],
            }),
        }
    }
    // Stable: equal groups keep the order the run recorded their first reason in.
    groups.sort_by_key(|g| std::cmp::Reverse(g.steps));
    let mut clauses: Vec<String> = groups
        .iter()
        .take(HEADLINE_REASONS)
        .map(|g| reason_clause(g.category, g.steps))
        .collect();
    let more = groups.len().saturating_sub(HEADLINE_REASONS);
    if more > 0 {
        clauses.push(format!(
            "and {}",
            plural(more as u64, "more reason", "more reasons")
        ));
    }
    // A run that stopped early ran fewer steps than it had reasons for: say both numbers, so
    // the headline never claims steps the counts say it did not run.
    let verb = if live {
        "decided to run so far".to_string()
    } else if executed != plan.steps {
        format!("were due to run, {} ran", count(executed))
    } else {
        "ran".to_string()
    };
    WhyRan {
        headline: format!("{} {verb}: {}", steps_of(plan.steps), clauses.join(", ")),
        groups,
        omitted: plan.omitted,
        partial: live,
    }
}

/// `about 4m left` for `seconds` to go.
fn left_label(seconds: f64) -> String {
    if seconds < 60.0 {
        return "under a minute left".to_string();
    }
    if seconds < 3600.0 {
        return format!("about {}m left", (seconds / 60.0).round() as u64);
    }
    let hours = (seconds / 3600.0).floor() as u64;
    let minutes = ((seconds % 3600.0) / 60.0).round() as u64;
    format!("about {hours}h {minutes}m left")
}

/// How far a run in progress is at `now` (unix seconds). The ETA is the steps left at the rate
/// it has executed steps so far.
fn progress(run: RunFacts<'_>, now: f64) -> RunProgress {
    let executed = run.steps_executed.max(0) as u64;
    let cached = run.steps_cached.max(0) as u64;
    let done = executed + cached;
    let total = run.steps_total.map(|n| n.max(0) as u64);
    let percent = total.filter(|t| *t > 0).map(|t| (done * 100 / t).min(100));
    let started = barca_model::time::parse_db_utc(run.started_at)
        .or_else(|| barca_model::time::parse_rfc3339(run.started_at));
    let elapsed = started.map_or(0.0, |s| (now - s as f64).max(0.0));
    let left = total.map_or(0, |t| t.saturating_sub(done));
    let eta_seconds = (executed > 0 && elapsed > 0.0 && left > 0)
        .then_some(left as f64 / (executed as f64 / elapsed));
    RunProgress {
        done,
        total,
        percent,
        executed,
        cached,
        eta_seconds,
        eta: eta_seconds.map(left_label),
    }
}

/// The nodes that took longest: by node over every step when the run has a per-node summary,
/// else the listed steps.
fn slowest_nodes(nodes: &[RunNodeSummary], steps: &[RunStep], n: usize) -> Vec<SlowNode> {
    let mut rows: Vec<SlowNode> = if nodes.is_empty() {
        steps
            .iter()
            .filter_map(|s| {
                Some(SlowNode {
                    node_id: s.node_id.clone(),
                    seconds: s.elapsed_seconds?,
                    keys: 1,
                })
            })
            .collect()
    } else {
        nodes
            .iter()
            .map(|s| SlowNode {
                node_id: s.node_id.clone(),
                seconds: s.elapsed_seconds,
                keys: s.keys as u64,
            })
            .collect()
    };
    rows.retain(|r| r.seconds > 0.0);
    rows.sort_by(|a, b| {
        b.seconds
            .total_cmp(&a.seconds)
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
    rows.truncate(n);
    rows
}

/// The explanation as the lines `barca history RUN_ID` prints after the run's counts: what
/// became of each target, then `why:` and each reason group with at most `rows` rows.
pub fn why_lines(why: &WhyRan, rows: usize) -> Vec<String> {
    let mut out = vec![format!("why: {}", why.headline)];
    for group in &why.groups {
        out.push(format!("  {}", group.label));
        for row in group.rows.iter().take(rows) {
            out.push(format!("    {}", row.line));
        }
        if group.rows.len() > rows {
            out.push(format!(
                "    and {} more (--json lists them)",
                group.rows.len() - rows
            ));
        }
    }
    if why.omitted > 0 {
        out.push(format!(
            "  not listed: {}",
            plural(why.omitted, "smaller reason", "smaller reasons")
        ));
    }
    out
}

/// A run's targets as given (`target`: comma-separated node ids; `None`, empty or `all` for a
/// run of everything), one each.
pub fn target_ids(target: Option<&str>) -> Vec<&str> {
    target
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty() && *id != "all")
        .collect()
}

/// A run's targets in a few words, for a row of a list: `all assets` for a run of everything,
/// the one target's id, or the first target's id and how many more (`billing.py:orders +21
/// more`). A tick's first target is its scheduled node. Never the comma-joined list: that is
/// `target`, for `--json` and a run's own page.
pub fn target_line(target: Option<&str>) -> String {
    let ids = target_ids(target);
    match ids.as_slice() {
        [] => "all assets".to_string(),
        [one] => (*one).to_string(),
        [first, rest @ ..] => format!("{first} +{} more", count(rest.len() as u64)),
    }
}

fn is_zero_count(value: &u64) -> bool {
    *value == 0
}

/// A terminal summary of one worker failure; independent failures stay separate.
pub fn worker_failure_line(f: &barca_model::run_explain::WorkerFailure) -> String {
    let outcome = if f.recovered {
        "recovered after worker replacement"
    } else if f.retry_error.is_some() {
        "failed after worker replacement"
    } else {
        "did not complete after worker replacement"
    };
    let mut line = format!(
        "{}: {outcome}; original cause: {}",
        f.node_id,
        f.first_error.lines().next().unwrap_or("unknown")
    );
    if let Some(error) = &f.retry_error {
        line.push_str(&format!(
            "; later attempt: {}",
            error.lines().next().unwrap_or("unknown")
        ));
    }
    line
}

#[cfg(test)]
mod tests;
