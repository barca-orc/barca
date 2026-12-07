//! Collected result evidence and its persistence/report projections.
//!
//! Execution owns decisions and resource lifetimes. This module records facts from finished
//! work and builds borrowed views of them; it does not dispatch, publish or write to storage.

use crate::persist::RunLedger;
use barca_compile::dispatch::{OutputRef, StepFailure};
use barca_decide::cache::DecideState;
use barca_model::dag::Dag;
use barca_model::reports::BatchDivided;
use barca_store::results::{BatchExecution, StepReport};

/// How many of a node's retried calls a run's JSON lists; `retried_calls` counts them all.
const RETRIED_KEPT: usize = 50;
/// How much of the first error a node's `divided` keeps.
const FIRST_ERROR_CHARS: usize = 300;
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Default)]
pub(super) struct RunResults {
    pub(super) outputs: HashMap<String, OutputRef>,
    pub(super) reports: Vec<StepReport>,
    pub(super) sinks: HashMap<String, String>,
    /// What each step's sinks hold after this run (`barca_db::sink_publications`).
    pub(super) publications: Vec<barca_db::sink_publications::Publication>,
    /// Sinks that were not published: (step, declared sink path, why), in the order found.
    /// Their steps are recorded; the next run publishes them (#1006).
    pub(super) owed_sinks: Vec<(String, String, String)>,
    pub(super) timings: HashMap<String, (Option<f64>, Option<u64>)>,
    /// Rows each executed step's tabular result holds, when its worker counted them.
    pub(super) rows: HashMap<String, u64>,
    /// Seconds each executed step spent writing its sinks, outside its own duration (#1004).
    pub(super) sink_seconds: HashMap<String, f64>,
    pub(super) observations: HashMap<String, serde_json::Value>,
    pub(super) clocks: HashMap<String, (f64, f64)>,
    pub(super) failures: Vec<StepFailure>,
    pub(super) task_skips: Vec<barca_model::step_result::TaskSkip>,
    pub(super) worker_failures: Vec<barca_model::run_explain::WorkerFailure>,
    /// Attempts belong to the exact step identity, including its partition key. Kept for an
    /// unpartitioned step, a failed one and one in `unrecorded`; a key whose row the recorder
    /// has counts in `attempts_by_base` only.
    pub(super) attempts: HashMap<String, u32>,
    /// The most attempts a step of each node took (`parallel()` branches apart), for its
    /// report.
    pub(super) attempts_by_base: HashMap<String, u32>,
    /// The executed steps whose row the recorder was not handed: the end of the run writes
    /// it, from the facts kept here for these steps only (`RunLedger::unrecorded`). Every
    /// other executed step's row is the recorder's from the moment the step finished, and
    /// nothing of it stays here but its output reference: a run of 400,000 keys kept each
    /// key's attempts, times, call and row count in a map of its own to the end, to write
    /// rows that were already written (#655).
    pub(super) unrecorded: HashSet<String>,
    /// The steps whose row the recorder was handed since their node was last read
    /// (`phase::dispatch_phase`): taken out as each is read.
    pub(super) handed: HashSet<String>,
    /// The steps whose `cached` line waits to know whether they are computed after all
    /// (`RunState::held_cached_lines`): their attempts say so, whoever has their row.
    pub(super) watched: HashSet<String>,
    /// A telemetry integration reports every step at the end of the run, with its times:
    /// they are then kept for every step, as before.
    pub(super) keep_evidence: bool,
    /// Worker-reported active duration and slow import duration, including failed attempts.
    pub(super) durations: HashMap<String, (f64, f64)>,
    /// Each executed key's run-local batched call identity (RFC-0013).
    pub(super) batches: HashMap<String, String>,
    /// Each batched node's calls in this run, by base id, sorted for the end-of-run lines.
    pub(super) batch_execution: BTreeMap<String, BatchExecution>,
}

/// The terminal projection's owned scratch data. Constructed after recorder shutdown, so it
/// sees the same final results and measured costs as the terminal write.
pub(super) struct RunEvidence {
    components: HashMap<String, String>,
    cost_snapshot: Vec<(String, barca_engine::cost::NodeEstimate)>,
}

impl RunEvidence {
    pub(super) fn with_unwritten_estimates(
        mut self,
        estimates: Vec<(String, barca_model::node_estimate::NodeEstimate)>,
    ) -> Self {
        // Base priors in the terminal snapshot follow exact key estimates.
        self.cost_snapshot.splice(0..0, estimates);
        self
    }

    pub(super) fn new(
        results: &RunResults,
        dag: &Dag,
        decisions: &DecideState,
        cached: &HashSet<String>,
        costs: &barca_engine::cost::CostModel,
    ) -> Self {
        let cost_snapshot = costs
            .persistence_snapshot()
            .map(|(node_id, estimate)| (node_id.clone(), *estimate))
            .collect();
        // Only for the rows the end of the run writes: a row the recorder was handed has
        // its components.
        let components = results
            .unrecorded
            .iter()
            .filter(|id| results.outputs.contains_key(*id) && !cached.contains(*id))
            .filter_map(|id| {
                barca_decide::changes::step_components_json(dag, decisions, id)
                    .map(|components| (id.clone(), components))
            })
            .collect();
        Self {
            components,
            cost_snapshot,
        }
    }
}

/// Run identity and execution decisions supplied by the driver at the terminal boundary.
/// No result map is duplicated here: those belong to `RunResults`.
pub(super) struct LedgerContext<'a> {
    pub(super) run_id: &'a str,
    pub(super) status: &'a str,
    pub(super) command: &'a str,
    pub(super) files: &'a [String],
    pub(super) target: Option<&'a str>,
    pub(super) job: &'a str,
    pub(super) steps_total: usize,
    pub(super) steps_executed: usize,
    pub(super) steps_cached: usize,
    pub(super) elapsed: f64,
    pub(super) cached_node_ids: &'a HashSet<String>,
    pub(super) decisions: &'a DecideState,
    pub(super) store_paths: &'a HashMap<String, String>,
    pub(super) touched: &'a [&'a str],
    /// The rows the recorder had not written when it stopped.
    pub(super) unwritten: &'a [barca_db::db::materializations::NewMaterialization],
}

impl RunResults {
    /// Fold physical attempts from this run into the node's report, including failed or
    /// explicitly skipped keys. Parallel branches are reported through their parent.
    pub(super) fn note_attempts(&mut self, step: &barca_model::StepId, attempts: u32) {
        if attempts == 0 || step.partition.contains_key("_branch") {
            return;
        }
        match self.attempts_by_base.get_mut(step.base_id()) {
            Some(most) => *most = (*most).max(attempts),
            None => {
                self.attempts_by_base
                    .insert(step.base_id().to_string(), attempts);
            }
        }
    }

    /// Record the output of `node_id`. `planned`: it is a step of the plan (it has a run
    /// hash), not a `parallel()` branch, whose artifact is never recorded. `here`: this run
    /// computed it, not another run of the server it waited for (#654), whose row and
    /// attempts are that run's.
    pub(super) fn record_output(
        &mut self,
        node_id: &str,
        artifact_val: &serde_json::Value,
        attempts: u32,
        planned: bool,
        here: bool,
    ) -> OutputRef {
        // Whether the end of the run needs this step's facts: to write its row, or to report
        // it to a telemetry integration.
        let handed = self.handed.remove(node_id);
        let unrecorded = planned && here && !handed;
        if unrecorded {
            self.unrecorded.insert(node_id.to_string());
        } else {
            // Its call is on the row the recorder has.
            self.batches.remove(node_id);
        }
        let keep = unrecorded || self.keep_evidence;
        let id = barca_model::StepId::parse(node_id);
        // Attempts belong to this exact lease, including its partition key.
        if here && (keep || id.partition.is_empty() || self.watched.contains(node_id)) {
            self.attempts.insert(node_id.to_string(), attempts);
        }
        if here {
            self.note_attempts(&id, attempts);
        }
        self.record_batch_call(node_id, artifact_val);
        if let Some(observation) = artifact_val.get("source_observation") {
            self.observations
                .insert(node_id.to_string(), observation.clone());
        }
        let oref = OutputRef {
            path: artifact_val
                .get("path")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            format: artifact_val
                .get("format")
                .and_then(|v| v.as_str())
                .unwrap_or("json")
                .to_string(),
            size_bytes: artifact_val
                .get("size_bytes")
                .and_then(|v| v.as_u64())
                .unwrap_or(0),
            elapsed_seconds: artifact_val.get("elapsed_seconds").and_then(|v| v.as_f64()),
            content_hash: artifact_val
                .get("content_hash")
                .and_then(|v| v.as_str())
                .map(str::to_string),
        };
        if let Some(sinks) = artifact_val.get("sinks").and_then(|v| v.as_array())
            && !sinks.is_empty()
        {
            self.sinks.insert(
                node_id.to_string(),
                serde_json::Value::from(sinks.clone()).to_string(),
            );
        }
        let cpu = artifact_val.get("cpu_seconds").and_then(|v| v.as_f64());
        let rss = artifact_val.get("max_rss_bytes").and_then(|v| v.as_u64());
        if keep && (cpu.is_some() || rss.is_some()) {
            self.timings.insert(node_id.to_string(), (cpu, rss));
        }
        if keep && let Some(rows) = artifact_val.get("rows").and_then(|v| v.as_u64()) {
            self.rows.insert(node_id.to_string(), rows);
        }
        if let Some(seconds) = artifact_val.get("sink_seconds").and_then(|v| v.as_f64()) {
            self.sink_seconds.insert(node_id.to_string(), seconds);
        }
        if self.keep_evidence
            && let (Some(finished), Some(wall)) = (
                artifact_val.get("finished_at").and_then(|v| v.as_f64()),
                artifact_val.get("wall_seconds").and_then(|v| v.as_f64()),
            )
        {
            self.clocks.insert(node_id.to_string(), (finished, wall));
        }
        oref
    }

    /// Add an attempt of a batched call in which a key failed to its node's totals (#1181):
    /// the time of a call that wrote nothing, and why a call's keys ran again.
    pub(super) fn record_call_attempt(&mut self, attempt: &barca_engine::coordinator::CallAttempt) {
        let total = self
            .batch_execution
            .entry(attempt.node.clone())
            .or_default();
        if attempt.abandoned() {
            total.abandoned_calls += 1;
            total.abandoned_seconds += attempt.seconds;
        }
        let divided = total.divided.get_or_insert_with(|| BatchDivided {
            smallest_failed: usize::MAX,
            first_error: attempt.error.chars().take(FIRST_ERROR_CHARS).collect(),
            ..Default::default()
        });
        divided.failed_calls += 1;
        divided.largest_failed = divided.largest_failed.max(attempt.keys);
        divided.smallest_failed = divided.smallest_failed.min(attempt.keys);
        divided.failed_seconds += attempt.seconds;
        if attempt
            .error
            .chars()
            .take(FIRST_ERROR_CHARS)
            .eq(divided.first_error.chars())
        {
            divided.same_error_calls += 1;
        }
        if attempt.again > 0 && attempt.keys > 1 {
            divided.calls += 1;
        }
        if attempt.again == 0 {
            return;
        }
        total.retried_calls += 1;
        if total.retried.len() < RETRIED_KEPT {
            total.retried.push(barca_model::reports::BatchRetry {
                keys: attempt.keys,
                failed: attempt.failed,
                again: attempt.again,
                next_calls: attempt.next_calls,
                next_size: attempt.next_size,
                seconds: attempt.seconds,
                error: attempt.error.clone(),
            });
        }
    }

    /// Settle each batched node's `divided` at the end of the run (#1192): how many of its
    /// keys succeeded and how many failed in the end, or nothing when no call was divided.
    pub(super) fn settle_divided(&mut self) {
        let mut failed: HashMap<String, usize> = HashMap::new();
        for failure in &self.failures {
            let base = barca_model::StepId::parse(&failure.node_id);
            *failed.entry(base.base_id().to_string()).or_default() += 1;
        }
        for (node, total) in &mut self.batch_execution {
            if total.divided.as_ref().is_none_or(|d| d.calls == 0) {
                total.divided = None;
                continue;
            }
            let keys = total.keys;
            if let Some(divided) = total.divided.as_mut() {
                divided.keys_succeeded = keys;
                divided.keys_failed = failed.get(node).copied().unwrap_or(0);
            }
        }
    }

    /// Add a written key of a batched call to its node's totals. The call's own phases come
    /// once, on the first key it wrote, so that key also counts the call.
    fn record_batch_call(&mut self, node_id: &str, artifact_val: &serde_json::Value) {
        if artifact_val.get("batch").is_none() {
            return;
        }
        let base = barca_model::StepId::parse(node_id).base_id().to_string();
        let total = self.batch_execution.entry(base).or_default();
        total.keys += 1;
        total.write_seconds += artifact_val
            .get("write_seconds")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let Some(phases) = artifact_val.get("batch_phases").and_then(|v| {
            serde_json::from_value::<barca_proc::protocol::BatchPhases>(v.clone()).ok()
        }) else {
            return;
        };
        total.calls += 1;
        total.import_seconds += phases.import_seconds;
        total.load_seconds += phases.load_seconds;
        total.compute_seconds += phases.compute_seconds;
        total.split_seconds += phases.split_seconds;
        total.split_copy_seconds += phases.split_copy_seconds;
        total.split_reorder_seconds += phases.split_reorder_seconds;
        total.split_reordered_keys += phases.split_reordered_keys;
        total.split_empty_keys += phases.split_empty_keys;
        total.split_query_calls += phases.split_query_calls;
        total.split_duckdb_peak_bytes = total
            .split_duckdb_peak_bytes
            .max(phases.split_duckdb_peak_bytes);
        total.split_duckdb_memory_limit_bytes = total
            .split_duckdb_memory_limit_bytes
            .max(phases.split_duckdb_memory_limit_bytes);
        total.peak_rss_bytes = total.peak_rss_bytes.max(phases.peak_rss_bytes);
    }

    /// What the run's publisher made of the sinks the steps prepared: each step's recorded
    /// sink outcomes say whether the sink is at its path, and one that is not is owed.
    pub(super) fn settle_sinks(&mut self, published: Vec<super::publisher::Published>) {
        for done in published {
            if let Some(recorded) = self.sinks.get_mut(&done.node_id)
                && let Ok(serde_json::Value::Array(mut outcomes)) =
                    serde_json::from_str::<serde_json::Value>(recorded)
            {
                for outcome in outcomes.iter_mut().filter_map(|o| o.as_object_mut()) {
                    let prepared = outcome.get("status").and_then(|v| v.as_str())
                        == Some("prepared")
                        && outcome.get("sink").and_then(|v| v.as_str()) == Some(&done.sink);
                    if !prepared {
                        continue;
                    }
                    // Where the files waited is of no use once they are gone.
                    outcome.remove("publish");
                    let prepare = outcome.get("seconds").and_then(|v| v.as_f64());
                    outcome.insert(
                        "seconds".into(),
                        (prepare.unwrap_or(0.0) + done.seconds).into(),
                    );
                    match &done.error {
                        None => outcome.insert("status".into(), "ok".into()),
                        Some(error) => {
                            outcome.insert("error".into(), error.clone().into());
                            outcome.insert("status".into(), "owed".into())
                        }
                    };
                    break;
                }
                *recorded = serde_json::Value::Array(outcomes).to_string();
            }
            *self.sink_seconds.entry(done.node_id.clone()).or_default() += done.seconds;
            if let Some(error) = done.error {
                self.owed_sinks.push((done.node_id, done.sink, error));
            }
        }
    }

    /// The run JSON's `sinks` object: `None` when every sink is at its path.
    pub(super) fn sinks_report(&self) -> Option<barca_store::results::SinksReport> {
        if self.owed_sinks.is_empty() {
            return None;
        }
        let mut nodes: Vec<String> = self
            .owed_sinks
            .iter()
            .map(|(id, _, _)| id.clone())
            .collect();
        nodes.sort();
        nodes.dedup();
        Some(barca_store::results::SinksReport {
            owed: self.owed_sinks.len(),
            error: self.owed_sinks.first().map(|(_, _, error)| error.clone()),
            nodes,
        })
    }

    /// What the steps that ran published: each declared sink of the node holds the step's
    /// run hash. A sink that is owed is recorded as holding nothing barca knows of
    /// ([`barca_db::sink_publications::OWED`]), so the next run publishes it.
    pub(super) fn note_written_sinks(&mut self, dag: &Dag, run_hashes: &HashMap<String, String>) {
        let mut ids: Vec<&String> = self.sinks.keys().collect();
        ids.sort();
        for id in ids {
            let Some(run_hash) = run_hashes.get(id) else {
                continue;
            };
            let Some(node) = dag.get_node(barca_model::StepId::parse(id).base_id()) else {
                continue;
            };
            for sink in &node.decl.sinks {
                let owed = self
                    .owed_sinks
                    .iter()
                    .any(|(node_id, path, _)| node_id == id && path == &sink.path);
                self.publications
                    .push(barca_db::sink_publications::Publication {
                        node_id: id.clone(),
                        sink: sink.path.clone(),
                        run_hash: if owed {
                            barca_db::sink_publications::OWED.to_string()
                        } else {
                            run_hash.clone()
                        },
                    });
            }
        }
    }

    pub(super) fn record_failure(
        &mut self,
        node_id: String,
        error_type: &str,
        message: String,
        attempts: u32,
        clock: Option<(std::time::SystemTime, std::time::Duration)>,
        phase: Option<barca_compile::dispatch::ErrorPhase>,
    ) -> &StepFailure {
        self.failures.push(StepFailure {
            node_id,
            error: barca_compile::dispatch::StepError {
                error_type: error_type.to_string(),
                message,
                traceback: String::new(),
                phase,
                attempts,
                started_unix_ns: clock
                    .map(|(started, _)| barca_model::time::unix_nanos(started) as u64),
                elapsed_seconds: clock.map(|(_, wall)| wall.as_secs_f64()),
            },
        });
        self.failures.last().expect("just pushed")
    }

    /// Run hashes identify plan steps. Other coordinator outputs are parallel children,
    /// whose facts may be observed but whose artifacts are never terminal materializations.
    pub(super) fn merge_plan_outputs(
        &mut self,
        phase_outputs: HashMap<String, OutputRef>,
        run_hashes: &HashMap<String, String>,
    ) {
        for (node_id, output) in phase_outputs {
            if run_hashes.contains_key(&node_id) {
                self.outputs.insert(node_id, output);
            }
        }
    }

    /// Apply physical attempt and worker timing evidence to the final logical reports.
    pub(super) fn annotate_reports(&self, step_reports: &mut [StepReport]) {
        let mut sinks_by_base: HashMap<String, f64> = HashMap::new();
        for (node, seconds) in &self.sink_seconds {
            let id = barca_model::StepId::parse(node);
            if !id.partition.contains_key("_branch") {
                *sinks_by_base.entry(id.base_id().to_string()).or_default() += seconds;
            }
        }
        for report in step_reports {
            report.sink_seconds = sinks_by_base.get(&report.id).copied();
            if let Some(attempts) = self.attempts_by_base.get(&report.id) {
                report.attempts = Some(*attempts);
            }
            if let Some((elapsed, imports)) = self.durations.get(&report.id) {
                report.elapsed_seconds = Some(*elapsed);
                report.import_seconds = (*imports > 1.0).then_some(*imports);
            }
            report.batch_execution = self.batch_execution.get(&report.id).cloned();
        }
    }

    pub(super) fn ledger<'a>(
        &'a self,
        run: LedgerContext<'a>,
        evidence: &'a RunEvidence,
    ) -> RunLedger<'a> {
        RunLedger {
            run_id: run.run_id,
            status: run.status,
            command: run.command,
            files: barca_db::db::encode_files(run.files),
            target: run.target,
            job: run.job,
            steps_total: run.steps_total,
            steps_executed: run.steps_executed,
            steps_cached: run.steps_cached,
            elapsed: run.elapsed,
            all_outputs: &self.outputs,
            unwritten: run.unwritten,
            unrecorded: &self.unrecorded,
            all_failures: &self.failures,
            all_sinks: &self.sinks,
            sink_publications: &self.publications,
            all_attempts: &self.attempts,
            all_timings: &self.timings,
            all_rows: &self.rows,
            all_sink_seconds: &self.sink_seconds,
            batches: &self.batches,
            cached_node_ids: run.cached_node_ids,
            run_hashes: run.decisions.run_hashes(),
            components: &evidence.components,
            output_hashes: &run.decisions.sensor_outputs,
            store_paths: run.store_paths,
            cost_snapshot: &evidence.cost_snapshot,
            touched: run.touched,
            plan_reasons: run.decisions.plan_tally.json(),
            task_skips: &self.task_skips,
            worker_failures: &self.worker_failures,
        }
    }
}

#[cfg(test)]
mod sink_tests {
    use super::*;
    use crate::execution::publisher::Published;

    fn results() -> RunResults {
        let mut results = RunResults::default();
        results.record_output(
            "p.py:scored[r=r1]",
            &serde_json::json!({
                "path": "/a/r1.parquet",
                "format": "parquet",
                "size_bytes": 10,
                "sink_seconds": 0.5,
                "sinks": [
                    {"path": "s3://b/scored/r=r1/", "sink": "s3://b/scored/", "status": "prepared",
                     "seconds": 0.25, "size_bytes": 7, "files": 1,
                     "publish": {"kind": "dataset", "staged": "/s/dataset-1"}},
                    {"path": "out/r1.json", "sink": "out/x.json", "status": "prepared",
                     "seconds": 0.25, "size_bytes": 3,
                     "publish": {"kind": "file", "staged": "/s/file-1.json"}},
                ],
            }),
            1,
            true,
            true,
        );
        results
    }

    fn published(sink: &str, error: Option<&str>) -> Published {
        Published {
            node_id: "p.py:scored[r=r1]".to_string(),
            sink: sink.to_string(),
            error: error.map(str::to_string),
            seconds: 1.0,
        }
    }

    #[test]
    fn a_published_sink_is_ok_and_one_that_was_not_is_owed() {
        let mut results = results();
        results.settle_sinks(vec![
            published("s3://b/scored/", None),
            published("out/x.json", Some("IsADirectoryError: out/r1.json")),
        ]);
        let recorded: serde_json::Value =
            serde_json::from_str(&results.sinks["p.py:scored[r=r1]"]).unwrap();
        assert_eq!(
            recorded,
            serde_json::json!([
                {"path": "s3://b/scored/r=r1/", "sink": "s3://b/scored/", "status": "ok",
                 "seconds": 1.25, "size_bytes": 7, "files": 1},
                {"path": "out/r1.json", "sink": "out/x.json", "status": "owed",
                 "seconds": 1.25, "size_bytes": 3, "error": "IsADirectoryError: out/r1.json"},
            ])
        );
        // The step's sink time is its preparing and each sink's publication.
        assert_eq!(results.sink_seconds["p.py:scored[r=r1]"], 2.5);
        assert_eq!(
            results.sinks_report(),
            Some(barca_store::results::SinksReport {
                owed: 1,
                error: Some("IsADirectoryError: out/r1.json".to_string()),
                nodes: vec!["p.py:scored[r=r1]".to_string()],
            })
        );
    }

    #[test]
    fn a_run_whose_sinks_all_landed_reports_none_owed() {
        let mut results = results();
        results.settle_sinks(vec![
            published("s3://b/scored/", None),
            published("out/x.json", None),
        ]);
        assert_eq!(results.sinks_report(), None);
        assert!(results.owed_sinks.is_empty());
    }
}
