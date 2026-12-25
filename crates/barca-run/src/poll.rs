//! Evaluating sensors for a dry run (`--dry-run --poll-sensors`, #1160).
//!
//! A run polls its sensors first and records what they return, which is what makes their
//! readers out of date. A dry run that only assumes each sensor's recorded value cannot say
//! whether an asset below a sensor is up to date. This runs the sensors' functions on workers,
//! as a run does, and hands what they returned to the prediction
//! ([`barca_decide::predict::PollSensors`]), which replays observations from temporary storage if prediction retries.
//!
//! Nothing a run records is touched, because none of it is opened here: there is no step
//! recorder, no run row, no log rows, no cost estimates, no read stamps, no transfer helper,
//! no ledger post and no backup. The workers are given a scratch directory in the system's
//! temporary directory as their artifact directory, so a sensor's output file is written
//! there and not over the one its last run recorded; the directory is removed when the
//! poller is finished or dropped. A sensor's own side effects are its own.

use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
use barca_decide::predict::{PollSensors, Polled, PolledSensor};
use barca_engine::coordinator::Coordinator;
use barca_model::BarcaError;
use barca_model::step_result::OutputRef;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use tokio_util::sync::CancellationToken;

/// The workers of a poll and where they write.
struct Running {
    pool: barca_engine::io_loop::EngineLoop,
    cost: barca_engine::cost::CostModel,
    /// The workers' artifact directory. Removed when dropped.
    _scratch: tempfile::TempDir,
}

/// Runs sensors for a dry run and records nothing. One pool of workers serves every phase
/// of the prediction; [`SensorPoller::finish`] stops it.
pub struct SensorPoller {
    cfg: barca_model::config::ResolvedConfig,
    python: std::path::PathBuf,
    cancel: CancellationToken,
    /// Names the workers' socket and an explicit change's revision. Never a recorded run.
    poll_id: String,
    running: tokio::sync::Mutex<Option<Running>>,
}

impl SensorPoller {
    pub fn new(
        cfg: &barca_model::config::ResolvedConfig,
        python: &std::path::Path,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            cfg: cfg.clone(),
            python: python.to_path_buf(),
            cancel,
            poll_id: barca_db::db::generate_run_id(),
            running: tokio::sync::Mutex::new(None),
        }
    }

    fn start(&self) -> Result<Running, BarcaError> {
        let scratch = tempfile::Builder::new()
            .prefix("barca-poll-")
            .tempdir()
            .map_err(|e| BarcaError::Other(format!("dry run: scratch directory: {e}")))?;
        let sizing = barca_decide::sizing::sizing_for(&self.cfg, None);
        let io_config = barca_engine::io_loop::IoConfig {
            pool_size: sizing.pool_size,
            sensor_pool: sizing.sensor_pool,
            capacity: sizing.capacity,
            memory_budget: self.cfg.memory_budget.map(|(bytes, _)| bytes),
            memory_default: self.cfg.memory_default.map_or(0, |(bytes, _)| bytes),
            host: barca_engine::run_host::LocalHost::shared(),
            run_id: self.poll_id.clone(),
            datadog: None,
        };
        let python_config = barca_engine::runtime::python::PythonConfig {
            python: self.python.clone(),
            run_id: self.poll_id.clone(),
            artifact_root: scratch.path().to_string_lossy().into_owned(),
            storage_options_json: self.cfg.storage_options_json.clone(),
            agent_mode: false,
            upload_snapshot_prefix: None,
            sink_staging: None,
            // A sensor may ask where a declared target is redirected to (`barca.sink_path`).
            sinks: self.cfg.sinks.as_setting(),
            process_memory_budget: self.cfg.process_memory_budget,
            sink_staging_budget: None,
        };
        let mut runtimes = barca_engine::runtime::Runtimes::new(sizing.pool_size);
        runtimes
            .add(barca_engine::runtime::python::RUNTIME, |events| {
                barca_engine::runtime::python::PythonPool::start(python_config, events)
            })
            .map_err(BarcaError::Other)?;
        let pool = barca_engine::io_loop::EngineLoop::start(io_config, runtimes)
            .map_err(BarcaError::Other)?;
        Ok(Running {
            pool,
            cost: barca_engine::cost::CostModel::new(),
            _scratch: scratch,
        })
    }

    /// Stop the workers and remove what they wrote.
    pub async fn finish(self) {
        if let Some(running) = self.running.into_inner() {
            running.pool.shutdown().await;
        }
    }

    async fn poll_steps(
        &self,
        steps: &[StreamStep],
        previous: &HashMap<String, (String, OutputRef)>,
    ) -> Result<Polled, BarcaError> {
        let mut guard = self.running.lock().await;
        let running = match guard.as_mut() {
            Some(running) => running,
            None => guard.insert(self.start()?),
        };
        let phase = Phase {
            reason: PhaseReason::Initial,
            streams: vec![WorkerStream {
                stream_id: "poll-sensors".to_string(),
                steps: steps.to_vec(),
            }],
        };
        let mut coord = Coordinator::new();
        coord.load_phase(&phase, &HashMap::new());
        let last: HashMap<String, OutputRef> = previous
            .iter()
            .map(|(id, (_, output))| (id.clone(), output.clone()))
            .collect();
        coord.sensor_previous(&last);
        let loaded = coord.take_loaded();
        // A sensor's stdout, as a run shows it; its stderr reached this stderr as written.
        let on_event: barca_engine::io_loop::EventCallback<'_> =
            Box::new(|event: barca_model::RunEvent| {
                if let barca_model::RunEvent::Log {
                    node_id,
                    line,
                    stream: barca_model::LogStream::Stdout,
                    ..
                } = event
                {
                    barca_model::errln!("[{node_id}] {line}");
                }
            });
        let ended = running
            .pool
            .run_phase(
                &mut coord,
                &mut running.cost,
                None,
                Some(on_event),
                &self.cancel,
            )
            .await;
        if self.cancel.is_cancelled() {
            return Err(BarcaError::Cancelled);
        }
        // A step that failed ends the phase with an error too: each sensor's own outcome is
        // read below. Anything else (no worker could start) is the dry run's failure.
        let mut polled = Polled::new();
        for (tag, _) in &loaded {
            for &item_id in coord.items_of(*tag) {
                let id = coord.item(item_id).step_id.display();
                if let Some(artifact) = coord.output(item_id) {
                    let value = serde_json::to_value(artifact).unwrap_or_default();
                    let output: OutputRef = match serde_json::from_value(value.clone()) {
                        Ok(output) => output,
                        Err(e) => {
                            polled.insert(id, Err(format!("unreadable result: {e}")));
                            continue;
                        }
                    };
                    let content = output.content_hash.clone().unwrap_or_default();
                    let revision = barca_engine::observation::from_artifact(
                        &value,
                        previous.get(&id).map(|(revision, _)| revision),
                        &self.poll_id,
                        &id,
                    )
                    .unwrap_or(content);
                    polled.insert(
                        id,
                        Ok(PolledSensor {
                            revision,
                            seconds: output.elapsed_seconds.unwrap_or(0.0),
                            output,
                        }),
                    );
                } else if let Some(message) = coord.failure(item_id) {
                    polled.insert(id, Err(message.to_string()));
                } else if coord.was_skipped(item_id) {
                    polled.insert(id, Err("it was skipped".to_string()));
                }
            }
        }
        // The poller lives across windows, but no completed exact-key estimate is needed
        // again. Keep only its aggregate sibling prior for scheduling the next window.
        running
            .cost
            .take_finished(polled.keys().map(String::as_str));
        if let Err(error) = ended
            && !polled.values().any(Result::is_err)
        {
            return Err(BarcaError::Other(format!(
                "dry run: evaluating sensors: {error}"
            )));
        }
        Ok(polled)
    }
}

impl PollSensors for SensorPoller {
    fn poll<'a>(
        &'a self,
        steps: &'a [StreamStep],
        previous: &'a HashMap<String, (String, OutputRef)>,
    ) -> Pin<Box<dyn Future<Output = Result<Polled, BarcaError>> + Send + 'a>> {
        Box::pin(self.poll_steps(steps, previous))
    }
}
