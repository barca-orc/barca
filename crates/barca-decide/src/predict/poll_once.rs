//! Reuse observations when windowed prediction retries. A sensor's function is never
//! evaluated again just because the predictor changed its storage strategy.

use super::{PollSensors, Polled};
use barca_compile::planner::StreamStep;
use barca_model::BarcaError;
use barca_model::step_result::OutputRef;
use barca_store::poll_replay::Replay;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

pub(super) struct Once<'a> {
    inner: &'a dyn PollSensors,
    replay: tokio::sync::Mutex<Replay>,
    elapsed_ns: AtomicU64,
}

fn ids(step: &StreamStep) -> impl Iterator<Item = String> + '_ {
    step.partition_keys
        .iter()
        .map(|key| key.display_id(&step.step_id.base))
        .chain(
            step.partition_keys
                .is_empty()
                .then(|| step.step_id.display()),
        )
}

impl<'a> Once<'a> {
    pub(super) fn new(inner: &'a dyn PollSensors) -> Self {
        Self {
            inner,
            replay: tokio::sync::Mutex::new(Replay::default()),
            elapsed_ns: AtomicU64::new(0),
        }
    }

    pub(super) fn seconds(&self) -> f64 {
        self.elapsed_ns.load(Ordering::Relaxed) as f64 / 1_000_000_000.0
    }

    async fn observations(
        &self,
        steps: &[StreamStep],
        previous: &HashMap<String, (String, OutputRef)>,
    ) -> Result<Polled, BarcaError> {
        // Serialize overlapping requests too, so another caller cannot evaluate an id
        // between this lookup and recording the answer.
        let mut replay = self.replay.lock().await;
        let mut missing = Vec::new();
        let mut requested = HashSet::new();
        for step in steps {
            if step.partition_keys.is_empty() {
                let id = step.step_id.display();
                if replay.get(&id)?.is_none() && requested.insert(id) {
                    missing.push(step.clone());
                }
            } else {
                let mut fresh = step.clone();
                fresh.partition_keys = Vec::new();
                for key in &step.partition_keys {
                    let id = key.display_id(&step.step_id.base);
                    if replay.get(&id)?.is_none() && requested.insert(id) {
                        fresh.partition_keys.push(key.clone());
                    }
                }
                if !fresh.partition_keys.is_empty() {
                    missing.push(fresh);
                }
            }
        }
        if !missing.is_empty() {
            let mut found = self.inner.poll(&missing, previous).await?;
            for id in missing.iter().flat_map(ids) {
                if replay.get(&id)?.is_some() {
                    continue;
                }
                let observation = found
                    .remove(&id)
                    .unwrap_or_else(|| Err("it was not evaluated".into()));
                replay.insert(&id, &observation)?;
            }
        }
        let mut found = Polled::new();
        for id in steps.iter().flat_map(ids) {
            let observation = replay
                .get(&id)?
                .ok_or_else(|| BarcaError::Other("sensor replay observation absent".into()))?;
            found.insert(id, observation);
        }
        Ok(found)
    }
}

impl PollSensors for Once<'_> {
    fn poll<'a>(
        &'a self,
        steps: &'a [StreamStep],
        previous: &'a HashMap<String, (String, OutputRef)>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Polled, BarcaError>> + Send + 'a>> {
        Box::pin(async move {
            let started = std::time::Instant::now();
            let result = self.observations(steps, previous).await;
            self.elapsed_ns.fetch_add(
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                Ordering::Relaxed,
            );
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::PolledSensor;
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Poller {
        called: Mutex<HashMap<String, usize>>,
    }

    impl PollSensors for Poller {
        fn poll<'a>(
            &'a self,
            steps: &'a [StreamStep],
            _: &'a HashMap<String, (String, OutputRef)>,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<Polled, BarcaError>> + Send + 'a>>
        {
            Box::pin(async move {
                let mut found = Polled::new();
                for id in steps.iter().flat_map(ids) {
                    *self.called.lock().unwrap().entry(id.clone()).or_default() += 1;
                    if id.ends_with("k=b]") {
                        found.insert(id, Err("failed".into()));
                    } else if !id.ends_with("k=c]") {
                        found.insert(
                            id.clone(),
                            Ok(PolledSensor {
                                revision: id,
                                seconds: 0.5,
                                output: OutputRef {
                                    path: "scratch".into(),
                                    format: "json".into(),
                                    size_bytes: 1,
                                    elapsed_seconds: Some(0.5),
                                    content_hash: Some("content".into()),
                                },
                            }),
                        );
                    }
                }
                tokio::task::yield_now().await;
                Ok(found)
            })
        }
    }

    fn step() -> StreamStep {
        let nodes = barca_python::parse::extract_nodes(
            r#"
from barca import sensor, partitions
@sensor(partitions={"k": partitions(["a", "b", "c"])})
def source(k: str): return k
"#,
            "t.py",
        )
        .unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        let plan = barca_compile::planner::plan_from_dag(
            &dag,
            &barca_compile::planner::ResourceConfig {
                pool_size: 1,
                concurrency_groups: HashMap::new(),
            },
        );
        plan.phases[0].streams[0].steps[0].clone()
    }

    #[tokio::test]
    async fn retries_and_overlapping_keys_reuse_success_failure_and_missing_reply() {
        let poller = Poller::default();
        let once = Once::new(&poller);
        let step = step();
        let mut first = step.clone();
        first.partition_keys.truncate(2);
        let mut second = step.clone();
        second.partition_keys.remove(0);
        let previous = HashMap::new();
        once.poll(&[first], &previous).await.unwrap();
        once.poll(&[second], &previous).await.unwrap();
        let found = once.poll(&[step], &previous).await.unwrap();
        assert_eq!(poller.called.lock().unwrap().len(), 3);
        assert!(
            poller
                .called
                .lock()
                .unwrap()
                .values()
                .all(|count| *count == 1)
        );
        let success = found["t.py:source[k=a]"].as_ref().unwrap();
        assert_eq!(success.output.content_hash.as_deref(), Some("content"));
        assert_eq!(success.seconds, 0.5);
        assert_eq!(
            found["t.py:source[k=b]"].as_ref().err().map(String::as_str),
            Some("failed")
        );
        assert_eq!(
            found["t.py:source[k=c]"].as_ref().err().map(String::as_str),
            Some("it was not evaluated")
        );
        assert!(once.seconds() > 0.0);
    }

    #[tokio::test]
    async fn concurrent_requests_and_duplicate_ids_do_not_evaluate_again_or_overwrite_success() {
        let poller = Poller::default();
        let once = Once::new(&poller);
        let mut step = step();
        step.partition_keys.truncate(1);
        let mut first = [step.clone()];
        first[0].partition_keys.push(step.partition_keys[0].clone());
        let second = [step];
        let previous = HashMap::new();
        let (a, b) = tokio::join!(once.poll(&first, &previous), once.poll(&second, &previous));
        assert_eq!(
            a.unwrap()["t.py:source[k=a]"].as_ref().unwrap().revision,
            "t.py:source[k=a]"
        );
        assert_eq!(
            b.unwrap()["t.py:source[k=a]"].as_ref().unwrap().revision,
            "t.py:source[k=a]"
        );
        assert_eq!(poller.called.lock().unwrap()["t.py:source[k=a]"], 1);
    }
}
