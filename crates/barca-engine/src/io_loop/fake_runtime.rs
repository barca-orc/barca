//! The loop against a runtime that is no Python and no process (#1205, stage 3): `Fake`
//! implements [`Runtime`] in this process, and the real loop drives it through dependencies,
//! a failure that is retried, a batched call and a unit that asks for children. Nothing here
//! starts a child process, opens a socket or writes a frame.
//!
//! A fake step's content says what it does, and only `Fake` reads it:
//! `{}` finishes, `{"fail": n}` fails its first `n` attempts, `{"children": [..]}` asks for a
//! child per name and finishes once they are over. An artifact is a path that names the step,
//! `/fake/<step>`, and nothing is written.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio_util::sync::CancellationToken;

use super::*;
use crate::coordinator::{Dep, DepKind};
use crate::runtime::{
    ArtifactRef, Batch, Child, ChildOutcome, Events, Failure, Input, Runtime, Waiting, Work,
    WorkerAfter,
};
use barca_model::ir::Invocation;

/// What a `Fake` was asked to do, for a test to read.
#[derive(Debug, Default)]
pub(super) struct Seen {
    /// Each batch handed over: the worker, the call's id and the steps, in order.
    pub(super) batches: Vec<(WorkerId, Option<String>, Vec<String>)>,
    /// Each unit handed over: its step and its plain artifact inputs, sorted by parameter.
    pub(super) inputs: Vec<(String, Vec<(String, String)>)>,
    /// What a child was told to write to.
    pub(super) outputs: Vec<(String, Option<PathBuf>)>,
    pub(super) started: usize,
    pub(super) suspended: Vec<WorkerId>,
    /// Each resume: the worker and how each child ended (its artifact's path, or its error).
    pub(super) resumed: Vec<(WorkerId, Vec<Result<String, String>>)>,
    pub(super) retired: Vec<WorkerId>,
    /// Each worker asked to stop ([`Runtime::stop`]; it is in `retired` too) and what says
    /// it is gone: a test sends on it, and the worker is not gone until it does.
    pub(super) stopping: Vec<(WorkerId, tokio::sync::oneshot::Sender<()>)>,
    pub(super) shut_down: bool,
}

/// One unit as `Fake` keeps it past the call that handed it over.
#[derive(Debug, Clone)]
struct Unit {
    step: String,
    content: serde_json::Value,
}

pub(super) struct Fake {
    events: Events,
    seen: Arc<Mutex<Seen>>,
    /// Never reports anything: its workers hold what they are handed, for the tests of what
    /// the loop leases.
    silent: bool,
    next_worker: usize,
    /// Started and not yet taken by `poll`.
    joined: Vec<WorkerId>,
    /// How many times each step was handed over.
    attempts: HashMap<String, u32>,
    /// A suspended worker: the unit that asked for children and what was behind it in its
    /// batch, with whether the batch is reported as one.
    waiting: HashMap<WorkerId, (Unit, Vec<Unit>, bool)>,
}

impl Fake {
    pub(super) fn new(events: Events, seen: Arc<Mutex<Seen>>) -> Self {
        Self {
            events,
            seen,
            silent: false,
            next_worker: 0,
            joined: Vec::new(),
            attempts: HashMap::new(),
            waiting: HashMap::new(),
        }
    }

    pub(super) fn silent(events: Events, seen: Arc<Mutex<Seen>>) -> Self {
        Self {
            silent: true,
            ..Self::new(events, seen)
        }
    }

    fn send(&self, events: Vec<Event>) {
        let to = self.events.clone();
        tokio::spawn(async move {
            for event in events {
                if !to.send(event).await {
                    return;
                }
            }
        });
    }

    /// Run `units` on `worker`, in order, until one asks for children: what the loop is told.
    fn run(&mut self, worker: WorkerId, units: Vec<Unit>, as_batch: bool) -> Vec<Event> {
        let mut events = Vec::new();
        let mut units = units.into_iter();
        while let Some(unit) = units.next() {
            let attempt = {
                let n = self.attempts.entry(unit.step.clone()).or_default();
                *n += 1;
                *n
            };
            if let Some(names) = unit.content.get("children").and_then(|c| c.as_array()) {
                events.push(Event::Children {
                    worker,
                    children: names
                        .iter()
                        .filter_map(|n| n.as_str())
                        .map(|name| Child {
                            base: format!("fake:{name}"),
                            invoke: Invocation::new(
                                unit.content["child_runtime"].as_str().unwrap_or("fake"),
                                serde_json::json!({}),
                            ),
                            args: vec![serde_json::json!(name)],
                            kwargs: HashMap::new(),
                        })
                        .collect(),
                });
                self.waiting
                    .insert(worker, (unit, units.collect(), as_batch));
                return events;
            }
            let fails = unit.content.get("fail").and_then(|f| f.as_u64());
            if fails.is_some_and(|n| u64::from(attempt) <= n) {
                events.push(Event::Failed {
                    worker,
                    step: unit.step,
                    failure: Box::new(Failure {
                        error: format!("FakeError: attempt {attempt} fails"),
                        log: None,
                        elapsed: 0.0,
                        import_seconds: None,
                        phase: None,
                        worker: WorkerAfter::Sound,
                    }),
                });
            } else {
                events.push(Event::Completed {
                    worker,
                    artifact: artifact(&format!("/fake/{}", unit.step)),
                    step: unit.step,
                });
            }
        }
        if as_batch {
            events.push(Event::BatchDone { worker });
        }
        events
    }
}

fn artifact(path: &str) -> Box<ArtifactRef> {
    crate::coordinator::tests_artifact(path)
}

impl Runtime for Fake {
    fn start_workers(&mut self, n: usize) -> usize {
        for _ in 0..n {
            self.joined.push(WorkerId(self.next_worker));
            self.next_worker += 1;
        }
        self.seen.lock().unwrap().started += n;
        self.send(vec![Event::Poll]);
        n
    }

    fn starting(&self) -> usize {
        self.joined.len()
    }

    fn poll(&mut self) -> Vec<WorkerId> {
        std::mem::take(&mut self.joined)
    }

    fn dispatch(&mut self, worker: WorkerId, batch: Batch<'_>) -> bool {
        let units: Vec<Unit> = {
            let mut seen = self.seen.lock().unwrap();
            seen.batches.push((
                worker,
                batch.call.map(|c| c.id.to_string()),
                batch.work.iter().map(|w| w.step.display()).collect(),
            ));
            for work in &batch.work {
                let Work {
                    step,
                    inputs,
                    output,
                    child,
                    ..
                } = work;
                let mut plain: Vec<(String, String)> = inputs
                    .iter()
                    .filter_map(|(param, input)| match input {
                        Input::Artifact(path) => Some((param.to_string(), path.to_string())),
                        _ => None,
                    })
                    .collect();
                plain.sort();
                seen.inputs.push((step.display(), plain));
                if *child {
                    seen.outputs.push((step.display(), output.clone()));
                }
            }
            batch
                .work
                .iter()
                .map(|w| Unit {
                    step: w.step.display(),
                    content: w.invoke.content.clone(),
                })
                .collect()
        };
        if self.silent {
            return true;
        }
        let as_batch = units.len() > 1 || batch.call.is_some();
        let events = self.run(worker, units, as_batch);
        self.send(events);
        true
    }

    fn suspend(&mut self, worker: WorkerId) {
        self.seen.lock().unwrap().suspended.push(worker);
    }

    fn resume(&mut self, worker: WorkerId, children: Vec<ChildOutcome<'_>>) {
        self.seen.lock().unwrap().resumed.push((
            worker,
            children
                .iter()
                .map(|c| match c {
                    Ok(artifact) => Ok(artifact.map(|a| a.path.clone()).unwrap_or_default()),
                    Err(error) => Err(error.to_string()),
                })
                .collect(),
        ));
        let Some((unit, rest, as_batch)) = self.waiting.remove(&worker) else {
            return;
        };
        // The unit that asked goes on: it finishes, and the rest of its batch follows.
        let mut events = vec![Event::Completed {
            worker,
            artifact: artifact(&format!("/fake/{}", unit.step)),
            step: unit.step,
        }];
        events.extend(self.run(worker, rest, as_batch));
        self.send(events);
    }

    fn retire(&mut self, worker: WorkerId) {
        self.seen.lock().unwrap().retired.push(worker);
    }

    fn stop(&mut self, worker: WorkerId) -> Waiting<'static, ()> {
        let (gone, is_gone) = tokio::sync::oneshot::channel();
        let mut seen = self.seen.lock().unwrap();
        seen.retired.push(worker);
        seen.stopping.push((worker, gone));
        Box::pin(async move {
            // Never gone when the test dropped its end without sending.
            if is_gone.await.is_err() {
                std::future::pending::<()>().await;
            }
        })
    }

    fn lost(&mut self, _worker: WorkerId, _running: bool) -> Waiting<'_, Option<String>> {
        Box::pin(async { None })
    }

    fn shutdown(self: Box<Self>) -> Waiting<'static, ()> {
        Box::pin(async move {
            self.seen.lock().unwrap().shut_down = true;
        })
    }
}

// ─── Building a graph by hand ─────────────────────────────────────────────────

/// The work of a step of `runtime` whose content is `content`, tried `retries` times.
pub(super) fn spec_of(runtime: &str, content: serde_json::Value, retries: u32) -> ItemSpec {
    ItemSpec::of(Arc::new(NodeSpec {
        invoke: Arc::new(Invocation::new(runtime, content)),
        timeout_seconds: 30,
        retries,
        weight: 1,
        retry_backoff_seconds: 0.0,
        serializer: None,
        sinks: Vec::new(),
        kind: "asset".to_string(),
        partition_source: false,
        keyed_sources: Vec::new(),
    }))
}

fn fake(content: serde_json::Value) -> ItemSpec {
    spec_of("fake", content, 1)
}

pub(super) fn test_config(run_id: &str, pool_size: usize) -> IoConfig {
    IoConfig {
        pool_size,
        sensor_pool: pool_size,
        capacity: pool_size,
        memory_budget: None,
        memory_default: 0,
        host: crate::run_host::LocalHost::shared(),
        run_id: format!("{run_id}-{}", std::process::id()),
        datadog: None,
    }
}

/// A loop over one `Fake` runtime named `fake`, and what that runtime is asked.
fn fake_loop(name: &str, pool_size: usize) -> (EngineLoop, Arc<Mutex<Seen>>) {
    crate::leave_source_tree();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut runtimes = Runtimes::new(pool_size);
    runtimes
        .add("fake", |events| Ok(Fake::new(events, seen.clone())))
        .unwrap();
    let engine = EngineLoop::start(test_config(name, pool_size), runtimes).unwrap();
    (engine, seen)
}

/// Each step that finished: (its id, its artifact's path, the attempts it took).
type Finished = Arc<Mutex<Vec<(String, String, u32)>>>;

/// Run everything loaded in `coord` to the end and shut the loop down.
async fn run_to_end(
    mut engine: EngineLoop,
    coord: &mut Coordinator,
) -> (Finished, Result<(), String>) {
    let finished = Finished::default();
    let record = finished.clone();
    let mut cost = CostModel::new();
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        engine.run_phase(
            coord,
            &mut cost,
            Some(Box::new(move |node, artifact, attempts| {
                record.lock().unwrap().push((
                    node.to_string(),
                    artifact["path"].as_str().unwrap_or_default().to_string(),
                    attempts,
                ));
            })),
            None,
            &CancellationToken::new(),
        ),
    )
    .await
    .expect("the loop ended");
    engine.shutdown().await;
    (finished, result)
}

fn named(name: &str) -> barca_model::StepId {
    barca_model::StepId::unpartitioned(name)
}

fn data(upstream: ItemId) -> Dep {
    Dep {
        upstream,
        kind: DepKind::Data,
    }
}

// ─── The proof ────────────────────────────────────────────────────────────────

/// Dependencies: a step runs after what it reads, and is handed the artifact that left.
#[tokio::test]
async fn a_step_is_handed_the_artifact_of_what_it_reads() {
    let (engine, seen) = fake_loop("fake-deps", 2);
    let mut coord = Coordinator::new();
    let a = coord.add_item(named("a"), fake(serde_json::json!({})), vec![]);
    let b = coord.add_item(
        named("b"),
        ItemSpec {
            upstream_inputs: HashMap::from([("left".to_string(), "a".to_string())]),
            ..fake(serde_json::json!({}))
        },
        vec![data(a)],
    );
    coord.add_item(
        named("c"),
        ItemSpec {
            upstream_inputs: HashMap::from([
                ("x".to_string(), "a".to_string()),
                ("y".to_string(), "b".to_string()),
            ]),
            ..fake(serde_json::json!({}))
        },
        vec![data(a), data(b)],
    );

    let (finished, result) = run_to_end(engine, &mut coord).await;
    assert_eq!(result, Ok(()));
    assert_eq!(
        *finished.lock().unwrap(),
        [
            ("a".to_string(), "/fake/a".to_string(), 1),
            ("b".to_string(), "/fake/b".to_string(), 1),
            ("c".to_string(), "/fake/c".to_string(), 1),
        ],
        "in dependency order"
    );
    let seen = seen.lock().unwrap();
    let inputs: HashMap<&str, &Vec<(String, String)>> =
        seen.inputs.iter().map(|(s, i)| (s.as_str(), i)).collect();
    assert!(inputs["a"].is_empty());
    assert_eq!(*inputs["b"], [("left".to_string(), "/fake/a".to_string())]);
    assert_eq!(
        *inputs["c"],
        [
            ("x".to_string(), "/fake/a".to_string()),
            ("y".to_string(), "/fake/b".to_string()),
        ]
    );
    assert!(coord.is_finished() && coord.failed_items().is_empty());
    assert!(seen.shut_down, "the loop's shutdown is the runtime's");
}

/// #1386: a step with a declared input that nothing supplies is not handed to a worker (its
/// function would be called without the argument); the loop ends with an internal error that
/// names the step and the input. An underscore-prefixed parameter orders the step only and
/// needs no value.
#[tokio::test]
async fn a_step_with_an_input_nothing_supplies_is_an_internal_error_not_a_call() {
    let (engine, seen) = fake_loop("fake-unresolved", 2);
    let mut coord = Coordinator::new();
    let a = coord.add_item(named("a"), fake(serde_json::json!({})), vec![]);
    coord.add_item(
        named("ordered"),
        ItemSpec {
            upstream_inputs: HashMap::from([("_after".to_string(), "nowhere".to_string())]),
            ..fake(serde_json::json!({}))
        },
        vec![data(a)],
    );
    coord.add_item(
        named("b"),
        ItemSpec {
            upstream_inputs: HashMap::from([
                ("left".to_string(), "a".to_string()),
                ("value".to_string(), "first[k=q]".to_string()),
            ]),
            ..fake(serde_json::json!({}))
        },
        vec![data(a)],
    );

    let (finished, result) = run_to_end(engine, &mut coord).await;
    assert_eq!(
        result,
        Err(
            "internal error: step 'b' has no value for its input 'value' (from \
             'first[k=q]'); this is a bug in barca, please report it"
                .to_string()
        )
    );
    let finished = finished.lock().unwrap();
    assert!(
        finished.iter().all(|(step, _, _)| step != "b"),
        "{finished:?}"
    );
    let seen = seen.lock().unwrap();
    assert!(
        seen.inputs.iter().all(|(step, _)| step != "b"),
        "b was handed to a worker: {:?}",
        seen.inputs
    );
}

/// A failure with a retry: the attempt that fails costs one of the step's tries, the next
/// one finishes it, and what reads it runs after that. A step out of tries fails for good and
/// what reads it is skipped.
#[tokio::test]
async fn a_failed_attempt_is_tried_again_within_the_steps_retries() {
    let (engine, seen) = fake_loop("fake-retry", 2);
    let mut coord = Coordinator::new();
    let flaky = coord.add_item(
        named("flaky"),
        spec_of("fake", serde_json::json!({"fail": 1}), 3),
        vec![],
    );
    coord.add_item(
        named("after"),
        ItemSpec {
            upstream_inputs: HashMap::from([("f".to_string(), "flaky".to_string())]),
            ..fake(serde_json::json!({}))
        },
        vec![data(flaky)],
    );
    let broken = coord.add_item(
        named("broken"),
        spec_of("fake", serde_json::json!({"fail": 5}), 2),
        vec![],
    );
    let never = coord.add_item(
        named("never"),
        fake(serde_json::json!({})),
        vec![data(broken)],
    );

    let (finished, result) = run_to_end(engine, &mut coord).await;
    assert_eq!(result, Ok(()));
    let mut done = finished.lock().unwrap().clone();
    done.sort();
    assert_eq!(
        done,
        [
            ("after".to_string(), "/fake/after".to_string(), 1),
            ("flaky".to_string(), "/fake/flaky".to_string(), 2),
        ]
    );
    assert_eq!(
        coord.failed_items(),
        [(broken, "FakeError: attempt 2 fails")],
        "two tries, then for good"
    );
    assert!(coord.was_skipped(never));
    let seen = seen.lock().unwrap();
    let handed = |step: &str| seen.inputs.iter().filter(|(s, _)| s == step).count();
    assert_eq!(
        (handed("flaky"), handed("broken"), handed("never")),
        (2, 2, 0)
    );
    assert!(
        seen.retired.is_empty(),
        "a worker that says it is sound after a failure keeps its batch"
    );
}

/// A batched group: the keys of one call are handed to one worker together, with the call,
/// and each is reported on its own.
#[tokio::test]
async fn the_keys_of_a_call_are_handed_over_together() {
    let (engine, seen) = fake_loop("fake-call", 2);
    let mut coord = Coordinator::new();
    let key = |k: usize| {
        barca_model::StepId::new(
            "b",
            barca_model::model::PartitionKey::from_iter([("k".to_string(), k.to_string())]),
        )
    };
    coord.assign_calls(vec![
        ("call-1".to_string(), vec!["b[k=0]".into(), "b[k=1]".into()]),
        ("call-2".to_string(), vec!["b[k=2]".into()]),
    ]);
    let source = coord.add_item(named("source"), fake(serde_json::json!({})), vec![]);
    for k in 0..3 {
        coord.add_item(
            key(k),
            ItemSpec {
                by_partition: true,
                upstream_inputs: HashMap::from([("s".to_string(), "source".to_string())]),
                ..fake(serde_json::json!({}))
            },
            vec![data(source)],
        );
    }

    let (finished, result) = run_to_end(engine, &mut coord).await;
    assert_eq!(result, Ok(()));
    let mut done: Vec<String> = finished
        .lock()
        .unwrap()
        .iter()
        .map(|f| f.0.clone())
        .collect();
    done.sort();
    assert_eq!(done, ["b[k=0]", "b[k=1]", "b[k=2]", "source"]);
    let seen = seen.lock().unwrap();
    let mut calls: Vec<(Option<String>, Vec<String>)> = seen
        .batches
        .iter()
        .filter(|(_, call, _)| call.is_some())
        .map(|(_, call, steps)| (call.clone(), steps.clone()))
        .collect();
    calls.sort();
    assert_eq!(
        calls,
        [
            (
                Some("call-1".to_string()),
                vec!["b[k=0]".to_string(), "b[k=1]".to_string()]
            ),
            (Some("call-2".to_string()), vec!["b[k=2]".to_string()]),
        ]
    );
    for (step, inputs) in seen.inputs.iter().filter(|(s, _)| s.starts_with("b[")) {
        assert_eq!(
            *inputs,
            [("s".to_string(), "/fake/source".to_string())],
            "{step}"
        );
    }
}

/// A unit that asks for children: its worker is suspended, the children run on another as
/// units of their own, each told where its result goes, and the worker is resumed with how
/// each ended, in the order they were asked for. Then the unit, and what reads it, finish.
#[tokio::test]
async fn a_unit_that_asks_for_children_waits_for_them_and_is_told_how_they_ended() {
    let (engine, seen) = fake_loop("fake-children", 2);
    let mut coord = Coordinator::new();
    let parent = coord.add_item(
        named("parent"),
        fake(serde_json::json!({"children": ["x", "y"]})),
        vec![],
    );
    coord.add_item(
        named("after"),
        fake(serde_json::json!({})),
        vec![data(parent)],
    );

    let (finished, result) = run_to_end(engine, &mut coord).await;
    assert_eq!(result, Ok(()));
    let done: Vec<String> = finished
        .lock()
        .unwrap()
        .iter()
        .map(|f| f.0.clone())
        .collect();
    let at = |step: &str| {
        done.iter()
            .position(|s| s.starts_with(step))
            .unwrap_or_else(|| panic!("{step} did not finish: {done:?}"))
    };
    assert_eq!(done.len(), 4, "{done:?}");
    assert!(at("fake:x") < at("parent") && at("fake:y") < at("parent"));
    assert!(at("parent") < at("after"));

    let seen = seen.lock().unwrap();
    let asked_on = seen.batches.iter().find(|b| b.2 == ["parent"]).unwrap().0;
    assert_eq!(seen.suspended, [asked_on]);
    for (worker, _, steps) in &seen.batches {
        if steps.iter().any(|s| s.starts_with("fake:")) {
            assert_ne!(*worker, asked_on, "a suspended worker is handed nothing");
        }
    }
    let [(resumed, outcomes)] = seen.resumed.as_slice() else {
        panic!("resumed once: {:?}", seen.resumed);
    };
    assert_eq!(*resumed, asked_on);
    let paths: Vec<&str> = outcomes
        .iter()
        .map(|o| o.as_deref().expect("both children finished"))
        .collect();
    assert_eq!(paths.len(), 2);
    assert!(paths[0].starts_with("/fake/fake:x[") && paths[1].starts_with("/fake/fake:y["));
    // Each child was told where to write: a file of its own in its group's directory.
    let outputs: Vec<&PathBuf> = seen
        .outputs
        .iter()
        .map(|(_, o)| o.as_ref().expect("a child has an output"))
        .collect();
    assert_eq!(outputs.len(), 2);
    assert_ne!(outputs[0], outputs[1]);
    assert_eq!(outputs[0].parent(), outputs[1].parent());
    assert!(
        seen.started >= 2,
        "the children run on workers started in the suspended one's place"
    );
    // The directory the children's results went through is the run's, and goes with it.
    let root = branch_results_root(&format!("fake-children-{}", std::process::id()));
    assert!(outputs[0].starts_with(&root), "{:?}", outputs[0]);
    assert!(!root.exists(), "removed when the loop shut down");
}

// ─── Routing ──────────────────────────────────────────────────────────────────

/// A step goes to the runtime its invocation names, and a batch is of one runtime.
#[tokio::test]
async fn a_step_runs_on_the_runtime_it_names() {
    crate::leave_source_tree();
    let (first, second) = (
        Arc::new(Mutex::new(Seen::default())),
        Arc::new(Mutex::new(Seen::default())),
    );
    let mut runtimes = Runtimes::new(2);
    runtimes
        .add("fake", |events| Ok(Fake::new(events, first.clone())))
        .unwrap();
    runtimes
        .add("other", |events| Ok(Fake::new(events, second.clone())))
        .unwrap();
    assert_eq!(
        runtimes
            .add("other", |events| Ok(Fake::new(events, second.clone())))
            .unwrap_err(),
        "the runtime 'other' is registered twice"
    );
    assert_eq!(runtimes.names().collect::<Vec<_>>(), ["fake", "other"]);
    let engine = EngineLoop::start(test_config("fake-routing", 2), runtimes).unwrap();

    let mut coord = Coordinator::new();
    let mut last = None;
    // Light steps of two runtimes, interleaved and chained: a lease would take several.
    for (i, runtime) in ["fake", "other", "other", "fake", "other"]
        .iter()
        .enumerate()
    {
        let id = coord.add_item(
            named(&format!("s{i}")),
            spec_of(runtime, serde_json::json!({}), 1),
            last.map(data).into_iter().collect(),
        );
        last = Some(id);
    }
    for i in 5..9 {
        let runtime = if i % 2 == 0 { "fake" } else { "other" };
        coord.add_item(
            named(&format!("s{i}")),
            spec_of(runtime, serde_json::json!({}), 1),
            vec![],
        );
    }
    let (finished, result) = run_to_end(engine, &mut coord).await;
    assert_eq!(result, Ok(()));
    assert_eq!(finished.lock().unwrap().len(), 9);
    let ran = |seen: &Arc<Mutex<Seen>>| {
        let mut steps: Vec<String> = seen
            .lock()
            .unwrap()
            .batches
            .iter()
            .flat_map(|b| b.2.clone())
            .collect();
        steps.sort();
        steps
    };
    assert_eq!(ran(&first), ["s0", "s3", "s6", "s8"]);
    assert_eq!(ran(&second), ["s1", "s2", "s4", "s5", "s7"]);
    assert!(first.lock().unwrap().shut_down && second.lock().unwrap().shut_down);
}

/// A run's plan is checked before it starts (`runtime::refuse_unregistered`), so the loop
/// meets a runtime it does not have only in a child a unit asked for. That child fails with
/// the runtime's name, no worker is started for it, and its caller is told.
#[tokio::test]
async fn a_child_of_a_runtime_the_run_does_not_have_fails_and_its_caller_is_told() {
    let (engine, seen) = fake_loop("fake-unroutable", 2);
    let mut coord = Coordinator::new();
    coord.add_item(
        named("parent"),
        fake(serde_json::json!({"children": ["x"], "child_runtime": "duckdb"})),
        vec![],
    );
    let (finished, result) = run_to_end(engine, &mut coord).await;
    assert_eq!(result, Ok(()));
    assert_eq!(
        finished
            .lock()
            .unwrap()
            .iter()
            .map(|f| f.0.as_str())
            .collect::<Vec<_>>(),
        ["parent"]
    );
    let seen = seen.lock().unwrap();
    let [(_, outcomes)] = seen.resumed.as_slice() else {
        panic!("resumed once");
    };
    let error = outcomes[0].as_ref().unwrap_err();
    assert!(
        error.starts_with("fake:x[") && error.ends_with(
            " is a step of the runtime 'duckdb', which this barca does not have (runtimes: fake)"
        ),
        "{error}"
    );
    assert_eq!(seen.started, 1, "no worker for a step nothing can run");
}
