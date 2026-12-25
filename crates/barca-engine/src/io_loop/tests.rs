//! What the loop leases and when: its capacity, the memory budget, what a host shares, the
//! keys of a call. Against a runtime whose workers join at once and never answer
//! (`fake_runtime::Fake::silent`), so a test ends each step itself; no process is started,
//! but for the one test of how many workers the Python pool is asked for.

use std::sync::{Arc, Mutex};

use super::fake_runtime::{Fake, Seen, test_config};
use super::lifecycle::disconnect_message;
use super::*;

/// The error of a step whose worker is gone says how it ended, when its runtime could tell.
#[test]
fn a_gone_workers_steps_error_says_how_it_ended() {
    assert_eq!(
        disconnect_message(
            "p.py:big",
            Some("exited with SIGKILL (possibly the OOM killer)"),
            false
        ),
        "worker for p.py:big exited with SIGKILL (possibly the OOM killer)"
    );
    assert_eq!(
        disconnect_message("p.py:big", Some("exited with SIGSEGV"), true),
        "worker for p.py:big exited with SIGSEGV while it waited for its parallel() branches"
    );
    assert_eq!(
        disconnect_message("p.py:big", None, false),
        "worker disconnected"
    );
    assert_eq!(
        disconnect_message("p.py:big", None, true),
        "worker disconnected while it waited for its parallel() branches"
    );
}

/// A loop over a silent runtime with `n` workers joined and idle, and what it is asked.
fn loop_of(config: IoConfig, n: usize) -> (EngineLoop, Arc<Mutex<Seen>>) {
    crate::leave_source_tree();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut runtimes = Runtimes::new(config.pool_size);
    runtimes
        .add("python", |events| Ok(Fake::silent(events, seen.clone())))
        .unwrap();
    let mut pool = EngineLoop::start(config, runtimes).unwrap();
    pool.runtimes.get(0).start_workers(n);
    assert!(pool.take_joined(0) || n == 0);
    (pool, seen)
}

/// The key of worker `id` of the one runtime.
fn worker(id: usize) -> WorkerKey {
    WorkerKey {
        runtime: 0,
        id: WorkerId(id),
    }
}

/// Two runs never share a directory, and a run's directory names the process that owns it.
#[test]
fn a_runs_branch_results_are_under_its_own_id_and_pid() {
    let a = branch_results_root("run-a");
    let b = branch_results_root("run-b");
    assert_ne!(a, b);
    assert!(a.ends_with(format!(".barca/branches/run-a-{}", std::process::id())));
}

/// The sweep removes what a killed run left and nothing else: not a live run's results
/// (this process is alive), not a name it did not make.
#[cfg(unix)]
#[test]
fn the_sweep_removes_the_branch_results_of_dead_runs_only() {
    // A pid that existed and is certainly gone: a child that has been reaped.
    let mut child =
        barca_proc::helper_proc::spawn_std(&mut std::process::Command::new("true")).unwrap();
    let dead = child.id();
    child.wait().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let of_dead = dir.path().join(format!("r1-{dead}"));
    let of_live = dir.path().join(format!("r2-{}", std::process::id()));
    let foreign = dir.path().join("notes");
    for d in [&of_dead, &of_live, &foreign] {
        std::fs::create_dir_all(d.join("0")).unwrap();
        std::fs::write(d.join("0").join("5.json"), "1").unwrap();
    }
    sweep_branch_results(dir.path());
    assert!(!of_dead.exists());
    assert!(of_live.join("0").join("5.json").exists());
    assert!(foreign.join("0").join("5.json").exists());
    // A project that never used parallel() has no such directory: nothing to do.
    sweep_branch_results(&dir.path().join("absent"));
}

fn test_spec(name: &str) -> ItemSpec {
    ItemSpec::of(std::sync::Arc::new(NodeSpec {
        invoke: std::sync::Arc::new(barca_model::python_content::branch(&format!("p.py:{name}"))),
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        serializer: None,
        sinks: Vec::new(),
        kind: "asset".to_string(),
        partition_source: false,
        keyed_sources: Vec::new(),
    }))
}

/// #560: ready work with no idle worker starts every worker it can use at once, without
/// waiting on any (one per batch, up to `pool_size`); a one-step run starts one. Asked of
/// the Python pool, whose workers take a while to join.
#[cfg(unix)]
#[tokio::test]
async fn the_workers_a_wave_needs_start_together_and_no_more() {
    crate::leave_source_tree();
    for (ready, pool_size, started) in [(1, 4, 1), (3, 4, 3), (6, 4, 4)] {
        let config = test_config("together", pool_size);
        let python = crate::runtime::python::PythonConfig {
            // A stand-in for the interpreter that never connects. Found on PATH: macOS has
            // no /bin/true, only /usr/bin/true.
            python: PathBuf::from("true"),
            run_id: config.run_id.clone(),
            artifact_root: ".".to_string(),
            storage_options_json: None,
            agent_mode: false,
            upload_snapshot_prefix: None,
            sink_staging: None,
            process_memory_budget: None,
            sink_staging_budget: None,
            sinks: None,
        };
        let mut runtimes = Runtimes::new(pool_size);
        runtimes
            .add("python", |events| {
                crate::runtime::python::PythonPool::start(python, events)
            })
            .unwrap();
        let mut pool = EngineLoop::start(config, runtimes).unwrap();
        let mut coord = Coordinator::new();
        for i in 0..ready {
            let name = format!("n{i}");
            coord.add_item(
                barca_model::StepId {
                    base: std::sync::Arc::from(format!("p.py:{name}")),
                    partition: barca_model::model::PartitionKey::empty(),
                },
                test_spec(&name),
                vec![],
            );
        }
        // Heavy enough that each step is a batch of its own.
        let mut cost = CostModel::new();
        for i in 0..ready {
            cost.observe(&format!("p.py:n{i}"), 5.0, 5.0, None);
        }
        let cancel = CancellationToken::new();
        pool.assign_ready(&mut coord, &cost, &cancel);
        assert_eq!(
            pool.runtimes.starting(),
            started,
            "{ready} ready, pool {pool_size}"
        );
        assert!(pool.workers.is_empty());
        // Nothing is leased before a worker joins.
        assert_eq!(coord.ready_count(), ready);
        // Again, with the same workers still starting: nobody more is started.
        pool.assign_ready(&mut coord, &cost, &cancel);
        assert_eq!(pool.runtimes.starting(), started);
        pool.shutdown().await;
    }
}

/// A host with a shared capacity that admits everything and records what the pool asks of it.
#[derive(Debug)]
struct RecordingHost {
    calls: std::sync::Mutex<Vec<String>>,
    changed: tokio::sync::watch::Sender<u64>,
    /// Set as a draining server's deadline passes: no step starts (#951).
    closed: std::sync::atomic::AtomicBool,
}

impl crate::run_host::RunHost for RecordingHost {
    fn server_owned(&self) -> bool {
        true
    }
    fn starts_steps(&self) -> bool {
        !self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn shared_capacity(&self) -> Option<crate::run_host::SharedBudget> {
        Some(crate::run_host::SharedBudget {
            total: 1,
            source: "test",
            memory: None,
        })
    }
    fn capacity_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.changed.subscribe())
    }
    fn weight_of(&self, weight: u32) -> u32 {
        weight.clamp(1, 1)
    }
    fn capacity_in_use(&self) -> u32 {
        0
    }
    fn try_acquire(
        &self,
        _run_id: &str,
        release: crate::run_host::Load,
        node: &str,
        want: crate::run_host::Load,
    ) -> crate::run_host::Admit {
        let mut calls = self.calls.lock().unwrap();
        calls.push(format!(
            "ask {node} {}, give back {}",
            want.weight, release.weight
        ));
        crate::run_host::Admit::Admitted
    }
    fn withdraw(&self, _run_id: &str) {
        self.calls.lock().unwrap().push("withdraw".into());
    }
    fn release_capacity(&self, _run_id: &str, load: crate::run_host::Load) {
        self.calls
            .lock()
            .unwrap()
            .push(format!("release {}", load.weight));
    }
    fn force_capacity(&self, _run_id: &str, load: crate::run_host::Load) {
        self.calls
            .lock()
            .unwrap()
            .push(format!("force {}", load.weight));
    }
    fn leave_capacity(&self, _run_id: &str) {}
    fn shares_steps(&self) -> bool {
        false
    }
    fn claim_step(
        &self,
        _run_id: &str,
        _key: &crate::run_host::StepKey,
    ) -> crate::run_host::StepClaim {
        crate::run_host::StepClaim::Mine
    }
    fn finish_step(
        &self,
        _run_id: &str,
        _key: &crate::run_host::StepKey,
        _artifact: serde_json::Value,
    ) {
    }
    fn release_step(&self, _run_id: &str, _key: &crate::run_host::StepKey) {}
    fn leave_steps(&self, _run_id: &str) {}
}

/// #1003: when a step ends and the run has another ready, the weight the step held goes back
/// in the same call that asks for the next one, never on its own first: another run woken by
/// a bare release could take the weight before this run asked.
#[cfg(unix)]
#[tokio::test]
async fn a_step_that_ends_gives_its_weight_back_with_the_next_ask() {
    let host = std::sync::Arc::new(RecordingHost {
        calls: Default::default(),
        changed: tokio::sync::watch::channel(0).0,
        closed: Default::default(),
    });
    let mut config = test_config("release-with-ask", 1);
    config.capacity = 1;
    config.host = host.clone();
    let (mut pool, _seen) = loop_of(config, 1);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for name in ["a", "b"] {
        coord.add_item(
            barca_model::StepId {
                base: std::sync::Arc::from(format!("p.py:{name}")),
                partition: barca_model::model::PartitionKey::empty(),
            },
            test_spec(name),
            vec![],
        );
        // Heavy enough that each step is a batch of its own.
        cost.observe(&format!("p.py:{name}"), 5.0, 5.0, None);
    }
    let cancel = CancellationToken::new();

    pool.assign_ready(&mut coord, &cost, &cancel);
    let first = pool.workers[&worker(0)].leases[0];
    assert_eq!(
        *host.calls.lock().unwrap(),
        ["ask p.py:a 1, give back 0"],
        "a is leased, b waits for the run's own capacity"
    );

    // a ends: b is ready, and its ask carries a's weight.
    pool.take_lease(worker(0), "p.py:a", &coord).unwrap();
    coord.record_output(first, crate::coordinator::tests_artifact(""));
    coord.on_item_completed(first);
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(
        host.calls.lock().unwrap()[1..],
        ["ask p.py:b 1, give back 1"]
    );

    // b ends with nothing more ready: its weight goes back on its own.
    let second = pool.workers[&worker(0)].leases[0];
    pool.take_lease(worker(0), "p.py:b", &coord).unwrap();
    coord.record_output(second, crate::coordinator::tests_artifact(""));
    coord.on_item_completed(second);
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(host.calls.lock().unwrap()[2..], ["release 1"]);
    pool.shutdown().await;
}

/// #951: once a draining server's deadline passes, the step running goes on but nothing else
/// starts: the run's next ready step is not leased, and does not ask for the shared capacity.
#[cfg(unix)]
#[tokio::test]
async fn past_the_drain_deadline_the_step_running_ends_and_nothing_starts() {
    let host = std::sync::Arc::new(RecordingHost {
        calls: Default::default(),
        changed: tokio::sync::watch::channel(0).0,
        closed: Default::default(),
    });
    let mut config = test_config("drain-gate", 1);
    config.capacity = 1;
    config.host = host.clone();
    let (mut pool, _seen) = loop_of(config, 1);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for name in ["a", "b"] {
        coord.add_item(
            barca_model::StepId::unpartitioned(format!("p.py:{name}")),
            test_spec(name),
            vec![],
        );
        // Heavy enough that each step is a batch of its own.
        cost.observe(&format!("p.py:{name}"), 5.0, 5.0, None);
    }
    let cancel = CancellationToken::new();

    pool.assign_ready(&mut coord, &cost, &cancel);
    let first = pool.workers[&worker(0)].leases[0];
    assert_eq!(*host.calls.lock().unwrap(), ["ask p.py:a 1, give back 0"]);

    // The deadline passes while a runs; a ends, and b, ready, starts nothing.
    host.closed.store(true, std::sync::atomic::Ordering::SeqCst);
    pool.take_lease(worker(0), "p.py:a", &coord).unwrap();
    coord.record_output(first, crate::coordinator::tests_artifact(""));
    coord.on_item_completed(first);
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert!(
        pool.workers[&worker(0)].leases.is_empty(),
        "b is not leased"
    );
    assert_eq!(coord.ready_count(), 1, "b stays ready");
    assert!(
        !host
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("ask") && c.contains("p.py:b")),
        "b does not ask for the shared capacity: {:?}",
        host.calls.lock().unwrap()
    );
    pool.shutdown().await;
}

/// A batched node's function takes a list of keys, so a key of a call must go to a worker
/// with its call: a plain item at the head of a lease never takes keys of a call into its
/// own lease, which is sent without one (the function would get a single key).
#[cfg(unix)]
#[tokio::test]
async fn a_plain_lease_does_not_take_keys_of_a_call() {
    let (mut pool, seen) = loop_of(test_config("plain-lease-call", 1), 1);
    let mut coord = Coordinator::new();
    // Cheap steps: the head's lease is sized to take several of the ready items.
    let mut cost = CostModel::new();
    for name in ["a", "b[k=0]", "c"] {
        cost.observe(&format!("p.py:{name}"), 0.0001, 0.0001, None);
    }
    coord.assign_calls(vec![(
        "b1".to_string(),
        (0..3).map(|i| format!("p.py:b[k={i}]")).collect(),
    )]);
    let plain = |name: &str| barca_model::StepId::unpartitioned(format!("p.py:{name}"));
    coord.add_item(plain("a"), test_spec("a"), vec![]);
    for i in 0..3 {
        let step_id = barca_model::StepId::new(
            "p.py:b",
            barca_model::model::PartitionKey::from_iter(
                [("k".to_string(), i.to_string())].into_iter(),
            ),
        );
        coord.add_item(step_id, test_spec("b"), vec![]);
    }
    coord.add_item(plain("c"), test_spec("c"), vec![]);
    let cancel = CancellationToken::new();

    pool.assign_ready(&mut coord, &cost, &cancel);
    while pool.workers[&worker(0)].leases.front().is_some() {
        let lease = &pool.workers[&worker(0)].leases;
        let in_call = lease
            .iter()
            .filter(|&&i| coord.call_id(i).is_some())
            .count();
        assert!(
            in_call == 0 || in_call == lease.len(),
            "a lease mixes keys of a call with other steps: {:?}",
            lease
                .iter()
                .map(|&i| coord.item(i).step_id.display())
                .collect::<Vec<_>>()
        );
        let ids: Vec<ItemId> = lease.iter().copied().collect();
        for id in ids {
            let name = coord.item(id).step_id.display();
            pool.take_lease(worker(0), &name, &coord).unwrap();
            coord.record_output(id, crate::coordinator::tests_artifact(""));
            coord.on_item_completed(id);
        }
        // Its batch is over: the worker is idle for the next lease.
        pool.workers.get_mut(&worker(0)).unwrap().batch_open = false;
        pool.assign_ready(&mut coord, &cost, &cancel);
    }
    assert!(coord.is_finished(), "every step was leased");
    let calls: Vec<(Option<String>, usize)> = seen
        .lock()
        .unwrap()
        .batches
        .iter()
        .filter(|(_, call, _)| call.is_some())
        .map(|(_, call, steps)| (call.clone(), steps.len()))
        .collect();
    assert_eq!(calls, [(Some("b1".to_string()), 3)]);
    pool.shutdown().await;
}

// A run's own memory budget (`[execution] memory_budget`, #1152).

/// A loop with `n` idle workers that never answer, under a memory budget of `budget`.
fn pool_with_memory(name: &str, n: usize, budget: u64) -> EngineLoop {
    let mut config = test_config(name, n);
    config.memory_budget = Some(budget);
    loop_of(config, n).0
}

/// A cost model where each of `steps` takes 5 s and has a recorded peak of the bytes given.
fn memory_costs(steps: &[(&str, Option<u64>)]) -> CostModel {
    let mut cost = CostModel::new();
    for (name, bytes) in steps {
        cost.observe(&format!("p.py:{name}"), 5.0, 5.0, *bytes);
    }
    cost
}

fn add_plain(coord: &mut Coordinator, name: &str) -> ItemId {
    coord.add_item(
        barca_model::StepId::unpartitioned(format!("p.py:{name}")),
        test_spec(name),
        vec![],
    )
}

/// The node ids leased to each worker, sorted.
fn leased(pool: &EngineLoop, coord: &Coordinator) -> Vec<String> {
    let mut out: Vec<String> = pool
        .workers
        .values()
        .flat_map(|w| w.leases.iter())
        .map(|&id| coord.item(id).step_id.display())
        .collect();
    out.sort();
    out
}

fn finish(pool: &mut EngineLoop, coord: &mut Coordinator, node: &str) {
    let wid = *pool
        .workers
        .iter()
        .find(|(_, w)| {
            w.leases
                .iter()
                .any(|&id| coord.item(id).step_id.display() == node)
        })
        .expect("leased")
        .0;
    let id = pool.take_lease(wid, node, coord).unwrap();
    coord.record_output(id, crate::coordinator::tests_artifact(""));
    coord.on_item_completed(id);
}

/// Budget 10, two workers, capacity 2: two steps of 6 run one after the other, and the step
/// with no estimate behind them waits its turn (first come, first served) then runs beside one.
#[cfg(unix)]
#[tokio::test]
async fn steps_whose_estimates_do_not_fit_the_budget_together_run_one_after_the_other() {
    let mut pool = pool_with_memory("memory-serial", 2, 10);
    let mut coord = Coordinator::new();
    let cost = memory_costs(&[("a", Some(6)), ("b", Some(6)), ("c", None)]);
    for name in ["a", "b", "c"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:a"], "b waits for memory");
    assert_eq!(pool.memory_against(10), (6, 0));

    finish(&mut pool, &mut coord, "p.py:a");
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(
        leased(&pool, &coord),
        ["p.py:b", "p.py:c"],
        "b takes a's memory; c has no estimate and runs beside it"
    );
    pool.shutdown().await;
}

/// The same steps under a budget of 12: they overlap.
#[cfg(unix)]
#[tokio::test]
async fn steps_whose_estimates_fit_the_budget_together_overlap() {
    let mut pool = pool_with_memory("memory-overlap", 2, 12);
    let mut coord = Coordinator::new();
    let cost = memory_costs(&[("a", Some(6)), ("b", Some(6))]);
    for name in ["a", "b"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:a", "p.py:b"]);
    pool.shutdown().await;
}

/// A step estimated above the whole budget runs once nothing with an estimate runs, and
/// alone among such steps, rather than never.
#[cfg(unix)]
#[tokio::test]
async fn a_step_larger_than_the_budget_runs_alone() {
    let mut pool = pool_with_memory("memory-alone", 2, 10);
    let mut coord = Coordinator::new();
    let cost = memory_costs(&[("a", Some(2)), ("huge", Some(25)), ("c", Some(2))]);
    for name in ["a", "huge", "c"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:a"]);
    finish(&mut pool, &mut coord, "p.py:a");
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:huge"], "c waits behind it");
    assert_eq!(pool.memory_against(10), (10, 0));
    finish(&mut pool, &mut coord, "p.py:huge");
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:c"]);
    pool.shutdown().await;
}

// What a step with no estimate reserves (`[execution] memory_default`, #1152).

/// [`pool_with_memory`], where a step with no estimate reserves `default`.
fn pool_with_default(name: &str, n: usize, budget: u64, default: u64) -> EngineLoop {
    let mut config = test_config(name, n);
    config.memory_budget = Some(budget);
    config.memory_default = default;
    loop_of(config, n).0
}

/// Budget 10, a default of 4, three workers: beside a step measured at 6, one step with no
/// estimate fits (6 + 4) and the next waits, where without the default both run beside it.
#[cfg(unix)]
#[tokio::test]
async fn a_step_with_no_estimate_reserves_the_default() {
    let cost = memory_costs(&[("a", Some(6)), ("n1", None), ("n2", None)]);
    let cancel = CancellationToken::new();

    let mut pool = pool_with_memory("default-off", 3, 10);
    let mut coord = Coordinator::new();
    for name in ["a", "n1", "n2"] {
        add_plain(&mut coord, name);
    }
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(
        leased(&pool, &coord),
        ["p.py:a", "p.py:n1", "p.py:n2"],
        "without a default a step with no estimate reserves nothing"
    );
    assert_eq!(pool.memory_against(10), (6, 0));
    pool.shutdown().await;

    let mut pool = pool_with_default("default-on", 3, 10, 4);
    let mut coord = Coordinator::new();
    for name in ["a", "n1", "n2"] {
        add_plain(&mut coord, name);
    }
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:a", "p.py:n1"], "n2 waits");
    assert_eq!(pool.memory_against(10), (10, 0));
    finish(&mut pool, &mut coord, "p.py:a");
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:n1", "p.py:n2"]);
    assert_eq!(pool.memory_against(10), (8, 0));
    pool.shutdown().await;
}

/// A recorded peak replaces the default, whichever is larger: a step measured at 1 beside
/// two with no estimate (default 4, budget 9) all fit, 1 + 4 + 4.
#[cfg(unix)]
#[tokio::test]
async fn a_measured_step_is_counted_at_its_estimate_not_the_default() {
    let mut pool = pool_with_default("default-measured", 3, 9, 4);
    let mut coord = Coordinator::new();
    let cost = memory_costs(&[("small", Some(1)), ("n1", None), ("n2", None)]);
    for name in ["small", "n1", "n2"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:n1", "p.py:n2", "p.py:small"]);
    assert_eq!(pool.memory_against(9), (9, 0));
    pool.shutdown().await;
}

/// A default above the whole budget counts as the budget: steps with no estimate run one at
/// a time, rather than never.
#[cfg(unix)]
#[tokio::test]
async fn a_default_larger_than_the_budget_runs_unmeasured_steps_alone() {
    let mut pool = pool_with_default("default-alone", 2, 10, 25);
    let mut coord = Coordinator::new();
    let cost = memory_costs(&[("n1", None), ("n2", None)]);
    for name in ["n1", "n2"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:n1"]);
    finish(&mut pool, &mut coord, "p.py:n1");
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:n2"]);
    pool.shutdown().await;
}

/// A sensor that is not counted against the capacity reserves nothing, default or not: it is
/// a poll, not a load.
#[cfg(unix)]
#[tokio::test]
async fn an_uncounted_sensor_reserves_no_default() {
    let mut pool = pool_with_default("default-sensor", 2, 10, 25);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for name in ["s1", "s2"] {
        cost.observe(&format!("p.py:{name}"), 5.0, 5.0, None);
        let mut spec = test_spec(name);
        spec.set_weight(0);
        coord.add_item(
            barca_model::StepId::unpartitioned(format!("p.py:{name}")),
            spec,
            vec![],
        );
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:s1", "p.py:s2"]);
    assert_eq!(pool.memory_against(10), (0, 0));
    pool.shutdown().await;
}

/// The last ready steps of a large phase go one to a worker (#1253). Sized on what is left
/// alone, 19 steps of 50 ms were a trivial workload packed into two pulls: one worker ran ten
/// of them in turn, half a second, while the rest of the pool had nothing to do.
#[cfg(unix)]
#[tokio::test]
async fn the_last_steps_of_a_large_phase_are_not_packed_onto_one_worker() {
    let workers = 4;
    let mut pool = pool_with_memory("lease-tail", workers, u64::MAX);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    let names: Vec<String> = (0..100).map(|i| format!("s{i:03}")).collect();
    for name in &names {
        cost.observe(&format!("p.py:{name}"), 0.05, 0.05, None);
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    let mut largest_at_the_end = 0;
    let mut largest = 0;
    while coord.ready_count() > 0 {
        let ready = coord.ready_count();
        let held: HashMap<WorkerKey, usize> = pool
            .workers
            .iter()
            .map(|(&w, h)| (w, h.leases.len()))
            .collect();
        pool.assign_ready(&mut coord, &cost, &cancel);
        for (wid, handle) in &pool.workers {
            if held[wid] == 0 {
                largest = largest.max(handle.leases.len());
                // Too few are ready to keep four workers fed three pulls each with more
                // than one step (`CHUNKS_PER_WORKER`), and under a second of work is left.
                if ready < 24 {
                    largest_at_the_end = largest_at_the_end.max(handle.leases.len());
                }
            }
        }
        // Every worker finishes the step it is running.
        for node in pool
            .workers
            .values()
            .filter_map(|w| w.leases.front())
            .map(|&id| coord.item(id).step_id.display())
            .collect::<Vec<_>>()
        {
            finish(&mut pool, &mut coord, &node);
        }
        // A worker that has run the last step of its lease says so, and is idle again.
        for handle in pool.workers.values_mut() {
            handle.batch_open &= !handle.leases.is_empty();
        }
    }
    assert!(
        largest > 1,
        "50 ms steps are leased several at a time while many are ready"
    );
    assert_eq!(
        largest_at_the_end, 1,
        "the last steps of 100 are not a trivial workload"
    );
    pool.shutdown().await;
}

/// Sensors that are not counted go a few to a worker whatever they cost last time (#1160).
/// Forty that each took 2 ms are 80 ms of work, a trivial workload that would be packed into
/// two pulls: the first worker would run twenty in turn, however long each takes now.
#[cfg(unix)]
#[tokio::test]
async fn uncounted_sensors_are_leased_a_few_to_a_worker() {
    let workers = 4;
    let mut pool = pool_with_memory("lease-sensors", workers, u64::MAX);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for i in 0..40 {
        let name = format!("s{i:02}");
        cost.observe(&format!("p.py:{name}"), 0.002, 0.002, None);
        let mut spec = test_spec(&name);
        // What `Coordinator::load` gives a sensor that declares no weight above 1.
        spec.set_weight(0);
        coord.add_item(
            barca_model::StepId::unpartitioned(format!("p.py:{name}")),
            spec,
            vec![],
        );
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    let mut held: Vec<usize> = pool.workers.values().map(|w| w.leases.len()).collect();
    held.sort_unstable();
    assert_eq!(held, vec![super::leases::SENSORS_PER_LEASE; workers]);
    assert_eq!(
        coord.ready_count(),
        40 - workers * super::leases::SENSORS_PER_LEASE
    );
    pool.shutdown().await;
}

/// A batched call is one call with one peak: its keys count once, the largest of them, not
/// once per key. Budget 10 with a step of 3 running: a call of three keys estimated at 6
/// each fits (3 + 6), where counting each key would not.
#[cfg(unix)]
#[tokio::test]
async fn a_batched_call_counts_its_peak_once() {
    let mut pool = pool_with_memory("memory-call", 2, 10);
    let mut coord = Coordinator::new();
    let mut cost = memory_costs(&[("a", Some(3))]);
    for i in 0..3 {
        cost.observe(&format!("p.py:b[k={i}]"), 5.0, 5.0, Some(6));
    }
    add_plain(&mut coord, "a");
    coord.assign_calls(vec![(
        "b1".to_string(),
        (0..3).map(|i| format!("p.py:b[k={i}]")).collect(),
    )]);
    for i in 0..3 {
        let step_id = barca_model::StepId::new(
            "p.py:b",
            barca_model::model::PartitionKey::from_iter(
                [("k".to_string(), i.to_string())].into_iter(),
            ),
        );
        coord.add_item(step_id, test_spec("b"), vec![]);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(
        leased(&pool, &coord),
        ["p.py:a", "p.py:b[k=0]", "p.py:b[k=1]", "p.py:b[k=2]"]
    );
    assert_eq!(pool.memory_against(10), (9, 0));
    pool.shutdown().await;
}

/// A light step with a larger estimate is not leased behind a head whose estimate was the one
/// admitted: the worker would hold more than was counted.
#[cfg(unix)]
#[tokio::test]
async fn a_lease_takes_nothing_estimated_above_its_head() {
    let mut pool = pool_with_memory("memory-lease", 1, 100);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for (name, bytes) in [("a", 2), ("b", 1), ("c", 50)] {
        cost.observe(&format!("p.py:{name}"), 0.0001, 0.0001, Some(bytes));
    }
    for name in ["a", "b", "c"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel);
    assert_eq!(leased(&pool, &coord), ["p.py:a", "p.py:b"]);
    pool.shutdown().await;
}

#[test]
fn memory_fits_counts_parked_memory_and_never_waits_on_it_alone() {
    use crate::coordinator::memory_fits;
    // No estimate: always.
    assert!(memory_fits(10, 0, 0, 10));
    // Fits what is left, or does not.
    assert!(memory_fits(4, 0, 6, 10));
    assert!(!memory_fits(5, 0, 6, 10));
    // Larger than the budget: only with nothing running.
    assert!(!memory_fits(1, 0, 25, 10));
    assert!(memory_fits(0, 0, 25, 10));
    // Parked memory counts while something runs...
    assert!(!memory_fits(2, 6, 4, 10));
    // ...and holds nothing back alone.
    assert!(memory_fits(0, 6, 8, 10));
}

/// Steps that nothing going on can make ready end the wait with an error (#1342): two keys of
/// a count call whose third member never arrives are in no call, so none is ready or leased,
/// and no event would come. Before, `run_until_closed` waited here until the run was
/// cancelled.
#[tokio::test]
async fn a_wait_that_no_event_can_end_is_an_error() {
    let (mut pool, _seen) = loop_of(test_config("stalled-wait", 1), 1);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    coord.require_calls(["p.py:b".to_string()].into(), 100);
    let group = coord.begin_deferred_calls(3, 1, 3);
    coord.append_deferred_members(group, (0..2).map(|i| format!("p.py:b[k={i}]")).collect());
    for i in 0..2 {
        let step_id = barca_model::StepId::new(
            "p.py:b",
            barca_model::model::PartitionKey::from_iter(
                [("k".to_string(), i.to_string())].into_iter(),
            ),
        );
        coord.add_item(step_id, test_spec("b"), vec![]);
    }
    let cancel = CancellationToken::new();
    let waited = tokio::time::timeout(
        Duration::from_secs(60),
        pool.run_until_closed(&mut coord, &mut cost, None, None, &cancel),
    )
    .await
    .expect("the wait ends by itself");
    let error = waited.expect_err("a wait that cannot end is an error");
    assert!(
        error.starts_with("internal error: 2 steps wait for inputs"),
        "{error}"
    );
    assert!(pool.workers[&worker(0)].leases.is_empty());
    pool.shutdown().await;
}

/// The same check leaves a wait alone while something can still end it: a leased step.
#[tokio::test]
async fn a_wait_for_a_leased_step_is_not_an_error() {
    let (mut pool, _seen) = loop_of(test_config("leased-wait", 1), 1);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    add_plain(&mut coord, "a");
    let cancel = CancellationToken::new();
    let waited = tokio::time::timeout(
        Duration::from_millis(300),
        pool.run_until_closed(&mut coord, &mut cost, None, None, &cancel),
    )
    .await;
    assert!(waited.is_err(), "the loop still waits for its worker");
    assert_eq!(leased(&pool, &coord), ["p.py:a"]);
    pool.shutdown().await;
}

/// A host whose runs share steps: every step is the run's own, `wanted` are the display ids
/// another run waits for, and what the pool tells it about its claims is kept.
#[derive(Debug, Default)]
struct WaitedHost {
    wanted: Mutex<std::collections::HashSet<String>>,
    /// How many more times a step of `wanted` is said to be waited for: the run waiting for
    /// it leaves after that many answers.
    answers: Mutex<usize>,
    told: Mutex<Vec<String>>,
}

impl WaitedHost {
    fn waiting_for(steps: &[&str], answers: usize) -> Arc<Self> {
        Arc::new(Self {
            wanted: Mutex::new(steps.iter().map(|s| s.to_string()).collect()),
            answers: Mutex::new(answers),
            told: Default::default(),
        })
    }
    fn told(&self) -> Vec<String> {
        self.told.lock().unwrap().clone()
    }
}

impl crate::run_host::RunHost for WaitedHost {
    fn server_owned(&self) -> bool {
        true
    }
    fn shared_capacity(&self) -> Option<crate::run_host::SharedBudget> {
        None
    }
    fn capacity_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
    fn weight_of(&self, weight: u32) -> u32 {
        weight
    }
    fn capacity_in_use(&self) -> u32 {
        0
    }
    fn try_acquire(
        &self,
        _run_id: &str,
        _release: crate::run_host::Load,
        _node: &str,
        _want: crate::run_host::Load,
    ) -> crate::run_host::Admit {
        crate::run_host::Admit::Admitted
    }
    fn withdraw(&self, _run_id: &str) {}
    fn release_capacity(&self, _run_id: &str, _load: crate::run_host::Load) {}
    fn force_capacity(&self, _run_id: &str, _load: crate::run_host::Load) {}
    fn leave_capacity(&self, _run_id: &str) {}
    fn shares_steps(&self) -> bool {
        true
    }
    fn claim_step(
        &self,
        _run_id: &str,
        _key: &crate::run_host::StepKey,
    ) -> crate::run_host::StepClaim {
        crate::run_host::StepClaim::Mine
    }
    fn finish_step(
        &self,
        _run_id: &str,
        key: &crate::run_host::StepKey,
        _artifact: serde_json::Value,
    ) {
        self.told.lock().unwrap().push(format!("finish {}", key.0));
    }
    fn release_step(&self, _run_id: &str, key: &crate::run_host::StepKey) {
        self.told.lock().unwrap().push(format!("release {}", key.0));
    }
    fn step_wanted(&self, _run_id: &str, key: &crate::run_host::StepKey) -> bool {
        if !self.wanted.lock().unwrap().contains(&key.0) {
            return false;
        }
        let mut left = self.answers.lock().unwrap();
        if *left == 0 {
            return false;
        }
        *left = left.saturating_sub(1);
        true
    }
    fn leave_steps(&self, _run_id: &str) {
        self.told.lock().unwrap().push("leave".into());
    }
}

/// A cancelled run of `host` with two workers, one on `p.py:a` and one on `p.py:b`, both
/// asset steps with a run hash; the events of its runtime; and what the runtime was asked.
fn cancelled_with_two_steps(
    name: &str,
    host: Arc<WaitedHost>,
) -> (
    EngineLoop,
    Coordinator,
    CostModel,
    crate::runtime::Events,
    Arc<Mutex<Seen>>,
) {
    crate::leave_source_tree();
    let mut config = test_config(name, 2);
    config.host = host;
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut events = None;
    let mut runtimes = Runtimes::new(config.pool_size);
    runtimes
        .add("python", |to| {
            events = Some(to.clone());
            Ok(Fake::silent(to, seen.clone()))
        })
        .unwrap();
    let mut pool = EngineLoop::start(config, runtimes).unwrap();
    pool.runtimes.get(0).start_workers(2);
    assert!(pool.take_joined(0));
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for step in ["a", "b"] {
        let mut spec = test_spec(step);
        spec.run_hash = Some(format!("hash-{step}"));
        coord.add_item(
            barca_model::StepId::unpartitioned(format!("p.py:{step}")),
            spec,
            vec![],
        );
        // Heavy enough that each step is a batch of its own, on a worker of its own.
        cost.observe(&format!("p.py:{step}"), 5.0, 5.0, None);
    }
    pool.assign_ready(&mut coord, &cost, &CancellationToken::new());
    assert_eq!(leased(&pool, &coord), ["p.py:a", "p.py:b"]);
    (pool, coord, cost, events.expect("registered"), seen)
}

/// The worker that has `node` leased.
fn worker_of(pool: &EngineLoop, coord: &Coordinator, node: &str) -> WorkerId {
    pool.workers
        .iter()
        .find(|(_, w)| {
            w.leases
                .iter()
                .any(|&id| coord.item(id).step_id.display() == node)
        })
        .expect("leased")
        .0
        .id
}

/// #654: a cancelled run stops the workers on steps nobody else waits for at once, keeps the
/// one on a step another run waits for until it ends, and gives that step's result to its
/// claim. The stopped step's claim is not released while its worker is not gone (here it
/// never is, before the pool is shut down), so a run that comes for the step never starts it
/// beside this run's attempt.
#[cfg(unix)]
#[tokio::test]
async fn a_cancelled_run_finishes_the_step_another_run_waits_for_and_stops_the_rest() {
    let host = WaitedHost::waiting_for(&["p.py:a"], usize::MAX);
    let (mut pool, mut coord, mut cost, events, seen) =
        cancelled_with_two_steps("wanted-finish", host.clone());
    let (on_a, on_b) = (
        worker_of(&pool, &coord, "p.py:a"),
        worker_of(&pool, &coord, "p.py:b"),
    );
    // The step ends on its worker: queued before the run looks, so nothing here is timed.
    assert!(
        events
            .send(Event::Completed {
                worker: on_a,
                step: "p.py:a".into(),
                artifact: crate::coordinator::tests_artifact("/fake/a"),
            })
            .await
    );
    let finished = Mutex::new(Vec::new());
    pool.run_wanted(
        &mut coord,
        &mut cost,
        Some(Box::new(|node, _, _| {
            finished.lock().unwrap().push(node.to_string());
        })),
        None,
    )
    .await;
    assert_eq!(*finished.lock().unwrap(), ["p.py:a"]);
    assert_eq!(
        seen.lock().unwrap().retired,
        [on_b, on_a],
        "b's worker is stopped first, a's once its step is over"
    );
    assert_eq!(
        host.told(),
        ["finish p.py:a"],
        "b's claim is still held: its worker is not gone"
    );
    assert!(pool.workers.is_empty());
    pool.shutdown().await;
    assert_eq!(host.told(), ["finish p.py:a", "leave"]);
}

/// #654: the claim on a step a cancelled run stopped is released when the step's worker is
/// gone, while the run still keeps another step going for a run that waits for it: a third
/// run that wants the stopped step executes it then, and does not wait for the kept step to
/// end. Not before the worker is gone, or that run's attempt would run beside this one's.
/// Nothing here is timed: the worker is gone when the test says so.
#[cfg(unix)]
#[tokio::test]
async fn a_stopped_steps_claim_is_released_when_its_worker_is_gone_while_another_is_kept() {
    let host = WaitedHost::waiting_for(&["p.py:a"], usize::MAX);
    let (mut pool, mut coord, mut cost, events, seen) =
        cancelled_with_two_steps("wanted-release", host.clone());
    let (on_a, on_b) = (
        worker_of(&pool, &coord, "p.py:a"),
        worker_of(&pool, &coord, "p.py:b"),
    );
    {
        let run = pool.run_wanted(&mut coord, &mut cost, None, None);
        tokio::pin!(run);
        // Whether the cancelled run is still going, after everything else had its turn.
        macro_rules! still_going {
            () => {{
                for _ in 0..64 {
                    tokio::task::yield_now().await;
                }
                futures_poll_once(run.as_mut()).await.is_none()
            }};
        }
        assert!(still_going!(), "a is kept");
        // b's worker was asked to stop, and is not gone: its claim is held.
        let (worker, gone) = seen.lock().unwrap().stopping.pop().expect("b is stopped");
        assert_eq!(worker, on_b);
        assert!(seen.lock().unwrap().stopping.is_empty(), "a's is not");
        assert!(still_going!());
        assert!(host.told().is_empty(), "held while its worker is stopped");
        // The worker is gone: the claim goes, and the kept step is still running.
        gone.send(()).unwrap();
        assert!(still_going!(), "a is still kept");
        assert_eq!(host.told(), ["release p.py:b"]);
        // The kept step ends: the cancelled run is over.
        assert!(
            events
                .send(Event::Completed {
                    worker: on_a,
                    step: "p.py:a".into(),
                    artifact: crate::coordinator::tests_artifact("/fake/a"),
                })
                .await
        );
        run.await;
    }
    assert_eq!(host.told(), ["release p.py:b", "finish p.py:a"]);
    assert_eq!(seen.lock().unwrap().retired, [on_b, on_a]);
    pool.shutdown().await;
    assert_eq!(host.told(), ["release p.py:b", "finish p.py:a", "leave"]);
}

/// Poll `future` once: its output when it is over, `None` when it is not.
async fn futures_poll_once<F: Future + Unpin>(mut future: F) -> Option<F::Output> {
    std::future::poll_fn(|cx| match std::pin::Pin::new(&mut future).poll(cx) {
        std::task::Poll::Ready(out) => std::task::Poll::Ready(Some(out)),
        std::task::Poll::Pending => std::task::Poll::Ready(None),
    })
    .await
}

/// #654: the run that waited for the step stops waiting (it was cancelled too, or ended):
/// the cancelled owner stops the step and returns. Nothing ends the step here, so the run
/// returning at all is the owner-death path of the wait.
#[cfg(unix)]
#[tokio::test]
async fn a_cancelled_run_stops_a_kept_step_once_nobody_waits_for_it() {
    // Waited for when the run first looks, and twice more.
    let host = WaitedHost::waiting_for(&["p.py:a"], 3);
    let (mut pool, mut coord, mut cost, _events, seen) =
        cancelled_with_two_steps("wanted-leaves", host.clone());
    let (on_a, on_b) = (
        worker_of(&pool, &coord, "p.py:a"),
        worker_of(&pool, &coord, "p.py:b"),
    );
    pool.run_wanted(&mut coord, &mut cost, None, None).await;
    assert_eq!(seen.lock().unwrap().retired, [on_b, on_a]);
    assert!(host.told().is_empty(), "nothing finished, nothing released");
    pool.shutdown().await;
    assert_eq!(host.told(), ["leave"]);
}

/// #654: a kept step that fails is released to the run waiting for it, and the cancelled
/// run, which retries nothing, returns.
#[cfg(unix)]
#[tokio::test]
async fn a_kept_step_that_fails_is_released_to_the_run_waiting_for_it() {
    let host = WaitedHost::waiting_for(&["p.py:a"], usize::MAX);
    let (mut pool, mut coord, mut cost, events, _seen) =
        cancelled_with_two_steps("wanted-fails", host.clone());
    let on_a = worker_of(&pool, &coord, "p.py:a");
    assert!(
        events
            .send(Event::Failed {
                worker: on_a,
                step: "p.py:a".into(),
                failure: Box::new(crate::runtime::Failure {
                    error: "FakeError: no".into(),
                    log: None,
                    elapsed: 0.0,
                    import_seconds: None,
                    phase: None,
                    worker: crate::runtime::WorkerAfter::Sound,
                }),
            })
            .await
    );
    pool.run_wanted(&mut coord, &mut cost, None, None).await;
    assert_eq!(host.told(), ["release p.py:a"]);
    assert!(pool.workers.is_empty(), "nothing is tried again");
    pool.shutdown().await;
}

/// A cancelled run with nobody waiting, and a run on its own, return at once: the first
/// stops its workers, the second is left as it is for the shutdown that follows.
#[cfg(unix)]
#[tokio::test]
async fn a_cancelled_run_nobody_waits_for_returns_at_once() {
    let host = WaitedHost::waiting_for(&[], usize::MAX);
    let (mut pool, mut coord, mut cost, _events, seen) =
        cancelled_with_two_steps("wanted-nobody", host.clone());
    pool.run_wanted(&mut coord, &mut cost, None, None).await;
    assert_eq!(seen.lock().unwrap().retired.len(), 2);
    assert!(host.told().is_empty());
    pool.shutdown().await;

    let (mut pool, seen) = loop_of(test_config("wanted-local", 1), 1);
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    add_plain(&mut coord, "a");
    pool.assign_ready(&mut coord, &cost, &CancellationToken::new());
    pool.run_wanted(&mut coord, &mut cost, None, None).await;
    assert_eq!(leased(&pool, &coord), ["p.py:a"]);
    assert!(seen.lock().unwrap().retired.is_empty());
    pool.shutdown().await;
}

/// A host whose runs share steps and a capacity that admits nothing: another run holds the
/// steps of `elsewhere` (display ids), and the host keeps what the pool asks of it.
#[derive(Debug)]
struct BusyHost {
    elsewhere: std::collections::HashSet<String>,
    changed: tokio::sync::watch::Sender<u64>,
    asked: Mutex<Vec<String>>,
}

impl crate::run_host::RunHost for BusyHost {
    fn server_owned(&self) -> bool {
        true
    }
    fn shared_capacity(&self) -> Option<crate::run_host::SharedBudget> {
        Some(crate::run_host::SharedBudget {
            total: 1,
            source: "test",
            memory: None,
        })
    }
    fn capacity_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.changed.subscribe())
    }
    fn weight_of(&self, weight: u32) -> u32 {
        weight
    }
    fn capacity_in_use(&self) -> u32 {
        1
    }
    fn try_acquire(
        &self,
        _run_id: &str,
        _release: crate::run_host::Load,
        node: &str,
        _want: crate::run_host::Load,
    ) -> crate::run_host::Admit {
        self.asked.lock().unwrap().push(format!("capacity {node}"));
        crate::run_host::Admit::Refused { ask_again: None }
    }
    fn withdraw(&self, _run_id: &str) {}
    fn release_capacity(&self, _run_id: &str, _load: crate::run_host::Load) {}
    fn force_capacity(&self, _run_id: &str, _load: crate::run_host::Load) {}
    fn leave_capacity(&self, _run_id: &str) {}
    fn shares_steps(&self) -> bool {
        true
    }
    fn claim_step(
        &self,
        _run_id: &str,
        key: &crate::run_host::StepKey,
    ) -> crate::run_host::StepClaim {
        self.asked.lock().unwrap().push(format!("claim {}", key.0));
        crate::run_host::StepClaim::Mine
    }
    fn step_elsewhere(
        &self,
        _run_id: &str,
        key: &crate::run_host::StepKey,
    ) -> Option<(String, crate::run_host::Settled)> {
        self.elsewhere
            .contains(&key.0)
            .then(|| ("other".to_string(), Box::pin(std::future::pending()) as _))
    }
    fn finish_step(
        &self,
        _run_id: &str,
        _key: &crate::run_host::StepKey,
        _artifact: serde_json::Value,
    ) {
    }
    fn release_step(&self, _run_id: &str, _key: &crate::run_host::StepKey) {}
    fn leave_steps(&self, _run_id: &str) {}
}

/// #654: a step another run of the server is executing waits for that run as soon as it is at
/// the head of this run's queue. It does not first wait for the shared capacity, which here
/// admits nothing, nor for a worker, of which this run has none: a run that could not start
/// the step would otherwise not be among its waiters, and the run executing it, cancelled,
/// would stop it. The step behind it is the head then, and asks for the capacity.
#[cfg(unix)]
#[tokio::test]
async fn a_step_another_run_executes_is_waited_for_before_it_has_capacity_or_a_worker() {
    let host = Arc::new(BusyHost {
        elsewhere: ["p.py:a".to_string()].into(),
        changed: tokio::sync::watch::channel(0).0,
        asked: Default::default(),
    });
    let mut config = test_config("await-head", 1);
    config.host = host.clone();
    let (mut pool, seen) = loop_of(config, 0);
    let mut coord = Coordinator::new();
    let cost = CostModel::new();
    let mut ids = Vec::new();
    for step in ["a", "b"] {
        let mut spec = test_spec(step);
        spec.run_hash = Some(format!("hash-{step}"));
        ids.push(coord.add_item(
            barca_model::StepId::unpartitioned(format!("p.py:{step}")),
            spec,
            vec![],
        ));
    }

    pool.assign_ready(&mut coord, &cost, &CancellationToken::new());
    let steps = pool.steps.as_ref().expect("the host shares steps");
    assert_eq!(
        steps.awaiting.keys().copied().collect::<Vec<_>>(),
        [ids[0]],
        "a waits for the run executing it"
    );
    assert_eq!(
        *host.asked.lock().unwrap(),
        ["capacity p.py:b"],
        "a asked for no capacity and was not claimed; b, this run's own, is in the line"
    );
    assert_eq!(coord.ready_count(), 1, "b is still ready");
    assert_eq!(seen.lock().unwrap().started, 0, "no worker started for a");

    // The other run finished it: a cache hit here, which took no capacity either.
    let artifact = serde_json::to_value(crate::coordinator::tests_artifact("")).unwrap();
    assert!(pool.settle(&mut coord, ids[0], Some(artifact), &mut None));
    assert_eq!(pool.take_from_other_runs(), ["p.py:a"]);
    assert_eq!(*host.asked.lock().unwrap(), ["capacity p.py:b"]);
    pool.shutdown().await;
}
