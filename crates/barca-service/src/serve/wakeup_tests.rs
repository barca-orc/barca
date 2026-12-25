//! #1152 item 1: under `requested_first` the order of the line changes when a scheduled step has
//! waited `scheduled_max_wait_seconds`, and nothing else happens at that moment. The run whose
//! step is now at the front has to take the capacity that is free without waiting for another
//! run to release, withdraw or leave.
//!
//! These run the engine's own worker loop (`EngineLoop::run_phase`) against one
//! [`SharedCapacity`], on tokio's paused clock, and look only at who holds the capacity: they
//! say nothing of how a waiting run comes to ask again.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use barca_engine::coordinator::Coordinator;
use barca_engine::cost::CostModel;
use barca_engine::io_loop::{EngineLoop, IoConfig};

use super::ServeHost;
use super::capacity::Origin::{Requested, Scheduled};
use super::capacity::{Admission, Origin, SharedCapacity};
use super::claims::SharedSteps;
use crate::CancellationToken;

const MAX_WAIT: Duration = Duration::from_secs(120);

fn requested_first(total: usize) -> Arc<SharedCapacity> {
    Arc::new(SharedCapacity::with_admission(
        total,
        "[server] capacity",
        Admission::RequestedFirst { max_wait: MAX_WAIT },
    ))
}

/// A stand-in for the interpreter: a process that stays up and never connects, so a run that
/// was admitted keeps what it holds while its worker "starts". Written by a child process, so
/// no thread of this one can hold it open for writing while it is executed.
fn idle_python(dir: &Path) -> PathBuf {
    let path = dir.join("python");
    let mut make = std::process::Command::new("sh");
    make.arg("-c")
        .arg(r#"printf '#!/bin/sh\nexec sleep 600\n' > "$0" && chmod +x "$0""#)
        .arg(&path);
    let made = barca_proc::helper_proc::output_std(&mut make).unwrap();
    assert!(made.status.success());
    path
}

/// One run of the server: a one-step plan driven by the engine's worker loop.
struct Run {
    id: String,
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<Result<(), String>>,
}

impl Run {
    /// Start a run whose only step weighs `weight`, hosted as `barca serve` hosts a run of
    /// `origin`.
    fn start(
        capacity: &Arc<SharedCapacity>,
        name: &str,
        origin: Origin,
        weight: u32,
        python: &Path,
    ) -> Run {
        Self::start_with_memory(capacity, name, origin, weight, None, python)
    }

    /// [`Self::start`], with `memory` bytes as the step's recorded memory estimate (#1152).
    fn start_with_memory(
        capacity: &Arc<SharedCapacity>,
        name: &str,
        origin: Origin,
        weight: u32,
        memory: Option<u64>,
        python: &Path,
    ) -> Run {
        Self::start_with(capacity, name, origin, weight, memory, 0, python)
    }

    /// [`Self::start_with_memory`], in a run where a step with no estimate reserves
    /// `memory_default` bytes (`[execution] memory_default`, #1152).
    fn start_with(
        capacity: &Arc<SharedCapacity>,
        name: &str,
        origin: Origin,
        weight: u32,
        memory: Option<u64>,
        memory_default: u64,
        python: &Path,
    ) -> Run {
        let source = format!(
            "from barca import asset\n\n@asset(weight={weight})\ndef step():\n    return 1\n"
        );
        let dag = barca_python::link::build(&crate::parse::extract_nodes(&source, "p.py").unwrap())
            .unwrap();
        let plan = crate::planner::plan_from_dag(
            &dag,
            &crate::planner::ResourceConfig {
                pool_size: 1,
                concurrency_groups: Default::default(),
            },
        );
        let mut coord = Coordinator::new();
        assert_eq!(coord.load_phase(&plan.phases[0], &HashMap::new()), 1);

        // Unique in this process: the run's socket is named after it.
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let id = format!("{name}-{}-{n}", std::process::id());
        let python_config = barca_engine::runtime::python::PythonConfig {
            python: python.to_path_buf(),
            run_id: id.clone(),
            artifact_root: ".".to_string(),
            storage_options_json: None,
            agent_mode: false,
            upload_snapshot_prefix: None,
            sink_staging: None,
            process_memory_budget: None,
            sink_staging_budget: None,
            sinks: None,
        };
        let config = IoConfig {
            pool_size: 1,
            sensor_pool: 1,
            capacity: capacity.total() as usize,
            memory_budget: None,
            memory_default,
            host: Arc::new(ServeHost::new(
                Some(capacity.clone()),
                Arc::new(SharedSteps::new()),
                origin,
            )),
            run_id: id.clone(),
            datadog: None,
        };
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let task = tokio::spawn(async move {
            let mut runtimes = barca_engine::runtime::Runtimes::new(1);
            runtimes.add("python", |events| {
                barca_engine::runtime::python::PythonPool::start(python_config, events)
            })?;
            let mut pool = EngineLoop::start(config, runtimes)?;
            let mut cost = CostModel::new();
            if let Some(bytes) = memory {
                cost.seed([(
                    "p.py:step".to_string(),
                    barca_model::node_estimate::NodeEstimate {
                        estimate_seconds: 1.0,
                        samples: 1,
                        memory_bytes: bytes,
                        memory_samples: 1,
                        ..Default::default()
                    },
                )]);
            }
            let ended = pool
                .run_phase(&mut coord, &mut cost, None, None, &stop)
                .await;
            pool.shutdown().await;
            ended
        });
        Run { id, cancel, task }
    }

    async fn stop(self) {
        self.cancel.cancel();
        let ended = self.task.await.unwrap();
        assert_eq!(ended, Err("run cancelled".to_string()));
    }
}

/// Let the runs' loops act on what has happened so far. The clock does not move.
async fn settle() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

fn held(capacity: &SharedCapacity, run_id: &str) -> u32 {
    capacity
        .snapshot()
        .runs
        .iter()
        .find(|r| r.run_id == run_id)
        .map_or(0, |r| r.weight)
}

fn waiting(capacity: &SharedCapacity) -> Vec<String> {
    capacity
        .snapshot()
        .waiting
        .into_iter()
        .map(|w| w.run_id)
        .collect()
}

/// Whether `run_id` comes to hold `weight` within `within` (of the paused clock). Nothing here
/// touches the capacity: the run gets it by itself or not at all.
async fn holds_within(
    capacity: &SharedCapacity,
    run_id: &str,
    weight: u32,
    within: Duration,
) -> bool {
    let step = Duration::from_millis(100);
    let mut waited = Duration::ZERO;
    loop {
        if held(capacity, run_id) == weight {
            return true;
        }
        if waited >= within {
            return false;
        }
        tokio::time::sleep(step).await;
        waited += step;
    }
}

/// The sequence of #1152, at a capacity of `total`. Run A holds all of it; scheduled run S (the
/// engine's loop) and requested run R wait. R is played on the ledger, because the sequence
/// needs it to ask late: a run whose loop is busy with something else.
async fn the_issues_sequence(total: usize, s_weight: u32, r_weight: u32) {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = requested_first(total);
    let all = total as u32;

    // 1. A holds the capacity. R and S wait.
    assert!(capacity.try_acquire_as("A", "a", all, Requested));
    assert!(!capacity.try_acquire_as("R", "r", r_weight, Requested));
    let s = Run::start(&capacity, "S", Scheduled, s_weight, &python);
    settle().await;
    assert_eq!(waiting(&capacity), ["R", s.id.as_str()]);

    // 2. A releases it, just before S reaches the limit.
    tokio::time::advance(MAX_WAIT - Duration::from_millis(1)).await;
    capacity.release("A", all);
    // 3. S asks first. R is still at the front, so S is refused.
    settle().await;
    assert_eq!(capacity.snapshot().in_use, 0);
    assert_eq!(waiting(&capacity), ["R", s.id.as_str()]);

    // 4. S reaches the limit and moves to the front.
    tokio::time::advance(Duration::from_millis(1)).await;
    // 5. R asks now and is refused: S is ahead of it (or has the capacity already).
    assert!(!capacity.try_acquire_as("R", "r", r_weight, Requested));

    // Nobody releases, withdraws or leaves from here on. The capacity is free and S is at the
    // front: S takes it.
    assert!(
        holds_within(&capacity, &s.id, s_weight, Duration::from_secs(600)).await,
        "the capacity is free and S is at the front, but S still waits ten minutes on: {:?}",
        capacity.snapshot()
    );
    assert_eq!(waiting(&capacity), ["R"]);
    s.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_step_that_reaches_the_limit_takes_the_free_capacity_at_capacity_one() {
    the_issues_sequence(1, 1, 1).await;
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_step_that_reaches_the_limit_takes_the_free_capacity_with_weights() {
    // Capacity 4: S's step weighs 2, R's 3.
    the_issues_sequence(4, 2, 3).await;
}

/// Capacity 4, with both waiting runs on the engine's loop and no event at all. A holds 2 for
/// the whole test. R's step weighs 3: it is at the front and does not fit. S's weighs 2: it
/// fits, and waits behind R. When S's step has waited the limit it goes ahead of R and takes
/// the 2 that are free; before that it must not.
#[tokio::test(start_paused = true)]
async fn a_scheduled_step_takes_what_fits_when_it_reaches_the_limit_with_no_other_event() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = requested_first(4);

    assert!(capacity.try_acquire_as("A", "a", 2, Requested));
    let r = Run::start(&capacity, "R", Requested, 3, &python);
    settle().await;
    let s = Run::start(&capacity, "S", Scheduled, 2, &python);
    settle().await;
    let started = tokio::time::Instant::now();
    assert_eq!(waiting(&capacity), [r.id.as_str(), s.id.as_str()]);
    assert_eq!(capacity.snapshot().in_use, 2);

    // Short of the limit, R keeps the front: the 2 that are free stay reserved for it.
    tokio::time::advance(MAX_WAIT - Duration::from_secs(1)).await;
    settle().await;
    assert_eq!(held(&capacity, &s.id), 0);

    assert!(
        holds_within(&capacity, &s.id, 2, Duration::from_secs(600)).await,
        "2 of 4 are free and S's step has waited the limit, but S still waits: {:?}",
        capacity.snapshot()
    );
    // At the limit, not some time after it.
    assert!(
        started.elapsed() <= MAX_WAIT + Duration::from_secs(1),
        "S waited {:?}",
        started.elapsed()
    );
    assert_eq!(capacity.snapshot().in_use, 4);
    assert_eq!(waiting(&capacity), [r.id.as_str()]);
    s.stop().await;
    r.stop().await;
}

/// The run at the front is cancelled while it waits for weight that is not free. Capacity 4: A
/// holds 2, R's step weighs 3 and is at the front, S's weighs 2 and fits behind it. R takes its
/// place with it as it ends, and S takes the 2 that are free, with no step ending anywhere.
#[tokio::test(start_paused = true)]
async fn a_run_cancelled_at_the_front_lets_the_run_behind_it_in() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = requested_first(4);

    assert!(capacity.try_acquire_as("A", "a", 2, Requested));
    let r = Run::start(&capacity, "R", Requested, 3, &python);
    settle().await;
    let s = Run::start(&capacity, "S", Requested, 2, &python);
    settle().await;
    assert_eq!(waiting(&capacity), [r.id.as_str(), s.id.as_str()]);

    r.stop().await;
    assert!(
        holds_within(&capacity, &s.id, 2, Duration::from_secs(1)).await,
        "the run ahead of S is gone and 2 of 4 are free, but S still waits: {:?}",
        capacity.snapshot()
    );
    assert!(waiting(&capacity).is_empty());
    s.stop().await;
}

/// `first_come` has no order that depends on time: the same wait changes nothing.
#[tokio::test(start_paused = true)]
async fn under_first_come_a_scheduled_step_stays_behind_however_long_it_waits() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = Arc::new(SharedCapacity::with_admission(
        4,
        "[server] capacity",
        Admission::FirstCome,
    ));
    assert!(capacity.try_acquire_as("A", "a", 2, Requested));
    let r = Run::start(&capacity, "R", Requested, 3, &python);
    settle().await;
    let s = Run::start(&capacity, "S", Scheduled, 2, &python);
    settle().await;
    assert!(!holds_within(&capacity, &s.id, 2, Duration::from_secs(600)).await);
    assert_eq!(waiting(&capacity), [r.id.as_str(), s.id.as_str()]);
    s.stop().await;
    r.stop().await;
}

/// #1152 after #1105: with a share for scheduled runs, the order also changes when scheduled
/// work falls behind its share, which happens with time alone. Capacity 2. A request holds 1
/// for the whole test and a request of weight 2 waits at the front. A scheduled step of weight
/// 1 joins when no time has been used, so it is not owed yet and is refused; a moment later it
/// is owed and at the front, and takes the unit that is free without any other event.
#[tokio::test(start_paused = true)]
async fn a_scheduled_step_behind_its_share_takes_what_fits_with_no_other_event() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = Arc::new(
        SharedCapacity::with_admission(
            2,
            "[server] capacity",
            Admission::RequestedFirst { max_wait: MAX_WAIT },
        )
        .with_scheduled_share(250),
    );

    assert!(capacity.try_acquire_as("A", "a", 1, Requested));
    let r = Run::start(&capacity, "R", Requested, 2, &python);
    settle().await;
    let s = Run::start(&capacity, "S", Scheduled, 1, &python);
    settle().await;
    let started = tokio::time::Instant::now();

    assert!(
        holds_within(&capacity, &s.id, 1, Duration::from_secs(600)).await,
        "1 of 2 is free and scheduled work is behind its share, but S still waits: {:?}",
        capacity.snapshot()
    );
    // When it became owed, not at its wait limit.
    assert!(
        started.elapsed() <= Duration::from_secs(1),
        "S waited {:?}",
        started.elapsed()
    );
    assert_eq!(waiting(&capacity), [r.id.as_str()]);
    s.stop().await;
    r.stop().await;
}

/// What #1154 and #1188 left of #1152: the moment a waiting run asks again at is the one its
/// last refusal named, and an admission that tells nobody can move it. Capacity 10, a quarter
/// for scheduled runs. A request holds 4 and a scheduled run 1; a scheduled step of weight 6 is
/// at the front (schedules are behind their share) and does not fit; R, a request of weight 2
/// that fits, waits behind it. The scheduled run then starts a second step of weight 3 beside
/// its first, admitted at its first ask. Schedules have had their share a quarter of a second
/// later, and R is at the front beside 2 free units: R takes them, with no other event.
#[tokio::test(start_paused = true)]
async fn a_request_takes_what_fits_when_an_admission_moves_the_moment_the_order_changes() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = Arc::new(
        SharedCapacity::with_admission(
            10,
            "[server] capacity",
            Admission::RequestedFirst { max_wait: MAX_WAIT },
        )
        .with_scheduled_share(250),
    );

    assert!(capacity.try_acquire_as("A", "a", 4, Requested));
    assert!(capacity.try_acquire_as("S1", "one", 1, Scheduled));
    assert!(!capacity.try_acquire_as("S2", "big", 6, Scheduled));
    tokio::time::advance(Duration::from_secs(1)).await;
    let r = Run::start(&capacity, "R", Requested, 2, &python);
    settle().await;
    assert_eq!(waiting(&capacity), ["S2", r.id.as_str()]);

    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    assert_eq!(held(&capacity, &r.id), 0);
    assert!(capacity.try_acquire_as("S1", "two", 3, Scheduled));
    let admitted = tokio::time::Instant::now();

    // Nobody releases, withdraws or leaves from here on.
    assert!(
        holds_within(&capacity, &r.id, 2, Duration::from_secs(600)).await,
        "2 of 10 are free and R has been at the front since 0.25 s after the admission, but R \
         still waits ten minutes on: {:?}",
        capacity.snapshot()
    );
    // When schedules had their share, not at the scheduled step's limit.
    assert!(
        admitted.elapsed() <= Duration::from_secs(1),
        "R waited {:?}",
        admitted.elapsed()
    );
    assert_eq!(capacity.snapshot().in_use, 10);
    assert_eq!(waiting(&capacity), ["S2"]);
    r.stop().await;
}

// A memory budget (#1152): when memory comes back, or is held only by steps waiting for their
// `parallel()` branches, the run whose step waits for it takes it with no other event.

fn held_memory(capacity: &SharedCapacity, run_id: &str) -> u64 {
    capacity
        .snapshot()
        .runs
        .iter()
        .find(|r| r.run_id == run_id)
        .map_or(0, |r| r.memory_bytes.unwrap_or(0))
}

fn with_memory_budget(total: usize, bytes: u64) -> Arc<SharedCapacity> {
    Arc::new(
        SharedCapacity::with_admission(total, "[server] capacity", Admission::FirstCome)
            .with_memory_budget(bytes, "[server] memory_budget"),
    )
}

fn load(weight: u32, memory: u64) -> crate::run_host::Load {
    crate::run_host::Load {
        weight,
        memory,
        parked: 0,
    }
}

/// Capacity 4, a memory budget of 10. A holds 8 of it; the engine's run S has a step of weight 1
/// whose estimate is 6: its weight fits, its memory does not, and it waits for memory. A's step
/// ends and gives its memory back: S takes it, on its own.
#[tokio::test(start_paused = true)]
async fn a_step_waiting_for_memory_takes_it_when_it_comes_back() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = with_memory_budget(4, 10);
    assert!(
        capacity
            .release_and_try_acquire("A", Default::default(), "a", load(1, 8), Origin::Requested)
            .admitted()
    );
    let s = Run::start_with_memory(&capacity, "S", Requested, 1, Some(6), &python);
    settle().await;
    let line = capacity.snapshot().waiting;
    assert_eq!(line.len(), 1);
    assert_eq!(line[0].run_id, s.id);
    assert_eq!(line[0].memory_bytes, Some(6));
    assert_eq!(line[0].waiting_for, super::capacity::CapacityWait::Memory);
    // Some time passes with nothing happening: S still waits.
    tokio::time::advance(Duration::from_secs(60)).await;
    settle().await;
    assert_eq!(held_memory(&capacity, &s.id), 0);

    capacity.release_load("A", load(1, 8));
    assert!(
        holds_within(&capacity, &s.id, 1, Duration::from_secs(1)).await,
        "memory came back and S's step fits, but S still waits: {:?}",
        capacity.snapshot()
    );
    assert_eq!(held_memory(&capacity, &s.id), 6);
    assert!(waiting(&capacity).is_empty());
    s.stop().await;
}

/// The same budget, A holding 8, and two runs whose step has no recorded peak. Without
/// `[execution] memory_default` the step reserves nothing and starts beside A. With a default
/// of 6 it waits for memory as a step estimated at 6 does, and takes it when A's comes back.
#[tokio::test(start_paused = true)]
async fn a_step_with_no_estimate_waits_for_the_default_it_reserves() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = with_memory_budget(4, 10);
    assert!(
        capacity
            .release_and_try_acquire("A", Default::default(), "a", load(1, 8), Origin::Requested)
            .admitted()
    );
    let free = Run::start(&capacity, "F", Requested, 1, &python);
    assert!(
        holds_within(&capacity, &free.id, 1, Duration::from_secs(1)).await,
        "a step with no estimate and no default is held back: {:?}",
        capacity.snapshot()
    );
    assert_eq!(held_memory(&capacity, &free.id), 0);

    let s = Run::start_with(&capacity, "S", Requested, 1, None, 6, &python);
    settle().await;
    let line = capacity.snapshot().waiting;
    assert_eq!(line.len(), 1, "{:?}", capacity.snapshot());
    assert_eq!(line[0].run_id, s.id);
    assert_eq!(line[0].memory_bytes, Some(6));
    assert_eq!(line[0].waiting_for, super::capacity::CapacityWait::Memory);
    tokio::time::advance(Duration::from_secs(60)).await;
    settle().await;
    assert_eq!(held_memory(&capacity, &s.id), 0);

    capacity.release_load("A", load(1, 8));
    assert!(
        holds_within(&capacity, &s.id, 1, Duration::from_secs(1)).await,
        "memory came back and S's default fits, but S still waits: {:?}",
        capacity.snapshot()
    );
    assert_eq!(held_memory(&capacity, &s.id), 6);
    free.stop().await;
    s.stop().await;
}

/// The same budget. A's step holds 8 and stops in `parallel()`: its memory is parked. With no
/// step running that could give memory back, S's step goes in without waiting for one.
#[tokio::test(start_paused = true)]
async fn a_step_is_not_held_back_by_memory_parked_in_parallel() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = with_memory_budget(4, 10);
    assert!(
        capacity
            .release_and_try_acquire("A", Default::default(), "a", load(1, 8), Origin::Requested)
            .admitted()
    );
    let s = Run::start_with_memory(&capacity, "S", Requested, 1, Some(6), &python);
    settle().await;
    assert_eq!(waiting(&capacity), [s.id.as_str()]);

    capacity.force_load(
        "A",
        crate::run_host::Load {
            weight: 0,
            memory: 0,
            parked: 8,
        },
    );
    assert!(
        holds_within(&capacity, &s.id, 1, Duration::from_secs(1)).await,
        "only parked memory is held, but S still waits: {:?}",
        capacity.snapshot()
    );
    assert_eq!(capacity.snapshot().memory_in_use, Some(14));
    s.stop().await;
}

/// A budget large enough for both: two runs whose steps take 4 each overlap.
#[tokio::test(start_paused = true)]
async fn steps_that_fit_the_memory_budget_together_overlap() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = with_memory_budget(4, 10);
    let a = Run::start_with_memory(&capacity, "A", Requested, 1, Some(4), &python);
    let b = Run::start_with_memory(&capacity, "B", Requested, 1, Some(4), &python);
    settle().await;
    assert_eq!(held_memory(&capacity, &a.id), 4);
    assert_eq!(held_memory(&capacity, &b.id), 4);
    assert!(waiting(&capacity).is_empty());
    a.stop().await;
    b.stop().await;
}

/// The wait limit with a memory budget. Capacity 4, a budget of 10, of which A holds 8 for the
/// whole test. R's step is estimated at 6: it is at the front and waits for memory. S's is
/// scheduled and estimated at 2: it fits, and waits its turn behind R. When S's step has waited
/// the limit it goes ahead of R and takes what fits, with no other event; before that it must
/// not.
#[tokio::test(start_paused = true)]
async fn a_scheduled_step_that_fits_the_memory_left_takes_it_when_it_reaches_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let python = idle_python(dir.path());
    let capacity = Arc::new(
        SharedCapacity::with_admission(
            4,
            "[server] capacity",
            Admission::RequestedFirst { max_wait: MAX_WAIT },
        )
        .with_memory_budget(10, "[server] memory_budget"),
    );
    assert!(
        capacity
            .release_and_try_acquire("A", Default::default(), "a", load(1, 8), Origin::Requested)
            .admitted()
    );
    let r = Run::start_with_memory(&capacity, "R", Requested, 1, Some(6), &python);
    settle().await;
    let s = Run::start_with_memory(&capacity, "S", Scheduled, 1, Some(2), &python);
    settle().await;
    let started = tokio::time::Instant::now();
    let line = capacity.snapshot().waiting;
    assert_eq!(
        line.iter()
            .map(|w| (w.run_id.as_str(), w.waiting_for))
            .collect::<Vec<_>>(),
        [
            (r.id.as_str(), super::capacity::CapacityWait::Memory),
            (s.id.as_str(), super::capacity::CapacityWait::Turn),
        ]
    );

    tokio::time::advance(MAX_WAIT - Duration::from_secs(1)).await;
    settle().await;
    assert_eq!(held_memory(&capacity, &s.id), 0);

    assert!(
        holds_within(&capacity, &s.id, 1, Duration::from_secs(600)).await,
        "S's step fits the memory left and has waited the limit, but S still waits: {:?}",
        capacity.snapshot()
    );
    assert!(
        started.elapsed() <= MAX_WAIT + Duration::from_secs(1),
        "S waited {:?}",
        started.elapsed()
    );
    assert_eq!(held_memory(&capacity, &s.id), 2);
    assert_eq!(waiting(&capacity), [r.id.as_str()]);
    s.stop().await;
    r.stop().await;
}
