//! #1152 item 1: under `requested_first` the order of the line changes when a scheduled step has
//! waited `scheduled_max_wait_seconds`, and nothing else happens at that moment. The run whose
//! step is now at the front has to take the capacity that is free without waiting for another
//! run to release, withdraw or leave.
//!
//! These run the engine's own worker loop (`WorkerPool::run_phase`) against one
//! [`SharedCapacity`], on tokio's paused clock, and look only at who holds the capacity: they
//! say nothing of how a waiting run comes to ask again.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use barca_engine::coordinator::Coordinator;
use barca_engine::cost::CostModel;
use barca_engine::io_loop::{IoConfig, WorkerPool};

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
        let config = IoConfig {
            upload_snapshot_prefix: None,
            sink_staging: None,
            sink_staging_budget: None,
            python: python.to_path_buf(),
            pool_size: 1,
            sensor_pool: 1,
            capacity: capacity.total() as usize,
            host: Arc::new(ServeHost::new(
                Some(capacity.clone()),
                Arc::new(SharedSteps::new()),
                origin,
            )),
            run_id: id.clone(),
            datadog: None,
            artifact_root: ".".to_string(),
            storage_options_json: None,
            agent_mode: false,
        };
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let task = tokio::spawn(async move {
            let mut pool = WorkerPool::start(config)?;
            let mut cost = CostModel::new();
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
