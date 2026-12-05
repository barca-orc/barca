//! The coordinator schedules work that is no barca step (#1205, stage 1). Nothing here names
//! `ItemSpec`, `NodeSpec`, a plan or a worker: a `Job` has a weight, a retry budget and a
//! backoff, which is all [`Schedulable`] asks, and a note of the inputs it was told of.

use super::{Coordinator, Dep, DepKind, FailureAction, ItemId, Schedulable, effective_weight};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
struct Job {
    weight: u32,
    retries: u32,
    backoff: f64,
    /// What `input_done` was told: (the upstream's display id, its artifact).
    told: Vec<(String, String)>,
}

impl Schedulable for Job {
    fn weight(&self) -> u32 {
        self.weight
    }
    fn set_weight(&mut self, weight: u32) {
        self.weight = weight;
    }
    fn retries(&self) -> u32 {
        self.retries
    }
    fn retry_backoff_seconds(&self) -> f64 {
        self.backoff
    }
    fn input_done(&mut self, upstream: &str, artifact: &str) {
        self.told.push((upstream.to_string(), artifact.to_string()));
    }
}

fn job(weight: u32) -> Job {
    Job {
        weight,
        retries: 1,
        backoff: 0.0,
        told: Vec::new(),
    }
}

fn named(name: &str) -> barca_model::StepId {
    barca_model::StepId::unpartitioned(name)
}

fn key(node: &str, k: &str) -> barca_model::StepId {
    barca_model::StepId::new(
        std::sync::Arc::from(node),
        barca_model::model::PartitionKey::from(std::collections::BTreeMap::from([(
            "k".to_string(),
            k.to_string(),
        )])),
    )
}

fn data(upstream: ItemId) -> Dep {
    Dep {
        upstream,
        kind: DepKind::Data,
    }
}

/// Start what fits from the head of the queue, as a pool does; returns what started.
fn admit(c: &mut Coordinator<Job>, running: &mut u32, capacity: u32) -> Vec<ItemId> {
    let mut started = Vec::new();
    while c.head_fits(*running, capacity) {
        let id = c.next_ready().unwrap();
        *running += effective_weight(c.item(id).spec.weight(), capacity);
        started.push(id);
    }
    started
}

/// Dependencies, the capacity, a retry with backoff, the failure cascade and completion, of
/// jobs that have no function, no file and no plan.
#[test]
fn jobs_that_are_not_barca_steps_are_admitted_retried_and_completed() {
    let mut c: Coordinator<Job> = Coordinator::new();
    let extract = c.add_item(
        named("extract"),
        Job {
            retries: 3,
            backoff: 0.5,
            ..job(1)
        },
        vec![],
    );
    let heavy = c.add_item(named("heavy"), job(3), vec![data(extract)]);
    let light = c.add_item(named("light"), job(1), vec![data(extract)]);
    let flaky = c.add_item(named("flaky"), job(2), vec![]);
    let report = c.add_item(named("report"), job(1), vec![data(flaky)]);
    assert_eq!(c.ready_items().collect::<Vec<_>>(), vec![extract, flaky]);

    // Capacity 3: extract (1) and flaky (2) fill it.
    let mut running = 0;
    assert_eq!(admit(&mut c, &mut running, 3), vec![extract, flaky]);
    assert_eq!(running, 3);

    // A failed attempt within the budget waits its backoff, the base times the attempt, and
    // is not ready until the caller's timer hands it back.
    assert_eq!(
        c.on_item_failed(extract, "boom".into(), Duration::ZERO),
        FailureAction::RetryAfter(Duration::from_secs_f64(0.5))
    );
    running -= 1;
    assert_eq!(c.ready_count(), 0);
    assert_eq!(c.remaining_count(), 4, "extract, heavy, light and report");
    c.requeue(extract);
    assert_eq!(admit(&mut c, &mut running, 3), vec![extract]);
    assert_eq!(c.item(extract).attempts, 2);
    assert_eq!(
        c.on_item_failed(extract, "boom".into(), Duration::ZERO),
        FailureAction::RetryAfter(Duration::from_secs_f64(1.0))
    );
    c.requeue(extract);
    assert_eq!(c.next_ready(), Some(extract));
    c.on_item_completed(extract);
    running -= 1;

    // Its readers are ready in the order they were added. The head weighs 3 and flaky's 2
    // are running: it does not fit, and the lighter job behind it does not pass it.
    assert_eq!(c.ready_items().collect::<Vec<_>>(), vec![heavy, light]);
    assert_eq!(running, 2);
    assert!(admit(&mut c, &mut running, 3).is_empty());

    // A job with no retry left fails for good, and what reads it is skipped.
    assert_eq!(
        c.on_item_failed(flaky, "boom".into(), Duration::ZERO),
        FailureAction::Failed
    );
    running -= 2;
    assert_eq!(c.failure(flaky), Some("boom"));
    assert_eq!(c.skipped_items(), vec![report]);

    // Now the heavy job fits, alone; the light one after it.
    assert_eq!(admit(&mut c, &mut running, 3), vec![heavy]);
    assert!(!c.head_fits(running, 3));
    c.on_item_completed(heavy);
    running -= 3;
    assert_eq!(admit(&mut c, &mut running, 3), vec![light]);
    assert!(!c.is_finished());
    c.on_item_completed(light);
    assert!(c.is_finished());
    assert!(c.item(light).spec.told.is_empty(), "one load: nothing told");
}

/// The groups of the coordinator hold jobs as they hold steps: the keys of a batched call are
/// released together, and the branches of a `parallel()` group take their caller's weight and
/// keep its node open.
#[test]
fn jobs_are_grouped_into_calls_and_parallel_groups() {
    let mut c: Coordinator<Job> = Coordinator::new();

    // A call of two keys, one of which waits for `first`.
    c.assign_calls(vec![(
        "c0".to_string(),
        vec!["n[k=a]".to_string(), "n[k=b]".to_string()],
    )]);
    let first = c.add_item(named("first"), job(1), vec![]);
    let a = c.add_item(key("n", "a"), job(1), vec![]);
    let b = c.add_item(key("n", "b"), job(1), vec![data(first)]);
    c.settle_calls();
    assert_eq!(c.call_id(a), Some("c0"));
    assert!(c.same_call(a, b));
    assert_eq!(
        c.ready_items().collect::<Vec<_>>(),
        vec![first],
        "a is ready and held: its call waits for b"
    );
    assert_eq!(c.next_ready(), Some(first));
    c.on_item_completed(first);
    assert_eq!(c.head_call(), vec![a, b], "leased together, in key order");
    assert_eq!(c.next_ready(), Some(a));
    assert_eq!(c.next_ready(), Some(b));
    c.on_item_completed(a);
    c.on_item_completed(b);

    // A job that fans out: its branches weigh what it does, whatever they came with.
    let caller = c.add_item(named("caller"), job(4), vec![]);
    let after = c.add_item(named("after"), job(1), vec![data(caller)]);
    assert_eq!(c.next_ready(), Some(caller));
    let (group, branches) = c.on_parallel_requested(
        caller,
        vec![("branch".into(), job(1)), ("branch".into(), job(1))],
    );
    assert_eq!(c.group(group).parent, caller);
    for &id in &branches {
        assert_eq!(c.item(id).spec.weight(), 4);
        assert_eq!(c.item(id).tag, c.item(caller).tag);
    }
    assert!(c.head_fits(0, 4));
    assert!(
        !c.head_fits(4, 4),
        "one branch at a time under a capacity of 4"
    );
    assert_eq!(c.next_ready(), Some(branches[0]));
    assert_eq!(c.next_ready(), Some(branches[1]));
    c.on_item_completed(branches[0]);
    assert!(!c.is_group_complete(group));
    c.on_item_completed(branches[1]);
    assert!(c.is_group_complete(group));
    assert_eq!(
        c.ready_count(),
        0,
        "after waits for the caller, not its branches"
    );
    c.on_item_completed(caller);
    assert_eq!(c.next_ready(), Some(after));
    c.on_item_completed(after);
    assert!(c.is_finished());
}

/// A job that depends on a job of an earlier load is told where that one's artifact is when
/// it ends, by its display id, and the earlier load can then be forgotten. The coordinator
/// passes it on; what the job does with it is the job's.
#[test]
fn a_job_is_told_the_artifact_of_an_earlier_loads_job() {
    let mut c: Coordinator<Job> = Coordinator::new();
    let up = c.add_item(named("up"), job(1), vec![]);
    let earlier = c.take_loaded();
    assert_eq!(c.next_ready(), Some(up));

    let down = c.add_item(named("down"), job(1), vec![data(up)]);
    c.read_earlier(down, vec![(up, "up".to_string())]);
    assert!(c.item(down).spec.told.is_empty(), "up is still running");

    c.record_output(up, super::tests_artifact("/up.json"));
    c.on_item_completed(up);
    assert_eq!(
        c.item(down).spec.told,
        vec![("up".to_string(), "/up.json".to_string())]
    );
    let closed = c.take_closed();
    assert_eq!(closed, vec![earlier[0].0]);
    c.release(&closed);
    assert_eq!(c.next_ready(), Some(down));
    c.on_item_completed(down);
    assert!(c.is_finished());
}
