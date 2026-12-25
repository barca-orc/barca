use super::*;

fn spec(name: &str) -> ItemSpec {
    ItemSpec::of(std::sync::Arc::new(NodeSpec {
        invoke: std::sync::Arc::new(barca_model::python_content::branch(&format!(
            "test.py:{name}"
        ))),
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

/// A `parallel()` branch: the base of its step id, and its work.
fn branch(name: &str) -> (std::sync::Arc<str>, ItemSpec) {
    (std::sync::Arc::from(format!("test.py:{name}")), spec(name))
}

fn dummy_step_id(name: &str) -> barca_model::StepId {
    barca_model::StepId {
        base: std::sync::Arc::from(format!("test.py:{name}")),
        partition: barca_model::model::PartitionKey::empty(),
    }
}

#[test]
fn item_with_no_deps_goes_to_ready() {
    let mut c = Coordinator::new();
    let id = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    assert_eq!(c.ready_count(), 1);
    assert_eq!(c.next_ready(), Some(id));
    assert_eq!(c.ready_count(), 0);
}

#[test]
fn item_with_deps_goes_to_pending() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let _b = c.add_item(
        dummy_step_id("b"),
        spec("b"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Data,
        }],
    );
    assert_eq!(c.ready_count(), 1); // only a
    assert_eq!(c.pending_count(), 1); // b is pending
}

#[test]
fn completion_unblocks_dependents() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let b = c.add_item(
        dummy_step_id("b"),
        spec("b"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Data,
        }],
    );
    assert_eq!(c.next_ready(), Some(a));
    c.on_item_completed(a);
    assert_eq!(c.next_ready(), Some(b));
}

#[test]
fn chain_executes_in_order() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let b = c.add_item(
        dummy_step_id("b"),
        spec("b"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Data,
        }],
    );
    let d = c.add_item(
        dummy_step_id("c"),
        spec("c"),
        vec![Dep {
            upstream: b,
            kind: DepKind::Data,
        }],
    );

    assert_eq!(c.next_ready(), Some(a));
    c.on_item_completed(a);
    assert_eq!(c.next_ready(), Some(b));
    c.on_item_completed(b);
    assert_eq!(c.next_ready(), Some(d));
    c.on_item_completed(d);
    assert!(c.is_finished());
}

#[test]
fn fan_out_all_ready_at_once() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let b = c.add_item(dummy_step_id("b"), spec("b"), vec![]);
    let d = c.add_item(dummy_step_id("c"), spec("c"), vec![]);
    assert_eq!(c.ready_count(), 3);
    // All three are ready
    let ids: HashSet<_> = [c.next_ready(), c.next_ready(), c.next_ready()]
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(ids, HashSet::from([a, b, d]));
}

#[test]
fn failure_cascades_through_data_deps() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let _b = c.add_item(
        dummy_step_id("b"),
        spec("b"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Data,
        }],
    );
    c.next_ready(); // pop a
    c.on_item_failed(a, "boom".into(), std::time::Duration::ZERO);
    assert!(c.is_finished()); // b is skipped
    assert_eq!(c.skipped_items().len(), 1);
}

#[test]
fn ordering_dep_satisfied_by_failure() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let b = c.add_item(
        dummy_step_id("b"),
        spec("b"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Ordering,
        }],
    );
    c.next_ready(); // pop a
    c.on_item_failed(a, "boom".into(), std::time::Duration::ZERO);
    // b should be unblocked (ordering dep satisfied by failure)
    assert_eq!(c.next_ready(), Some(b));
}

#[test]
fn parallel_creates_children_in_ready_queue() {
    let mut c = Coordinator::new();
    let parent = c.add_item(dummy_step_id("parent"), spec("parent"), vec![]);
    c.next_ready(); // pop parent, mark executing

    let (group_id, children) = c.on_parallel_requested(
        parent,
        vec![branch("child_0"), branch("child_1"), branch("child_2")],
    );

    assert_eq!(children.len(), 3);
    assert_eq!(c.ready_count(), 3);
    assert!(!c.is_group_complete(group_id));
}

/// #333: when the step that called parallel() is gone, its branches that have not
/// started never start, the group counts as resolved once the running ones are done,
/// and the run can finish.
#[test]
fn an_abandoned_group_drops_the_branches_that_have_not_started() {
    let mut c = Coordinator::new();
    let parent = c.add_item(
        barca_model::StepId::unpartitioned("p"),
        spec("p"),
        Vec::new(),
    );
    assert_eq!(c.next_ready(), Some(parent));
    let (group, children) =
        c.on_parallel_requested(parent, vec![branch("c0"), branch("c1"), branch("c2")]);
    let running = c.next_ready().unwrap();
    assert_eq!(running, children[0]);

    c.abandon_group(group);
    assert_eq!(
        c.ready_count(),
        0,
        "the two that had not started are dropped"
    );
    assert!(!c.is_group_complete(group), "one branch is still running");
    c.on_item_failed(
        parent,
        "worker disconnected".to_string(),
        std::time::Duration::ZERO,
    );
    assert!(!c.is_finished());
    c.on_item_completed(running);
    assert!(c.is_group_complete(group));
    assert!(c.is_finished());
}

#[test]
fn parallel_group_completes_when_all_children_done() {
    let mut c = Coordinator::new();
    let parent = c.add_item(dummy_step_id("parent"), spec("parent"), vec![]);
    c.next_ready();

    let (group_id, children) = c.on_parallel_requested(parent, vec![branch("c0"), branch("c1")]);

    let c0 = c.next_ready().unwrap();
    let c1 = c.next_ready().unwrap();
    assert_eq!(HashSet::from([c0, c1]), HashSet::from_iter(children));

    c.on_item_completed(c0);
    assert!(!c.is_group_complete(group_id));
    c.on_item_completed(c1);
    assert!(c.is_group_complete(group_id));
}

#[test]
fn retry_pushes_back_to_ready() {
    let mut c = Coordinator::new();
    let mut s = spec("a");
    s.node_mut().retries = 3; // 3 attempts total
    let a = c.add_item(dummy_step_id("a"), s, vec![]);
    c.next_ready();
    c.on_item_failed(a, "fail 1".into(), std::time::Duration::ZERO);
    // Should be back in ready (attempt 1 of 3)
    assert_eq!(c.ready_count(), 1);
    assert_eq!(c.next_ready(), Some(a));
}

#[test]
fn retry_exhausted_marks_failed() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]); // retries=1 → no retry
    c.next_ready();
    assert_eq!(
        c.on_item_failed(a, "boom".into(), std::time::Duration::ZERO),
        FailureAction::Failed
    );
    assert_eq!(c.failed_items().len(), 1);
    assert!(c.is_finished());
}

#[test]
fn failure_clock_spans_first_attempt_to_permanent_failure() {
    use std::time::Duration;
    let mut c = Coordinator::new();
    let mut s = spec("a");
    s.node_mut().retries = 2;
    let a = c.add_item(dummy_step_id("a"), s, vec![]);

    c.next_ready();
    // The first attempt ran for 5 s; it is not yet permanent, so no clock.
    c.on_item_failed(a, "fail 1".into(), Duration::from_secs(5));
    assert_eq!(c.failure_clock(a), None);
    c.next_ready();
    let (started, wall) = match c.on_item_failed(a, "fail 2".into(), Duration::from_secs(3)) {
        FailureAction::Failed => c.failure_clock(a).unwrap(),
        other => panic!("expected a permanent failure, got {other:?}"),
    };
    // The wall time runs from the first attempt's start, so it covers both attempts.
    assert!(wall >= Duration::from_secs(5), "{wall:?}");
    assert!(wall < Duration::from_secs(6), "{wall:?}");
    let ago = std::time::SystemTime::now()
        .duration_since(started)
        .unwrap();
    assert!(
        ago >= Duration::from_secs(5) && ago < Duration::from_secs(6),
        "{ago:?}"
    );
}

#[test]
fn attempts_count_dispatches() {
    let mut c = Coordinator::new();
    let mut s = spec("a");
    s.node_mut().retries = 3;
    let a = c.add_item(dummy_step_id("a"), s, vec![]);

    c.next_ready();
    assert_eq!(c.item(a).attempts, 1);
    assert_eq!(
        c.on_item_failed(a, "fail 1".into(), std::time::Duration::ZERO),
        FailureAction::RetryNow
    );
    c.next_ready();
    assert_eq!(c.item(a).attempts, 2);
    assert_eq!(
        c.on_item_failed(a, "fail 2".into(), std::time::Duration::ZERO),
        FailureAction::RetryNow
    );
    c.next_ready();
    assert_eq!(c.item(a).attempts, 3);
    // A success after two failures records 3 total attempts.
    c.on_item_completed(a);
    assert_eq!(c.item(a).attempts, 3);
    assert!(c.is_finished());
}

#[test]
fn backoff_parks_item_until_requeue() {
    let mut c = Coordinator::new();
    let mut s = spec("a");
    s.node_mut().retries = 3;
    s.node_mut().retry_backoff_seconds = 0.2;
    let a = c.add_item(dummy_step_id("a"), s, vec![]);

    c.next_ready();
    // delay = backoff * attempt: 0.2 * 1 after the first failure.
    assert_eq!(
        c.on_item_failed(a, "fail 1".into(), std::time::Duration::ZERO),
        FailureAction::RetryAfter(std::time::Duration::from_secs_f64(0.2)),
    );
    // Parked: not ready, not finished, until the caller requeues.
    assert_eq!(c.ready_count(), 0);
    assert!(!c.is_finished());
    c.requeue(a);
    assert_eq!(c.next_ready(), Some(a));

    // Second failure: delay = 0.2 * 2.
    assert_eq!(
        c.on_item_failed(a, "fail 2".into(), std::time::Duration::ZERO),
        FailureAction::RetryAfter(std::time::Duration::from_secs_f64(0.4)),
    );
    c.requeue(a);
    assert_eq!(c.next_ready(), Some(a));

    // Third failure exhausts the budget regardless of backoff.
    assert_eq!(
        c.on_item_failed(a, "fail 3".into(), std::time::Duration::ZERO),
        FailureAction::Failed
    );
    assert!(c.is_finished());
}

#[test]
fn return_leased_restores_queue_front_and_refunds_attempt() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let b = c.add_item(dummy_step_id("b"), spec("b"), vec![]);

    // Lease both (a batch of two), as a worker pull would.
    assert_eq!(c.next_ready(), Some(a));
    assert_eq!(c.next_ready(), Some(b));
    assert_eq!(c.item(b).attempts, 1);

    // Worker dies mid-batch: `b` was never started — return it.
    c.return_leased(b);
    assert_eq!(c.item(b).attempts, 0, "unstarted dispatch must be refunded");
    // It comes back at the front, ahead of anything queued later.
    let d = c.add_item(dummy_step_id("d"), spec("d"), vec![]);
    assert_eq!(c.next_ready(), Some(b));
    assert_eq!(c.next_ready(), Some(d));
    c.on_item_completed(a);
    c.on_item_completed(b);
    c.on_item_completed(d);
    assert!(c.is_finished());
}

#[test]
fn return_leased_of_unleased_item_is_noop() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    c.return_leased(a); // never leased — must not duplicate or underflow
    assert_eq!(c.ready_count(), 1);
    assert_eq!(c.next_ready(), Some(a));
    assert_eq!(c.next_ready(), None);
    assert_eq!(c.item(a).attempts, 1);
}

#[test]
fn remaining_count_tracks_ready_and_pending() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let _b = c.add_item(
        dummy_step_id("b"),
        spec("b"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Data,
        }],
    );
    assert_eq!(c.remaining_count(), 2);
    c.next_ready();
    assert_eq!(c.remaining_count(), 1); // a leased, b pending
    c.on_item_completed(a);
    assert_eq!(c.remaining_count(), 1); // b now ready
    c.next_ready();
    assert_eq!(c.remaining_count(), 0);
}

#[test]
fn requeue_of_unparked_item_is_noop() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    c.requeue(a); // a is in ready (never parked) — must not duplicate
    assert_eq!(c.ready_count(), 1);
    assert_eq!(c.next_ready(), Some(a));
    assert_eq!(c.next_ready(), None);
}

#[test]
fn diamond_dependency() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let b = c.add_item(
        dummy_step_id("b"),
        spec("b"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Data,
        }],
    );
    let d = c.add_item(
        dummy_step_id("c"),
        spec("c"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Data,
        }],
    );
    let e = c.add_item(
        dummy_step_id("d"),
        spec("d"),
        vec![
            Dep {
                upstream: b,
                kind: DepKind::Data,
            },
            Dep {
                upstream: d,
                kind: DepKind::Data,
            },
        ],
    );

    // a is ready
    assert_eq!(c.next_ready(), Some(a));
    c.on_item_completed(a);
    // b and c are now ready
    assert_eq!(c.ready_count(), 2);
    let r1 = c.next_ready().unwrap();
    let r2 = c.next_ready().unwrap();
    assert_eq!(HashSet::from([r1, r2]), HashSet::from([b, d]));
    c.on_item_completed(r1);
    assert_eq!(c.ready_count(), 0); // d still waiting
    c.on_item_completed(r2);
    assert_eq!(c.next_ready(), Some(e));
    c.on_item_completed(e);
    assert!(c.is_finished());
}

#[test]
fn is_finished_when_all_terminal() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let b = c.add_item(
        dummy_step_id("b"),
        spec("b"),
        vec![Dep {
            upstream: a,
            kind: DepKind::Data,
        }],
    );
    assert!(!c.is_finished());
    c.next_ready();
    c.on_item_completed(a);
    assert!(!c.is_finished());
    c.next_ready();
    c.on_item_completed(b);
    assert!(c.is_finished());
}

#[test]
fn ten_thousand_items_no_panic() {
    let mut c = Coordinator::new();
    let mut prev = c.add_item(dummy_step_id("start"), spec("start"), vec![]);
    for i in 1..10_000 {
        prev = c.add_item(
            dummy_step_id(&format!("step_{i}")),
            spec(&format!("step_{i}")),
            vec![Dep {
                upstream: prev,
                kind: DepKind::Data,
            }],
        );
    }
    // Drain all
    let mut count = 0;
    loop {
        match c.next_ready() {
            Some(id) => {
                c.on_item_completed(id);
                count += 1;
            }
            None => {
                if c.is_finished() {
                    break;
                }
            }
        }
    }
    assert_eq!(count, 10_000);
}

/// One stream of partitioned steps over `keys`; each `(name, upstream)` step reads
/// `upstream`'s aligned key when it has one.
fn partition_stream(
    keys: &[String],
    steps: &[(&str, Option<&str>)],
) -> barca_compile::planner::Phase {
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::{PartitionKey, StepId};
    let pks: Vec<PartitionKey> = keys
        .iter()
        .map(|k| PartitionKey::from(HashMap::from([("k".to_string(), k.clone())])))
        .collect();
    let steps = steps
        .iter()
        .map(|&(name, upstream)| StreamStep {
            step_id: StepId::unpartitioned(name),
            kind: barca_model::NodeKind::Asset,
            invoke: std::sync::Arc::new(barca_model::python_content::function(
                "f",
                name.rsplit(':').next().unwrap(),
            )),
            inputs: upstream
                .map(|u| HashMap::from([("data".to_string(), u.to_string())]))
                .unwrap_or_default(),
            pending_partitions: HashMap::new(),
            serializer: None,
            sinks: vec![],
            run_hashes: HashMap::new(),
            timeout_seconds: 300,
            retries: 0,
            weight: 1,
            retry_backoff_seconds: 0.0,
            partition_range: None,
            partition_keys: pks.clone(),
            ranged_inputs: Default::default(),
            collected_inputs: Default::default(),
            keyed: Default::default(),
        })
        .collect();
    Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps,
        }],
    }
}

fn keys(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{i:05}")).collect()
}

fn id_of(c: &Coordinator, display: &str) -> ItemId {
    c.items
        .values()
        .find(|it| it.step_id.display() == display)
        .unwrap_or_else(|| panic!("{display} not loaded"))
        .id
}

/// Two streams: `f:a` and `f:b`, `f:b[k]` reading `f:a[k]`; `f:b`'s keys in one call.
fn call_phase(n: usize, retries: u32, backoff: f64) -> (Coordinator, Vec<String>) {
    let ks = keys(n);
    let mut phase = partition_stream(&ks, &[("f:a", None)]);
    let mut b = partition_stream(&ks, &[("f:b", Some("f:a"))]);
    for st in &mut b.streams[0].steps {
        st.retries = retries;
        st.retry_backoff_seconds = backoff;
    }
    b.streams[0].stream_id = "w1".to_string();
    phase.streams.push(b.streams.remove(0));
    let mut c = Coordinator::new();
    let members: Vec<String> = ks.iter().map(|k| format!("f:b[k={k}]")).collect();
    c.assign_calls(vec![("b1".to_string(), members.clone())]);
    c.load_phase(&phase, &HashMap::new());
    (c, members)
}

fn drain(c: &mut Coordinator) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(id) = c.next_ready() {
        out.push(c.item(id).step_id.display());
    }
    out
}

#[test]
fn scheduler_reuses_call_storage_after_each_load() {
    let mut c = Coordinator::new();
    let phase = partition_stream(&keys(2), &[("f:a", None)]);
    let mut capacity = None;
    for n in 0..128 {
        let name = format!("batch-{n}");
        c.assign_calls(vec![
            ("unused".into(), vec!["f:a[k=missing]".into()]),
            (name.clone(), vec!["f:a[k=00000]".into()]),
        ]);
        c.require_calls(["f:a".into()].into_iter().collect(), n);
        c.load_phase(&phase, &HashMap::new());
        assert_eq!(c.calls.len(), 2);
        assert_eq!(c.call_id(id_of(&c, "f:a[k=00000]")), Some(name.as_str()));
        while let Some(id) = c.next_ready() {
            c.on_item_completed(id);
        }
        let tags = c.take_closed();
        c.release(&tags);
        assert!(c.calls.is_empty());
        assert_eq!(
            c.calls.capacity(),
            *capacity.get_or_insert(c.calls.capacity())
        );
    }
}

/// #1100: bin packing can append a second chunk of a chain to the same stream.
/// Calls span those chunks; incidental stream order must not become a dependency.
#[test]
fn batched_calls_do_not_wait_on_other_chunks_in_their_stream() {
    for chain in [
        vec![("f:a", None)],
        vec![("f:a", None), ("f:b", None)],
        vec![("f:a", None), ("f:b", Some("f:a"))],
    ] {
        for batch_size in [1, 2, 3] {
            let ks = keys(3);
            let mut phase = partition_stream(&ks[..2], &chain);
            phase.streams[0]
                .steps
                .extend(partition_stream(&ks[2..], &chain).streams.remove(0).steps);
            let mut c = Coordinator::new();
            let mut calls = Vec::new();
            for (node, _) in &chain {
                for (i, chunk) in ks.chunks(batch_size).enumerate() {
                    calls.push((
                        format!("{node}-{i}"),
                        chunk.iter().map(|k| format!("{node}[k={k}]")).collect(),
                    ));
                }
            }
            c.assign_calls(calls);
            c.load_phase(&phase, &HashMap::new());
            while let Some(id) = c.next_ready() {
                // Data dependencies still hold even when stream ordering is omitted.
                for dep in &c.item(id).deps {
                    if dep.kind == DepKind::Data {
                        assert!(c.done.contains(&dep.upstream));
                    }
                }
                c.on_item_completed(id);
            }
            assert!(
                c.is_finished(),
                "stalled: chain={chain:?}, batch_size={batch_size}"
            );
            assert_eq!(c.done_count(), 3 * chain.len());
        }
    }
}

/// The function of a batched node takes a list of keys, so a key loaded with no call
/// assigned to it (the plan gave it none) gets a call of its own, and its node's other keys,
/// which were assigned one, keep it.
#[test]
fn a_batched_key_loaded_without_a_call_gets_a_call_of_its_own() {
    let ks = keys(3);
    let mut phase = partition_stream(&ks, &[("f:a", None)]);
    let mut b = partition_stream(&ks, &[("f:b", Some("f:a")), ("f:plain", None)]);
    b.streams[0].stream_id = "w1".to_string();
    phase.streams.push(b.streams.remove(0));
    let mut c = Coordinator::new();
    // The plan covered only the first key of `f:b`; `f:a` and `f:plain` are not batched.
    c.assign_calls(vec![("b1".to_string(), vec!["f:b[k=00000]".to_string()])]);
    c.require_calls(["f:b".to_string()].into_iter().collect(), 7);
    c.load_phase(&phase, &HashMap::new());

    let made: Vec<(&str, &str)> = c
        .unassigned_calls()
        .iter()
        .map(|(call, key)| (call.as_str(), key.as_str()))
        .collect();
    assert_eq!(made, [("u7", "f:b[k=00001]"), ("u8", "f:b[k=00002]")]);
    assert_eq!(c.call_id(id_of(&c, "f:b[k=00000]")), Some("b1"));
    assert_eq!(c.call_id(id_of(&c, "f:b[k=00001]")), Some("u7"));
    assert_eq!(c.call_id(id_of(&c, "f:b[k=00002]")), Some("u8"));
    assert!(!c.same_call(id_of(&c, "f:b[k=00001]"), id_of(&c, "f:b[k=00002]")));
    for key in &ks {
        assert_eq!(c.call_id(id_of(&c, &format!("f:a[k={key}]"))), None);
        assert_eq!(c.call_id(id_of(&c, &format!("f:plain[k={key}]"))), None);
    }
    assert!(c.takes_keys(id_of(&c, "f:b[k=00001]")));
    assert!(!c.takes_keys(id_of(&c, "f:a[k=00001]")));

    // a and unrelated plain keys can run immediately; b waits for its own input.
    let a = drain(&mut c);
    assert_eq!(a.len(), 6);
    for d in &a {
        let id = id_of(&c, d);
        c.on_item_completed(id);
    }
    let b: Vec<String> = drain(&mut c);
    assert_eq!(b.len(), 3);
    for d in &b {
        assert!(c.call_id(id_of(&c, d)).is_some() || d.starts_with("f:plain"));
    }
}

/// A key the plan gave no call that is skipped (its input failed) does not hold anything back,
/// and one that fails is tried again as the call it is.
#[test]
fn an_unplanned_batched_key_fails_and_retries_as_a_one_key_call() {
    let ks = keys(2);
    let mut phase = partition_stream(&ks, &[("f:a", None)]);
    let mut b = partition_stream(&ks, &[("f:b", Some("f:a"))]);
    for st in &mut b.streams[0].steps {
        st.retries = 2;
    }
    b.streams[0].stream_id = "w1".to_string();
    phase.streams.push(b.streams.remove(0));
    let mut c = Coordinator::new();
    c.require_calls(["f:b".to_string()].into_iter().collect(), 0);
    c.load_phase(&phase, &HashMap::new());
    let a = drain(&mut c);
    let first = id_of(&c, &a[0]);
    assert_eq!(
        c.on_item_failed(first, "boom".into(), std::time::Duration::ZERO),
        FailureAction::Failed
    );
    c.on_item_completed(id_of(&c, &a[1]));
    // The key whose input failed is skipped; the other runs as its call.
    let b = drain(&mut c);
    assert_eq!(b, ["f:b[k=00001]"]);
    let id = id_of(&c, &b[0]);
    assert_eq!(c.call_id(id), Some("u1"));
    assert_eq!(
        c.on_item_failed(id, "x".into(), std::time::Duration::ZERO),
        FailureAction::RetryNow
    );
    assert_eq!(drain(&mut c), ["f:b[k=00001]"]);
    assert_eq!(c.call_id(id), Some("u1"));
}

/// RFC-0013: the keys of a call are queued together, once every one of them can run.
#[test]
fn a_call_is_released_when_all_its_keys_are_ready() {
    let (mut c, members) = call_phase(3, 1, 0.0);
    let a: Vec<String> = drain(&mut c);
    assert_eq!(a.len(), 3);
    assert!(a.iter().all(|d| d.starts_with("f:a")));
    for (i, d) in a.iter().enumerate() {
        let id = id_of(&c, d);
        c.on_item_completed(id);
        if i < 2 {
            assert_eq!(c.ready_count(), 0, "released before every key was ready");
        }
    }
    let b = drain(&mut c);
    assert_eq!(b, members);
    assert_eq!(c.call_id(id_of(&c, &b[0])), Some("b1"));
    assert!(c.same_call(id_of(&c, &b[0]), id_of(&c, &b[2])));
}

#[test]
fn a_key_that_will_never_run_does_not_hold_back_its_call() {
    let (mut c, _) = call_phase(3, 1, 0.0);
    let a = drain(&mut c);
    let first = id_of(&c, &a[0]);
    assert_eq!(
        c.on_item_failed(first, "boom".into(), std::time::Duration::ZERO),
        FailureAction::Failed
    );
    for d in &a[1..] {
        let id = id_of(&c, d);
        c.on_item_completed(id);
    }
    assert_eq!(drain(&mut c), ["f:b[k=00001]", "f:b[k=00002]"]);
}

/// A retry reruns only the keys that failed, together, once the attempt is over.
#[test]
fn the_failed_keys_of_a_call_are_retried_together() {
    for backoff in [0.0, 1.0] {
        let (mut c, members) = call_phase(3, 2, backoff);
        for d in drain(&mut c) {
            let id = id_of(&c, &d);
            c.on_item_completed(id);
        }
        let b = drain(&mut c);
        assert_eq!(b, members);
        let ids: Vec<ItemId> = b.iter().map(|d| id_of(&c, d)).collect();
        let action = c.on_item_failed(ids[0], "x".into(), std::time::Duration::ZERO);
        assert_eq!(c.ready_count(), 0, "retried before the attempt was over");
        c.on_item_completed(ids[1]);
        c.on_item_failed(ids[2], "x".into(), std::time::Duration::ZERO);
        if backoff > 0.0 {
            assert!(matches!(action, FailureAction::RetryAfter(_)));
            assert_eq!(c.ready_count(), 0);
            c.requeue(ids[0]);
            assert_eq!(c.ready_count(), 0, "retried before every backoff passed");
            c.requeue(ids[2]);
        }
        assert_eq!(drain(&mut c), [members[0].clone(), members[2].clone()]);
    }
}

#[test]
fn failed_calls_split_without_configured_retries_and_stop_at_single_keys() {
    let (mut c, _) = call_phase(4, 0, 0.0);
    for d in drain(&mut c) {
        let id = id_of(&c, &d);
        c.on_item_completed(id);
    }
    for expected_size in [2, 1] {
        let ids: Vec<_> = drain(&mut c).iter().map(|d| id_of(&c, d)).collect();
        assert_eq!(ids.len(), 4);
        for id in &ids {
            assert_eq!(
                c.on_item_failed(*id, "OOM".into(), std::time::Duration::ZERO),
                FailureAction::RetryNow
            );
        }
        for id in &ids {
            assert_eq!(
                ids.iter().filter(|other| c.same_call(*id, **other)).count(),
                expected_size
            );
        }
    }
    for d in drain(&mut c) {
        let id = id_of(&c, &d);
        assert_eq!(
            c.on_item_failed(id, "OOM".into(), std::time::Duration::ZERO),
            FailureAction::Failed
        );
    }
    assert_eq!(c.ready_count(), 0);
    // #1181: each attempt that ended with a failed key is kept, with what happens next.
    let shape: Vec<_> = c
        .call_attempts()
        .iter()
        .map(|a| (a.keys, a.failed, a.again, a.next_calls, a.next_size))
        .collect();
    assert_eq!(
        shape,
        [
            (4, 4, 4, 2, 2),
            (2, 2, 2, 2, 1),
            (2, 2, 2, 2, 1),
            (1, 1, 0, 0, 0),
            (1, 1, 0, 0, 0),
            (1, 1, 0, 0, 0),
            (1, 1, 0, 0, 0),
        ]
    );
    let first = &c.call_attempts()[0];
    assert!(first.abandoned() && first.error == "OOM");
    assert!(
        first
            .line()
            .unwrap()
            .ends_with("(OOM); 4 keys run again in 2 calls of at most 2"),
        "{:?}",
        first.line()
    );
    assert_eq!(
        c.call_attempts()[3].line(),
        None,
        "a final failure has its own line"
    );
}

/// #345: each key of a step used to wait on every key of the step before it in its stream
/// through its own edge, K × K edges per pair of steps, which made a cold 20,000-key chain
/// take minutes and gigabytes before the first step ran. The edges must grow with K.
#[test]
fn partition_chain_edges_grow_linearly_with_keys() {
    let chain = [
        ("f:fetch", None),
        ("f:normalize", Some("f:fetch")),
        ("f:score", Some("f:normalize")),
    ];
    let edges = |n: usize| {
        let mut c = Coordinator::new();
        assert_eq!(
            c.load_phase(&partition_stream(&keys(n), &chain), &HashMap::new()),
            3 * n
        );
        c.edge_count()
    };
    let (small, large) = (edges(500), edges(5_000));
    assert!(large <= 8 * 5_000, "{large} edges for 5,000 keys");
    assert!(
        large <= 11 * small,
        "edges grew from {small} to {large} for ten times the keys"
    );
}

/// A key that reads its own key of the previous step in its stream waits for that key alone,
/// not for every key of the step's chunk (#1192), and a failed key skips only the keys that
/// read it. A step that reads nothing of the previous one (an ordering-only input) keeps the
/// stream's chain ordering through the gate: it starts once every key of that step has
/// finished one way or another.
#[test]
fn a_key_waits_for_its_own_key_of_the_previous_step_and_an_ordering_only_step_for_all() {
    let mut phase = partition_stream(
        &keys(3),
        &[("f:a", None), ("f:b", Some("f:a")), ("f:c", None)],
    );
    // c has an ordering-only input: failures of b do not skip c.
    phase.streams[0].steps[2]
        .inputs
        .insert("_after".into(), "f:b".into());
    let mut c = Coordinator::new();
    c.load_phase(&phase, &HashMap::new());
    let a = |k: usize| id_of(&c, &format!("f:a[k={k:05}]"));
    let b = |k: usize| id_of(&c, &format!("f:b[k={k:05}]"));
    let (a0, a1, a2, b0, b1, b2) = (a(0), a(1), a(2), b(0), b(1), b(2));
    assert_eq!(c.ready_count(), 3);
    for _ in 0..3 {
        c.next_ready().unwrap();
    }

    c.on_item_completed(a0);
    assert_eq!(
        c.ready_items().collect::<Vec<_>>(),
        vec![b0],
        "b[0] reads a[0] only"
    );
    c.on_item_completed(a1);
    assert_eq!(c.ready_count(), 2);
    assert_eq!(
        c.on_item_failed(a2, "boom".into(), std::time::Duration::ZERO),
        FailureAction::Failed
    );
    let mut ready: Vec<ItemId> = std::iter::from_fn(|| c.next_ready()).collect();
    ready.sort_by_key(|id| id.0);
    assert_eq!(ready, vec![b0, b1]);
    assert!(c.skipped_items().contains(&b2));

    c.on_item_completed(b0);
    assert_eq!(
        c.ready_count(),
        0,
        "c waits for b[1] although it reads nothing"
    );
    c.on_item_completed(b1);
    assert_eq!(c.ready_count(), 3);
    while let Some(id) = c.next_ready() {
        c.on_item_completed(id);
    }
    assert!(c.is_finished());
}

/// #461: skipping a failed key's dependent used to scan the whole ready queue, so half of
/// N keys failing while the other half waited cost about N²/4 queue touches. Counts queue
/// operations, not wall time, and checks the skipped set: exactly the keys that read a
/// failed key.
#[test]
fn skipping_dependents_of_many_failed_keys_is_linear_in_the_keys() {
    let ops = |n: usize| {
        let phase = partition_stream(&keys(n), &[("f:a", None), ("f:b", Some("f:a"))]);
        let mut c = Coordinator::new();
        assert_eq!(c.load_phase(&phase, &HashMap::new()), 2 * n);
        // Lease the first half of a's keys and fail them while the second half is queued.
        let leased: Vec<ItemId> = (0..n / 2).map(|_| c.next_ready().unwrap()).collect();
        assert_eq!(c.ready_count(), n - n / 2);
        for &id in &leased {
            assert_eq!(
                c.on_item_failed(id, "boom".into(), std::time::Duration::ZERO),
                FailureAction::Failed
            );
        }
        assert_eq!(c.ready_count(), n - n / 2, "only b's keys are skipped");
        while let Some(id) = c.next_ready() {
            c.on_item_completed(id);
        }
        assert!(c.is_finished());

        let display = |id: &ItemId| c.item(*id).step_id.display();
        let mut failed: Vec<String> = leased.iter().map(display).collect();
        failed.sort();
        let mut skipped: Vec<String> = c.skipped_items().iter().map(display).collect();
        skipped.sort();
        let expected: Vec<String> = failed.iter().map(|a| a.replacen("f:a", "f:b", 1)).collect();
        assert_eq!(
            skipped, expected,
            "a failed key skips only the key that reads it"
        );
        assert_eq!(c.done_count(), 2 * (n - n / 2));
        c.ready.ops
    };
    let (small, large) = (ops(1_000), ops(10_000));
    assert!(
        large <= 5 * 10_000,
        "{large} queue operations for 10,000 keys"
    );
    assert!(
        large <= 11 * small,
        "queue operations grew from {small} to {large} for ten times the keys"
    );
}

#[test]
fn a_recorded_output_is_found_by_its_display_id() {
    let mut c = Coordinator::new();
    c.load_phase(
        &partition_stream(&keys(2), &[("f:a", None)]),
        &HashMap::new(),
    );
    let a1 = id_of(&c, "f:a[k=00001]");
    c.next_ready();
    c.next_ready();
    c.on_item_completed(a1);
    c.record_output(a1, tests_artifact("/x"));
    assert_eq!(
        c.output_for_display("f:a[k=00001]")
            .map(|a| a.path.as_str()),
        Some("/x")
    );
    assert!(c.output_for_display("f:a[k=00000]").is_none());
}

#[test]
fn load_phase_assigns_run_hashes_per_item_and_partition() {
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::{PartitionKey, StepId};

    let pk_a = PartitionKey::from(HashMap::from([("t".to_string(), "A".to_string())]));
    let pk_b = PartitionKey::from(HashMap::from([("t".to_string(), "B".to_string())]));

    let mut plain_hashes = HashMap::new();
    plain_hashes.insert("f:plain".to_string(), "hash-plain".to_string());
    let mut part_hashes = HashMap::new();
    part_hashes.insert("f:part[t=A]".to_string(), "hash-a".to_string());
    part_hashes.insert("f:part[t=B]".to_string(), "hash-b".to_string());

    let mk = |name: &str, hashes: HashMap<String, String>, pks: Vec<PartitionKey>| StreamStep {
        step_id: StepId::unpartitioned(name),
        kind: barca_model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function(
            "f",
            name.rsplit(':').next().unwrap(),
        )),
        inputs: HashMap::new(),
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: hashes,
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: pks,
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    };

    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![
                mk("f:plain", plain_hashes, vec![]),
                mk("f:part", part_hashes, vec![pk_a, pk_b]),
            ],
        }],
    };

    let mut c = Coordinator::new();
    let loaded = c.load_phase(&phase, &HashMap::new());
    assert_eq!(loaded, 3);

    let mut seen: Vec<(String, Option<String>)> = Vec::new();
    while let Some(id) = c.next_ready() {
        let item = c.item(id);
        seen.push((item.step_id.display(), item.spec.run_hash.clone()));
        c.on_item_completed(id);
    }
    seen.sort();
    assert_eq!(
        seen,
        vec![
            ("f:part[t=A]".to_string(), Some("hash-a".to_string())),
            ("f:part[t=B]".to_string(), Some("hash-b".to_string())),
            ("f:plain".to_string(), Some("hash-plain".to_string())),
        ]
    );
}

/// A partition key keeps no copy of its keyword arguments or of its dict source's value
/// (#655): both are made from its key when it is dispatched, and the worker gets what it got
/// when they were stored per key.
#[test]
fn a_partition_key_is_dispatched_with_its_values_and_its_keyed_input() {
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::keyed::{KeyedSource, StepKeyed};
    use barca_model::{PartitionKey, StepId};

    let pk = |r: &str| PartitionKey::from(HashMap::from([("retailer".to_string(), r.to_string())]));
    let source = |param: Option<&str>| KeyedSource {
        dim: "retailer".to_string(),
        source_id: "f:versions".to_string(),
        path: "artifacts/versions/h.json".to_string(),
        param: param.map(str::to_string),
        hashes: Default::default(),
    };
    let step = StreamStep {
        step_id: StepId::unpartitioned("f:cleaned"),
        kind: barca_model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function("f", "cleaned")),
        inputs: HashMap::new(),
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: HashMap::new(),
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: vec![pk("r1"), pk("r2")],
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: StepKeyed {
            // A source without a parameter gives the step its keys and no value.
            sources: Some(std::sync::Arc::new(vec![
                source(Some("versions")),
                source(None),
            ])),
            ..Default::default()
        },
    };
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![step],
        }],
    };
    let mut c = Coordinator::new();
    assert_eq!(c.load_phase(&phase, &HashMap::new()), 2);
    // One copy of what the keys share, not one per key.
    let first = c.item(id_of(&c, "f:cleaned[retailer=r1]"));
    let second = c.item(id_of(&c, "f:cleaned[retailer=r2]"));
    assert!(std::sync::Arc::ptr_eq(&first.spec.node, &second.spec.node));
    for key in ["r1", "r2"] {
        let item = c.item(id_of(&c, &format!("f:cleaned[retailer={key}]")));
        let frame = crate::runtime::python::frame::build_step_json(&crate::io_loop::work_of(
            item, &c, None,
        ));
        assert_eq!(frame["direct_kwargs"], serde_json::json!({"retailer": key}));
        assert_eq!(
            frame["inputs"],
            serde_json::json!({"versions": {
                "_keyed": true, "path": "artifacts/versions/h.json", "key": key,
            }})
        );
    }
}

/// Regression test for a bug where a partitioned consumer's data dependency
/// on its partitioned producer is silently dropped when the producer's
/// partition instance is loaded into the coordinator *after* the
/// consumer's — which is exactly what `dispatch::expand_pending_partitions`'s
/// load-balancing bin-packing can produce for dynamic (`partitions_from`)
/// partitions, since it distributes partition-key chunks across streams by
/// size alone, with no awareness of cross-step data dependencies.
///
/// `load_phase` wires each partitioned item's deps by looking up its
/// upstream in `node_to_item`, which is only populated for items already
/// visited by the `for stream { for step { .. } }` walk — so stream order
/// must never matter for correctness, only for scheduling. This phase
/// deliberately interleaves `fetch`/`enrich` partition instances across
/// streams so that two of the three `enrich` instances are loaded *before*
/// the `fetch` instance they depend on.
#[test]
fn load_phase_wires_partition_aligned_deps_regardless_of_stream_order() {
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::{PartitionKey, StepId};

    let pk = |k: &str| PartitionKey::from(HashMap::from([("t".to_string(), k.to_string())]));

    let mk = |name: &str, inputs: HashMap<String, String>, pks: Vec<PartitionKey>| StreamStep {
        step_id: StepId::unpartitioned(name),
        kind: barca_model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function(
            "f",
            name.rsplit(':').next().unwrap(),
        )),
        inputs,
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: HashMap::new(),
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: pks,
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    };

    let no_inputs = HashMap::new();
    let enrich_inputs = HashMap::from([("data".to_string(), "f:fetch".to_string())]);

    // Interleaved like a real bin-packing result: enrich[B] and enrich[C]
    // are loaded in streams that precede the stream loading fetch[B] and
    // fetch[C] respectively. Only enrich[A] follows fetch[A].
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![
            WorkerStream {
                stream_id: "w0".to_string(),
                steps: vec![
                    mk("f:fetch", no_inputs.clone(), vec![pk("A")]),
                    mk("f:enrich", enrich_inputs.clone(), vec![pk("B")]),
                ],
            },
            WorkerStream {
                stream_id: "w1".to_string(),
                steps: vec![
                    mk("f:fetch", no_inputs.clone(), vec![pk("B")]),
                    mk("f:enrich", enrich_inputs.clone(), vec![pk("C")]),
                ],
            },
            WorkerStream {
                stream_id: "w2".to_string(),
                steps: vec![
                    mk("f:fetch", no_inputs, vec![pk("C")]),
                    mk("f:enrich", enrich_inputs, vec![pk("A")]),
                ],
            },
        ],
    };

    let mut c = Coordinator::new();
    let loaded = c.load_phase(&phase, &HashMap::new());
    assert_eq!(loaded, 6);

    for k in ["A", "B", "C"] {
        let fetch_id = format!("f:fetch[t={k}]");
        let enrich_id = format!("f:enrich[t={k}]");
        let fetch_item = c
            .items
            .values()
            .find(|it| it.step_id.display() == fetch_id)
            .unwrap_or_else(|| panic!("{fetch_id} not loaded"));
        let enrich_item = c
            .items
            .values()
            .find(|it| it.step_id.display() == enrich_id)
            .unwrap_or_else(|| panic!("{enrich_id} not loaded"));

        assert!(
            enrich_item
                .deps
                .iter()
                .any(|d| d.upstream == fetch_item.id && d.kind == DepKind::Data),
            "{enrich_id} is missing its Data dependency on {fetch_id} — \
                 stream order must not affect partition-aligned dependency wiring"
        );
    }
}

/// Regression test for #170: a partitioned step whose upstream is UNpartitioned and loaded
/// in the same phase must resolve that input to the upstream's own id. `load_phase` used to
/// point every partitioned step's `upstream_inputs` at the partition-aligned id
/// (`f:multiplier[k=a]`), which no item ever produces, so the worker was called without the
/// argument (`TypeError: leaf() missing 1 required positional argument: 'm'`).
#[test]
fn load_phase_resolves_unpartitioned_upstream_of_partitioned_step() {
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::{PartitionKey, StepId};

    let pk = |k: &str| PartitionKey::from(HashMap::from([("k".to_string(), k.to_string())]));
    let mk = |name: &str, inputs: HashMap<String, String>, pks: Vec<PartitionKey>| StreamStep {
        step_id: StepId::unpartitioned(name),
        kind: barca_model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function(
            "f",
            name.rsplit(':').next().unwrap(),
        )),
        inputs,
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: HashMap::new(),
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: pks,
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    };

    // Unpartitioned producer + partitioned producer + partitioned consumer of both.
    let consumer_inputs = HashMap::from([
        ("m".to_string(), "f:multiplier".to_string()),
        ("f".to_string(), "f:fetch".to_string()),
    ]);
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![
                mk("f:multiplier", HashMap::new(), vec![]),
                mk("f:fetch", HashMap::new(), vec![pk("a"), pk("b")]),
                mk("f:leaf", consumer_inputs, vec![pk("a"), pk("b")]),
            ],
        }],
    };

    let mut c = Coordinator::new();
    assert_eq!(c.load_phase(&phase, &HashMap::new()), 5);

    let id_of = |c: &Coordinator, display: &str| {
        c.items
            .values()
            .find(|it| it.step_id.display() == display)
            .unwrap_or_else(|| panic!("{display} not loaded"))
            .id
    };
    let multiplier = id_of(&c, "f:multiplier");
    for k in ["a", "b"] {
        let leaf = c.item(id_of(&c, &format!("f:leaf[k={k}]")));
        assert_eq!(
            leaf.spec.upstream_inputs.get("m").map(String::as_str),
            Some("f:multiplier"),
            "leaf[k={k}] must read the unpartitioned multiplier's own artifact"
        );
        assert_eq!(
            leaf.spec.upstream_inputs.get("f").cloned(),
            Some(format!("f:fetch[k={k}]")),
            "leaf[k={k}] must read its own partition of fetch"
        );
        assert!(
            leaf.deps
                .iter()
                .any(|d| d.upstream == multiplier && d.kind == DepKind::Data)
        );
    }
}

/// Regression test for #93: a `collect()` consumer's cross-phase fan-in
/// input must resolve to *every* partition artifact, not just the first
/// (`ProvidedInput::Collected(orefs).first()` silently truncated the list
/// to one partition's value). Since #97's planner fix, a collect()
/// consumer always lands in a phase after its producer, so this is the
/// only path fan-in resolution takes — `provided` is exactly what
/// `dispatch::build_provided_inputs` hands `load_phase` for a prior
/// phase's completed outputs.
#[test]
fn load_phase_delivers_full_collected_list_cross_phase() {
    use barca_compile::dispatch::{OutputRef, ProvidedInput};
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::StepId;

    let step = StreamStep {
        step_id: StepId::unpartitioned("f:sink"),
        kind: barca_model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function("f", "sink")),
        inputs: HashMap::from([("data".to_string(), "f:source".to_string())]),
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: HashMap::new(),
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: vec![],
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    };
    let phase = Phase {
        reason: PhaseReason::FanIn {
            node_id: "f:sink".to_string(),
        },
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![step],
        }],
    };

    let oref_a = OutputRef {
        path: "f--source_key_a.json".to_string(),
        format: "json".to_string(),
        size_bytes: 10,
        elapsed_seconds: None,
        content_hash: None,
    };
    let oref_b = OutputRef {
        path: "f--source_key_b.json".to_string(),
        format: "json".to_string(),
        size_bytes: 12,
        elapsed_seconds: None,
        content_hash: None,
    };
    let refs = std::sync::Arc::new(vec![oref_a.clone(), oref_b.clone()]);
    let provided = HashMap::from([(
        "f:source".to_string(),
        ProvidedInput::Collected(refs.clone()),
    )]);

    let mut c = Coordinator::new();
    let loaded = c.load_phase(&phase, &provided);
    assert_eq!(loaded, 1);

    let item = c
        .items
        .values()
        .find(|it| it.step_id.display() == "f:sink")
        .unwrap();
    assert!(
        !item.spec.dag_inputs.contains_key("data"),
        "a collected param must not be truncated into dag_inputs as a single path"
    );
    assert!(std::sync::Arc::ptr_eq(
        &refs,
        &item.spec.collected_inputs["data"]
    ));
    assert_eq!(
        item.spec.collected_inputs.get("data").map(|v| v.as_slice()),
        Some([oref_a, oref_b].as_slice())
    );
}

/// #1411: a key of a partitioned step that `collect()`s an upstream with the same keys takes
/// the list of every key, also when its own key of the upstream is provided (another input
/// of the step reads it key for key). It used to take its own key's artifact for both.
#[test]
fn load_phase_gives_each_key_the_whole_list_of_what_it_collects() {
    use barca_compile::dispatch::{OutputRef, ProvidedInput};
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::{PartitionKey, StepId};

    let oref = |key: &str| OutputRef {
        path: format!("f--source_key_{key}.json"),
        format: "json".to_string(),
        size_bytes: 10,
        elapsed_seconds: None,
        content_hash: None,
    };
    let keys = ["a", "b"];
    let step = StreamStep {
        step_id: StepId::unpartitioned("f:reader"),
        kind: barca_model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function("f", "reader")),
        inputs: HashMap::from([
            ("own".to_string(), "f:source".to_string()),
            ("all".to_string(), "f:source".to_string()),
        ]),
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: HashMap::new(),
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: keys
            .iter()
            .map(|k| PartitionKey::from(HashMap::from([("k".to_string(), k.to_string())])))
            .collect(),
        ranged_inputs: Default::default(),
        collected_inputs: ["all".to_string()].into(),
        keyed: Default::default(),
    };
    let phase = Phase {
        reason: PhaseReason::FanIn {
            node_id: "f:reader".to_string(),
        },
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![step],
        }],
    };
    let refs = std::sync::Arc::new(vec![oref("a"), oref("b")]);
    let provided = HashMap::from([
        (
            "f:source".to_string(),
            ProvidedInput::Collected(refs.clone()),
        ),
        (
            "f:source[k=a]".to_string(),
            ProvidedInput::Single(oref("a")),
        ),
        (
            "f:source[k=b]".to_string(),
            ProvidedInput::Single(oref("b")),
        ),
    ]);

    let mut c = Coordinator::new();
    assert_eq!(c.load_phase(&phase, &provided), 2);
    for key in keys {
        let item = c
            .items
            .values()
            .find(|it| it.step_id.display() == format!("f:reader[k={key}]"))
            .unwrap();
        assert!(
            std::sync::Arc::ptr_eq(&refs, &item.spec.collected_inputs["all"]),
            "key {key} collects every key, in one list shared by the keys"
        );
        assert!(!item.spec.dag_inputs.contains_key("all"), "key {key}");
        assert_eq!(
            item.spec.dag_inputs.get("own"),
            Some(&format!("f--source_key_{key}.json")),
            "the key-for-key input beside it"
        );
        assert_eq!(item.spec.upstream_inputs["all"], "f:source");
        assert_eq!(
            item.spec.upstream_inputs["own"],
            format!("f:source[k={key}]")
        );
    }
}

// ─── Capacity (#436) ────────────────────────────────────────────────────

fn weighted(name: &str, weight: u32) -> ItemSpec {
    let mut spec = spec(name);
    spec.node_mut().weight = weight;
    spec
}

#[test]
fn a_weight_above_the_capacity_counts_as_all_of_it() {
    // A sensor that is not counted (#1160) takes nothing, whatever is running.
    assert_eq!(effective_weight(0, 4), 0);
    assert!(fits(4, 0, 4));
    assert_eq!(effective_weight(1, 4), 1);
    assert_eq!(effective_weight(3, 4), 3);
    assert_eq!(effective_weight(9, 4), 4);
    assert!(fits(2, 2, 4));
    assert!(!fits(3, 2, 4));
    // Too heavy for the capacity: it starts when nothing runs, and then only it runs.
    assert!(fits(0, 9, 4));
    assert!(!fits(1, 9, 4));
    assert!(!fits(4, 1, 4));
}

/// Start what fits from the head of the queue, as the pool does; returns what started.
fn admit(c: &mut Coordinator, running: &mut u32, capacity: u32) -> Vec<ItemId> {
    let mut started = Vec::new();
    while c.head_fits(*running, capacity) {
        let id = c.next_ready().unwrap();
        *running += effective_weight(c.item(id).spec.weight, capacity);
        started.push(id);
    }
    started
}

#[test]
fn three_heavy_items_run_two_at_a_time_under_a_capacity_of_four() {
    let mut c = Coordinator::new();
    let heavy: Vec<ItemId> = ["h1", "h2", "h3"]
        .iter()
        .map(|n| c.add_item(dummy_step_id(n), weighted(n, 2), vec![]))
        .collect();
    let mut running = 0;
    assert_eq!(admit(&mut c, &mut running, 4), heavy[..2]);
    c.on_item_completed(heavy[0]);
    running -= 2;
    assert_eq!(admit(&mut c, &mut running, 4), heavy[2..]);
}

/// A heavy item waiting for room is not overtaken by lighter items queued after it, or a
/// stream of light work could keep it waiting for the rest of the run.
#[test]
fn a_heavy_item_starts_before_the_light_ones_queued_behind_it() {
    let mut c = Coordinator::new();
    let l1 = c.add_item(dummy_step_id("l1"), spec("l1"), vec![]);
    let l2 = c.add_item(dummy_step_id("l2"), spec("l2"), vec![]);
    let heavy = c.add_item(dummy_step_id("h"), weighted("h", 2), vec![]);
    let l3 = c.add_item(dummy_step_id("l3"), spec("l3"), vec![]);
    let mut running = 0;
    assert_eq!(admit(&mut c, &mut running, 2), vec![l1, l2]);

    // One slot frees: the heavy item does not fit yet, and l3 waits behind it.
    c.on_item_completed(l1);
    running -= 1;
    assert_eq!(admit(&mut c, &mut running, 2), vec![]);
    // A light item made ready now queues behind it too.
    let l4 = c.add_item(dummy_step_id("l4"), spec("l4"), vec![]);
    assert_eq!(admit(&mut c, &mut running, 2), vec![]);

    c.on_item_completed(l2);
    running -= 1;
    assert_eq!(admit(&mut c, &mut running, 2), vec![heavy]);
    c.on_item_completed(heavy);
    running -= 2;
    assert_eq!(admit(&mut c, &mut running, 2), vec![l3, l4]);
}

#[test]
fn parallel_branches_take_the_weight_of_the_step_that_called_parallel() {
    let mut c = Coordinator::new();
    let parent = c.add_item(dummy_step_id("p"), weighted("p", 3), vec![]);
    c.next_ready();
    let (_, children) = c.on_parallel_requested(parent, vec![branch("c0"), branch("c1")]);
    for child in children {
        assert_eq!(c.item(child).spec.weight, 3);
    }
}

#[test]
fn every_partition_key_takes_its_nodes_weight() {
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::{PartitionKey, StepId};

    let pk = |k: &str| PartitionKey::from(HashMap::from([("k".to_string(), k.to_string())]));
    let step = StreamStep {
        step_id: StepId::unpartitioned("f:heavy"),
        kind: barca_model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function("f", "heavy")),
        inputs: HashMap::new(),
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: HashMap::new(),
        timeout_seconds: 300,
        retries: 1,
        weight: 2,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: vec![pk("a"), pk("b"), pk("c")],
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    };
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![step],
        }],
    };
    let mut c = Coordinator::new();
    assert_eq!(c.load_phase(&phase, &HashMap::new()), 3);
    assert!(c.items.values().all(|it| it.spec.weight == 2));
    // Under a capacity of 4, two keys at a time.
    let mut running = 0;
    assert_eq!(admit(&mut c, &mut running, 4).len(), 2);
}

#[test]
fn a_fresh_retry_is_one_attempt_beyond_retries_once() {
    let mut c = Coordinator::new();
    let a = c.add_item(dummy_step_id("a"), spec("a"), vec![]); // retries=1 → no retry
    c.next_ready();
    assert!(c.grant_fresh_retry(a));
    assert_eq!(
        c.on_item_failed(a, "invalidated".into(), std::time::Duration::ZERO),
        FailureAction::RetryNow
    );
    assert_eq!(c.next_ready(), Some(a));
    // The second attempt's worker says the same: nothing more is granted, and it fails.
    assert!(!c.grant_fresh_retry(a));
    assert_eq!(
        c.on_item_failed(a, "invalidated".into(), std::time::Duration::ZERO),
        FailureAction::Failed
    );
    assert!(c.is_finished());
}

#[test]
fn worker_failure_diagnostics_keep_first_cause_with_bounded_copies() {
    use barca_model::run_explain::{WORKER_ERROR_BYTES, WORKER_FAILURE_LIMIT};
    let mut c: Coordinator = Coordinator::new();
    c.record_worker_failure(ItemId(0), "original");
    c.record_worker_failure(ItemId(0), "secondary");
    for n in 1..WORKER_FAILURE_LIMIT + 10 {
        c.record_worker_failure(ItemId(n as u64), &"x".repeat(WORKER_ERROR_BYTES * 2));
    }
    assert_eq!(c.worker_failures().len(), WORKER_FAILURE_LIMIT);
    assert_eq!(c.worker_failures()[&ItemId(0)], "original");
    assert!(
        c.worker_failures()
            .values()
            .all(|error| error.len() <= WORKER_ERROR_BYTES)
    );
}

/// #1160: a sensor is a poll, not a load. Without a `weight=` above 1 it does not count against
/// the capacity, so `capacity = 1` does not make a run poll its sensors one at a time; a sensor
/// that declares a weight counts as any step does.
#[test]
fn a_sensor_without_a_weight_is_not_counted_against_the_capacity() {
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::{NodeKind, StepId};

    let step = |name: &str, kind: NodeKind, weight: u32| StreamStep {
        step_id: StepId::unpartitioned(format!("f:{name}")),
        kind,
        invoke: std::sync::Arc::new(barca_model::python_content::function("f", name)),
        inputs: HashMap::new(),
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: HashMap::new(),
        timeout_seconds: 300,
        retries: 0,
        weight,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: vec![],
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    };
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![
                step("s1", NodeKind::Sensor, 1),
                step("s2", NodeKind::Sensor, 1),
                step("s3", NodeKind::Sensor, 1),
                step("heavy_sensor", NodeKind::Sensor, 2),
                step("a", NodeKind::Asset, 1),
            ],
        }],
    };
    let mut c = Coordinator::new();
    c.load_phase(&phase, &HashMap::new());
    let weight = |c: &Coordinator, name: &str| c.item(id_of(c, &format!("f:{name}"))).spec.weight;
    assert_eq!(weight(&c, "s1"), 0);
    assert_eq!(weight(&c, "heavy_sensor"), 2);
    assert_eq!(weight(&c, "a"), 1);
    // Under a capacity of 1 with nothing running, every uncounted sensor is admitted; the
    // sensor with a weight is not admitted beside a running step.
    let mut running = 1;
    let started = admit(&mut c, &mut running, 1);
    assert_eq!(started.len(), 3, "the three uncounted sensors");
    assert_eq!(running, 1, "they took nothing");
}

/// Two loads into one coordinator (#1192): each node of each load closes on its own when all
/// of its keys are terminal, a failed key and the key it blocks included, and a load's items
/// go when the run releases them while the other load's stay.
#[test]
fn a_node_closes_when_its_keys_are_terminal_and_a_load_is_released_alone() {
    use barca_compile::planner::{Phase, PhaseReason, StreamStep, WorkerStream};
    use barca_model::{PartitionKey, StepId};

    let pk = |k: &str| PartitionKey::from(HashMap::from([("t".to_string(), k.to_string())]));
    let mk = |name: &str, inputs: HashMap<String, String>, pks: Vec<PartitionKey>| StreamStep {
        step_id: StepId::unpartitioned(name),
        kind: barca_model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function(
            "f",
            name.rsplit(':').next().unwrap(),
        )),
        inputs,
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes: HashMap::new(),
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: pks,
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    };
    let phase_of = |steps: Vec<StreamStep>| Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps,
        }],
    };

    let mut c = Coordinator::new();
    let first = phase_of(vec![
        mk("f:fetch", HashMap::new(), vec![pk("A"), pk("B")]),
        mk(
            "f:enrich",
            HashMap::from([("data".to_string(), "f:fetch".to_string())]),
            vec![pk("A"), pk("B")],
        ),
    ]);
    assert_eq!(c.load_phase(&first, &HashMap::new()), 4);
    let tags: HashMap<String, Tag> = c
        .take_loaded()
        .into_iter()
        .map(|(tag, node)| (node, tag))
        .collect();
    assert_eq!(tags.len(), 2);
    assert!(c.take_loaded().is_empty());
    assert!(!c.has_closed());

    // A second load beside the first, before anything of the first is over.
    let second = phase_of(vec![mk("f:other", HashMap::new(), vec![])]);
    assert_eq!(c.load_phase(&second, &HashMap::new()), 1);
    let other = c.take_loaded()[0].0;

    let by_display = |c: &Coordinator, display: &str| {
        c.items
            .values()
            .find(|it| it.step_id.display() == display)
            .map(|it| it.id)
            .unwrap()
    };
    let take = |c: &mut Coordinator, id: ItemId| {
        let mut held = Vec::new();
        loop {
            let next = c.next_ready().expect("ready");
            if next == id {
                break;
            }
            held.push(next);
        }
        for h in held.into_iter().rev() {
            c.return_leased(h);
        }
    };

    // fetch[A] fails for good: enrich[A] is skipped with it. Neither node is over yet.
    let fetch_a = by_display(&c, "f:fetch[t=A]");
    take(&mut c, fetch_a);
    c.on_item_failed(fetch_a, "boom".into(), std::time::Duration::ZERO);
    assert!(!c.has_closed());
    assert!(c.was_skipped(by_display(&c, "f:enrich[t=A]")));

    // fetch[B] finishes: `fetch` is over, `enrich` still has a key to run.
    let fetch_b = by_display(&c, "f:fetch[t=B]");
    take(&mut c, fetch_b);
    c.record_output(fetch_b, tests_artifact("/a/fetch-b"));
    c.on_item_completed(fetch_b);
    assert_eq!(c.take_closed(), vec![tags["f:fetch"]]);
    assert_eq!(c.failure(fetch_a), Some("boom"));
    assert_eq!(
        c.output(fetch_b).map(|a| a.path.as_str()),
        Some("/a/fetch-b")
    );
    assert_eq!(c.items_of(tags["f:fetch"]).len(), 2);
    assert_eq!(c.open_tags(), {
        let mut open = vec![tags["f:enrich"], other];
        open.sort();
        open
    });

    let enrich_b = by_display(&c, "f:enrich[t=B]");
    take(&mut c, enrich_b);
    c.on_item_completed(enrich_b);
    assert_eq!(c.take_closed(), vec![tags["f:enrich"]]);

    // The first load is read: its items go, the second load's stay and still run.
    c.release(&[tags["f:fetch"], tags["f:enrich"]]);
    assert_eq!(c.items.len(), 1);
    assert!(c.done.is_empty() && c.failed.is_empty() && c.skipped.is_empty());
    assert!(!c.is_finished());
    let last = c.next_ready().expect("the second load's step");
    c.on_item_completed(last);
    assert_eq!(c.take_closed(), vec![other]);
    assert!(c.is_finished());
}

/// #1237: the run asks for the closed tags once for every node that ends, with every other
/// node of the load still open. Asking looks only at the tags made since it last asked (one
/// of them may have no item, and closes there), never at every open tag: 20,000 nodes ending
/// one by one are 20,000 tags looked at, not 200 million.
#[test]
fn asking_for_closed_tags_does_not_walk_the_open_ones() {
    let n = 20_000;
    let mut c = Coordinator::new();
    let items: Vec<ItemId> = (0..n)
        .map(|i| c.add_item(dummy_step_id(&format!("n{i}")), spec("n"), vec![]))
        .collect();
    let tags: Vec<Tag> = c.take_loaded().into_iter().map(|(tag, _)| tag).collect();
    assert_eq!(tags.len(), n);
    for (item, tag) in items.iter().zip(&tags) {
        assert!(c.next_ready().is_some());
        c.on_item_completed(*item);
        assert_eq!(c.take_closed(), vec![*tag]);
    }
    assert!(!c.has_open());
    assert_eq!(c.tag_work(), n as u64);

    // A tag that was given no item (every key of its node was left out) closes when asked.
    let empty = c.open_tag("left_out");
    let other = c.add_item(dummy_step_id("other"), spec("other"), vec![]);
    assert_eq!(c.take_closed(), vec![empty]);
    assert!(c.take_closed().is_empty());
    assert!(c.has_open());
    c.next_ready();
    c.on_item_completed(other);
    assert_eq!(c.take_closed().len(), 1);
    assert!(!c.has_open());
}

/// A `parallel()` branch counts toward its caller's node (#1192): the node is not over while
/// a branch runs.
#[test]
fn a_node_is_not_over_while_its_branches_run() {
    let mut c = Coordinator::new();
    let parent = c.add_item(dummy_step_id("a"), spec("a"), vec![]);
    let tag = c.take_loaded()[0].0;
    assert_eq!(c.next_ready(), Some(parent));
    let (_, children) = c.on_parallel_requested(parent, vec![branch("child")]);
    let child = c.next_ready().expect("the branch");
    assert_eq!(child, children[0]);
    c.on_item_completed(child);
    assert!(!c.has_closed());
    c.on_item_completed(parent);
    assert_eq!(c.take_closed(), vec![tag]);
    assert_eq!(c.items_of(tag), &[parent, child]);
}

/// #1192: a step loaded after its input was loaded reads it key for key. Each key waits for
/// its own key of the earlier load, takes that key's artifact when it ends, and still has it
/// after the earlier load is released.
#[test]
fn a_later_load_waits_for_its_own_keys_of_an_earlier_one() {
    let mut c = Coordinator::new();
    c.load_phase(
        &partition_stream(&keys(3), &[("f:a", None)]),
        &HashMap::new(),
    );
    let first: Vec<Tag> = c.take_loaded().into_iter().map(|(tag, _)| tag).collect();
    let a = |c: &Coordinator, k: usize| id_of(c, &format!("f:a[k={k:05}]"));
    let (a0, a1, a2) = (a(&c, 0), a(&c, 1), a(&c, 2));
    for _ in 0..3 {
        c.next_ready().unwrap();
    }
    c.record_output(a0, tests_artifact("/a0.json"));
    c.on_item_completed(a0);

    // `b` is loaded while `a[1]` and `a[2]` run: `b[0]` is ready with the artifact of `a[0]`.
    c.load_phase(
        &partition_stream(&keys(3), &[("f:b", Some("f:a"))]),
        &HashMap::new(),
    );
    let b = |c: &Coordinator, k: usize| id_of(c, &format!("f:b[k={k:05}]"));
    let (b0, b1, b2) = (b(&c, 0), b(&c, 1), b(&c, 2));
    assert_eq!(c.ready_items().collect::<Vec<_>>(), vec![b0]);
    assert_eq!(c.item(b0).spec.dag_inputs["data"], "/a0.json");

    c.record_output(a1, tests_artifact("/a1.json"));
    c.on_item_completed(a1);
    assert_eq!(c.ready_items().collect::<Vec<_>>(), vec![b0, b1]);
    // A key of the input that fails skips its own key of the reader, and no other.
    assert_eq!(
        c.on_item_failed(a2, "boom".into(), std::time::Duration::ZERO),
        FailureAction::Failed
    );
    assert!(c.skipped_items().contains(&b2));

    // The input's load is over and released: the reader's keys keep what they were handed.
    assert_eq!(c.take_closed(), first);
    c.release(&first);
    assert_eq!(c.item(b1).spec.dag_inputs["data"], "/a1.json");
    assert_eq!(c.next_ready(), Some(b0));
    assert_eq!(c.next_ready(), Some(b1));
    c.on_item_completed(b0);
    c.on_item_completed(b1);
    assert!(c.is_finished());
}

/// A reader loaded after a key of its input failed is skipped at once, with what reads it in
/// its own load, whichever of them was created first.
#[test]
fn a_reader_of_a_key_that_already_failed_is_skipped_when_it_is_loaded() {
    let mut c = Coordinator::new();
    c.load_phase(
        &partition_stream(&keys(2), &[("f:a", None)]),
        &HashMap::new(),
    );
    let a0 = id_of(&c, "f:a[k=00000]");
    let a1 = id_of(&c, "f:a[k=00001]");
    c.next_ready().unwrap();
    c.next_ready().unwrap();
    assert_eq!(
        c.on_item_failed(a0, "boom".into(), std::time::Duration::ZERO),
        FailureAction::Failed
    );
    // `c` is placed before `b`, which it reads, in the stream.
    let phase = partition_stream(&keys(2), &[("f:c", Some("f:b")), ("f:b", Some("f:a"))]);
    c.load_phase(&phase, &HashMap::new());
    let skipped = c.skipped_items();
    assert!(skipped.contains(&id_of(&c, "f:b[k=00000]")));
    assert!(skipped.contains(&id_of(&c, "f:c[k=00000]")));
    assert_eq!(c.ready_count(), 0);
    c.record_output(a1, tests_artifact("/a1.json"));
    c.on_item_completed(a1);
    assert_eq!(
        c.ready_items().collect::<Vec<_>>(),
        vec![id_of(&c, "f:b[k=00001]")]
    );
}

/// `f:a` loaded alone: `load_deferred` then loads `f:b` (each key reading its key of `f:a`)
/// beside it, its calls of `size` keys deferred and numbered from 5.
fn deferred_phase(n: usize) -> (Coordinator, Vec<String>) {
    let ks = keys(n);
    let mut c = Coordinator::new();
    c.load_phase(&partition_stream(&ks, &[("f:a", None)]), &HashMap::new());
    (c, ks)
}

fn load_deferred(c: &mut Coordinator, ks: &[String], size: usize) {
    c.defer_calls(vec![DeferredCalls {
        size,
        first_id: 5,
        members: ks.iter().map(|k| format!("f:b[k={k}]")).collect(),
    }]);
    c.require_calls(["f:b".to_string()].into_iter().collect(), 100);
    c.load_phase(
        &partition_stream(ks, &[("f:b", Some("f:a"))]),
        &HashMap::new(),
    );
    assert!(c.unassigned_calls().is_empty());
}

/// #1192: a call of `batch=N` is formed, and starts, when every key up to its last one is
/// known to run or not: it does not wait for the keys after it.
#[test]
fn a_deferred_call_is_formed_when_the_keys_up_to_its_last_are_known() {
    let (mut c, ks) = deferred_phase(5);
    let a = drain(&mut c);
    load_deferred(&mut c, &ks, 2);
    assert_eq!(c.ready_count(), 0);
    let done = |c: &mut Coordinator, i: usize| {
        let id = id_of(c, &a[i]);
        c.on_item_completed(id);
    };
    // The second key alone: the first is not known, so no call can be cut.
    done(&mut c, 1);
    assert_eq!(c.ready_count(), 0);
    assert!(c.take_formed_calls().is_empty());
    done(&mut c, 0);
    assert_eq!(drain(&mut c), ["f:b[k=00000]", "f:b[k=00001]"]);
    assert_eq!(
        c.take_formed_calls(),
        [(
            "b5".to_string(),
            vec!["f:b[k=00000]".to_string(), "f:b[k=00001]".to_string()]
        )]
    );
    assert!(c.same_call(id_of(&c, "f:b[k=00000]"), id_of(&c, "f:b[k=00001]")));
    // The third key's input fails: it takes no place, and the fourth waits for a second key.
    let third = id_of(&c, &a[2]);
    c.on_item_failed(third, "boom".into(), std::time::Duration::ZERO);
    done(&mut c, 3);
    assert_eq!(c.ready_count(), 0);
    done(&mut c, 4);
    assert_eq!(drain(&mut c), ["f:b[k=00003]", "f:b[k=00004]"]);
    assert_eq!(c.call_id(id_of(&c, "f:b[k=00004]")), Some("b6"));
    assert!(c.was_skipped(id_of(&c, "f:b[k=00002]")));
}

/// The last call holds what is left, once every key is known.
#[test]
fn the_last_deferred_call_holds_the_keys_that_are_left() {
    let (mut c, ks) = deferred_phase(3);
    let a = drain(&mut c);
    load_deferred(&mut c, &ks, 2);
    for d in &a {
        let id = id_of(&c, d);
        c.on_item_completed(id);
    }
    assert_eq!(drain(&mut c).len(), 3);
    let formed = c.take_formed_calls();
    assert_eq!(formed.len(), 2);
    assert_eq!(
        formed[1],
        ("b6".to_string(), vec!["f:b[k=00002]".to_string()])
    );
}

/// Inputs that ended before the reader was loaded count as they ended: done or failed.
#[test]
fn deferred_calls_count_inputs_that_were_over_before_the_load() {
    let (mut c, ks) = deferred_phase(4);
    let a = drain(&mut c);
    let first = id_of(&c, &a[0]);
    c.on_item_failed(first, "boom".into(), std::time::Duration::ZERO);
    for d in &a[1..3] {
        let id = id_of(&c, d);
        c.on_item_completed(id);
    }
    load_deferred(&mut c, &ks, 2);
    // k0 is out, k1 and k2 are a call at once; k3 waits for its input.
    assert_eq!(drain(&mut c), ["f:b[k=00001]", "f:b[k=00002]"]);
    let last = id_of(&c, &a[3]);
    c.on_item_completed(last);
    assert_eq!(drain(&mut c), ["f:b[k=00003]"]);
}

/// Whatever order the inputs end in and whichever of them fail, the calls are those of
/// `group_keys` over the keys that run: what a grouping made after every input was over gives.
#[test]
fn deferred_calls_are_the_calls_of_a_grouping_made_after_every_input_was_over() {
    let n = 7;
    for size in [2, 3, 7, 9] {
        for failing in 0u32..(1 << n) {
            // Two orders: as loaded, and from a different start each time.
            for rotate in [0, (failing as usize * 3 + 1) % n] {
                let (mut c, ks) = deferred_phase(n);
                let a = drain(&mut c);
                load_deferred(&mut c, &ks, size);
                for step in 0..n {
                    let i = (step + rotate) % n;
                    let id = id_of(&c, &a[i]);
                    if failing & (1 << i) != 0 {
                        c.on_item_failed(id, "boom".into(), std::time::Duration::ZERO);
                    } else {
                        c.on_item_completed(id);
                    }
                }
                let run: Vec<String> = (0..n)
                    .filter(|i| failing & (1 << i) == 0)
                    .map(|i| format!("k={}", ks[i]))
                    .collect();
                let expected: Vec<Vec<String>> =
                    crate::batch::group_keys(&run, &crate::batch::Grouping::Size(size), None)
                        .unwrap()
                        .into_iter()
                        .map(|call| call.iter().map(|&i| format!("f:b[{}]", run[i])).collect())
                        .collect();
                let mut formed = c.take_formed_calls();
                formed.sort();
                let ids: Vec<String> = (0..expected.len()).map(|i| format!("b{}", 5 + i)).collect();
                assert_eq!(
                    formed.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
                    ids
                );
                assert_eq!(
                    formed.into_iter().map(|(_, m)| m).collect::<Vec<_>>(),
                    expected,
                    "size {size}, failing {failing:b}, rotated {rotate}"
                );
                assert_eq!(drain(&mut c).len(), run.len());
            }
        }
    }
}

/// A deferred call is a call like any other once formed: its failed keys run again together.
#[test]
fn a_deferred_call_retries_its_failed_keys_in_smaller_calls() {
    let (mut c, ks) = deferred_phase(4);
    for d in drain(&mut c) {
        let id = id_of(&c, &d);
        c.on_item_completed(id);
    }
    load_deferred(&mut c, &ks, 4);
    let b = drain(&mut c);
    assert_eq!(b.len(), 4);
    for d in &b {
        let id = id_of(&c, d);
        c.on_item_failed(id, "x".into(), std::time::Duration::ZERO);
    }
    let again = drain(&mut c);
    assert_eq!(again.len(), 4);
    assert_eq!(c.call_id(id_of(&c, &again[0])), Some("b5-retry-0"));
    assert_eq!(c.call_id(id_of(&c, &again[3])), Some("b5-retry-1"));
}

#[test]
fn selected_terminal_keys_are_visible_before_their_node_closes() {
    let mut c = Coordinator::new();
    c.watch_settled(["f:feed".to_owned()]);
    c.load_phase(
        &partition_stream(&keys(2), &[("f:feed", None), ("f:other", None)]),
        &HashMap::new(),
    );
    let fast = id_of(&c, "f:feed[k=00000]");
    let other = id_of(&c, "f:other[k=00000]");
    // Completing a selected key does not close a tag that still has another key.
    c.on_item_completed(fast);
    assert!(!c.has_closed());
    assert!(c.has_settled());
    assert_eq!(c.take_settled(), vec![fast]);
    assert!(!c.has_settled());
    c.on_item_completed(other);
    assert!(!c.has_settled());
    assert!(c.holds("f:feed[k=00000]"));
}

#[test]
fn count_cut_members_wait_across_loads_and_cached_keys_take_no_place() {
    let ks = keys(5);
    let mut c = Coordinator::new();
    let group = c.begin_deferred_calls(2, 5, ks.len());
    c.append_deferred_members(
        group,
        ks[..4].iter().map(|k| format!("f:b[k={k}]")).collect(),
    );
    c.require_calls(["f:b".to_string()].into_iter().collect(), 100);
    for index in [1, 3] {
        c.load_phase(
            &partition_stream(&[ks[index].clone()], &[("f:b", None)]),
            &HashMap::new(),
        );
        assert!(c.take_formed_calls().is_empty());
        assert_eq!(c.ready_count(), 0);
    }
    c.omit_deferred_member("f:b[k=00000]");
    assert_eq!(c.ready_count(), 0);
    c.load_phase(
        &partition_stream(&[ks[2].clone()], &[("f:b", None)]),
        &HashMap::new(),
    );
    assert_eq!(drain(&mut c), ["f:b[k=00001]", "f:b[k=00002]"]);
    assert!(c.deferred_later.is_empty());
    assert_eq!(c.ready_count(), 0);
    c.append_deferred_members(group, vec!["f:b[k=00004]".into()]);
    c.omit_deferred_member("f:b[k=00004]");
    assert_eq!(drain(&mut c), ["f:b[k=00003]"]);
    assert!(c.deferred_later.is_empty());
    assert!(c.unassigned_calls().is_empty());
}
