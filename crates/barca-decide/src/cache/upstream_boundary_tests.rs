use super::*;
use barca_compile::planner::{ResourceConfig, StreamStep};

const STATIC: &str = r#"
from barca import asset, collect, partitions
@asset(partitions={"k": partitions(["a", "b", "c"])})
def part(k: str) -> str:
    return k
@asset(inputs={"values": collect(part)})
def report(values: list) -> int:
    return len(values)
"#;

fn planned(pool: usize) -> (Dag, Vec<Phase>) {
    let nodes = barca_python::parse::extract_nodes(STATIC, "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    let plan = barca_compile::planner::plan_from_dag(
        &dag,
        &ResourceConfig {
            pool_size: pool,
            concurrency_groups: HashMap::new(),
        },
    );
    (dag, plan.phases)
}
fn step(phases: &[Phase], base: &str) -> StreamStep {
    phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
        .find(|s| s.step_id.base_id() == base)
        .unwrap()
        .clone()
}
fn partial_hashes() -> HashMap<String, String> {
    HashMap::from([
        ("t.py:part[k=a]".into(), "hash-a".into()),
        ("t.py:part[k=c]".into(), "hash-c".into()),
    ])
}

#[tokio::test]
async fn partial_upstream_cannot_hit_a_persisted_partial_cache_row() {
    let (dag, phases) = planned(2);
    let consumer = step(&phases, "t.py:report");
    let mut state = DecideState {
        run_hashes: partial_hashes(),
        ..Default::default()
    };
    for phase in &phases {
        state.register_phase(phase);
    }
    let missing = "t.py:part[k=b]";
    assert!(!state.run_hashes.contains_key(missing));
    let definition = &dag
        .get_node("t.py:report")
        .unwrap()
        .fingerprint
        .definition_hash;
    let partial = compute_run_hash(
        definition,
        None,
        consumer.inputs.values(),
        &state.run_hashes,
        &HashMap::new(),
        None,
    );
    let mut complete = state.run_hashes.clone();
    complete.insert(missing.into(), "hash-b".into());
    let full = compute_run_hash(
        definition,
        None,
        consumer.inputs.values(),
        &complete,
        &HashMap::new(),
        None,
    );
    assert_ne!(partial, full);
    let dir = tempfile::tempdir().unwrap();
    let artifact = dir.path().join("incomplete.json");
    std::fs::write(&artifact, "2").unwrap();
    let output = OutputRef {
        path: artifact.display().to_string(),
        format: "json".into(),
        size_bytes: 1,
        elapsed_seconds: None,
        content_hash: None,
    };
    let db_path = dir.path().join("metadata.db").display().to_string();
    db::init_db(&db_path).await.unwrap();
    db::persist_outputs(
        &db_path,
        &HashMap::from([("t.py:report".into(), output.clone())]),
        &HashMap::from([("t.py:report".into(), partial.clone())]),
    )
    .await
    .unwrap();
    let cache = CacheReader::open(&db_path).await.unwrap();
    let result = decide_step(
        &dag,
        &CachePolicy::CacheAware,
        Some(&cache),
        &mut state,
        &consumer,
    )
    .await;
    let error = match result {
        Err(error) => error.to_string(),
        Ok(_) => panic!("partial upstream hashes must not reach the cache"),
    };
    assert!(
        error.contains("missing upstream run hash 't.py:part[k=b]'"),
        "{error}"
    );
    assert!(!state.run_hashes.contains_key("t.py:report"));
    assert!(!state.run_hashes.contains_key(missing));
    // The tempting row exists; refusal happens before a consumer hash/cache decision.
    assert_eq!(
        lookup_in(Some(&cache), "t.py:report", &partial)
            .await
            .unwrap()
            .path,
        output.path
    );
}
fn registered(phases: &[Phase]) -> DecideState {
    let mut state = DecideState::default();
    for phase in phases {
        state.register_phase(phase);
    }
    state
}

#[test]
fn missing_registration_and_wholly_absent_hashes_are_distinct() {
    let (_, phases) = planned(2);
    let consumer = step(&phases, "t.py:report");
    let error = DecideState::default()
        .require_upstream_hashes(&consumer)
        .unwrap_err()
        .to_string();
    assert!(error.contains("no registered expanded steps"), "{error}");
    let mut state = registered(&phases);
    let error = state
        .require_upstream_hashes(&consumer)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("no upstream run hashes are available; first missing 't.py:part[k=a]'"),
        "{error}"
    );
    state.run_hashes.insert("t.py:part[k=c]".into(), "c".into());
    let error = state
        .require_upstream_hashes(&consumer)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("missing upstream run hash 't.py:part[k=a]'"),
        "{error}"
    );
}

#[test]
fn recovery_subsets_cannot_shrink_manifest_and_new_keys_invalidate_completeness() {
    let (_, phases) = planned(1);
    let consumer = step(&phases, "t.py:report");
    let mut subset = phases.clone();
    for st in subset
        .iter_mut()
        .flat_map(|p| &mut p.streams)
        .flat_map(|s| &mut s.steps)
    {
        st.partition_keys.retain(|key| key.suffix() != "k=b");
    }
    // A legitimately selected subset defines its own complete manifest.
    let mut selected = registered(&subset);
    selected.run_hashes = partial_hashes();
    selected.require_upstream_hashes(&consumer).unwrap();
    assert!(selected.complete_upstreams.contains("t.py:part"));
    // Additional expanded identities invalidate that memo; subset registration cannot undo it.
    for phase in &phases {
        selected.register_phase(phase);
    }
    for phase in &subset {
        selected.register_phase(phase);
    }
    let error = selected
        .require_upstream_hashes(&consumer)
        .unwrap_err()
        .to_string();
    assert!(error.contains("t.py:part[k=b]"), "{error}");
    selected
        .run_hashes
        .insert("t.py:part[k=b]".into(), "b".into());
    selected.require_upstream_hashes(&consumer).unwrap();
}

#[tokio::test]
async fn complete_decisions_retain_hashes_across_worker_chunks() {
    let mut reference = None;
    for pool in [1, 2, 64] {
        let (dag, phases) = planned(pool);
        let mut state = DecideState::default();
        for phase in &phases {
            state.register_phase(phase);
            for (_, st) in in_dependency_order(&dag, phase) {
                decide_step(&dag, &CachePolicy::CacheAware, None, &mut state, st)
                    .await
                    .unwrap();
            }
        }
        let consumer = step(&phases, "t.py:report");
        let expected = compute_run_hash(
            &dag.get_node("t.py:report")
                .unwrap()
                .fingerprint
                .definition_hash,
            None,
            consumer.inputs.values(),
            state.run_hashes(),
            &HashMap::new(),
            None,
        );
        assert_eq!(state.run_hashes["t.py:report"], expected);
        let mut hashes: Vec<_> = state.run_hashes.into_iter().collect();
        hashes.sort();
        if let Some(previous) = &reference {
            assert_eq!(&hashes, previous);
        } else {
            reference = Some(hashes);
        }
    }
}

const DERIVED: &str = r#"
from barca import asset, collect, partitions_from
@asset()
def keys() -> list:
    return ["a", "b", "c"]
@asset(partitions={"k": partitions_from(keys)})
def part(k: str) -> str:
    return k
@asset(partitions={"k": partitions_from(keys)}, inputs={"part": part})
def aligned(k: str, part: str) -> str:
    return part
@asset(inputs={"values": collect(aligned)})
def report(values: list) -> int:
    return len(values)
"#;

fn derived(keys: &[&str], pool: usize) -> (Dag, Vec<Phase>) {
    let dag =
        barca_python::link::build(&barca_python::parse::extract_nodes(DERIVED, "t.py").unwrap())
            .unwrap();
    let plan = barca_compile::planner::plan_from_dag(
        &dag,
        &ResourceConfig {
            pool_size: pool,
            concurrency_groups: HashMap::new(),
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let artifact = dir.path().join("keys.json");
    std::fs::write(&artifact, serde_json::to_string(keys).unwrap()).unwrap();
    let outputs = HashMap::from([(
        "t.py:keys".into(),
        OutputRef {
            path: artifact.display().to_string(),
            format: "json".into(),
            size_bytes: 0,
            elapsed_seconds: None,
            content_hash: None,
        },
    )]);
    let phases = plan
        .phases
        .iter()
        .map(|phase| {
            barca_compile::dispatch::expand_pending_partitions(&dag, phase, &outputs, pool)
                .phase
                .unwrap_or_else(|| phase.clone())
        })
        .collect();
    (dag, phases)
}

#[tokio::test]
async fn aligned_key_present_does_not_allow_another_expanded_chunk_to_be_missing() {
    for pool in [1, 2, 64] {
        let (dag, phases) = derived(&["a", "b", "c"], pool);
        let mut state = registered(&phases);
        state.run_hashes = partial_hashes();
        state.run_hashes.insert("t.py:keys".into(), "keys".into());
        let consumer = step(&phases, "t.py:aligned");
        let error = match decide_step(
            &dag,
            &CachePolicy::RefreshAll {
                since: barca_model::time::now_secs_f64(),
            },
            None,
            &mut state,
            &consumer,
        )
        .await
        {
            Err(error) => error.to_string(),
            Ok(_) => panic!("partial chunk accepted"),
        };
        assert!(error.contains("t.py:part[k=b]"), "{error}");
        assert!(
            !state
                .run_hashes
                .keys()
                .any(|id| id.starts_with("t.py:aligned"))
        );
    }
}

#[tokio::test]
async fn expanded_previous_phases_and_zero_keys_preserve_actual_identities() {
    for keys in [vec!["a", "b", "c"], vec![]] {
        let mut reference = None;
        for pool in [1, 2, 64] {
            let (dag, phases) = derived(&keys, pool);
            let mut state = DecideState::default();
            for phase in &phases {
                state.register_phase(phase);
                for (_, st) in in_dependency_order(&dag, phase) {
                    decide_step(&dag, &CachePolicy::CacheAware, None, &mut state, st)
                        .await
                        .unwrap();
                }
            }
            if keys.is_empty() {
                assert_eq!(
                    state.expected_steps["t.py:part"],
                    BTreeSet::from(["t.py:part".into()])
                );
                assert!(state.run_hashes.contains_key("t.py:part"));
            }
            let mut hashes: Vec<_> = state.run_hashes.into_iter().collect();
            hashes.sort();
            if let Some(previous) = &reference {
                assert_eq!(&hashes, previous);
            } else {
                reference = Some(hashes);
            }
        }
    }
}
#[tokio::test]
async fn bracketed_canonical_paths_register_complete_partition_identities() {
    for file in [
        "pipeline[old].py",
        "folder[old]/pipeline.py",
        "folder[old]/pipeline[old].py",
    ] {
        let nodes = barca_python::parse::extract_nodes(STATIC, file).unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        let plan = barca_compile::planner::plan_from_dag(
            &dag,
            &ResourceConfig {
                pool_size: 2,
                concurrency_groups: HashMap::new(),
            },
        );
        let upstream = format!("{file}:part");
        let consumer_id = format!("{file}:report");
        let consumer = step(&plan.phases, &consumer_id);
        assert_eq!(consumer.inputs["values"], upstream);
        let mut state = registered(&plan.phases);
        for key in ["a", "c"] {
            state
                .run_hashes
                .insert(format!("{upstream}[k={key}]"), format!("hash-{key}"));
        }
        let error = state
            .require_upstream_hashes(&consumer)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("missing upstream run hash '{upstream}[k=b]'")),
            "{error}"
        );
        state
            .run_hashes
            .insert(format!("{upstream}[k=b]"), "hash-b".into());
        let expected = compute_run_hash(
            &dag.get_node(&consumer_id)
                .unwrap()
                .fingerprint
                .definition_hash,
            None,
            consumer.inputs.values(),
            state.run_hashes(),
            &HashMap::new(),
            None,
        );
        let (decided, _) = decide_step(&dag, &CachePolicy::CacheAware, None, &mut state, &consumer)
            .await
            .unwrap();
        assert_eq!(decided.run_hashes[&consumer_id], expected);
        assert!(state.complete_upstreams.contains(&upstream));
    }
}

const LEDGER: &str = r#"
from barca import asset, sensor
@asset(cutoff=True)
def a() -> int:
    return 1
@asset(cutoff=True, inputs={"a": a})
def b(a: int) -> int:
    return a + 1
@sensor()
def s() -> int:
    return 1
@asset(inputs={"s": s})
def c(s: int) -> int:
    return s
@asset(inputs={"c": c})
def d(c: int) -> int:
    return c
"#;

#[test]
fn cone_keys_are_the_run_hashes_a_run_computes_except_below_a_sensor() {
    let mut nodes = barca_python::parse::extract_nodes(LEDGER, "t.py").unwrap();
    // Exercise legacy run-hash IR directly, without exposing it in the frontend.
    for node in &mut nodes {
        if ["a", "b"].contains(&node.function_name.as_str()) {
            node.cutoff = false;
        }
    }
    let dag = barca_python::link::build(&nodes).unwrap();
    let phases = barca_compile::planner::plan_from_dag(
        &dag,
        &ResourceConfig {
            pool_size: 2,
            concurrency_groups: HashMap::new(),
        },
    )
    .phases;
    let keys: HashMap<String, String> = cone_keys(&dag, &phases).into_iter().collect();
    let mut ids: Vec<&str> = keys.keys().map(String::as_str).collect();
    ids.sort();
    // `s` is a sensor (never a cache hit) and its output is part of `c`'s and `d`'s hashes.
    assert_eq!(ids, ["t.py:a", "t.py:b"]);

    // The decisions of a run compute the same hashes.
    let mut state = DecideState::default();
    for phase in &phases {
        state.register_phase(phase);
        for (_, step) in in_dependency_order(&dag, phase) {
            if step.step_id.base_id() == "t.py:s" {
                state.sensor_outputs.insert("t.py:s".into(), "out".into());
            }
            hash_step(&dag, &mut state, step).unwrap();
        }
    }
    assert_eq!(keys["t.py:a"], state.run_hashes()["t.py:a"]);
    assert_eq!(keys["t.py:b"], state.run_hashes()["t.py:b"]);

    // Once the sensor has run, the phase that decides `c` asks for it.
    let mut state = DecideState::default();
    state.sensor_outputs.insert("t.py:s".into(), "out".into());
    let mut asked = Vec::new();
    for phase in &phases {
        state.register_phase(phase);
        asked.extend(phase_keys(&dag, phase, &state));
        for (_, step) in in_dependency_order(&dag, phase) {
            hash_step(&dag, &mut state, step).unwrap();
        }
    }
    let asked: HashMap<String, String> = asked.into_iter().collect();
    assert!(
        !asked.contains_key("t.py:s"),
        "sensors are never asked about"
    );
    for id in ["t.py:a", "t.py:b", "t.py:c", "t.py:d"] {
        assert_eq!(asked[id], state.run_hashes()[id], "{id}");
    }
}

#[tokio::test]
async fn a_registered_keywise_domain_decides_only_complete_aligned_keys() {
    let (dag, phases) = derived(&["a", "b", "c"], 1);
    let mut state = registered(&phases);
    state.run_hashes = partial_hashes();
    state.run_hashes.insert("t.py:keys".into(), "keys".into());
    let whole = step(&phases, "t.py:aligned");
    let phase = Phase {
        reason: barca_compile::planner::PhaseReason::Initial,
        streams: vec![barca_compile::planner::WorkerStream {
            stream_id: "keywise".into(),
            steps: vec![whole.clone()],
        }],
    };
    state.register_keywise_phase(&phase);
    let own = whole.with_keys(
        whole
            .partition_keys
            .iter()
            .filter(|key| key.suffix() == "k=a")
            .cloned()
            .collect(),
    );
    // Three positions can name one key. Their count cannot certify the full three-key input.
    let repeated = own.with_keys(vec![own.partition_keys[0].clone(); 3]);
    state
        .require_upstream_hashes_for(&repeated, Some(&dag))
        .unwrap();
    assert!(!state.complete_upstreams.contains("t.py:part"));
    assert_eq!(own.partition_keys.len(), 1);
    decide_step(&dag, &CachePolicy::CacheAware, None, &mut state, &own)
        .await
        .unwrap();
    assert!(state.run_hashes.contains_key("t.py:aligned[k=a]"));
    assert!(!state.complete_upstreams.contains("t.py:part"));
    let missing = whole.with_keys(
        whole
            .partition_keys
            .iter()
            .filter(|key| key.suffix() == "k=b")
            .cloned()
            .collect(),
    );
    assert!(
        decide_step(&dag, &CachePolicy::CacheAware, None, &mut state, &missing)
            .await
            .is_err()
    );
    assert!(!state.run_hashes.contains_key("t.py:aligned[k=b]"));
}

#[test]
fn whole_asset_refresh_evidence_is_constant_per_node_and_keeps_alignment_and_fan_in() {
    let (dag, phases) = planned(2);
    let consumer = step(&phases, "t.py:report");
    let mut held = DecideState::default();
    let mut windowed = DecideState::default();
    windowed.streamed.insert("t.py:part".into());
    windowed.uniform_refresh = true;
    for i in 0..100_000 {
        let id = format!("t.py:part[k={i}]");
        remember_refresh(&mut held, &id, "t.py:part", &RunReason::RefreshAll);
        remember_refresh(&mut windowed, &id, "t.py:part", &RunReason::RefreshAll);
    }
    assert_eq!(windowed.cascade_roots.len(), 1);
    assert_eq!(windowed.refreshed_ids.len(), 1);
    assert_eq!(held.cascade_roots.len(), 100_000);
    // A whole-input consumer has no current aligned hash; it reads any refreshed key.
    assert_eq!(
        stale_refresh_root(&dag, &windowed, &consumer, "t.py:report"),
        stale_refresh_root(&dag, &held, &consumer, "t.py:report")
    );
    // An aligned consumer reads the current window's hash. Its root is the same.
    for state in [&mut held, &mut windowed] {
        state
            .run_hashes
            .insert("t.py:part[k=99999]".into(), "hash".into());
    }
    assert_eq!(
        stale_refresh_root(&dag, &windowed, &consumer, "t.py:report[k=99999]"),
        stale_refresh_root(&dag, &held, &consumer, "t.py:report[k=99999]")
    );
    let policy = CachePolicy::RefreshSelective {
        names: vec!["part".into()],
        cascade: true,
        since: 0.0,
    };
    assert_eq!(
        refresh_reason(&dag, &policy, &windowed, &consumer, "t.py:report", true),
        refresh_reason(&dag, &policy, &held, &consumer, "t.py:report", true)
    );
}

#[test]
fn counted_refresh_reports_preserve_partial_and_accepted_time_successes() {
    let (dag, phases) = planned(1);
    let step = step(&phases, "t.py:part");
    let output = OutputRef {
        path: "artifact".into(),
        format: "json".into(),
        size_bytes: 1,
        elapsed_seconds: None,
        content_hash: None,
    };
    for cached_count in 0..=step.partition_keys.len() {
        for refreshed in [false, true] {
            for stale_root in [None, Some("upstream".to_string())] {
                let missing = step.partition_keys[cached_count..].to_vec();
                let refresh = (!missing.is_empty()).then_some(RunReason::RefreshAll);
                let counts = PartitionCounts {
                    cached: cached_count,
                    missing: missing.len(),
                    refresh: refresh.clone(),
                    refreshed,
                    stale_root: stale_root.clone(),
                };
                let counted = report_for_keys(
                    &dag,
                    &step,
                    None,
                    &counts,
                    missing.iter().map(|key| key.suffix()).collect(),
                );
                let held = report_for(
                    &dag,
                    &step,
                    &Decision::Partitioned {
                        cached: step.partition_keys[..cached_count]
                            .iter()
                            .map(|key| (key.display_id(&step.step_id.base), output.clone()))
                            .collect(),
                        missing,
                        refresh,
                        cutoff_stopped: false,
                        refreshed,
                        stale_root,
                    },
                    true,
                );
                assert_eq!(
                    serde_json::to_value(counted).unwrap(),
                    serde_json::to_value(held).unwrap()
                );
            }
        }
    }
}

const SAME_KEYS: &str = r#"
from barca import asset, collect, partitions
@asset(partitions={"k": partitions(["a", "b", "c"])})
def part(k: str) -> str:
    return k
@asset(inputs={"own": part}, partitions={"k": partitions(["a", "b", "c"])})
def each(k: str, own: str) -> str:
    return own
@asset(inputs={"every": collect(part)}, partitions={"k": partitions(["a", "b", "c"])})
def whole(k: str, every: list) -> int:
    return len(every)
@asset(inputs={"own": part, "every": collect(part)}, partitions={"k": partitions(["a", "b", "c"])})
def both(k: str, own: str, every: list) -> int:
    return len(every)
@asset(inputs={"every": collect(part)}, partitions={"k": partitions(["a", "q"])})
def other_keys(k: str, every: list) -> int:
    return len(every)
"#;

/// The run hashes of the readers of `part` when `part[k=b]` has the run hash `b`, at a pool
/// size: the hash of every other step is what a run computes.
fn reader_hashes(pool: usize, b: &str) -> HashMap<String, String> {
    let nodes = barca_python::parse::extract_nodes(SAME_KEYS, "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    let phases = barca_compile::planner::plan_from_dag(
        &dag,
        &ResourceConfig {
            pool_size: pool,
            concurrency_groups: HashMap::new(),
        },
    )
    .phases;
    let mut state = DecideState::default();
    for phase in &phases {
        state.register_phase(phase);
        for (_, step) in in_dependency_order(&dag, phase) {
            hash_step(&dag, &mut state, step).unwrap();
            if step.step_id.base_id() == "t.py:part"
                && state.run_hashes.contains_key("t.py:part[k=b]")
            {
                state.run_hashes.insert("t.py:part[k=b]".into(), b.into());
            }
        }
    }
    state.into_run_hashes()
}

/// #1411: `collect(part)` in a step with the keys of `part` hashed each key against its own
/// key of `part` alone, as for an ordinary input, so a change of `part[k=b]` left
/// `whole[k=a]` cached with a list it was never given. Every key of what a `collect()` reads
/// is part of the hash of every key that reads it; an ordinary input is still its own key.
#[test]
fn a_collect_of_an_upstream_with_the_same_keys_hashes_every_key_of_it() {
    let before = reader_hashes(2, "one");
    let after = reader_hashes(2, "two");
    for key in ["a", "b", "c"] {
        for reader in ["whole", "both"] {
            let id = format!("t.py:{reader}[k={key}]");
            assert_ne!(before[&id], after[&id], "{id} reads part[k=b]");
        }
    }
    for key in ["a", "q"] {
        let id = format!("t.py:other_keys[k={key}]");
        assert_ne!(before[&id], after[&id], "{id} reads part[k=b]");
    }
    assert_eq!(before["t.py:each[k=a]"], after["t.py:each[k=a]"]);
    assert_eq!(before["t.py:each[k=c]"], after["t.py:each[k=c]"]);
    assert_ne!(before["t.py:each[k=b]"], after["t.py:each[k=b]"]);
    // A key-for-key input beside the collect() is still part of the hash: `both` and
    // `whole` differ in definition anyway, so compare what each key of `both` adds.
    assert_ne!(before["t.py:both[k=a]"], before["t.py:both[k=b]"]);

    // The same hashes whatever the pool size cuts the keys into.
    for pool in [1, 3, 8] {
        assert_eq!(reader_hashes(pool, "one"), before, "pool size {pool}");
    }
}

/// #1411, an upstream with one key: its one token is also the whole list's, so the key that
/// collects it would hash as it did when it read that key alone, and the value 0.63.9 stored
/// (the key's own, where a list of one is due) would be served from cache. A key of a node
/// that collects a node with its own dimensions therefore never has the run hash 0.63.9 gave
/// it; a node of any other shape hashes as it did.
#[test]
fn a_key_that_collects_its_own_dimensions_does_not_keep_the_run_hash_of_0_63_9() {
    const ONE_KEY: &str = r#"
from barca import asset, collect, partitions
@asset(partitions={"k": partitions(["a"])})
def part(k: str) -> str:
    return k
@asset(inputs={"every": collect(part)}, partitions={"k": partitions(["a"])})
def whole(k: str, every: list) -> int:
    return len(every)
@asset(inputs={"every": collect(part)}, partitions={"d": partitions(["a"])})
def other_dimension(d: str, every: list) -> int:
    return len(every)
@asset(inputs={"own": part}, partitions={"k": partitions(["a"])})
def each(k: str, own: str) -> str:
    return own
@asset(inputs={"every": collect(part)})
def report(every: list) -> int:
    return len(every)
"#;
    let nodes = barca_python::parse::extract_nodes(ONE_KEY, "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    let phases = barca_compile::planner::plan_from_dag(
        &dag,
        &ResourceConfig {
            pool_size: 2,
            concurrency_groups: HashMap::new(),
        },
    )
    .phases;
    let mut state = DecideState::default();
    for phase in &phases {
        state.register_phase(phase);
        for (_, step) in in_dependency_order(&dag, phase) {
            hash_step(&dag, &mut state, step).unwrap();
        }
    }
    let hashes = state.into_run_hashes();
    // What 0.63.9 computed for each: the definition, the key, and the one token of `part`.
    let before = |name: &str, key: Option<&str>| {
        let definition = &dag
            .get_node(&format!("t.py:{name}"))
            .unwrap()
            .fingerprint
            .definition_hash;
        compute_run_hash(
            definition,
            key,
            ["t.py:part"].iter(),
            &hashes,
            &HashMap::new(),
            None,
        )
    };
    assert_ne!(hashes["t.py:whole[k=a]"], before("whole", Some("k=a")));
    assert_eq!(
        hashes["t.py:other_dimension[d=a]"],
        before("other_dimension", Some("d=a"))
    );
    assert_eq!(hashes["t.py:each[k=a]"], before("each", Some("k=a")));
    assert_eq!(hashes["t.py:report"], before("report", None));
}
