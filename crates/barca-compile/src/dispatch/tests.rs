use super::*;
use crate::planner::PhaseReason;
use barca_model::{NodeKind, PartitionKey, StepId};

/// A DAG without nodes: sources are found by name among the outputs.
fn no_dag() -> barca_model::dag::Dag {
    barca_python::link::build(&[]).unwrap()
}

fn test_output_ref(path: &str, format: &str) -> OutputRef {
    OutputRef {
        path: path.to_string(),
        format: format.to_string(),
        size_bytes: 100,
        elapsed_seconds: None,
        content_hash: None,
    }
}

fn reader_step(id: &str, param: &str, upstream: &str, ranged: bool) -> StreamStep {
    StreamStep {
        step_id: StepId::unpartitioned(id),
        kind: NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function("f", id)),
        inputs: HashMap::from([(param.to_string(), upstream.to_string())]),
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
        ranged_inputs: if ranged {
            [param.to_string()].into()
        } else {
            Default::default()
        },
        collected_inputs: Default::default(),
        keyed: Default::default(),
    }
}

#[test]
fn lazily_read_inputs_needs_every_consumer_lazy() {
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![
                reader_step("f:b", "x", "f:all_lazy", true),
                reader_step("f:c", "x", "f:all_lazy", true),
                reader_step("f:d", "x", "f:mixed", true),
                reader_step("f:e", "x", "f:mixed", false),
                reader_step("f:g", "x", "f:untyped", false),
                reader_step("f:h", "x", "f:dataset", false),
            ],
        }],
    };
    assert_eq!(
        lazily_read_inputs(&phase),
        HashSet::from(["f:all_lazy".to_string()])
    );
}

#[test]
fn readers_of_a_partitioned_upstream_name_it_by_base_id_so_one_eager_reader_wins() {
    // What the planner emits for a partitioned `f:up` read per key by a lazy step and an
    // eager step (or by an eager `collect()`): every reader's input is the base id.
    let per_key = |id: &str, ranged: bool| {
        let mut step = reader_step(id, "x", "f:up", ranged);
        step.partition_keys = ["a", "b"]
            .iter()
            .map(|k| PartitionKey::from_iter([("k".to_string(), k.to_string())]))
            .collect();
        step
    };
    let phase = |steps: Vec<StreamStep>| Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps,
        }],
    };
    let lazy_only = phase(vec![per_key("f:lazy", true)]);
    assert_eq!(
        lazily_read_inputs(&lazy_only),
        HashSet::from(["f:up".to_string()])
    );
    let mixed = phase(vec![per_key("f:lazy", true), per_key("f:eager", false)]);
    assert!(lazily_read_inputs(&mixed).is_empty());
    let eager_fan_in = phase(vec![
        per_key("f:lazy", true),
        reader_step("f:all", "xs", "f:up", false),
    ]);
    assert!(lazily_read_inputs(&eager_fan_in).is_empty());
}

#[test]
fn build_provided_inputs_direct_match() {
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::unpartitioned("f:b"),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function("f", "b")),
                inputs: HashMap::from([("a_val".to_string(), "f:a".to_string())]),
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
            }],
        }],
    };
    let mut all_outputs = HashMap::new();
    all_outputs.insert("f:a".to_string(), test_output_ref("f--a.json", "json"));

    let provided = build_provided_inputs(&phase, &all_outputs);
    match &provided["f:a"] {
        ProvidedInput::Single(oref) => assert_eq!(oref.path, "f--a.json"),
        other => panic!("expected Single, got {other:?}"),
    }
}

/// A `collect()` reader gets its keys in the order of the keys, not of their paths: a path
/// is `{asset}/{hh}/{run_hash}`, so path order is the order of the run hashes.
#[test]
fn build_provided_inputs_collects_in_key_order_whatever_the_paths() {
    let fan_in = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![reader_step("f:all", "xs", "f:up", false)],
        }],
    };
    let mut all_outputs = HashMap::new();
    for (key, path) in [
        ("a", "f--up/ff/ff01.json"),
        ("b", "f--up/00/0002.json"),
        ("c", "f--up/7a/7a03.json"),
    ] {
        all_outputs.insert(format!("f:up[k={key}]"), test_output_ref(path, "json"));
    }
    match &build_provided_inputs(&fan_in, &all_outputs)["f:up"] {
        ProvidedInput::Collected(orefs) => assert_eq!(
            orefs.iter().map(|o| o.path.as_str()).collect::<Vec<_>>(),
            [
                "f--up/ff/ff01.json",
                "f--up/00/0002.json",
                "f--up/7a/7a03.json"
            ]
        ),
        other => panic!("expected Collected, got {other:?}"),
    }
}

#[test]
fn build_provided_inputs_partition_aligned() {
    let pk = PartitionKey::from(HashMap::from([("t".to_string(), "X".to_string())]));
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::new("f:b", pk),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function("f", "b")),
                inputs: HashMap::from([("a_val".to_string(), "f:a".to_string())]),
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
            }],
        }],
    };
    let mut all_outputs = HashMap::new();
    all_outputs.insert(
        "f:a[t=X]".to_string(),
        test_output_ref("f--a_t_X.json", "json"),
    );

    let provided = build_provided_inputs(&phase, &all_outputs);
    match &provided["f:a[t=X]"] {
        ProvidedInput::Single(oref) => assert_eq!(oref.path, "f--a_t_X.json"),
        other => panic!("expected Single, got {other:?}"),
    }
}

/// #1386: a key with no aligned upstream output reads the upstream's whole result, whatever
/// the other keys of its chunk are. A step's keys are cut into chunks by pool size, and the
/// fallback used to be decided per chunk: when every chunk held an aligned key, the keys
/// without one were given nothing and their function was called without the argument.
#[test]
fn a_key_with_no_aligned_upstream_key_reads_the_whole_result_at_every_pool_size() {
    let upstream = ["z", "a", "m", "b", "x]", "x"];
    let pk = |key: &str| PartitionKey::from(HashMap::from([("k".to_string(), key.to_string())]));
    let mut all_outputs = HashMap::new();
    for key in upstream {
        all_outputs.insert(
            format!("f:first[k={key}]"),
            test_output_ref(&format!("first-{key}.json"), "json"),
        );
    }
    for keys in [
        vec!["q", "a", "x", "z", "y"],
        vec!["q", "a", "x", "z", "y", "b"],
        vec!["q", "r", "s"],
    ] {
        for pool_size in 1..=keys.len() + 2 {
            let mut left = keys.iter().copied().map(pk);
            let steps: Vec<StreamStep> = chunk_sizes(keys.len(), pool_size)
                .into_iter()
                .map(|size| {
                    let mut step = reader_step("f:second", "value", "f:first", false);
                    step.partition_keys = left.by_ref().take(size).collect();
                    step
                })
                .collect();
            let phase = Phase {
                reason: PhaseReason::Initial,
                streams: vec![WorkerStream {
                    stream_id: "w0".to_string(),
                    steps,
                }],
            };
            let provided = build_provided_inputs(&phase, &all_outputs);
            let case = format!("keys {keys:?}, pool size {pool_size}");
            match provided.get("f:first") {
                Some(ProvidedInput::Collected(orefs)) => {
                    assert_eq!(orefs.len(), upstream.len(), "every upstream key: {case}")
                }
                other => panic!("expected the whole result, got {other:?}: {case}"),
            }
            for key in &keys {
                assert_eq!(
                    provided.contains_key(&format!("f:first[k={key}]")),
                    upstream.contains(key),
                    "the aligned output of {key}: {case}"
                );
            }
        }
    }

    // Every key aligned: no list of every key is made for a step that reads key for key.
    let mut step = reader_step("f:second", "value", "f:first", false);
    step.partition_keys = vec![pk("a"), pk("x")];
    let aligned = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![step],
        }],
    };
    assert!(!build_provided_inputs(&aligned, &all_outputs).contains_key("f:first"));

    // An upstream still running is read when it is over, never as what is recorded so far.
    let mut step = reader_step("f:second", "value", "f:first", false);
    step.partition_keys = vec![pk("q"), pk("a")];
    let beside = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![step],
        }],
    };
    let running = HashSet::from(["f:first".to_string()]);
    assert!(!build_provided_inputs_beside(&beside, &all_outputs, &running).contains_key("f:first"));

    // An upstream that is over with no key at all: every key reads every value, an empty
    // list, as an unpartitioned reader does. Not nothing, which left the step without its
    // argument (or, with the check that stops such a call, ended the run).
    match build_provided_inputs(&beside, &HashMap::new()).get("f:first") {
        Some(ProvidedInput::Collected(orefs)) => assert!(orefs.is_empty()),
        other => panic!("expected an empty list, got {other:?}"),
    }
    assert!(
        !build_provided_inputs_beside(&beside, &HashMap::new(), &running).contains_key("f:first")
    );
}

/// #1411: `collect(first)` in a step partitioned with the keys of `first` was resolved like an
/// ordinary input, so every key found its own key of `first` and the list of every key was
/// never made: each key was called with its own key's value.
#[test]
fn a_collect_of_an_upstream_with_the_same_keys_is_the_whole_result_at_every_pool_size() {
    let keys = ["a", "b", "c", "d", "e"];
    let pk = |key: &str| PartitionKey::from(HashMap::from([("k".to_string(), key.to_string())]));
    let mut all_outputs = HashMap::new();
    for key in keys {
        all_outputs.insert(
            format!("f:first[k={key}]"),
            test_output_ref(&format!("first-{key}.json"), "json"),
        );
    }
    let phase_of = |pool_size: usize, inputs: &[(&str, bool)]| {
        let mut left = keys.iter().copied().map(pk);
        let steps: Vec<StreamStep> = chunk_sizes(keys.len(), pool_size)
            .into_iter()
            .map(|size| {
                let mut step = reader_step("f:second", "unused", "f:first", false);
                step.inputs = inputs
                    .iter()
                    .map(|(param, _)| (param.to_string(), "f:first".to_string()))
                    .collect();
                step.collected_inputs = inputs
                    .iter()
                    .filter(|(_, collected)| *collected)
                    .map(|(param, _)| param.to_string())
                    .collect();
                step.partition_keys = left.by_ref().take(size).collect();
                step
            })
            .collect();
        Phase {
            reason: PhaseReason::Initial,
            streams: vec![WorkerStream {
                stream_id: "w0".to_string(),
                steps,
            }],
        }
    };
    for pool_size in 1..=keys.len() + 2 {
        // `inputs={"all": collect(first)}`: the list of every key, and no key of its own.
        let provided = build_provided_inputs(&phase_of(pool_size, &[("all", true)]), &all_outputs);
        match provided.get("f:first") {
            Some(ProvidedInput::Collected(orefs)) => {
                let paths: Vec<&str> = orefs.iter().map(|o| o.path.as_str()).collect();
                assert_eq!(
                    paths,
                    [
                        "first-a.json",
                        "first-b.json",
                        "first-c.json",
                        "first-d.json",
                        "first-e.json"
                    ],
                    "pool size {pool_size}"
                );
            }
            other => panic!("expected the whole result, got {other:?}: pool size {pool_size}"),
        }
        for key in keys {
            assert!(
                !provided.contains_key(&format!("f:first[k={key}]")),
                "a collect() reads no key of its own: {key}, pool size {pool_size}"
            );
        }

        // `inputs={"own": first, "all": collect(first)}`: both, each under its own id.
        let provided = build_provided_inputs(
            &phase_of(pool_size, &[("own", false), ("all", true)]),
            &all_outputs,
        );
        assert!(
            matches!(provided.get("f:first"), Some(ProvidedInput::Collected(orefs)) if orefs.len() == keys.len()),
            "pool size {pool_size}"
        );
        for key in keys {
            assert!(
                matches!(
                    provided.get(&format!("f:first[k={key}]")),
                    Some(ProvidedInput::Single(_))
                ),
                "the key-for-key input beside the collect(): {key}, pool size {pool_size}"
            );
        }
    }
}

#[test]
fn expand_pending_partitions_no_pending_returns_none() {
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::unpartitioned("f:a"),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function("f", "a")),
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
                partition_keys: vec![],
                ranged_inputs: Default::default(),
                collected_inputs: Default::default(),
                keyed: Default::default(),
            }],
        }],
    };
    assert!(
        expand_pending_partitions(&no_dag(), &phase, &HashMap::<String, OutputRef>::new(), 4)
            .phase
            .is_none()
    );
}

#[test]
fn expand_pending_partitions_expands_derived() {
    // Create a temporary JSON artifact file containing partition values.
    let dir = tempfile::tempdir().unwrap();
    let artifact_path = dir.path().join("regions.json");
    std::fs::write(&artifact_path, r#"["us","eu"]"#).unwrap();

    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::unpartitioned("f:transform"),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function(
                    "f",
                    "transform",
                )),
                inputs: HashMap::new(),
                pending_partitions: HashMap::from([(
                    "region".to_string(),
                    "get_regions".to_string(),
                )]),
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
            }],
        }],
    };
    let mut outputs = HashMap::new();
    outputs.insert(
        "f:get_regions".to_string(),
        OutputRef {
            path: artifact_path.to_string_lossy().to_string(),
            format: "json".to_string(),
            size_bytes: 12,
            elapsed_seconds: None,
            content_hash: None,
        },
    );

    let expanded = expand_pending_partitions(&no_dag(), &phase, &outputs, 4)
        .phase
        .unwrap();
    // Late expansion: expanded steps have partition_keys, not individual step_ids.
    let all_pks: Vec<String> = expanded
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .flat_map(|st| {
            st.partition_keys
                .iter()
                .map(|pk| pk.display_id(&st.step_id.base))
        })
        .collect();
    assert!(all_pks.contains(&"f:transform[region=eu]".to_string()));
    assert!(all_pks.contains(&"f:transform[region=us]".to_string()));
    assert_eq!(all_pks.len(), 2);
}

#[test]
fn expand_pending_partitions_carries_sinks() {
    let dir = tempfile::tempdir().unwrap();
    let artifact_path = dir.path().join("regions.json");
    std::fs::write(&artifact_path, r#"["us","eu"]"#).unwrap();

    let sink = barca_model::model::SinkDecl {
        path: "exports/out.parquet".to_string(),
        serializer: Some(barca_model::model::SerializerKind::Parquet),
        ..Default::default()
    };
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::unpartitioned("f:transform"),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function(
                    "f",
                    "transform",
                )),
                inputs: HashMap::new(),
                pending_partitions: HashMap::from([(
                    "region".to_string(),
                    "get_regions".to_string(),
                )]),
                serializer: None,
                sinks: vec![sink.clone()],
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
            }],
        }],
    };
    let mut outputs = HashMap::new();
    outputs.insert(
        "f:get_regions".to_string(),
        test_output_ref(&artifact_path.to_string_lossy(), "json"),
    );

    let expanded = expand_pending_partitions(&no_dag(), &phase, &outputs, 4)
        .phase
        .unwrap();
    let expanded_steps: Vec<&StreamStep> = expanded
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .filter(|st| !st.partition_keys.is_empty())
        .collect();
    assert!(!expanded_steps.is_empty());
    for st in expanded_steps {
        assert_eq!(st.sinks, vec![sink.clone()]);
    }
}

fn pending_phase(source: &str) -> Phase {
    Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::unpartitioned("f:transform"),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function(
                    "f",
                    "transform",
                )),
                inputs: HashMap::new(),
                pending_partitions: HashMap::from([("region".to_string(), source.to_string())]),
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
            }],
        }],
    }
}

#[test]
fn partition_sources_finds_the_outputs_expansion_will_read() {
    let mut outputs = HashMap::new();
    outputs.insert(
        "f:get_regions".to_string(),
        test_output_ref("/w/a/regions.json", "json"),
    );
    outputs.insert(
        "f:other".to_string(),
        test_output_ref("/w/a/o.json", "json"),
    );
    let found = partition_sources(&pending_phase("get_regions"), &outputs);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].path, "/w/a/regions.json");
    assert!(partition_sources(&pending_phase("missing"), &outputs).is_empty());
}

#[test]
fn expand_pending_partitions_unreadable_source_does_not_expand() {
    // A partition source whose file can't be read falls through as
    // passthrough (no expansion, loud error).
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::unpartitioned("f:transform"),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function(
                    "f",
                    "transform",
                )),
                inputs: HashMap::new(),
                pending_partitions: HashMap::from([(
                    "region".to_string(),
                    "get_regions".to_string(),
                )]),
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
            }],
        }],
    };
    let mut outputs = HashMap::new();
    outputs.insert(
        "f:get_regions".to_string(),
        test_output_ref(
            "abfss://cont@acct.dfs.core.windows.net/arts/regions.json",
            "json",
        ),
    );

    let expanded = expand_pending_partitions(&no_dag(), &phase, &outputs, 4)
        .phase
        .unwrap();
    for st in expanded.streams.iter().flat_map(|s| &s.steps) {
        assert!(
            st.partition_keys.is_empty(),
            "remote source must not expand"
        );
    }
}

#[test]
fn expand_pending_partitions_reads_json_artifact() {
    // Create a temporary JSON artifact file containing partition values.
    let dir = tempfile::tempdir().unwrap();
    let artifact_path = dir.path().join("regions.json");
    std::fs::write(&artifact_path, r#"["us","eu","ap"]"#).unwrap();

    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::unpartitioned("f:transform"),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function(
                    "f",
                    "transform",
                )),
                inputs: HashMap::new(),
                pending_partitions: HashMap::from([(
                    "region".to_string(),
                    "get_regions".to_string(),
                )]),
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
            }],
        }],
    };

    let mut outputs: HashMap<String, OutputRef> = HashMap::new();
    outputs.insert(
        "f:get_regions".to_string(),
        OutputRef {
            path: artifact_path.to_string_lossy().to_string(),
            format: "json".to_string(),
            size_bytes: 14,
            elapsed_seconds: None,
            content_hash: None,
        },
    );

    let expanded = expand_pending_partitions(&no_dag(), &phase, &outputs, 4)
        .phase
        .unwrap();
    // Late expansion: expanded steps have partition_keys, not individual step_ids.
    let all_pks: Vec<String> = expanded
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .flat_map(|st| {
            st.partition_keys
                .iter()
                .map(|pk| pk.display_id(&st.step_id.base))
        })
        .collect();
    assert!(all_pks.contains(&"f:transform[region=us]".to_string()));
    assert!(all_pks.contains(&"f:transform[region=eu]".to_string()));
    assert!(all_pks.contains(&"f:transform[region=ap]".to_string()));
    assert_eq!(all_pks.len(), 3);
}

#[test]
fn build_provided_inputs_with_output_ref_direct() {
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::unpartitioned("f:b"),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function("f", "b")),
                inputs: HashMap::from([("data".to_string(), "f:a".to_string())]),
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
            }],
        }],
    };
    let mut all_outputs: HashMap<String, OutputRef> = HashMap::new();
    all_outputs.insert(
        "f:a".to_string(),
        OutputRef {
            path: ".barca/artifacts/f--a.json".to_string(),
            format: "json".to_string(),
            size_bytes: 100,
            elapsed_seconds: None,
            content_hash: None,
        },
    );

    let provided = build_provided_inputs(&phase, &all_outputs);
    match &provided["f:a"] {
        ProvidedInput::Single(oref) => assert_eq!(oref.path, ".barca/artifacts/f--a.json"),
        _ => panic!("expected Single"),
    }
}

#[test]
fn build_provided_inputs_with_output_ref_partition_aligned() {
    let pk = PartitionKey::from(HashMap::from([("t".to_string(), "X".to_string())]));
    let phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps: vec![StreamStep {
                step_id: StepId::new("f:b", pk),
                kind: NodeKind::Asset,
                invoke: std::sync::Arc::new(barca_model::python_content::function("f", "b")),
                inputs: HashMap::from([("data".to_string(), "f:a".to_string())]),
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
            }],
        }],
    };
    let mut all_outputs: HashMap<String, OutputRef> = HashMap::new();
    all_outputs.insert(
        "f:a[t=X]".to_string(),
        OutputRef {
            path: ".barca/artifacts/f--a_t_X.parquet".to_string(),
            format: "parquet".to_string(),
            size_bytes: 5000,
            elapsed_seconds: None,
            content_hash: None,
        },
    );

    let provided = build_provided_inputs(&phase, &all_outputs);
    match &provided["f:a[t=X]"] {
        ProvidedInput::Single(oref) => assert_eq!(oref.format, "parquet"),
        _ => panic!("expected Single"),
    }
}
