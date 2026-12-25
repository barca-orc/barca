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

/// `versions -> cleaned -> scored`, each key for key over the keys the sensor returns, in
/// batched calls: the chain of #655.
fn keyed_chain() -> (barca_model::dag::Dag, Vec<Phase>) {
    let source = "from barca import asset, sensor, partitions_from\n\n\n\
                  @sensor()\ndef versions():\n    return True, {}\n\n\n\
                  @asset(partitions={\"retailer\": partitions_from(versions)}, batch=2)\n\
                  def cleaned(retailer: list[str], versions):\n    return {}\n\n\n\
                  @asset(partitions={\"retailer\": partitions_from(cleaned)}, batch=2)\n\
                  def scored(retailer: list[str], cleaned):\n    return {}\n";
    let nodes = barca_python::parse::extract_nodes(source, "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    let plan = crate::planner::plan_from_dag(
        &dag,
        &crate::planner::ResourceConfig {
            pool_size: 2,
            concurrency_groups: HashMap::new(),
        },
    );
    (dag, plan.phases)
}

/// The phase of `phases` with the steps of `base`, and only them.
fn phase_of(phases: &[Phase], base: &str) -> Phase {
    let steps: Vec<StreamStep> = phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
        .filter(|st| st.step_id.base_id() == base)
        .cloned()
        .collect();
    assert!(!steps.is_empty(), "no step of {base}");
    Phase {
        reason: PhaseReason::Initial,
        streams: vec![WorkerStream {
            stream_id: "w0".to_string(),
            steps,
        }],
    }
}

fn expanded_step(expansion: &Expansion) -> &StreamStep {
    expansion
        .phase
        .as_ref()
        .unwrap()
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .find(|st| !st.partition_keys.is_empty())
        .unwrap()
}

#[test]
fn the_nodes_of_a_chain_share_what_was_read_of_their_source() {
    // #655: each node of a chain read the source's artifact itself and held its own map of
    // every key to its value's hash and its own map of every key to its position: two
    // strings and two table slots a key, for each node.
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        test_output_ref(&path.to_string_lossy(), "json")
    };
    let (dag, phases) = keyed_chain();
    let mut outputs = HashMap::new();
    outputs.insert(
        "t.py:versions".to_string(),
        write("v1.json", r#"{"b": 1, "a": 2, "c": 3}"#),
    );
    let mut reads = SourceReads::default();
    let expand = |reads: &mut SourceReads,
                  outputs: &HashMap<String, OutputRef>,
                  base: &str,
                  keep: Option<&str>| {
        expand_pending_partitions_filtered(
            &dag,
            &phase_of(&phases, base),
            outputs,
            2,
            reads,
            |_, _, _| None,
            |_, dims| {
                if let Some(keep) = keep {
                    for values in dims.values_mut() {
                        values.retain(|v| v == keep);
                    }
                }
            },
        )
    };
    // Every key of the node, over its chunks, sorted.
    let keys = |expansion: &Expansion| -> Vec<String> {
        let mut keys: Vec<String> = expansion
            .phase
            .as_ref()
            .unwrap()
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .flat_map(|st| st.partition_keys.iter().map(|k| k.suffix()))
            .collect();
        keys.sort();
        keys
    };
    let hashes = |e: &Expansion| {
        expanded_step(e).keyed.sources.as_ref().unwrap()[0]
            .hashes
            .clone()
    };
    let order = |e: &Expansion| expanded_step(e).keyed.order.clone().unwrap();
    let cleaned = expand(&mut reads, &outputs, "t.py:cleaned", None);
    let scored = expand(&mut reads, &outputs, "t.py:scored", None);
    assert_eq!(keys(&cleaned), ["retailer=a", "retailer=b", "retailer=c"]);
    assert_eq!(keys(&scored), keys(&cleaned));
    // One read of the source, one map of hashes and one of positions between them.
    assert_eq!(reads.len(), 1);
    assert!(std::sync::Arc::ptr_eq(&hashes(&cleaned), &hashes(&scored)));
    assert_eq!(hashes(&cleaned).len(), 3);
    assert!(std::sync::Arc::ptr_eq(&order(&cleaned), &order(&scored)));
    // The positions are the source's order, not the sorted one.
    assert_eq!(order(&scored)["retailer=b"], 0);
    assert_eq!(order(&scored)["retailer=a"], 1);
    // What each holds is what a read of its own gives.
    let alone = expand(&mut SourceReads::default(), &outputs, "t.py:scored", None);
    assert_eq!(*hashes(&alone), *hashes(&scored));
    assert_eq!(*order(&alone), *order(&scored));
    assert_eq!(keys(&alone), keys(&scored));
    assert_eq!(alone.key_counts, scored.key_counts);
    let steps = |e: &Expansion| -> Vec<(String, Vec<String>, Option<String>)> {
        e.phase
            .as_ref()
            .unwrap()
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|st| {
                (
                    st.step_id.display(),
                    st.partition_keys.iter().map(|k| k.suffix()).collect(),
                    st.keyed.sources.as_ref().unwrap()[0].param.clone(),
                )
            })
            .collect()
    };
    assert_eq!(steps(&alone), steps(&scored), "the same chunks, in order");

    // A node left with some of the keys has positions of its own, and leaves the shared
    // ones as they are.
    let part = expand(&mut reads, &outputs, "t.py:scored", Some("a"));
    assert_eq!(keys(&part), ["retailer=a"]);
    assert_eq!(order(&part).len(), 1);
    assert_eq!(order(&part)["retailer=a"], 0);
    let again = expand(&mut reads, &outputs, "t.py:scored", None);
    assert!(std::sync::Arc::ptr_eq(&order(&again), &order(&cleaned)));

    // The source computed again is another artifact: it is read, and replaces the entry.
    outputs.insert(
        "t.py:versions".to_string(),
        write("v2.json", r#"{"a": 2, "d": 4}"#),
    );
    let next = expand(&mut reads, &outputs, "t.py:cleaned", None);
    assert_eq!(keys(&next), ["retailer=a", "retailer=d"]);
    assert_eq!(hashes(&next).len(), 2);
    assert_eq!(order(&next)["retailer=d"], 1);
    assert_eq!(reads.len(), 1);
    // The first artifact's maps are those of the steps that still hold them.
    assert_eq!(hashes(&cleaned).len(), 3);

    // The same path written again (not what a run does to a result, but nothing stops it)
    // is another file: it is read again.
    let path = outputs["t.py:versions"].path.clone();
    std::fs::write(&path, r#"{"a": 2, "d": 4, "e": 5}"#).unwrap();
    let rewritten = expand(&mut reads, &outputs, "t.py:scored", None);
    assert_eq!(keys(&rewritten), ["retailer=a", "retailer=d", "retailer=e"]);
    assert_eq!(hashes(&rewritten).len(), 3);
    assert_eq!(order(&rewritten).len(), 3);
    std::fs::write(&path, r#"{"a": 2, "d": 4}"#).unwrap();

    // Hashes no step holds are read again, not handed out empty.
    let mut reads = SourceReads::default();
    drop(expand(&mut reads, &outputs, "t.py:cleaned", None));
    let later = expand(&mut reads, &outputs, "t.py:scored", None);
    assert_eq!(hashes(&later).len(), 2);
}

#[test]
fn nodes_that_read_one_list_source_share_its_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("regions.json");
    std::fs::write(&path, r#"["us","eu","us"]"#).unwrap();
    let mut outputs = HashMap::new();
    outputs.insert(
        "f:get_regions".to_string(),
        test_output_ref(&path.to_string_lossy(), "json"),
    );
    let mut reads = SourceReads::default();
    for _ in 0..2 {
        let expansion = expand_pending_partitions_filtered(
            &no_dag(),
            &pending_phase("get_regions"),
            &outputs,
            4,
            &mut reads,
            |_, _, _| None,
            |_, _| {},
        );
        let keys: Vec<String> = expansion
            .phase
            .unwrap()
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .flat_map(|st| st.partition_keys.iter().map(|k| k.suffix()))
            .collect();
        assert_eq!(keys.len(), 2, "{keys:?}");
        assert_eq!(expansion.key_counts["f:transform"], 2);
        assert_eq!(reads.len(), 1);
    }
}
