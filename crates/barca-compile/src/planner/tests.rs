use super::*;
use barca_model::model::*;
use barca_python::extracted::{DeclaredInput, ExtractedNode};
use smallvec::SmallVec;

fn build_test_dag(specs: &[(&str, &[&str])]) -> Dag {
    build_dag_with_sensors(specs, &[])
}

/// Like `build_test_dag`, with the nodes named in `sensors` declared as `@sensor`.
fn build_dag_with_sensors(specs: &[(&str, &[&str])], sensors: &[&str]) -> Dag {
    build_dag_with(specs, sensors, &[])
}

/// Like `build_dag_with_sensors`, with the assets named in `manual` declared
/// `freshness=Manual`.
fn build_dag_with(specs: &[(&str, &[&str])], sensors: &[&str], manual: &[&str]) -> Dag {
    let extracted: Vec<ExtractedNode> = specs
        .iter()
        .map(|(name, deps)| {
            let inputs: SmallVec<[DeclaredInput; 4]> = deps
                .iter()
                .map(|&dep| DeclaredInput {
                    param_name: dep.to_string(),
                    upstream: NodeRef::FunctionName(dep.to_string()),
                    collected: false,
                })
                .collect();
            let sensor = sensors.contains(name);
            ExtractedNode {
                kind: if sensor {
                    NodeKind::Sensor
                } else {
                    NodeKind::Asset
                },
                function_name: name.to_string(),
                explicit_name: None,
                freshness: if sensor || manual.contains(name) {
                    Freshness::Manual
                } else {
                    Freshness::Always
                },
                max_failures: None,
                schedule_timeout: None,
                inputs,
                partitions: HashMap::new(),
                sinks: SmallVec::new(),
                timeout_seconds: 300,
                retries: 1,
                cutoff: false,
                drop_extra_keys: false,
                sort_by: Vec::new(),
                weight: 1,
                deterministic: true,
                retry_backoff_seconds: 0.0,
                description: None,
                tags: HashMap::new(),
                is_unsafe: false,
                source_file: "test.py".to_string(),
                byte_offset: 0,
                line: 0,
                source_text: String::new(),
                cone_hash: String::new(),
                cone_parts: Vec::new(),
                artifact_serializer: None,
                param_types: HashMap::new(),
                return_type: None,
                parallel_calls: Vec::new(),
                env: Vec::new(),
                unused_inputs: Vec::new(),
                env_reads: Vec::new(),
                inherited_partitions: Vec::new(),
                batch: None,
                schedule_batch: None,
            }
        })
        .collect();
    barca_python::link::build(&extracted).unwrap()
}

fn cfg(pool_size: usize) -> ResourceConfig {
    ResourceConfig {
        pool_size,
        concurrency_groups: HashMap::new(),
    }
}

/// Helper: get step display IDs from a stream.
fn step_ids(stream: &WorkerStream) -> Vec<String> {
    stream.steps.iter().map(|s| s.step_id.display()).collect()
}

/// Helper: total steps across all streams in a phase.
fn phase_step_count(phase: &Phase) -> usize {
    phase.streams.iter().map(|s| s.steps.len()).sum()
}

// ═══════════════════════════════════════════════════════════════════════
// DECOMPOSITION: DAG shape → chains
//
// A chain is a maximal sequence where each node has single pred + succ.
// Chains are the unit of vertical bundling (one Python process).
// ═══════════════════════════════════════════════════════════════════════

#[test]
fn chain_to_steps_carries_sinks() {
    let mut extracted = ExtractedNode {
        kind: NodeKind::Asset,
        function_name: "a".to_string(),
        explicit_name: None,
        freshness: Freshness::Always,
        max_failures: None,
        schedule_timeout: None,
        inputs: SmallVec::new(),
        partitions: HashMap::new(),
        sinks: SmallVec::new(),
        timeout_seconds: 300,
        retries: 1,
        cutoff: false,
        drop_extra_keys: false,
        sort_by: Vec::new(),
        weight: 1,
        deterministic: true,
        retry_backoff_seconds: 0.0,
        description: None,
        tags: HashMap::new(),
        is_unsafe: false,
        source_file: "test.py".to_string(),
        byte_offset: 0,
        line: 0,
        source_text: String::new(),
        cone_hash: String::new(),
        cone_parts: Vec::new(),
        artifact_serializer: None,
        param_types: HashMap::new(),
        return_type: None,
        parallel_calls: Vec::new(),
        env: Vec::new(),
        unused_inputs: Vec::new(),
        env_reads: Vec::new(),
        inherited_partitions: Vec::new(),
        batch: None,
        schedule_batch: None,
    };
    extracted.sinks.push(SinkDecl {
        path: "exports/out.parquet".to_string(),
        serializer: Some(SerializerKind::Parquet),
        ..Default::default()
    });
    extracted.sinks.push(SinkDecl {
        path: "s3://bucket/model.pkl".to_string(),
        serializer: None,
        ..Default::default()
    });
    let dag = barca_python::link::build(std::slice::from_ref(&extracted)).unwrap();
    let chain = Chain {
        nodes: vec!["test.py:a".to_string()],
    };
    let steps = chain_to_steps(&dag, &chain, None, false);
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].sinks.len(), 2);
    assert_eq!(steps[0].sinks[0].path, "exports/out.parquet");
    assert_eq!(steps[0].sinks[0].serializer, Some(SerializerKind::Parquet));
    assert_eq!(steps[0].sinks[1].path, "s3://bucket/model.pkl");
    assert_eq!(steps[0].sinks[1].serializer, None);
}

#[test]
fn decompose_single_node() {
    // DAG: [a]
    // Chains: [a]
    let dag = build_test_dag(&[("a", &[])]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 1);
    assert_eq!(topo.chains[0].nodes, vec!["test.py:a"]);
}

#[test]
fn decompose_linear_chain() {
    // DAG: a → b → c
    // Chains: [a, b, c] — one maximal chain
    let dag = build_test_dag(&[("a", &[]), ("b", &["a"]), ("c", &["b"])]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 1);
    assert_eq!(
        topo.chains[0].nodes,
        vec!["test.py:a", "test.py:b", "test.py:c"]
    );
}

#[test]
fn decompose_independent_nodes() {
    // DAG: a   b   c   (no edges)
    // Chains: [a], [b], [c] — each is its own chain
    let dag = build_test_dag(&[("a", &[]), ("b", &[]), ("c", &[])]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 3);
    for chain in &topo.chains {
        assert_eq!(chain.nodes.len(), 1);
    }
}

#[test]
fn decompose_fan_out() {
    // DAG: a → [b, c, d]
    // a has 3 successors → chain breaks
    // Chains: [a], [b], [c], [d]
    let dag = build_test_dag(&[("a", &[]), ("b", &["a"]), ("c", &["a"]), ("d", &["a"])]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 4);
}

#[test]
fn decompose_fan_in() {
    // DAG: [a, b, c] → d
    // d has 3 predecessors → can't be chained with any
    // Chains: [a], [b], [c], [d]
    let dag = build_test_dag(&[("a", &[]), ("b", &[]), ("c", &[]), ("d", &["a", "b", "c"])]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 4);
}

#[test]
fn decompose_diamond() {
    // DAG: a → [b, c] → d
    // a has 2 succs → break. d has 2 preds → break.
    // Chains: [a], [b], [c], [d]
    let dag = build_test_dag(&[("a", &[]), ("b", &["a"]), ("c", &["a"]), ("d", &["b", "c"])]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 4);
}

#[test]
fn decompose_chain_then_fan_out() {
    // DAG: a → b → c → [d, e, f]
    // a→b→c is a chain (each has 1 pred, 1 succ until c which has 3 succs)
    // Chains: [a, b, c], [d], [e], [f]
    let dag = build_test_dag(&[
        ("a", &[]),
        ("b", &["a"]),
        ("c", &["b"]),
        ("d", &["c"]),
        ("e", &["c"]),
        ("f", &["c"]),
    ]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 4);
    assert_eq!(topo.chains[0].nodes.len(), 3); // [a, b, c]
}

#[test]
fn decompose_parallel_chains() {
    // DAG: a→b   c→d   e→f   (3 independent chains)
    // Chains: [a, b], [c, d], [e, f]
    let dag = build_test_dag(&[
        ("a", &[]),
        ("b", &["a"]),
        ("c", &[]),
        ("d", &["c"]),
        ("e", &[]),
        ("f", &["e"]),
    ]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 3);
    for chain in &topo.chains {
        assert_eq!(chain.nodes.len(), 2);
    }
}

#[test]
fn decompose_spaceflights() {
    // DAG:
    //   raw_s→prep_s ──┐
    //   raw_c→prep_c ──├→ master→split → train
    //   raw_r→prep_r ──┘              ↘ eval ← train
    //
    // Chains: [raw_s,prep_s], [raw_c,prep_c], [raw_r,prep_r],
    //         [master,split], [train], [eval]
    // (split has 2 succs → breaks; eval has 2 preds → breaks)
    let dag = build_test_dag(&[
        ("raw_s", &[]),
        ("raw_c", &[]),
        ("raw_r", &[]),
        ("prep_s", &["raw_s"]),
        ("prep_c", &["raw_c"]),
        ("prep_r", &["raw_r"]),
        ("master", &["prep_s", "prep_c", "prep_r"]),
        ("split", &["master"]),
        ("train", &["split"]),
        ("eval", &["train", "split"]),
    ]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 6);
}

// ═══════════════════════════════════════════════════════════════════════
// PLANNING: Topology × ResourceConfig → ExecutionPlan
//
// The planner assigns chains to phases (barriers at fan-in points)
// and streams (one Python process per stream).
//
// Rules:
// - Chains with no cross-chain deps → same phase (parallel)
// - Chain depends on chains from multiple phases → new phase (barrier)
// - Consecutive single-stream phases merge (avoid redundant process spawn)
// - Chains distributed across pool_size streams via bin-packing
// ═══════════════════════════════════════════════════════════════════════

#[test]
fn plan_single_node() {
    // a → 1 phase, 1 stream, 1 step
    let dag = build_test_dag(&[("a", &[])]);
    let p = plan_from_dag(&dag, &cfg(10));
    assert_eq!(p.phases.len(), 1);
    assert_eq!(p.phases[0].streams.len(), 1);
    assert_eq!(p.phases[0].streams[0].steps.len(), 1);
}

#[test]
fn plan_linear_chain_is_one_phase_one_stream() {
    // a → b → c → d → e
    // All in one chain → 1 phase, 1 stream, 5 steps in order
    let dag = build_test_dag(&[
        ("a", &[]),
        ("b", &["a"]),
        ("c", &["b"]),
        ("d", &["c"]),
        ("e", &["d"]),
    ]);
    let p = plan_from_dag(&dag, &cfg(10));
    assert_eq!(p.phases.len(), 1);
    assert_eq!(p.phases[0].streams.len(), 1);
    assert_eq!(p.phases[0].streams[0].steps.len(), 5);
    let ids = step_ids(&p.phases[0].streams[0]);
    assert_eq!(
        ids,
        vec![
            "test.py:a",
            "test.py:b",
            "test.py:c",
            "test.py:d",
            "test.py:e"
        ]
    );
}

#[test]
fn plan_independent_nodes_fan_out_to_streams() {
    // 10 independent nodes, pool_size=3
    // → 1 phase, 3 streams, ~3-4 steps each
    let dag = build_test_dag(&[
        ("a", &[]),
        ("b", &[]),
        ("c", &[]),
        ("d", &[]),
        ("e", &[]),
        ("f", &[]),
        ("g", &[]),
        ("h", &[]),
        ("i", &[]),
        ("j", &[]),
    ]);
    let p = plan_from_dag(&dag, &cfg(3));
    assert_eq!(p.phases.len(), 1);
    assert_eq!(p.phases[0].streams.len(), 3);
    assert_eq!(p.total_steps, 10);
    for stream in &p.phases[0].streams {
        assert!(stream.steps.len() >= 3 && stream.steps.len() <= 4);
    }
}

#[test]
fn plan_diamond_is_one_phase() {
    // a → [b, c] → d
    //
    // Every edge is an unpartitioned input: the coordinator orders each step after its own
    // upstreams inside one phase, so no step waits for a step it does not read (#1192).
    // Chains [a], [b], [c], [d] in one phase, 4 streams.
    let dag = build_test_dag(&[("a", &[]), ("b", &["a"]), ("c", &["a"]), ("d", &["b", "c"])]);
    let p = plan_from_dag(&dag, &cfg(10));
    assert_eq!(p.phases.len(), 1);
    assert_eq!(phase_step_count(&p.phases[0]), 4);
}

/// #1192: a chain is planned in its upstream's phase when it reads that upstream through an
/// input the coordinator orders within a phase, so an unrelated slow step beside it does not
/// hold it at a barrier.
#[test]
fn a_step_is_not_held_behind_an_unrelated_step_of_its_upstreams_phase() {
    // slow    a → [b, c] → d → e → [f, g] → h      final(h, slow)
    let dag = build_test_dag(&[
        ("slow", &[]),
        ("a", &[]),
        ("b", &["a"]),
        ("c", &["a"]),
        ("d", &["b", "c"]),
        ("e", &["d"]),
        ("f", &["e"]),
        ("g", &["e"]),
        ("h", &["f", "g"]),
        ("final", &["h", "slow"]),
    ]);
    for pool in [1, 2, 4, 10] {
        let p = plan_from_dag(&dag, &cfg(pool));
        assert_eq!(p.phases.len(), 1, "pool={pool}");
        assert_eq!(p.total_steps, 10, "pool={pool}");
    }
}

#[test]
fn plan_chain_then_fan_out_then_fan_in() {
    // a → b → c → [d0..d9] → e
    //
    // Decomposition: chain [a,b,c], then 10 single-node chains [d0]..[d9], then [e]
    //
    // One phase: the chain [a, b, c], the 10 d-nodes and [e], each started by the
    // coordinator when its own inputs are done.
    let mut specs: Vec<(&str, Vec<&str>)> = vec![("a", vec![]), ("b", vec!["a"]), ("c", vec!["b"])];
    let d_names: Vec<String> = (0..10).map(|i| format!("d{i}")).collect();
    for name in &d_names {
        specs.push((name, vec!["c"]));
    }
    let d_refs: Vec<&str> = d_names.iter().map(|s| s.as_str()).collect();
    specs.push(("e", d_refs));
    let specs_ref: Vec<(&str, &[&str])> = specs.iter().map(|(n, d)| (*n, d.as_slice())).collect();

    let dag = build_test_dag(&specs_ref);
    let p = plan_from_dag(&dag, &cfg(5));

    // One phase: every edge is ordered by the coordinator (#1192). The chain [a, b, c] stays
    // one work unit, in one stream; the d's are distributed.
    assert_eq!(p.phases.len(), 1);
    assert_eq!(phase_step_count(&p.phases[0]), 14);
    assert!(p.phases[0].streams.len() <= 5);
    assert!(p.phases[0].streams.iter().any(|s| {
        step_ids(s)
            .windows(3)
            .any(|w| w == ["test.py:a", "test.py:b", "test.py:c"])
    }));
}

#[test]
fn plan_parallel_chains_in_one_phase() {
    // a→b   c→d   e→f   (3 independent 2-step chains)
    //
    // All chains have no cross-deps → 1 phase, 3 streams
    let dag = build_test_dag(&[
        ("a", &[]),
        ("b", &["a"]),
        ("c", &[]),
        ("d", &["c"]),
        ("e", &[]),
        ("f", &["e"]),
    ]);
    let p = plan_from_dag(&dag, &cfg(10));
    assert_eq!(p.phases.len(), 1);
    assert_eq!(p.phases[0].streams.len(), 3);
    for stream in &p.phases[0].streams {
        assert_eq!(stream.steps.len(), 2);
    }
}

#[test]
fn plan_spaceflights_diamond() {
    // raw_s→prep_s ──┐
    // raw_c→prep_c ──├→ master→split→train
    // raw_r→prep_r ──┘              ↘ eval
    //
    // One phase: the source→prep chains and everything below them.
    let dag = build_test_dag(&[
        ("raw_s", &[]),
        ("raw_c", &[]),
        ("raw_r", &[]),
        ("prep_s", &["raw_s"]),
        ("prep_c", &["raw_c"]),
        ("prep_r", &["raw_r"]),
        ("master", &["prep_s", "prep_c", "prep_r"]),
        ("split", &["master"]),
        ("train", &["split"]),
        ("eval", &["train", "split"]),
    ]);
    let p = plan_from_dag(&dag, &cfg(10));

    // One phase (#1192): the 3 source→prep chains and the fan-in below them; the coordinator
    // starts `master` when the three preps are done.
    assert_eq!(p.phases.len(), 1);
    assert_eq!(phase_step_count(&p.phases[0]), 10);
    assert_eq!(p.total_steps, 10);
}

#[test]
fn plan_wide_fan_in() {
    // [a, b, c, d, e, f, g, h, i, j] → merge
    //
    // One phase: 11 chains distributed across pool_size streams.
    let dag = build_test_dag(&[
        ("a", &[]),
        ("b", &[]),
        ("c", &[]),
        ("d", &[]),
        ("e", &[]),
        ("f", &[]),
        ("g", &[]),
        ("h", &[]),
        ("i", &[]),
        ("j", &[]),
        ("merge", &["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"]),
    ]);
    let p = plan_from_dag(&dag, &cfg(5));
    // One phase (#1192): `merge` starts when its 10 inputs are done.
    assert_eq!(p.phases.len(), 1);
    assert_eq!(p.phases[0].streams.len(), 5); // 11 nodes across 5 streams
    assert_eq!(phase_step_count(&p.phases[0]), 11);
    assert_eq!(p.total_steps, 11);
}

#[test]
fn plan_consecutive_single_stream_phases_merge() {
    // a → b → c where b has 2 preds conceptually... actually let's
    // test directly: a → [b] → c (b is single chain, c depends only on b)
    // With just a→b→c this is one chain, one phase. So test with a diamond
    // that collapses to single-stream phases:
    //
    // a → b → c → d (all single-pred/single-succ)
    // This is one chain, so it's trivially 1 phase.
    //
    // Better test: the merge optimization.
    // Phase 0: [a] (1 stream), Phase 1: [b] (1 stream) → merge into 1 phase.
    // This happens when chains are in separate phases but both single-stream.
    //
    // Use spaceflights: phases after the fan-in (master,split,train,eval)
    // are all single-stream and should merge.
    let dag = build_test_dag(&[
        ("raw_s", &[]),
        ("prep_s", &["raw_s"]),
        ("master", &["prep_s"]),
        ("split", &["master"]),
        ("train", &["split"]),
        ("eval", &["train"]),
    ]);
    let p = plan_from_dag(&dag, &cfg(10));
    // Everything is one chain [raw_s, prep_s, master, split, train, eval]
    // → 1 phase, 1 stream, 6 steps
    assert_eq!(p.phases.len(), 1);
    assert_eq!(p.phases[0].streams[0].steps.len(), 6);
}

#[test]
fn plan_pool_size_one_forces_sequential() {
    // 5 independent nodes, pool_size=1
    // → 1 phase, 1 stream containing all 5
    let dag = build_test_dag(&[("a", &[]), ("b", &[]), ("c", &[]), ("d", &[]), ("e", &[])]);
    let p = plan_from_dag(&dag, &cfg(1));
    for phase in &p.phases {
        assert_eq!(phase.streams.len(), 1);
    }
    assert_eq!(p.total_steps, 5);
}

#[test]
fn plan_500_independent_across_16_workers() {
    // Simulates fan_out_500 benchmark
    let extracted: Vec<ExtractedNode> = (0..500)
        .map(|i| ExtractedNode {
            kind: NodeKind::Asset,
            function_name: format!("n{i:03}"),
            explicit_name: None,
            freshness: Freshness::Always,
            max_failures: None,
            schedule_timeout: None,
            inputs: SmallVec::new(),
            partitions: HashMap::new(),
            sinks: SmallVec::new(),
            timeout_seconds: 300,
            retries: 1,
            cutoff: false,
            drop_extra_keys: false,
            sort_by: Vec::new(),
            weight: 1,
            deterministic: true,
            retry_backoff_seconds: 0.0,
            description: None,
            tags: HashMap::new(),
            is_unsafe: false,
            source_file: "test.py".to_string(),
            byte_offset: 0,
            line: 0,
            source_text: String::new(),
            cone_hash: String::new(),
            cone_parts: Vec::new(),
            artifact_serializer: None,
            param_types: HashMap::new(),
            return_type: None,
            parallel_calls: Vec::new(),
            env: Vec::new(),
            unused_inputs: Vec::new(),
            env_reads: Vec::new(),
            inherited_partitions: Vec::new(),
            batch: None,
            schedule_batch: None,
        })
        .collect();
    let dag = barca_python::link::build(&extracted).unwrap();
    let p = plan_from_dag(&dag, &cfg(16));

    assert_eq!(p.phases.len(), 1);
    assert_eq!(p.phases[0].streams.len(), 16);
    assert_eq!(p.total_steps, 500);
    // Each stream gets ~31-32 steps
    for stream in &p.phases[0].streams {
        assert!(stream.steps.len() >= 31 && stream.steps.len() <= 32);
    }
}

#[test]
fn plan_wide_layers_with_sync_barriers() {
    // Layer 0: [a0, a1, a2] (independent)
    // Sync: merge0 depends on all of layer 0
    // Layer 1: [b0, b1, b2] depend on merge0
    // Sync: merge1 depends on all of layer 1
    //
    // Unpartitioned inputs only: one phase, each merge started by the coordinator when its
    // layer is done (#1192).
    let dag = build_test_dag(&[
        ("a0", &[]),
        ("a1", &[]),
        ("a2", &[]),
        ("merge0", &["a0", "a1", "a2"]),
        ("b0", &["merge0"]),
        ("b1", &["merge0"]),
        ("b2", &["merge0"]),
        ("merge1", &["b0", "b1", "b2"]),
    ]);
    let p = plan_from_dag(&dag, &cfg(10));

    assert_eq!(p.phases.len(), 1);
    assert_eq!(phase_step_count(&p.phases[0]), 8);
    assert_eq!(p.total_steps, 8);
}

#[test]
fn plan_deep_diamond_benchmark() {
    // 5 parallel 3-step chains → merge → 2-step tail
    // src_0→prep_0→feat_0 ──┐
    // src_1→prep_1→feat_1 ──├→ merge → transform → output
    // ...                   ┘
    //
    // One phase: 5 streams [src, prep, feat] and 1 stream [merge, transform, output].
    let dag = build_test_dag(&[
        ("s0", &[]),
        ("s1", &[]),
        ("s2", &[]),
        ("s3", &[]),
        ("s4", &[]),
        ("p0", &["s0"]),
        ("p1", &["s1"]),
        ("p2", &["s2"]),
        ("p3", &["s3"]),
        ("p4", &["s4"]),
        ("f0", &["p0"]),
        ("f1", &["p1"]),
        ("f2", &["p2"]),
        ("f3", &["p3"]),
        ("f4", &["p4"]),
        ("merge", &["f0", "f1", "f2", "f3", "f4"]),
        ("transform", &["merge"]),
        ("output", &["transform"]),
    ]);
    let p = plan_from_dag(&dag, &cfg(10));

    // One phase (#1192): 6 chains, the 5 [src, prep, feat] and [merge, transform, output].
    assert_eq!(p.phases.len(), 1);
    assert_eq!(p.phases[0].streams.len(), 6);
    for stream in &p.phases[0].streams {
        assert_eq!(stream.steps.len(), 3);
    }
    assert_eq!(p.total_steps, 18);
}

// ═══════════════════════════════════════════════════════════════════════
// PARTITION EXPANSION
// ═══════════════════════════════════════════════════════════════════════

/// A node of a test DAG: its name, its inputs and its partition dimensions with their keys.
type NodeSpec<'a> = (&'a str, &'a [&'a str], &'a [(&'a str, &'a [&'a str])]);

fn build_partitioned_dag(specs: &[NodeSpec]) -> Dag {
    barca_python::link::build(&partitioned_nodes(specs)).unwrap()
}

/// [`build_partitioned_dag`] where each `(reader, upstream)` of `collected` is a `collect()`.
fn build_collecting_dag(specs: &[NodeSpec], collected: &[(&str, &str)]) -> Dag {
    let mut nodes = partitioned_nodes(specs);
    for node in &mut nodes {
        for input in &mut node.inputs {
            input.collected = collected
                .iter()
                .any(|(reader, up)| *reader == node.function_name && *up == input.param_name);
        }
    }
    barca_python::link::build(&nodes).unwrap()
}

fn partitioned_nodes(specs: &[NodeSpec]) -> Vec<ExtractedNode> {
    specs
        .iter()
        .map(|(name, deps, partitions)| {
            let inputs: SmallVec<[DeclaredInput; 4]> = deps
                .iter()
                .map(|&dep| DeclaredInput {
                    param_name: dep.to_string(),
                    upstream: NodeRef::FunctionName(dep.to_string()),
                    collected: false,
                })
                .collect();
            let partition_map: HashMap<String, barca_model::model::PartitionSpec> = partitions
                .iter()
                .map(|(dim, vals)| {
                    (
                        dim.to_string(),
                        barca_model::model::PartitionSpec::Static {
                            values: vals
                                .iter()
                                .map(|v| barca_model::model::PartitionValue::Str(v.to_string()))
                                .collect(),
                        },
                    )
                })
                .collect();
            ExtractedNode {
                kind: NodeKind::Asset,
                function_name: name.to_string(),
                explicit_name: None,
                freshness: Freshness::Always,
                max_failures: None,
                schedule_timeout: None,
                inputs,
                partitions: partition_map,
                sinks: SmallVec::new(),
                timeout_seconds: 300,
                retries: 1,
                cutoff: false,
                drop_extra_keys: false,
                sort_by: Vec::new(),
                weight: 1,
                deterministic: true,
                retry_backoff_seconds: 0.0,
                description: None,
                tags: HashMap::new(),
                is_unsafe: false,
                source_file: "test.py".to_string(),
                byte_offset: 0,
                line: 0,
                source_text: String::new(),
                cone_hash: String::new(),
                cone_parts: Vec::new(),
                artifact_serializer: None,
                param_types: HashMap::new(),
                return_type: None,
                parallel_calls: Vec::new(),
                env: Vec::new(),
                unused_inputs: Vec::new(),
                env_reads: Vec::new(),
                inherited_partitions: Vec::new(),
                batch: None,
                schedule_batch: None,
            }
        })
        .collect()
}

#[test]
fn plan_static_partitions_late_expansion() {
    // fetch_prices with 3 partitions → 1 StreamStep with 3 partition_keys
    // (late expansion: workers loop internally)
    let dag = build_partitioned_dag(&[(
        "fetch_prices",
        &[],
        &[("ticker", &["AAPL", "MSFT", "GOOG"])],
    )]);
    let p = plan_from_dag(&dag, &cfg(10));

    assert_eq!(p.total_steps, 3);
    assert_eq!(p.phases.len(), 1);

    // Late expansion: planner produces fewer StreamSteps, each with partition_keys
    let all_steps: Vec<&StreamStep> = p.phases[0].streams.iter().flat_map(|s| &s.steps).collect();
    // With pool_size=10 and 3 partitions, chunk_size=1 → 3 work units → 3 streams
    assert_eq!(all_steps.len(), 3);

    // Each step has partition_keys — step_id is unpartitioned
    let mut all_tickers: Vec<String> = all_steps
        .iter()
        .flat_map(|s| {
            s.partition_keys
                .iter()
                .map(|pk| pk.get("ticker").unwrap().clone())
        })
        .collect();
    all_tickers.sort();
    assert_eq!(all_tickers, vec!["AAPL", "GOOG", "MSFT"]);

    // step_id.base should be unpartitioned
    for step in &all_steps {
        assert_eq!(step.step_id.base_id(), "test.py:fetch_prices");
        assert!(step.step_id.partition.is_empty());
    }
}

#[test]
fn plan_partitioned_steps_distributed_across_streams() {
    // 100 partition values, pool_size=10 → split into 10 chunks of 10

    let ticker_strings: Vec<String> = (0..100).map(|i| format!("T{i:03}")).collect();
    let ticker_refs: Vec<&str> = ticker_strings.iter().map(|s| s.as_str()).collect();

    let dag = build_partitioned_dag(&[("fetch", &[], &[("ticker", &ticker_refs)])]);
    let p = plan_from_dag(&dag, &cfg(10));

    assert_eq!(p.total_steps, 100);
    assert_eq!(p.phases[0].streams.len(), 10);
    // Each stream has 1 StreamStep with 10 partition_keys
    for stream in &p.phases[0].streams {
        assert_eq!(stream.steps.len(), 1);
        assert_eq!(stream.steps[0].partition_keys.len(), 10);
    }
}

#[test]
fn plan_chain_with_partitioned_node() {
    // source → partitioned_fetch(3 partitions) → aggregate
    // source is non-partitioned, fetch expands to 3 steps
    let dag = build_partitioned_dag(&[
        ("source", &[], &[]),
        (
            "fetch",
            &["source"],
            &[("ticker", &["AAPL", "MSFT", "GOOG"])],
        ),
    ]);
    let p = plan_from_dag(&dag, &cfg(10));

    // source = 1 step, fetch = 3 partition_keys = 4 total
    assert_eq!(p.total_steps, 4);
}

/// (phase index, stream index, step index) of every step with this base id.
fn positions(p: &ExecutionPlan, base: &str) -> Vec<(usize, usize, usize)> {
    let mut out = Vec::new();
    for (pi, phase) in p.phases.iter().enumerate() {
        for (si, stream) in phase.streams.iter().enumerate() {
            for (ti, step) in stream.steps.iter().enumerate() {
                if step.step_id.base_id() == base {
                    out.push((pi, si, ti));
                }
            }
        }
    }
    out
}

#[test]
fn unpartitioned_producer_runs_before_its_partitioned_consumer() {
    // #170: multiplier → leaf(k) is a single-succ/single-pred edge, so it used to be fused
    // into one chain; build_phases then split the partitioned step into per-chunk work units
    // and pushed `multiplier` into a separate work unit of the SAME phase. Run-hash decisions
    // walk streams in order, so leaf's keys were hashed before multiplier's hash existed.
    // The producer must come first: an earlier phase, or earlier in the same stream.
    for pool in [1, 2, 10] {
        let dag = build_partitioned_dag(&[
            ("multiplier", &[], &[]),
            ("leaf", &["multiplier"], &[("k", &["a", "b", "c"])]),
        ]);
        let p = plan_from_dag(&dag, &cfg(pool));
        assert_eq!(p.total_steps, 4, "pool={pool}");
        let producer = positions(&p, "test.py:multiplier");
        assert_eq!(producer.len(), 1, "pool={pool}: multiplier runs once");
        let (mp, ms, mt) = producer[0];
        for (lp, ls, lt) in positions(&p, "test.py:leaf") {
            assert!(
                mp < lp || (mp == lp && ms == ls && mt < lt),
                "pool={pool}: multiplier at {:?} does not precede leaf at {:?}",
                (mp, ms, mt),
                (lp, ls, lt)
            );
        }
    }
}

/// #183: a consumer's run hash includes the output of the sensors it reads, and cache
/// decisions are made per phase before the phase executes. A sensor must therefore finish in
/// an EARLIER phase than its consumers; the same stream is not enough. Single-stream phases
/// are normally merged, which must not pull a sensor's consumer into the sensor's phase.
#[test]
fn a_sensor_runs_in_an_earlier_phase_than_its_consumers() {
    a_node_runs_in_an_earlier_phase_than_its_consumers(true);
}

/// #548: so does a `Manual` asset, whose output is folded into its consumers' run hashes
/// the same way (a refresh by hand gives it new bytes under the same run hash).
#[test]
fn a_manual_asset_runs_in_an_earlier_phase_than_its_consumers() {
    a_node_runs_in_an_earlier_phase_than_its_consumers(false);
}

/// `etag` in an earlier phase than everything that reads it: a sensor, or a `Manual` asset.
fn a_node_runs_in_an_earlier_phase_than_its_consumers(sensor: bool) {
    let shapes: Vec<Vec<(&str, &[&str])>> = vec![
        vec![
            ("etag", &[]),
            ("bronze", &["etag"]),
            ("silver", &["bronze"]),
        ],
        vec![
            ("etag", &[]),
            ("bronze", &["etag"]),
            ("other", &["etag"]),
            ("plain", &[]),
            ("joined", &["bronze", "plain"]),
        ],
        vec![("plain", &[]), ("etag", &[]), ("mix", &["plain", "etag"])],
    ];
    for specs in &shapes {
        for pool in [1, 2, 10] {
            let dag = if sensor {
                build_dag_with_sensors(specs, &["etag"])
            } else {
                build_dag_with(specs, &[], &["etag"])
            };
            let p = plan_from_dag(&dag, &cfg(pool));
            let sensor_phase = positions(&p, "test.py:etag")[0].0;
            for consumer in dag.downstream("test.py:etag") {
                for (phase, _, _) in positions(&p, consumer) {
                    assert!(
                        sensor_phase < phase,
                        "pool={pool}: sensor in phase {sensor_phase}, consumer {consumer} \
                             in phase {phase}"
                    );
                }
            }
        }
    }
}

#[test]
fn a_sensor_runs_before_its_partitioned_consumer() {
    let mut dag_specs = build_partitioned_dag(&[
        ("etag", &[], &[]),
        ("leaf", &["etag"], &[("k", &["a", "b", "c"])]),
    ]);
    // build_partitioned_dag makes assets; make `etag` a sensor.
    for n in dag_specs.graph.node_weights_mut() {
        if n.display_name() == "etag" {
            n.decl.kind = NodeKind::Sensor;
            n.decl.freshness = Freshness::Manual;
        }
    }
    for pool in [1, 2, 10] {
        let p = plan_from_dag(&dag_specs, &cfg(pool));
        let sensor_phase = positions(&p, "test.py:etag")[0].0;
        for (phase, _, _) in positions(&p, "test.py:leaf") {
            assert!(sensor_phase < phase, "pool={pool}");
        }
    }
}

#[test]
fn unpartitioned_producer_of_partitioned_chain_runs_once() {
    // a → p1(k) → p2(k): the unpartitioned head used to be copied into every chunk of the
    // partitioned chain (so it ran once per chunk). It must run exactly once, first.
    let dag = build_partitioned_dag(&[
        ("a", &[], &[]),
        ("p1", &["a"], &[("k", &["x", "y", "z", "w"])]),
        ("p2", &["p1"], &[("k", &["x", "y", "z", "w"])]),
    ]);
    let p = plan_from_dag(&dag, &cfg(4));
    assert_eq!(p.total_steps, 9);
    let producer = positions(&p, "test.py:a");
    assert_eq!(producer.len(), 1, "a must be planned once: {producer:?}");
    let first_partitioned_phase = positions(&p, "test.py:p1")
        .into_iter()
        .map(|(phase, _, _)| phase)
        .min()
        .unwrap();
    assert!(producer[0].0 < first_partitioned_phase);
}

/// #1192: steps partitioned alike read each other key for key inside one phase, so key `k` of a
/// fan-in starts when key `k` of each input is done (the coordinator's aligned dependency),
/// not when every key of every input is.
#[test]
fn a_key_for_key_fan_in_is_planned_in_its_inputs_phase() {
    let keys: &[&str] = &["k0", "k1", "k2", "k3"];
    let dag = build_partitioned_dag(&[
        ("a0", &[], &[("key", keys)]),
        ("b0", &[], &[("key", keys)]),
        ("a1", &["a0", "b0"], &[("key", keys)]),
        ("b1", &["a0", "b0"], &[("key", keys)]),
        ("a2", &["a1", "b1"], &[("key", keys)]),
    ]);
    for pool in [1, 2, 4, 10] {
        let p = plan_from_dag(&dag, &cfg(pool));
        assert_eq!(p.phases.len(), 1, "pool={pool}");
        assert_eq!(p.total_steps, 20, "pool={pool}");
    }
}

/// An input partitioned differently from its consumer has no key for key ordering in the
/// coordinator: the consumer stays in a later phase. (With one worker, single-stream phases are
/// merged into one stream as before, `merge_single_stream_phases`.)
#[test]
fn an_input_partitioned_differently_stays_a_phase_barrier() {
    let dag = build_partitioned_dag(&[
        ("x", &[], &[("key", &["a", "b"])]),
        ("y", &[], &[("key", &["a", "b"])]),
        ("z", &["x", "y"], &[("key", &["a", "b", "c"])]),
    ]);
    assert!(!reads_in_step(&dag, "test.py:x", "test.py:z"));
    assert!(reads_loaded_in_step(&dag, "test.py:x", "test.py:z"));
    for pool in [2, 10] {
        let p = plan_from_dag(&dag, &cfg(pool));
        let x = positions(&p, "test.py:x");
        for (zp, _, _) in positions(&p, "test.py:z") {
            assert!(x.iter().all(|(xp, _, _)| *xp < zp), "pool={pool}");
        }
    }
}

/// A batched consumer (`batch=`) groups its keys into calls when its phase starts, from the keys
/// that run: it stays in a later phase than its inputs, so a failed key of an input is left out of
/// its calls as before (#1192).
#[test]
fn a_batched_consumer_stays_a_phase_barrier() {
    let source = "@asset(cutoff=False, partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})\n\
                  def scored(k: str) -> int:\n    return 1\n\n\n\
                  @asset(cutoff=False, partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})\n\
                  def other(k: str) -> int:\n    return 1\n\n\n\
                  @asset(inputs={\"s\": scored, \"o\": other}, \
                  partitions={\"k\": partitions([\"a\", \"b\", \"c\"])}, batch=\"all\")\n\
                  def promo(k: list[str], s, o) -> dict:\n    return {}\n\n\n\
                  @asset(inputs={\"s\": scored, \"o\": other}, \
                  partitions={\"k\": partitions([\"a\", \"b\", \"c\"])})\n\
                  def plain(k: str, s: int, o: int) -> int:\n    return 1\n";
    let nodes = barca_python::parse::extract_nodes(source, "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    for pool in [2, 10] {
        let p = plan_from_dag(&dag, &cfg(pool));
        let scored = positions(&p, "t.py:scored");
        for (bp, _, _) in positions(&p, "t.py:promo") {
            assert!(scored.iter().all(|(sp, _, _)| *sp < bp), "pool={pool}");
        }
        // The same reads without `batch=` share the inputs' phase.
        let plain = positions(&p, "t.py:plain");
        assert!(
            plain
                .iter()
                .all(|(pp, _, _)| scored.iter().all(|(sp, _, _)| sp == pp)),
            "pool={pool}"
        );
    }
}

#[test]
fn plan_non_partitioned_remains_single_step() {
    // Regular asset without partitions → 1 step, no partition_keys
    let dag = build_partitioned_dag(&[("simple", &[], &[])]);
    let p = plan_from_dag(&dag, &cfg(10));

    assert_eq!(p.total_steps, 1);
    assert!(p.phases[0].streams[0].steps[0].partition_keys.is_empty());
    assert!(p.phases[0].streams[0].steps[0].step_id.partition.is_empty());
}

// ═══════════════════════════════════════════════════════════════════════
// FAN-IN (collect()) — regression coverage for #97
//
// A collect()-consuming node must never be chain-fused with its
// partitioned producer: fusion would let the consumer run in the same
// phase as the still-executing partition chunks (see build_phases'
// "unpartitioned steps run in every chunk / as their own late work
// unit" handling), racing ahead of data it depends on. It must land in
// its own chain, and — via cross-chain deps — a strictly later phase.
// ═══════════════════════════════════════════════════════════════════════

fn build_collect_dag(producer_partitions: &[&str]) -> Dag {
    let producer = ExtractedNode {
        kind: NodeKind::Asset,
        function_name: "source".to_string(),
        explicit_name: None,
        freshness: Freshness::Always,
        max_failures: None,
        schedule_timeout: None,
        inputs: SmallVec::new(),
        partitions: HashMap::from([(
            "key".to_string(),
            PartitionSpec::Static {
                values: producer_partitions
                    .iter()
                    .map(|v| PartitionValue::Str(v.to_string()))
                    .collect(),
            },
        )]),
        sinks: SmallVec::new(),
        timeout_seconds: 300,
        retries: 1,
        cutoff: false,
        drop_extra_keys: false,
        sort_by: Vec::new(),
        weight: 1,
        deterministic: true,
        retry_backoff_seconds: 0.0,
        description: None,
        tags: HashMap::new(),
        is_unsafe: false,
        source_file: "test.py".to_string(),
        byte_offset: 0,
        line: 0,
        source_text: String::new(),
        cone_hash: String::new(),
        cone_parts: Vec::new(),
        artifact_serializer: None,
        param_types: HashMap::new(),
        return_type: None,
        parallel_calls: Vec::new(),
        env: Vec::new(),
        unused_inputs: Vec::new(),
        env_reads: Vec::new(),
        inherited_partitions: Vec::new(),
        batch: None,
        schedule_batch: None,
    };
    let collector = ExtractedNode {
        kind: NodeKind::Asset,
        function_name: "sink".to_string(),
        explicit_name: None,
        freshness: Freshness::Always,
        max_failures: None,
        schedule_timeout: None,
        inputs: SmallVec::from_vec(vec![DeclaredInput {
            param_name: "data".to_string(),
            upstream: NodeRef::FunctionName("source".to_string()),
            collected: true,
        }]),
        partitions: HashMap::new(),
        sinks: SmallVec::new(),
        timeout_seconds: 300,
        retries: 1,
        cutoff: false,
        drop_extra_keys: false,
        sort_by: Vec::new(),
        weight: 1,
        deterministic: true,
        retry_backoff_seconds: 0.0,
        description: None,
        tags: HashMap::new(),
        is_unsafe: false,
        source_file: "test.py".to_string(),
        byte_offset: 0,
        line: 0,
        source_text: String::new(),
        cone_hash: String::new(),
        cone_parts: Vec::new(),
        artifact_serializer: None,
        param_types: HashMap::new(),
        return_type: None,
        parallel_calls: Vec::new(),
        env: Vec::new(),
        unused_inputs: Vec::new(),
        env_reads: Vec::new(),
        inherited_partitions: Vec::new(),
        batch: None,
        schedule_batch: None,
    };
    barca_python::link::build(&[producer, collector]).unwrap()
}

#[test]
fn decompose_breaks_chain_at_collect_edge() {
    // source (2 partitions) --collect()--> sink
    // Even though source has exactly one successor and sink exactly one
    // predecessor, the Collect edge must not be chain-fused.
    let dag = build_collect_dag(&["a", "b"]);
    let topo = decompose(&dag);
    assert_eq!(topo.chains.len(), 2);
    for chain in &topo.chains {
        assert_eq!(chain.nodes.len(), 1);
    }
}

#[test]
fn plan_collect_fan_in_creates_phase_barrier() {
    // source (2 partitions) --collect()--> sink
    // Phase 0: source's 2 partition_keys. Phase 1: sink, gated on phase 0.
    let dag = build_collect_dag(&["a", "b"]);
    let p = plan_from_dag(&dag, &cfg(10));

    assert_eq!(p.phases.len(), 2);
    assert_eq!(p.phases[0].reason, PhaseReason::Initial);
    let phase0_steps: Vec<&StreamStep> =
        p.phases[0].streams.iter().flat_map(|s| &s.steps).collect();
    // pool_size=10 with 2 partitions → chunk_size 1 → one StreamStep per key.
    let phase0_pk_count: usize = phase0_steps.iter().map(|s| s.partition_keys.len()).sum();
    assert!(
        phase0_steps
            .iter()
            .all(|s| s.step_id.base_id() == "test.py:source")
    );
    assert_eq!(phase0_pk_count, 2);

    let phase1_steps: Vec<&StreamStep> =
        p.phases[1].streams.iter().flat_map(|s| &s.steps).collect();
    assert_eq!(phase1_steps.len(), 1);
    assert_eq!(phase1_steps[0].step_id.base_id(), "test.py:sink");
    assert!(
        matches!(&p.phases[1].reason, PhaseReason::FanIn { node_id } if node_id == "test.py:sink")
    );
}

/// Regression test for a second manifestation of #97, found while fixing
/// it: `merge_single_stream_phases` only checked whether the phase *being
/// merged* had unresolved dynamic partitions (`partitions_from`), not
/// whether the phase it would merge *into* did. A collect() consumer of a
/// `partitions_from`-partitioned producer is its own single-stream phase
/// and would get silently folded into the still-pending producer's phase,
/// landing in the exact same "runs before its data exists" bug as the
/// static-partition case, just via phase merging instead of chain fusion.
#[test]
fn plan_dynamic_partition_collect_not_merged_into_pending_phase() {
    let tickers = ExtractedNode {
        kind: NodeKind::Asset,
        function_name: "tickers".to_string(),
        explicit_name: None,
        freshness: Freshness::Always,
        max_failures: None,
        schedule_timeout: None,
        inputs: SmallVec::new(),
        partitions: HashMap::new(),
        sinks: SmallVec::new(),
        timeout_seconds: 300,
        retries: 1,
        cutoff: false,
        drop_extra_keys: false,
        sort_by: Vec::new(),
        weight: 1,
        deterministic: true,
        retry_backoff_seconds: 0.0,
        description: None,
        tags: HashMap::new(),
        is_unsafe: false,
        source_file: "test.py".to_string(),
        byte_offset: 0,
        line: 0,
        source_text: String::new(),
        cone_hash: String::new(),
        cone_parts: Vec::new(),
        artifact_serializer: None,
        param_types: HashMap::new(),
        return_type: None,
        parallel_calls: Vec::new(),
        env: Vec::new(),
        unused_inputs: Vec::new(),
        env_reads: Vec::new(),
        inherited_partitions: Vec::new(),
        batch: None,
        schedule_batch: None,
    };
    let fetch_prices = ExtractedNode {
        kind: NodeKind::Asset,
        function_name: "fetch_prices".to_string(),
        explicit_name: None,
        freshness: Freshness::Always,
        max_failures: None,
        schedule_timeout: None,
        inputs: SmallVec::new(),
        partitions: HashMap::from([(
            "ticker".to_string(),
            PartitionSpec::DerivedFrom {
                source_ref: NodeRef::FunctionName("tickers".to_string()),
            },
        )]),
        sinks: SmallVec::new(),
        timeout_seconds: 300,
        retries: 1,
        cutoff: false,
        drop_extra_keys: false,
        sort_by: Vec::new(),
        weight: 1,
        deterministic: true,
        retry_backoff_seconds: 0.0,
        description: None,
        tags: HashMap::new(),
        is_unsafe: false,
        source_file: "test.py".to_string(),
        byte_offset: 0,
        line: 0,
        source_text: String::new(),
        cone_hash: String::new(),
        cone_parts: Vec::new(),
        artifact_serializer: None,
        param_types: HashMap::new(),
        return_type: None,
        parallel_calls: Vec::new(),
        env: Vec::new(),
        unused_inputs: Vec::new(),
        env_reads: Vec::new(),
        inherited_partitions: Vec::new(),
        batch: None,
        schedule_batch: None,
    };
    let aggregate = ExtractedNode {
        kind: NodeKind::Asset,
        function_name: "aggregate".to_string(),
        explicit_name: None,
        freshness: Freshness::Always,
        max_failures: None,
        schedule_timeout: None,
        inputs: SmallVec::from_vec(vec![DeclaredInput {
            param_name: "reports".to_string(),
            upstream: NodeRef::FunctionName("fetch_prices".to_string()),
            collected: true,
        }]),
        partitions: HashMap::new(),
        sinks: SmallVec::new(),
        timeout_seconds: 300,
        retries: 1,
        cutoff: false,
        drop_extra_keys: false,
        sort_by: Vec::new(),
        weight: 1,
        deterministic: true,
        retry_backoff_seconds: 0.0,
        description: None,
        tags: HashMap::new(),
        is_unsafe: false,
        source_file: "test.py".to_string(),
        byte_offset: 0,
        line: 0,
        source_text: String::new(),
        cone_hash: String::new(),
        cone_parts: Vec::new(),
        artifact_serializer: None,
        param_types: HashMap::new(),
        return_type: None,
        parallel_calls: Vec::new(),
        env: Vec::new(),
        unused_inputs: Vec::new(),
        env_reads: Vec::new(),
        inherited_partitions: Vec::new(),
        batch: None,
        schedule_batch: None,
    };
    let dag = barca_python::link::build(&[tickers, fetch_prices, aggregate]).unwrap();
    let p = plan_from_dag(&dag, &cfg(10));

    // tickers, fetch_prices (pending), and aggregate must land in three
    // distinct phases — merging any two would let aggregate dispatch
    // before fetch_prices' real (dynamically-resolved) partitions exist.
    assert_eq!(p.phases.len(), 3);
    let base_ids_in = |phase: &Phase| -> Vec<String> {
        phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .map(|st| st.step_id.base_id().to_string())
            .collect()
    };
    assert_eq!(base_ids_in(&p.phases[0]), vec!["test.py:tickers"]);
    assert_eq!(base_ids_in(&p.phases[1]), vec!["test.py:fetch_prices"]);
    assert_eq!(base_ids_in(&p.phases[2]), vec!["test.py:aggregate"]);
    assert!(
        !p.phases[1].streams[0].steps[0]
            .pending_partitions
            .is_empty()
    );
}

/// #331, #325: a `collect()` fan-in is never in the same phase as the node it collects,
/// whatever the pool size and however many keys there are. With one worker, or with one
/// key, the producer's phase and the fan-in's phase are one stream each, and
/// `merge_single_stream_phases` used to fuse them: the fan-in then started with no
/// collected input (`TypeError: summary() missing 1 required positional argument`).
#[test]
fn a_fan_in_is_never_fused_into_the_phase_it_collects_from() {
    for keys in 1..=5usize {
        let listed: Vec<String> = (0..keys).map(|k| format!("\"k{k}\"")).collect();
        let source = format!(
            "@asset()\ndef base() -> int:\n    return 1\n\n\n\
                 @asset(inputs={{\"b\": base}}, partitions={{\"k\": partitions([{}])}})\n\
                 def part(k: str, b: int) -> dict:\n    return {{}}\n\n\n\
                 @asset(partitions={{\"k\": partitions_from(part)}})\n\
                 def per_key(k: str, part: dict) -> dict:\n    return part\n\n\n\
                 @asset(inputs={{\"parts\": collect(part)}})\n\
                 def summary(parts: list) -> int:\n    return len(parts)\n\n\n\
                 @asset(inputs={{\"s\": summary, \"rows\": collect(per_key)}})\n\
                 def report(s: int, rows: list) -> int:\n    return s\n",
            listed.join(", ")
        );
        let nodes = barca_python::parse::extract_nodes(&source, "t.py").unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        for pool_size in 1..=8usize {
            let config = ResourceConfig {
                pool_size,
                concurrency_groups: HashMap::new(),
            };
            let plan = plan_from_dag(&dag, &config);
            let phase_of = |name: &str| -> Vec<usize> {
                plan.phases
                    .iter()
                    .enumerate()
                    .filter(|(_, phase)| {
                        phase
                            .streams
                            .iter()
                            .flat_map(|s| &s.steps)
                            .any(|st| st.step_id.base_id() == format!("t.py:{name}"))
                    })
                    .map(|(i, _)| i)
                    .collect()
            };
            let context = format!("{keys} keys, pool of {pool_size}");
            for (fan_in, collected) in [
                ("summary", "part"),
                ("report", "per_key"),
                ("report", "summary"),
            ] {
                let consumer = phase_of(fan_in);
                let producer = phase_of(collected);
                assert_eq!(consumer.len(), 1, "{context}: {fan_in}");
                assert!(!producer.is_empty(), "{context}: {collected}");
                if collected != "summary" {
                    assert!(
                        producer.iter().all(|p| *p < consumer[0]),
                        "{context}: `{fan_in}` (phase {consumer:?}) collects `{collected}` \
                             (phase {producer:?}) and must be in a later phase"
                    );
                }
            }
            // Every step is planned exactly once per key.
            assert_eq!(plan.total_steps, 3 + 2 * keys, "{context}");
        }
    }
}

#[test]
fn range_plans_preserve_static_chunks_chains_and_phase_layout() {
    let nodes = barca_python::parse::extract_nodes(
        r#"
from barca import asset, collect, partitions
@asset(partitions={"z": partitions(["z", "a", "m"]), "a": partitions([1, 2])})
def first(a: str, z: str): return a + z
@asset(partitions={"z": partitions(["z", "a", "m"]), "a": partitions([1, 2])}, inputs={"v": first})
def second(a: str, z: str, v: str): return v
@asset(inputs={"values": collect(second)})
def total(values: list): return len(values)
@asset
def beside(): return 1
"#,
        "t.py",
    )
    .unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    for pool_size in [1, 2, 4, 9] {
        let cfg = ResourceConfig {
            pool_size,
            concurrency_groups: HashMap::new(),
        };
        let held = plan_from_dag(&dag, &cfg);
        let ranges = plan_from_dag_ranges(&dag, &cfg);
        assert_eq!(held.total_steps, ranges.total_steps);
        assert_eq!(held.phases.len(), ranges.phases.len());
        for (held_phase, range_phase) in held.phases.iter().zip(&ranges.phases) {
            assert_eq!(held_phase.reason, range_phase.reason);
            assert_eq!(held_phase.streams.len(), range_phase.streams.len());
            for (held_stream, range_stream) in held_phase.streams.iter().zip(&range_phase.streams) {
                assert_eq!(held_stream.stream_id, range_stream.stream_id);
                assert_eq!(held_stream.steps.len(), range_stream.steps.len());
                for (held_step, range_step) in held_stream.steps.iter().zip(&range_stream.steps) {
                    assert_eq!(held_step.step_id, range_step.step_id);
                    assert_eq!(held_step.inputs, range_step.inputs);
                    assert_eq!(held_step.pending_partitions, range_step.pending_partitions);
                    if let Some(range) = &range_step.partition_range {
                        assert!(range_step.partition_keys.is_empty());
                        let node = dag.get_node(range_step.step_id.base_id()).unwrap();
                        let all: Vec<PartitionKey> = expand_partition_combos(
                            &collect_static_partitions(&node.decl.partitions),
                        )
                        .into_iter()
                        .map(PartitionKey::from)
                        .collect();
                        assert_eq!(held_step.partition_keys, all[range.clone()]);
                    } else {
                        assert_eq!(held_step.partition_keys, range_step.partition_keys);
                    }
                }
            }
        }
    }
}

#[test]
fn a_million_static_product_keys_remain_ordinal_ranges_during_planning() {
    let keys =
        serde_json::to_string(&(0..1000).map(|i| format!("k{i}")).collect::<Vec<_>>()).unwrap();
    let code = format!(
        "from barca import asset, partitions\n@asset(partitions={{'x': partitions({keys}), 'y': partitions({keys})}})\ndef value(x: str, y: str): return x + y\n"
    );
    let nodes = barca_python::parse::extract_nodes(&code, "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    let plan = plan_from_dag_ranges(
        &dag,
        &ResourceConfig {
            pool_size: 4,
            concurrency_groups: HashMap::new(),
        },
    );
    assert_eq!(plan.total_steps, 1_000_000);
    let steps: Vec<_> = plan
        .phases
        .iter()
        .flat_map(|phase| &phase.streams)
        .flat_map(|stream| &stream.steps)
        .collect();
    assert_eq!(steps.len(), 4);
    assert!(
        steps
            .iter()
            .all(|step| step.partition_keys.is_empty() && step.keyed.order.is_none())
    );
    assert_eq!(
        steps
            .iter()
            .map(|step| step.partition_range.as_ref().unwrap().len())
            .sum::<usize>(),
        1_000_000
    );
}

#[test]
fn an_unrepresentable_static_product_does_not_expand_or_overflow_the_range_planner() {
    let dims = (0..20)
        .map(|i| format!("'d{i}': partitions([0,1,2,3,4,5,6,7,8,9])"))
        .collect::<Vec<_>>()
        .join(",");
    let args = (0..20)
        .map(|i| format!("d{i}: str"))
        .collect::<Vec<_>>()
        .join(",");
    let code = format!(
        "from barca import asset, partitions\n@asset(partitions={{{dims}}})\ndef value({args}): return 1\n"
    );
    let nodes = barca_python::parse::extract_nodes(&code, "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    let plan = plan_from_dag_ranges(
        &dag,
        &ResourceConfig {
            pool_size: 4,
            concurrency_groups: HashMap::new(),
        },
    );
    assert_eq!(plan.total_steps, usize::MAX);
    assert!(
        plan.phases
            .iter()
            .flat_map(|phase| &phase.streams)
            .flat_map(|stream| &stream.steps)
            .all(|step| step.partition_keys.is_empty())
    );
}

#[test]
fn selected_range_plans_preserve_the_prefiltered_chunk_layout() {
    use crate::partition_selection::PartitionSelection;
    let nodes = barca_python::parse::extract_nodes(r#"
from barca import asset, collect, partitions
@asset(partitions={"z": partitions(["z", "a", "m", "a"]), "a": partitions([1, 2, "1"]), "empty": partitions([])})
def first(a: str, z: str, empty: str = ""): return a + z + empty
@asset(partitions={"z": partitions(["z", "a", "m", "a"]), "a": partitions([1, 2, "1"]), "empty": partitions([])}, inputs={"value": first})
def second(a: str, z: str, value: str, empty: str = ""): return value + empty
@asset(inputs={"values": collect(second)})
def total(values: list): return len(values)
@asset
def beside(): return 1
"#, "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    for raw in [
        "a=1",
        r#"{"a":[1,2],"z":["a","z"]}"#,
        r#"[{"a":1,"z":"a"},{"a":2,"z":"m"}]"#,
        "a=99",
        "other=x",
        "empty=x",
    ] {
        let selection = PartitionSelection::parse(raw).unwrap();
        for pool_size in [1, 2, 4, 9] {
            let cfg = ResourceConfig {
                pool_size,
                concurrency_groups: HashMap::new(),
            };
            let held = plan_from_dag_narrowed(&dag, &cfg, Some(&selection));
            let ranges = plan_from_dag_ranges_narrowed(&dag, &cfg, Some(&selection));
            assert_eq!(
                held.total_steps, ranges.total_steps,
                "{raw}, pool {pool_size}"
            );
            assert_eq!(held.phases.len(), ranges.phases.len());
            for (left, right) in held.phases.iter().zip(&ranges.phases) {
                assert_eq!(left.reason, right.reason);
                assert_eq!(left.streams.len(), right.streams.len());
                for (left, right) in left.streams.iter().zip(&right.streams) {
                    assert_eq!(left.stream_id, right.stream_id);
                    assert_eq!(left.steps.len(), right.steps.len());
                    for (left, right) in left.steps.iter().zip(&right.steps) {
                        assert_eq!(left.step_id, right.step_id);
                        assert_eq!(left.inputs, right.inputs);
                        if let Some(range) = &right.partition_range {
                            assert!(right.partition_keys.is_empty());
                            let node = dag.get_node(right.step_id.base_id()).unwrap();
                            let mut axes = collect_static_partitions(&node.decl.partitions);
                            selection.prefilter(&mut axes);
                            let sizes = selection.static_axis_sizes(&node.decl.partitions);
                            assert_eq!(sizes.len(), axes.len());
                            for (dim, values) in &axes {
                                assert_eq!(sizes[dim.as_str()], values.len());
                            }
                            let keys: Vec<PartitionKey> = expand_partition_combos(&axes)
                                .into_iter()
                                .map(PartitionKey::from)
                                .collect();
                            assert_eq!(left.partition_keys, keys[range.clone()]);
                        } else {
                            assert_eq!(left.partition_keys, right.partition_keys);
                        }
                    }
                }
            }
            let selected = crate::targets::plan_for_targets_ranges(
                &dag,
                &["t.py:second"],
                &cfg,
                "get",
                Some(&selection),
            );
            let ordinary = crate::targets::plan_for_targets(
                &dag,
                &["t.py:second"],
                &cfg,
                "get",
                Some(&selection),
            );
            assert_eq!(selected.total_steps, ordinary.total_steps);
            assert!(
                selected
                    .step_ids()
                    .all(|id| id != "t.py:beside" && id != "t.py:total")
            );
        }
    }
}

#[test]
fn a_selected_static_product_is_planned_without_materializing_either_domain() {
    use crate::partition_selection::PartitionSelection;
    let keys = (0..1000)
        .map(|i| format!("\"k{i}\""))
        .collect::<Vec<_>>()
        .join(",");
    let nodes = barca_python::parse::extract_nodes(&format!(
        "from barca import asset, partitions\n@asset(partitions={{\"a\": partitions([{keys}]), \"z\": partitions([{keys}])}})\ndef cell(a: str, z: str): return a + z\n"
    ), "t.py").unwrap();
    let dag = barca_python::link::build(&nodes).unwrap();
    let selection = PartitionSelection::parse(r#"{"a":"k999","z":"k0"}"#).unwrap();
    let plan = plan_from_dag_ranges_narrowed(
        &dag,
        &ResourceConfig {
            pool_size: 4,
            concurrency_groups: HashMap::new(),
        },
        Some(&selection),
    );
    assert_eq!(plan.total_steps, 1);
    let steps: Vec<_> = plan
        .phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
        .collect();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].partition_range, Some(0..1));
    assert!(steps[0].partition_keys.is_empty());
    assert!(steps[0].keyed.order.is_none());
}

/// A step with another number of keys than the first partitioned step of its chain has each
/// key in one chunk. It was copied whole into every chunk of that step's keys, so each key
/// was planned once per chunk: run again by each worker, counted that often by a dry run,
/// and, batched, a panic where its keys were prepared (#1391, #1386).
#[test]
fn a_step_with_another_key_count_than_its_chain_is_planned_once_per_key() {
    let cases = [
        // An upstream that lacks some of the reader's keys.
        (
            "\"a\", \"b\", \"c\"",
            "{\"k\": partitions([\"q\", \"a\", \"b\", \"y\"])}",
            "k: str",
            4,
        ),
        // A reader on another dimension.
        (
            "\"a\", \"b\", \"c\", \"d\", \"e\", \"f\"",
            "{\"j\": partitions([\"z\", \"a\", \"q\"])}",
            "j: str",
            3,
        ),
        // A reader with one more dimension.
        (
            "\"a\", \"b\", \"c\"",
            "{\"k\": partitions([\"a\", \"b\", \"c\"]), \"day\": partitions([\"mon\", \"tue\"])}",
            "k: str, day: str",
            6,
        ),
    ];
    for (up_keys, partitions, params, expected) in cases {
        let source = format!(
            "@asset(partitions={{\"k\": partitions([{up_keys}])}})\n\
             def up(k: str) -> str:\n    return k\n\n\n\
             @asset(inputs={{\"value\": up}}, partitions={partitions})\n\
             def down({params}, value) -> str:\n    return \"\"\n"
        );
        let nodes = barca_python::parse::extract_nodes(&source, "t.py").unwrap();
        let dag = barca_python::link::build(&nodes).unwrap();
        for pool_size in 1..=9usize {
            let config = ResourceConfig {
                pool_size,
                concurrency_groups: HashMap::new(),
            };
            let plan = plan_from_dag(&dag, &config);
            let mut keys: Vec<String> = plan
                .phases
                .iter()
                .flat_map(|phase| &phase.streams)
                .flat_map(|stream| &stream.steps)
                .filter(|step| step.step_id.base_id() == "t.py:down")
                .flat_map(|step| step.partition_keys.iter().map(|key| key.suffix()))
                .collect();
            let planned = keys.len();
            keys.sort();
            keys.dedup();
            assert_eq!(
                (planned, keys.len()),
                (expected, expected),
                "{partitions} at pool size {pool_size}"
            );
        }
    }
}

/// How often each key of `base` is planned (held keys), and how often each ordinal is (a
/// plan of ranges).
fn times_planned(p: &ExecutionPlan, base: &str) -> Vec<usize> {
    let mut by_key: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    for step in p
        .phases
        .iter()
        .flat_map(|ph| &ph.streams)
        .flat_map(|s| &s.steps)
    {
        if step.step_id.base_id() != base {
            continue;
        }
        for pk in &step.partition_keys {
            *by_key.entry(pk.display_id(base)).or_default() += 1;
        }
        for ordinal in step.partition_range.clone().unwrap_or(0..0) {
            *by_key.entry(format!("{ordinal:09}")).or_default() += 1;
        }
    }
    by_key.into_values().collect()
}

#[test]
fn a_chained_step_with_another_key_count_has_each_key_in_exactly_one_chunk() {
    // #1391: `detail(k, day)` is the only consumer of `base(k)`, so the two are one chain. A
    // chained step whose key count differed from the first one's was copied whole into every
    // chunk, and each of its keys ran once per chunk: 15 steps for 9 at pool 2, 21 at pool 3.
    for keys in [3usize, 8, 50] {
        let names: Vec<String> = (0..keys).map(|i| format!("k{i}")).collect();
        let ks: Vec<&str> = names.iter().map(String::as_str).collect();
        let dag = build_partitioned_dag(&[
            ("base", &[], &[("k", &ks)]),
            ("detail", &["base"], &[("k", &ks), ("day", &["d1", "d2"])]),
            // The same the other way round: the wider node first.
            ("wide", &[], &[("k", &ks), ("day", &["d1", "d2"])]),
            ("thin", &["wide"], &[("k", &ks)]),
        ]);
        for pool in [1usize, 2, 3, 8, 64] {
            for ranges in [false, true] {
                let p = if ranges {
                    plan_from_dag_ranges(&dag, &cfg(pool))
                } else {
                    plan_from_dag(&dag, &cfg(pool))
                };
                for (base, count) in [
                    ("test.py:base", keys),
                    ("test.py:detail", keys * 2),
                    ("test.py:wide", keys * 2),
                    ("test.py:thin", keys),
                ] {
                    assert_eq!(
                        times_planned(&p, base),
                        vec![1; count],
                        "{base}: keys={keys} pool={pool} ranges={ranges}"
                    );
                }
                assert_eq!(p.total_steps, keys * 6, "keys={keys} pool={pool}");
            }
        }
    }
}

#[test]
fn chained_steps_with_the_same_keys_stay_together_beside_one_with_another_count() {
    // Two steps with the same keys above a wider one: every key once, and the two alike are
    // still cut alike, so a stream holds the same keys of both.
    for pool in [1usize, 2, 3, 8] {
        let dag = build_partitioned_dag(&[
            ("first", &[], &[("k", &["a", "b", "c", "d"])]),
            ("second", &["first"], &[("k", &["a", "b", "c", "d"])]),
            (
                "third",
                &["second"],
                &[("k", &["a", "b", "c", "d"]), ("day", &["d1", "d2"])],
            ),
        ]);
        let p = plan_from_dag(&dag, &cfg(pool));
        for (base, count) in [("first", 4), ("second", 4), ("third", 8)] {
            assert_eq!(
                times_planned(&p, &format!("test.py:{base}")),
                vec![1; count],
                "{base}: pool={pool}"
            );
        }
        // Steps with the same keys stay together, chunk for chunk.
        for stream in &p.phases[0].streams {
            let keys_of = |base: &str| -> Vec<String> {
                stream
                    .steps
                    .iter()
                    .filter(|s| s.step_id.base_id() == base)
                    .flat_map(|s| s.partition_keys.iter().map(|pk| pk.display_id("")))
                    .collect()
            };
            assert_eq!(
                keys_of("test.py:first"),
                keys_of("test.py:second"),
                "pool={pool}"
            );
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// A reader of a node and of a fan-in below that node (#1404)
// ═══════════════════════════════════════════════════════════════════════════════

const K: (&str, &[&str]) = ("k", &["a", "b", "c"]);

/// `base(k)`; `total = collect(base)`; `by_other(other)` reads `total`; `outk(k)` reads
/// `collect(by_other)` and `base`. Beside them `p(k)` then `q(k)`, which read nothing of the
/// others.
fn reader_of_a_node_and_a_fan_in_below_it() -> Dag {
    build_collecting_dag(
        &[
            ("base", &[], &[K]),
            ("total", &["base"], &[]),
            ("by_other", &["total"], &[("other", &["x", "y"])]),
            ("outk", &["by_other", "base"], &[K]),
            ("p", &[], &[K]),
            ("q", &["p"], &[K]),
        ],
        &[("total", "base"), ("outk", "by_other")],
    )
}

/// The chains as lists of function names, sorted.
fn chain_names(chains: &[Chain]) -> Vec<Vec<&str>> {
    let mut names: Vec<Vec<&str>> = chains
        .iter()
        .map(|chain| {
            chain
                .nodes
                .iter()
                .map(|id| id.strip_prefix("test.py:").unwrap())
                .collect()
        })
        .collect();
    names.sort();
    names
}

/// The phase of each base id, and how many times each key (or the step, for a node without
/// keys) is planned.
fn planned(plan: &ExecutionPlan) -> (HashMap<String, usize>, HashMap<String, usize>) {
    let mut phase_of = HashMap::new();
    let mut times = HashMap::new();
    for (at, phase) in plan.phases.iter().enumerate() {
        for step in phase.streams.iter().flat_map(|s| &s.steps) {
            let base = step.step_id.base_id();
            phase_of.insert(base.to_string(), at);
            if step.partition_keys.is_empty() {
                *times.entry(step.step_id.display()).or_default() += 1;
            }
            for key in &step.partition_keys {
                *times.entry(key.display_id(base)).or_default() += 1;
            }
        }
    }
    (phase_of, times)
}

#[test]
fn a_reader_of_a_node_and_of_a_fan_in_below_it_is_planned() {
    let dag = reader_of_a_node_and_a_fan_in_below_it();
    // `outk` is the only step that reads `base` as an ordinary input and `base` its only such
    // input: fused into one chain, the chain read `by_other`, which read `total`, which read
    // the chain, and no chain of that cycle was given a phase. The rule is `detect_chains`'s
    // own (`topology_of` is not asked), and it leaves the chain beside them alone.
    let chains = detect_chains(&dag, &dag.topo_order());
    assert_eq!(
        chain_names(&chains),
        [
            vec!["base"],
            vec!["by_other"],
            vec!["outk"],
            vec!["p", "q"],
            vec!["total"]
        ]
    );
    assert_eq!(
        chain_names(&decompose(&dag).chains),
        chain_names(&chains),
        "no chain is left for `topology_of` to split"
    );
    for pool in [1, 2, 3, 8, 16] {
        let plan = plan_from_dag(&dag, &cfg(pool));
        assert_eq!(plan.total_steps, 15, "pool {pool}");
        let (phase_of, times) = planned(&plan);
        assert_eq!(times.len(), 15, "pool {pool}: {times:?}");
        assert!(times.values().all(|n| *n == 1), "pool {pool}: {times:?}");
        // A fan-in is in a later phase than what it collects. `by_other` may share the phase
        // of `total` (one stream runs them in order), never an earlier one.
        let phase = |name: &str| phase_of[&format!("test.py:{name}")];
        assert!(phase("base") < phase("total"), "pool {pool}: {phase_of:?}");
        assert!(
            phase("total") <= phase("by_other"),
            "pool {pool}: {phase_of:?}"
        );
        assert!(
            phase("by_other") < phase("outk"),
            "pool {pool}: {phase_of:?}"
        );
        assert_eq!(phase("p"), phase("q"), "pool {pool}: {phase_of:?}");
    }
}

#[test]
fn a_reader_of_its_own_chain_through_a_fan_in_stays_fused() {
    // `score` reads `clean` key for key and collects `raw`, the head of the chain it would
    // join. The chain then reads nothing outside itself, so there is nothing to break: one
    // phase, each stream a key of `raw`, `clean` and `score` in that order, as before #1404.
    let dag = build_collecting_dag(
        &[
            ("raw", &[], &[K]),
            ("clean", &["raw"], &[K]),
            ("score", &["clean", "raw"], &[K]),
        ],
        &[("score", "raw")],
    );
    assert_eq!(
        chain_names(&decompose(&dag).chains),
        [vec!["raw", "clean", "score"]]
    );
    for pool in [1, 2, 3, 8] {
        let plan = plan_from_dag(&dag, &cfg(pool));
        assert_eq!(plan.total_steps, 9, "pool {pool}");
        assert_eq!(plan.phases.len(), 1, "pool {pool}");
        for stream in &plan.phases[0].streams {
            let bases: Vec<&str> = stream.steps.iter().map(|s| s.step_id.base_id()).collect();
            assert_eq!(
                bases,
                ["test.py:raw", "test.py:clean", "test.py:score"],
                "pool {pool}"
            );
        }
        let (_, times) = planned(&plan);
        assert_eq!(times.len(), 9, "pool {pool}: {times:?}");
        assert!(times.values().all(|n| *n == 1), "pool {pool}: {times:?}");
    }
}

#[test]
fn a_reader_of_its_own_chain_through_a_node_outside_it_is_not_fused() {
    // `score` collects `clean`, a node of the chain, which is not counted; it also collects
    // `side`, which is outside the chain and reads `raw`: that one is.
    let dag = build_collecting_dag(
        &[
            ("raw", &[], &[K]),
            ("clean", &["raw"], &[K]),
            ("side", &["raw"], &[]),
            ("mid", &["clean"], &[K]),
            ("score", &["mid", "clean", "side"], &[K]),
        ],
        &[("side", "raw"), ("score", "clean"), ("score", "side")],
    );
    let topology = decompose(&dag);
    assert_eq!(
        chain_names(&topology.chains),
        [vec!["raw", "clean", "mid"], vec!["score"], vec!["side"]]
    );
    for pool in [1, 2, 3, 8] {
        let plan = plan_from_dag(&dag, &cfg(pool));
        assert_eq!(plan.total_steps, 13, "pool {pool}");
        let (phase_of, times) = planned(&plan);
        assert_eq!(times.len(), 13, "pool {pool}: {times:?}");
        let phase = |name: &str| phase_of[&format!("test.py:{name}")];
        assert!(phase("raw") < phase("side"), "pool {pool}: {phase_of:?}");
        assert!(phase("side") < phase("score"), "pool {pool}: {phase_of:?}");
    }
}

#[test]
fn a_reader_of_a_fan_in_that_is_not_below_its_chain_stays_fused() {
    // `mid` reads `base` key for key and collects `other`, which nothing of the chain feeds:
    // the chain depends on `other` and on nothing that depends on it.
    let dag = build_collecting_dag(
        &[
            ("base", &[], &[K]),
            ("other", &[], &[("o", &["x", "y"])]),
            ("mid", &["base", "other"], &[K]),
        ],
        &[("mid", "other")],
    );
    assert_eq!(
        chain_names(&decompose(&dag).chains),
        [vec!["base", "mid"], vec!["other"]]
    );
    assert_eq!(plan_from_dag(&dag, &cfg(2)).total_steps, 8);
}

#[test]
fn chains_in_a_cycle_are_planned_node_by_node_and_the_others_as_they_are() {
    // The chains `detect_chains` made of this DAG before #1404, given back to the planner:
    // the three of the cycle are split (two are single nodes already), `p` then `q` is kept.
    let dag = reader_of_a_node_and_a_fan_in_below_it();
    let chain = |nodes: &[&str]| Chain {
        nodes: nodes.iter().map(|n| format!("test.py:{n}")).collect(),
    };
    let topology = topology_of(
        &dag,
        vec![
            chain(&["base", "outk"]),
            chain(&["total"]),
            chain(&["by_other"]),
            chain(&["p", "q"]),
        ],
    );
    assert_eq!(
        chain_names(&topology.chains),
        [
            vec!["base"],
            vec!["by_other"],
            vec!["outk"],
            vec!["p", "q"],
            vec!["total"]
        ]
    );
    let plan = plan(&dag, &topology, &cfg(2));
    assert_eq!(plan.total_steps, 15);
    let (_, times) = planned(&plan);
    assert_eq!(times.len(), 15, "{times:?}");
}

#[test]
fn two_chains_that_collect_each_other_are_planned() {
    // `a(k)` then `b(k)`, `x(d)` then `y(d)`; `b` collects `x` and `y` collects `a`. Neither
    // fan-in is below the chain its reader joins, so `detect_chains` makes both chains, and
    // each reads the other: before #1404 neither was given a phase, and beside `p` then `q`
    // the run exited 0 with only those two run. `topology_of` splits the two and keeps the
    // third.
    let d: (&str, &[&str]) = ("d", &["d0", "d1"]);
    let dag = build_collecting_dag(
        &[
            ("a", &[], &[K]),
            ("x", &[], &[d]),
            ("b", &["a", "x"], &[K]),
            ("y", &["x", "a"], &[d]),
            ("p", &[], &[K]),
            ("q", &["p"], &[K]),
        ],
        &[("b", "x"), ("y", "a")],
    );
    assert_eq!(
        chain_names(&detect_chains(&dag, &dag.topo_order())),
        [vec!["a", "b"], vec!["p", "q"], vec!["x", "y"]]
    );
    assert_eq!(
        chain_names(&decompose(&dag).chains),
        [vec!["a"], vec!["b"], vec!["p", "q"], vec!["x"], vec!["y"]]
    );
    for pool in [1, 2, 3, 8, 16] {
        let plan = plan_from_dag(&dag, &cfg(pool));
        assert_eq!(plan.total_steps, 16, "pool {pool}");
        let (phase_of, times) = planned(&plan);
        assert_eq!(times.len(), 16, "pool {pool}: {times:?}");
        assert!(times.values().all(|n| *n == 1), "pool {pool}: {times:?}");
        let phase = |name: &str| phase_of[&format!("test.py:{name}")];
        assert!(phase("x") < phase("b"), "pool {pool}: {phase_of:?}");
        assert!(phase("a") < phase("y"), "pool {pool}: {phase_of:?}");
        assert!(phase("a") <= phase("b"), "pool {pool}: {phase_of:?}");
        assert!(phase("x") <= phase("y"), "pool {pool}: {phase_of:?}");
    }
}
