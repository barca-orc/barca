//! A graph no Python frontend made: its steps name a runtime barca does not have and carry
//! content of any shape. Planning reads structure and carries content (#1205, stage 2), so the
//! plan is the same whatever the content is, and each step holds its node's content unchanged.
//!
//! Nothing here uses `barca-python`: the nodes are written as plain data.

use super::*;
use barca_model::dag::{DagParts, Edge};
use barca_model::ir::{
    DagNode, EdgeKind, Fingerprint, Freshness, Invocation, NodeDecl, NodeFindings, NodeKind,
    PartitionSpec, PartitionValue,
};
use serde_json::{Value, json};

fn node(id: &str, inputs: &[&str], keys: &[&str], content: Value) -> DagNode {
    let partitions = if keys.is_empty() {
        HashMap::new()
    } else {
        let values = keys
            .iter()
            .map(|k| PartitionValue::Str(k.to_string()))
            .collect();
        HashMap::from([("k".to_string(), PartitionSpec::Static { values })])
    };
    DagNode {
        id: id.to_string(),
        decl: NodeDecl {
            kind: NodeKind::Asset,
            explicit_name: None,
            description: None,
            tags: HashMap::new(),
            freshness: Freshness::Always,
            max_failures: None,
            schedule_timeout: None,
            schedule_batch: None,
            partitions,
            inherited_partitions: Vec::new(),
            batch: None,
            sinks: Default::default(),
            declared_sinks: None,
            artifact_serializer: None,
            env: Vec::new(),
            timeout_seconds: 60,
            retries: 2,
            retry_backoff_seconds: 0.5,
            weight: 3,
            deterministic: true,
            cutoff: false,
            drop_extra_keys: false,
            sort_by: Vec::new(),
        },
        resolved_inputs: inputs
            .iter()
            .map(|up| (format!("from_{up}"), up.to_string()))
            .collect(),
        resolved_collected: HashMap::new(),
        fingerprint: Fingerprint {
            definition_hash: format!("hash-of-{id}"),
            components: Vec::new(),
        },
        invoke: Invocation::new("fake", content),
        // A frontend with no source to point at and nothing to say about how inputs are read.
        location: None,
        lazy_inputs: HashMap::new(),
        findings: NodeFindings::default(),
    }
}

/// `extract -> clean[k] -> report[k]`, with `lookup` read by `report`.
fn graph(contents: [Value; 4]) -> Dag {
    let [a, b, c, d] = contents;
    let direct = |from, to| Edge {
        from,
        to,
        kind: EdgeKind::Direct,
    };
    Dag::from_parts(DagParts {
        nodes: vec![
            node("extract", &[], &[], a),
            node("lookup", &[], &[], b),
            node("clean", &["extract"], &["x", "y", "z"], c),
            node("report", &["clean", "lookup"], &["x", "y", "z"], d),
        ],
        edges: vec![direct(0, 2), direct(2, 3), direct(1, 3)],
        ..DagParts::default()
    })
    .expect("a valid graph")
}

/// Everything of a plan except the content its steps carry.
fn shape(plan: &ExecutionPlan) -> String {
    let mut out = format!("{} steps\n", plan.total_steps);
    for phase in &plan.phases {
        out.push_str(&format!("phase {:?}\n", phase.reason));
        for stream in &phase.streams {
            for step in &stream.steps {
                let mut inputs: Vec<_> = step.inputs.iter().collect();
                inputs.sort();
                out.push_str(&format!(
                    "  {} {} {:?} inputs={inputs:?} keys={:?} limits={}/{}/{}/{} ranged={:?}\n",
                    stream.stream_id,
                    step.step_id.display(),
                    step.kind,
                    step.partition_keys,
                    step.timeout_seconds,
                    step.retries,
                    step.weight,
                    step.retry_backoff_seconds,
                    step.ranged_inputs,
                ));
            }
        }
    }
    out
}

fn plan_of(dag: &Dag, pool_size: usize) -> ExecutionPlan {
    let config = ResourceConfig {
        pool_size,
        concurrency_groups: HashMap::new(),
    };
    plan(dag, &decompose(dag), &config)
}

#[test]
fn a_graph_of_another_runtime_plans_and_its_content_is_carried_unread() {
    // Content of every JSON shape, none of it a Python step's: were planning to look for a
    // file or a function in it, it would find none.
    let contents = [
        json!({"sql": "select 1", "source_file": 7, "function_name": ["not", "a", "name"]}),
        json!("a bare string"),
        json!([1, 2, {"nested": null}]),
        Value::Null,
    ];
    let dag = graph(contents.clone());
    for pool_size in [1, 2, 8] {
        let planned = plan_of(&dag, pool_size);
        assert_eq!(
            planned.total_steps, 8,
            "2 unpartitioned steps and 2 x 3 keys"
        );
        let mut seen: HashMap<&str, usize> = HashMap::new();
        for step in planned
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
        {
            let node = dag
                .get_node(step.step_id.base_id())
                .expect("a planned node");
            assert_eq!(step.invoke.runtime, "fake");
            assert_eq!(*step.invoke, node.invoke, "{} carries its content", node.id);
            // What the planner did read: the declaration.
            assert_eq!(
                (step.weight, step.retries, step.timeout_seconds),
                (3, 2, 60)
            );
            assert_eq!(step.inputs, node.resolved_inputs);
            *seen.entry(step.step_id.base_id()).or_default() += step.partition_keys.len().max(1);
        }
        assert_eq!(
            seen,
            HashMap::from([("extract", 1), ("lookup", 1), ("clean", 3), ("report", 3)])
        );
        // With other content on every node, the plan differs in the content and nothing else.
        let other = graph([json!(1), json!(2), json!(3), json!({"sql": "select 2"})]);
        assert_eq!(shape(&planned), shape(&plan_of(&other, pool_size)));
    }
}

#[test]
fn a_node_without_a_location_is_named_by_its_id() {
    let dag = graph([Value::Null, Value::Null, Value::Null, Value::Null]);
    let node = dag.get_node("clean").expect("clean");
    assert_eq!(node.display_name(), "clean");
    assert_eq!(node.location_file(), "");
    let over = barca_model::batch_override::BatchOverride::parse(&["clean=all".to_string()]);
    assert!(over.is_ok_and(|o| o.value_for(node).is_some()));
}
