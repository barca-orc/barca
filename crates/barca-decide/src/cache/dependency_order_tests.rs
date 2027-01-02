use super::*;
use barca_compile::planner::ResourceConfig;

const CHAINED: &str = r#"
from barca import asset, collect, partitions_from


@asset(cutoff=True)
def keys() -> list:
    return ["a", "b", "c"]


@asset(cutoff=True, partitions={"region": partitions_from(keys)})
def sales(region: str) -> dict:
    return {"region": region}


@asset(cutoff=True, partitions={"region": partitions_from(sales)})
def margin(region: str, sales: dict) -> dict:
    return sales


@asset(inputs={"m": collect(margin)})
def report(m: list) -> int:
    return len(m)
"#;

/// The phase of `sales` and `margin`, expanded over `keys` for a pool of `pool_size`.
fn expanded(dag: &Dag, keys: &[&str], pool_size: usize) -> Phase {
    let dir = tempfile::tempdir().unwrap();
    let artifact = dir.path().join("keys.json");
    std::fs::write(&artifact, serde_json::to_string(keys).unwrap()).unwrap();
    let outputs = HashMap::from([(
        "t.py:keys".to_string(),
        OutputRef {
            path: artifact.to_string_lossy().to_string(),
            format: "json".to_string(),
            size_bytes: 0,
            elapsed_seconds: None,
            content_hash: None,
        },
    )]);
    let config = ResourceConfig {
        pool_size,
        concurrency_groups: HashMap::new(),
    };
    let plan = barca_compile::planner::plan_from_dag(dag, &config);
    let phase = plan
        .phases
        .iter()
        .find(|p| {
            let mut steps = p.streams.iter().flat_map(|s| &s.steps);
            steps.any(|st| st.step_id.base_id() == "t.py:margin")
        })
        .expect("a phase with margin");
    barca_compile::dispatch::expand_pending_partitions(dag, phase, &outputs, pool_size)
        .phase
        .expect("expanded")
}

/// Run hashes of every key of `sales` and `margin`, hashed in the order `order` gives.
fn run_hashes<'p>(
    dag: &Dag,
    order: impl Iterator<Item = &'p barca_compile::planner::StreamStep>,
) -> Vec<(String, String)> {
    let mut state: HashMap<String, String> =
        HashMap::from([("t.py:keys".to_string(), "h_keys".to_string())]);
    for step in order {
        let def_hash = &dag
            .get_node(step.step_id.base_id())
            .unwrap()
            .fingerprint
            .definition_hash;
        for pk in &step.partition_keys {
            let hash = compute_run_hash(
                def_hash,
                Some(&pk.suffix()),
                step.inputs.values(),
                &state,
                &HashMap::new(),
                None,
            );
            state.insert(pk.display_id(&step.step_id.base), hash);
        }
    }
    let mut hashes: Vec<(String, String)> = state.into_iter().collect();
    hashes.sort();
    hashes
}

/// #330: the chunks of `sales` and of `margin` are placed in streams independently, so
/// stream by stream a key of `margin` can come before the same key of `sales`. In
/// dependency order it never does, and the run hashes are the same at every pool size.
#[test]
fn every_key_of_an_upstream_is_decided_before_any_key_of_its_consumer() {
    let mut nodes = barca_python::parse::extract_nodes(CHAINED, "t.py").unwrap();
    // Exercise legacy run-hash IR directly, without exposing it in the frontend.
    for node in &mut nodes {
        if ["keys", "sales", "margin"].contains(&node.function_name.as_str()) {
            node.cutoff = false;
        }
    }
    let dag = barca_python::link::build(&nodes).unwrap();
    let keys = ["a", "b", "c", "d", "e"];

    let reference = {
        let phase = expanded(&dag, &keys, 64);
        run_hashes(
            &dag,
            in_dependency_order(&dag, &phase)
                .into_iter()
                .map(|(_, s)| s),
        )
    };
    assert_eq!(reference.len(), 1 + 2 * keys.len());

    let mut stream_order_differs_somewhere = false;
    for pool_size in 1..=8 {
        let phase = expanded(&dag, &keys, pool_size);
        let ordered = in_dependency_order(&dag, &phase);

        // Every step of the phase, once, with the stream it came from.
        assert_eq!(
            ordered.len(),
            phase.streams.iter().map(|s| s.steps.len()).sum::<usize>()
        );
        for (stream, step) in &ordered {
            assert!(
                phase.streams[*stream]
                    .steps
                    .iter()
                    .any(|st| std::ptr::eq(st, *step))
            );
        }
        let bases: Vec<&str> = ordered.iter().map(|(_, s)| s.step_id.base_id()).collect();
        let last_sales = bases.iter().rposition(|b| *b == "t.py:sales").unwrap();
        let first_margin = bases.iter().position(|b| *b == "t.py:margin").unwrap();
        assert!(last_sales < first_margin, "pool of {pool_size}: {bases:?}");

        assert_eq!(
            run_hashes(&dag, ordered.into_iter().map(|(_, s)| s)),
            reference,
            "pool of {pool_size}"
        );

        // What the run loop used to do: stream by stream.
        let by_stream = phase.streams.iter().flat_map(|s| &s.steps);
        if run_hashes(&dag, by_stream) != reference {
            stream_order_differs_somewhere = true;
        }
    }
    assert!(
        stream_order_differs_somewhere,
        "stream order gave the reference hashes at every pool size: this test no longer \
             covers #330"
    );
}
