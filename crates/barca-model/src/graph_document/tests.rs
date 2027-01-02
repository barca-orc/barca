use super::*;

const FIXTURE: &str = include_str!("fixture.json");

fn fixture() -> Value {
    serde_json::from_str(FIXTURE).unwrap()
}

fn parse(value: &Value) -> Result<Dag, GraphDocumentError> {
    parse_json(&value.to_string())
}

#[test]
fn sensors_default_to_always_unless_freshness_is_explicit() {
    let mut doc = fixture();
    let sensor = doc["nodes"][0].as_object_mut().unwrap();
    sensor.remove("freshness");
    sensor.remove("schedule");
    let freshness = |doc: &Value| {
        parse(doc)
            .unwrap()
            .get_node("manifest")
            .unwrap()
            .decl
            .freshness
            .clone()
    };
    assert_eq!(freshness(&doc), Freshness::Always);
    doc["nodes"][0]["freshness"] = json!({"type":"Manual"});
    assert_eq!(freshness(&doc), Freshness::Manual);
}

#[test]
fn asset_cannot_opt_out_of_content_identity() {
    let mut doc = fixture();
    doc["nodes"][1]["cutoff"] = json!(false);
    assert!(
        parse(&doc)
            .unwrap_err()
            .to_string()
            .contains("remove cutoff=false")
    );
}

#[test]
fn terminal_sinks_have_independent_publication_identity() {
    let mut doc = fixture();
    let before = parse(&doc).unwrap();
    doc["sinks"] =
        json!([{"asset":"summary","destination":{"path":"report.json","server_only":true}}]);
    let after = parse(&doc).unwrap();
    let sink = after
        .sink_nodes()
        .find(|n| n.destination.path == "report.json")
        .unwrap();
    assert_eq!(sink.input, "summary");
    assert!(sink.destination.server_only);
    assert_eq!(
        before
            .get_node("summary")
            .unwrap()
            .fingerprint
            .definition_hash,
        after
            .get_node("summary")
            .unwrap()
            .fingerprint
            .definition_hash
    );
    doc["sinks"][0]["asset"] = json!("manifest");
    assert!(
        parse(&doc)
            .unwrap_err()
            .to_string()
            .contains("sinks require an asset")
    );
    doc["sinks"][0]["asset"] = json!("missing");
    assert!(
        parse(&doc)
            .unwrap_err()
            .to_string()
            .contains("unknown asset")
    );
}

#[test]
fn lowers_keyed_inherited_collected_and_whole_mapping_bindings() {
    let mut document = fixture();
    document["nodes"].as_array_mut().unwrap().push(json!({
        "id": "audit", "kind": "asset", "runtime": "python", "content": {},
        "inputs": {"mapping": {"node": "manifest"}}
    }));
    let dag = parse(&document).unwrap();
    let manifest = dag.get_node("manifest").unwrap();
    assert_eq!(manifest.kind(), NodeKind::Sensor);
    assert_eq!(manifest.decl.max_failures, Some(3));

    let decode = dag.get_node("decode").unwrap();
    assert_eq!(decode.resolved_inputs["revision"], "manifest");
    assert_eq!(dag.partition_sources("decode"), ["manifest"]);
    assert!(decode.decl.inherited_partitions.is_empty());

    let score = dag.get_node("score").unwrap();
    assert_eq!(score.resolved_inputs["decoded"], "decode");
    assert_eq!(score.decl.partitions, decode.decl.partitions);
    assert_eq!(score.decl.inherited_partitions, ["delivery"]);
    assert_eq!(dag.partition_sources("score"), ["manifest"]);
    assert_eq!(score.decl.batch, Some(BatchSpec::Size { size: 64 }));
    assert_eq!(score.invoke.runtime, "duckdb");
    assert_eq!(score.invoke.content, document["nodes"][2]["content"]);

    let summary = dag.get_node("summary").unwrap();
    assert_eq!(summary.resolved_collected["scores"], "score");
    assert!(summary.resolved_inputs.is_empty());
    assert!(
        dag.to_parts()
            .edges
            .iter()
            .any(|edge| edge.kind == EdgeKind::Collect)
    );

    let publish = dag.get_node("publish").unwrap();
    assert_eq!(publish.kind(), NodeKind::Task);
    assert_eq!(publish.decl.retries, 3);
    assert_eq!(publish.decl.env, ["PUBLISH_URL"]);
    assert_eq!(publish.decl.weight, 2);

    let audit = dag.get_node("audit").unwrap();
    assert_eq!(audit.resolved_inputs["mapping"], "manifest");
    assert!(dag.partition_sources("audit").is_empty());
}

#[test]
fn preserves_distinct_axes_and_source_edges() {
    let mut document = fixture();
    let nodes = document["nodes"].as_array_mut().unwrap();
    nodes.truncate(2);
    nodes.push(json!({
        "id": "regions", "kind": "asset", "runtime": "python", "content": {},
        "output_format": "json"
    }));
    nodes[1]["partitions"]["region"] = json!({"type":"source", "node":"regions"});
    let dag = parse(&document).unwrap();
    let decode = dag.get_node("decode").unwrap();
    assert_eq!(decode.decl.partitions.len(), 2);
    assert_eq!(dag.partition_sources("decode").len(), 2);

    document["nodes"][1]["partitions"] = json!({
        "month": {"type":"static", "values":["jan","feb"]},
        "tier": {"type":"static", "values":[1,2]}
    });
    document["nodes"][1]["inputs"] = json!({});
    assert_eq!(
        parse(&document)
            .unwrap()
            .get_node("decode")
            .unwrap()
            .decl
            .partitions
            .len(),
        2
    );
}

#[test]
fn fingerprints_ignore_reordering_and_execution_controls() {
    let mut document = fixture();
    let before = parse(&document).unwrap();
    document["nodes"][2]["batch"]["size"] = json!(32);
    document["nodes"][2]["execution"] = json!({"weight": 3, "retries": 5});
    document["nodes"].as_array_mut().unwrap().reverse();
    let after = parse(&document).unwrap();
    assert_eq!(before.to_parts().edges, after.to_parts().edges);
    assert_eq!(
        before.get_node("score").unwrap().fingerprint,
        after.get_node("score").unwrap().fingerprint
    );

    document["nodes"][2]["content"]["sql"] = json!("SELECT 2");
    let changed = parse(&document).unwrap();
    assert_ne!(
        before.get_node("score").unwrap().fingerprint,
        changed.get_node("score").unwrap().fingerprint
    );
    document["nodes"][2]["content"] = fixture()["nodes"][2]["content"].clone();
    document["nodes"][2]["inputs"] = json!({"renamed": {"node":"decode","format":"parquet"}});
    assert_ne!(
        before.get_node("score").unwrap().fingerprint,
        parse(&document)
            .unwrap()
            .get_node("score")
            .unwrap()
            .fingerprint
    );
}

#[test]
fn validates_references_modes_and_formats_with_field_context() {
    for (node, field, replacement, expected) in [
        (
            1,
            "/inputs/revision/node",
            json!("missing"),
            "decode'.inputs.revision: unknown upstream node 'missing'",
        ),
        (
            1,
            "/inputs/revision/mode",
            json!("direct"),
            "decode'.inputs.revision: keyed mode",
        ),
        (
            1,
            "/partitions/delivery/node",
            json!("summary"),
            "cycle detected",
        ),
        (
            2,
            "/inputs/decoded/format",
            json!("csv"),
            "score'.inputs.decoded: expected Csv",
        ),
        (
            2,
            "/partitions/delivery/node",
            json!("manifest"),
            "score'.partitions.delivery: inherited source",
        ),
        (3, "/inputs/scores/mode", json!("direct"), "read"),
        (
            0,
            "/freshness/value",
            json!("invalid"),
            "manifest'.freshness.value",
        ),
        (
            4,
            "/execution/weight",
            json!(0),
            "publish'.execution.weight",
        ),
        (4, "/id", json!("decode"), "duplicate node ID 'decode'"),
    ] {
        let mut document = fixture();
        *document["nodes"][node].pointer_mut(field).unwrap() = replacement;
        let message = parse(&document).unwrap_err().to_string();
        assert!(
            message.contains(expected),
            "{message} (expected {expected})"
        );
    }

    let mut document = fixture();
    document["nodes"][4]["execution"]["retry_backoff_seconds"] = json!(1e30);
    assert!(
        parse(&document)
            .unwrap_err()
            .to_string()
            .contains("publish'.execution.retry_backoff_seconds: retry delay is too large")
    );

    let mut document = fixture();
    document["nodes"][1]["output_format"] = json!("pickle");
    document["nodes"][2]["inputs"]["decoded"]["format"] = Value::Null;
    assert!(
        parse(&document)
            .unwrap_err()
            .to_string()
            .contains("score'.inputs.decoded: cross-runtime input")
    );
}

#[test]
fn rejects_unknown_versions_duplicate_bindings_and_unresolved_batches() {
    assert!(matches!(
        parse_json(r#"{"schema_version":2,"graph_id":"g","nodes":{}}"#),
        Err(GraphDocumentError::UnsupportedVersion(2))
    ));

    let duplicated = FIXTURE.replace(
        r#""revision": {"node": "manifest", "mode": "keyed"}"#,
        r#""revision": {"node": "manifest"}, "revision": {"node": "manifest"}"#,
    );
    let message = parse_json(&duplicated).unwrap_err().to_string();
    assert!(
        message.contains("node 'decode': duplicate name 'revision'"),
        "{message}"
    );

    let mut document = fixture();
    document["nodes"][2]["batch"] = json!({"type": "by", "source_text": "labels"});
    let message = parse(&document).unwrap_err().to_string();
    assert!(
        message.contains("node 'score': unknown variant `by`"),
        "{message}"
    );
}

#[test]
fn sort_by_needs_no_batch_and_drop_extra_keys_does() {
    // `summary` has no `batch`: its one table is sorted (#1294).
    let mut document = fixture();
    document["nodes"][3]["sort_by"] = json!(["delivery", "score"]);
    let dag = parse(&document).unwrap();
    assert_eq!(
        dag.get_node("summary").unwrap().decl.sort_by,
        ["delivery", "score"]
    );
    assert!(dag.get_node("summary").unwrap().decl.batch.is_none());

    document["nodes"][3]["drop_extra_keys"] = json!(true);
    let message = parse(&document).unwrap_err().to_string();
    assert!(message.contains("required by drop_extra_keys"), "{message}");
}

#[test]
fn nested_groups_round_trip_with_the_graph_identity() {
    let mut doc = fixture();
    doc["groups"] = json!([
        {"id":"outer","name":"Report","description":"","members":["inner"],"output":"score"},
        {"id":"inner","name":"Compute","description":"","members":["score"],"output":"score"}
    ]);
    let parsed = parse_document(&doc.to_string()).unwrap();
    assert_eq!(parsed.graph_id, doc["graph_id"].as_str().unwrap());
    assert_eq!(
        serde_json::to_value(&parsed.dag.groups).unwrap(),
        doc["groups"]
    );
    doc["groups"][1]["members"] = json!(["outer"]);
    assert!(parse(&doc).unwrap_err().to_string().contains("cycle"));
}

#[test]
fn source_boundaries_preserve_named_inputs_and_scope_definition_identity() {
    let fixture = fixture();
    let nodes = fixture["nodes"].as_array().unwrap();
    let make = |id, nodes: &[Value]| {
        DocumentSource::parse(
            &json!({
                "schema_version":1, "graph_id":id, "nodes":nodes
            })
            .to_string(),
        )
        .unwrap()
    };
    let isolated = link_documents([make("ingest", &nodes[..2])]).unwrap();
    let combined =
        link_documents([make("reports", &nodes[2..]), make("ingest", &nodes[..2])]).unwrap();
    assert_eq!(combined.node_count(), 5);
    assert_eq!(
        combined.get_node("score").unwrap().resolved_inputs["decoded"],
        "decode"
    );
    assert_eq!(
        combined.get_node("decode").unwrap().fingerprint,
        isolated.get_node("decode").unwrap().fingerprint
    );
    assert!(link_documents([make("reports", &nodes[2..])]).is_err());
    assert!(link_documents([make("ingest", &nodes[..2]), make("other", &nodes[..2])]).is_err());
}

/// A host graph of one node, `pipeline.py:report`, that reads `total` from a submission.
fn host() -> Host {
    let document = json!({"schema_version": 1, "graph_id": "host", "nodes": [
        {"id": "report", "kind": "asset", "runtime": "python", "content": {}}
    ]});
    let mut parts = parse(&document).unwrap().to_parts();
    parts.nodes[0].id = "pipeline.py:report".into();
    Host {
        parts,
        external: vec![ExternalInput {
            consumer: "pipeline.py:report".into(),
            param: "value".into(),
            upstream: "total".into(),
            collected: false,
        }],
    }
}

fn submission(id: &str, inputs: Value) -> DocumentSource {
    let document = json!({"schema_version": 1, "graph_id": "sales", "nodes": [
        {"id": id, "kind": "asset", "runtime": "python", "content": {},
         "output_format": "json", "inputs": inputs}
    ]});
    DocumentSource::parse(&document.to_string()).unwrap()
}

#[test]
fn links_a_submission_onto_a_host_in_both_directions() {
    let dag = link_onto(host(), [submission("total", json!({}))]).unwrap();
    assert_eq!(
        dag.get_node("pipeline.py:report").unwrap().resolved_inputs["value"],
        "total"
    );

    let mut open = host();
    open.external.clear();
    let reads_host = submission("total", json!({"seen": {"node": "report"}}));
    let dag = link_onto(open, [reads_host]).unwrap();
    assert_eq!(
        dag.get_node("total").unwrap().resolved_inputs["seen"],
        "pipeline.py:report"
    );
}

#[test]
fn refuses_a_cycle_a_missing_input_and_a_shadowed_name_with_a_host() {
    let around = submission("total", json!({"seen": {"node": "report"}}));
    let cycle = link_onto(host(), [around]).unwrap_err().to_string();
    assert!(cycle.to_lowercase().contains("cycle"), "{cycle}");

    let missing = link_onto(host(), [submission("other", json!({}))]);
    assert!(missing.unwrap_err().to_string().contains("total"));

    let mut open = host();
    open.external.clear();
    let shadowed = link_onto(open, [submission("report", json!({}))]);
    let shadowed = shadowed.unwrap_err().to_string();
    assert!(shadowed.contains("belongs to both"), "{shadowed}");
}
