use super::*;
use barca_model::PartitionKey;
use barca_model::StepId;

#[test]
fn step_id_parse_unpartitioned() {
    let sid = StepId::parse("test.py:foo");
    assert_eq!(sid.base_id(), "test.py:foo");
    assert!(sid.partition.is_empty());
    assert_eq!(sid.display(), "test.py:foo");
}

#[test]
fn step_id_parse_partitioned() {
    let sid = StepId::parse("test.py:foo[region=us]");
    assert_eq!(sid.base_id(), "test.py:foo");
    assert_eq!(sid.partition.get("region").unwrap(), "us");
    assert_eq!(sid.display(), "test.py:foo[region=us]");
}

#[test]
fn step_id_round_trip() {
    let pk = PartitionKey::from(HashMap::from([
        ("a".to_string(), "1".to_string()),
        ("b".to_string(), "2".to_string()),
    ]));
    let sid = StepId::new("f:x", pk);
    let display = sid.display();
    let parsed = StepId::parse(&display);
    assert_eq!(parsed.base_id(), "f:x");
    assert_eq!(parsed.partition, sid.partition);
}

#[test]
fn compute_run_hash_deterministic() {
    let mut hashes = HashMap::new();
    hashes.insert("upstream".to_string(), "h_up".to_string());

    let h1 = compute_run_hash(
        "def_abc",
        None,
        ["upstream".to_string()].iter(),
        &hashes,
        &HashMap::new(),
        None,
    );
    let h2 = compute_run_hash(
        "def_abc",
        None,
        ["upstream".to_string()].iter(),
        &hashes,
        &HashMap::new(),
        None,
    );
    assert_eq!(h1, h2);
}

/// Pinned run hashes computed by barca <= 0.9.0 (before declared env existed). A node that
/// declares no env must keep exactly these hashes, or every existing cache is invalidated.
#[test]
fn run_hash_unchanged_for_nodes_without_env() {
    let mut hashes = HashMap::new();
    hashes.insert("upstream".to_string(), "h_up".to_string());
    assert_eq!(
        compute_run_hash(
            "def_abc",
            None,
            ["upstream".to_string()].iter(),
            &hashes,
            &HashMap::new(),
            None
        ),
        "bc7c6531d8fe3452c9a9ac36fef43665103624231e112b5d87bf20376e2e9288"
    );
    assert_eq!(
        compute_run_hash(
            "def_abc",
            Some("t=X"),
            std::iter::empty::<&String>(),
            &HashMap::new(),
            &HashMap::new(),
            None
        ),
        "7a4d6ec23915f304b5520de445fd04343119f46d664c9737a7edb7ae11babc5d"
    );
}

/// Run hashes of whole pipelines. Pinned from barca 0.10.0 (before #178 taught the cone
/// analysis about bare filenames and `import module` + `module.attr`) up to 0.18, and again
/// from 0.19.0, which changed what the definition hash covers of the decorator (#283) and
/// so, once, every run hash. Both sets are checked below: the first shows that nothing but
/// the decorator's part moved, the second pins what users' caches are keyed by now.
#[test]
fn run_hash_unchanged_for_pipelines_without_module_attribute_helpers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(
        root.join("p.py"),
        r#"import json
from barca import asset
from helpers import compute
from utils.maths import double

RATE = 2


def local_helper(x):
    return x * RATE


@asset()
def plain() -> dict:
    return {"v": 1}


@asset()
def uses_local() -> int:
    return local_helper(3)


@asset()
def uses_from() -> int:
    return compute()


@asset()
def uses_subdir() -> int:
    return double(2)


@asset()
def uses_stdlib_module() -> str:
    return json.dumps({"a": 1})


@asset(inputs={"x": uses_from})
def downstream(x: int) -> int:
    return x + 1
"#,
    )
    .unwrap();
    std::fs::write(
        root.join("helpers.py"),
        "def compute():\n    return 1\n\n\ndef unrelated():\n    return 0\n",
    )
    .unwrap();
    std::fs::create_dir(root.join("utils")).unwrap();
    std::fs::write(
        root.join("utils/maths.py"),
        "def double(x):\n    return x * 2\n",
    )
    .unwrap();

    let file = root.join("p.py").to_string_lossy().to_string();
    let (dag, extracted) = barca_python::load::build_dag_and_extracted_blocking(
        std::slice::from_ref(&file),
        &std::path::PathBuf::from("python3"),
    )
    .unwrap();
    let source = std::fs::read_to_string(&file).unwrap();
    // The definition hash as 0.10 to 0.18 computed it: over the function's text starting
    // at its decorator, as written, with the freshness, the input parameter names, the
    // sinks and the serializer added as JSON.
    let definition_hash_before_0_19 = |node: &barca_model::model::DagNode| {
        let n = extracted
            .iter()
            .find(|n| n.continuity_key() == node.id)
            .unwrap();
        let from_def = &n.source_text[n.source_text.find("def ").unwrap()..];
        let def_at = n.byte_offset + source[n.byte_offset..].find("def ").unwrap();
        let as_written = &source[n.byte_offset..def_at + from_def.len()];
        let metadata = serde_json::json!({
            "kind": n.kind,
            "freshness": n.freshness,
            "inputs": n.inputs.iter().map(|i| &i.param_name).collect::<Vec<_>>(),
            "sinks": n.sinks,
            "serializer": n.artifact_serializer,
        })
        .to_string();
        barca_model::hash::definition_hash(as_written, &n.cone_hash, &metadata)
    };
    let run_hashes = |definition_hash: &dyn Fn(&barca_model::model::DagNode) -> String| {
        let mut hashes: HashMap<String, String> = HashMap::new();
        let mut by_name: Vec<(String, String)> = Vec::new();
        for id in dag.topo_order() {
            let node = dag.get_node(id).unwrap();
            let h = compute_run_hash(
                &definition_hash(node),
                None,
                dag.upstream(id).into_iter(),
                &hashes,
                &HashMap::new(),
                None,
            );
            hashes.insert(id.to_string(), h.clone());
            by_name.push((node.display_name().to_string(), h));
        }
        by_name.sort();
        by_name
            .iter()
            .map(|(n, h)| format!("{n} {h}"))
            .collect::<Vec<String>>()
    };

    // 1. The values pinned from 0.10.0. They are still what comes out when the decorator
    //    is hashed as text, so the function text from `def`, the dependency cone and the
    //    run hash itself have not changed.
    assert_eq!(
        run_hashes(&definition_hash_before_0_19),
        [
            "downstream 1c56f2327b95052d761eb9f938de94d7bf6ceb4963f94c5ae7269d8bb70c56e0",
            "plain 951e243083668324e552a72ac14fdaa7a44643e4e3ef612bae42ca99a012f4cd",
            "uses_from 3cfd70e1f1c429d785cbca598dd6c658c516419b1db74fedd6da1f98f5f91b3c",
            "uses_local 20c98bdcb5158223e28ad33f1eb2374383b20e07b6241c31bb6c0d93d90191d9",
            "uses_stdlib_module 38349c33e82697699115193940df0487e7ee4a242b747e20f7b2ddbc153052f4",
            "uses_subdir 6ef456461f6549fe2b0b99a8cacd7ac5eb069530470b5574aac096cfb6b013de",
        ]
    );

    // 2. The values from 0.19.0 on. Every one differs from its 0.10.0 value above for the
    //    same single reason (#283): the definition hash no longer covers the decorator as
    //    text (`@asset()`, `@asset(inputs={"x": uses_from})`) and the freshness, but the
    //    decorator arguments that count, in canonical form (`barca_model::definition`).
    //    `downstream` also differs because its upstream's run hash does. If one of these
    //    moves, every cache entry is recomputed after upgrading: change them only on
    //    purpose, with a release note.
    let got = run_hashes(&|node| node.fingerprint.definition_hash.clone());
    assert_eq!(
        got,
        [
            "downstream 2739276cb72e94eeda531d3f2ffb89928270d6a2e0c3e39d0005196da140ef5e",
            "plain 684e90afadfdefdce36277677510e35283f8593745acddca845bb7fb195fa333",
            "uses_from b2c5f127fa312c98225a8c8ded3932aa22b1843bab930181956d294a60626baf",
            "uses_local 04cb4b3a97b9ce588545f5e148c23504df582d91af40362d885b003f5275b31c",
            "uses_stdlib_module a7487267e78586c6a8f3ffb45f56873a9e320e5d62307dbaff50933145f80012",
            "uses_subdir 3da349ac7a54d3c29b091ac8ee2b1231de4f3678cf9123157da0e8448718ad8f",
        ]
    );
}

#[test]
fn declared_env_changes_the_run_hash() {
    use barca_model::envdeps::{hash_input, resolve_with};
    let names = vec!["SOURCE_CSV".to_string()];
    let hashes = HashMap::new();
    let h = |v: Option<&str>| {
        let vals = resolve_with(&names, |_| v.map(String::from));
        compute_run_hash(
            "def_abc",
            None,
            std::iter::empty::<&String>(),
            &hashes,
            &HashMap::new(),
            hash_input(&vals).as_deref(),
        )
    };
    let none = compute_run_hash(
        "def_abc",
        None,
        std::iter::empty::<&String>(),
        &hashes,
        &HashMap::new(),
        None,
    );
    assert_ne!(h(Some("/a.csv")), h(Some("/b.csv")));
    assert_ne!(h(None), h(Some("")));
    assert_ne!(
        h(None),
        none,
        "declaring a variable (even unset) is part of the identity"
    );
    assert_eq!(h(Some("/a.csv")), h(Some("/a.csv")));
}

#[test]
fn compute_run_hash_changes_with_partition() {
    let hashes = HashMap::new();
    let h1 = compute_run_hash(
        "def_abc",
        None,
        std::iter::empty::<&String>(),
        &hashes,
        &HashMap::new(),
        None,
    );
    let h2 = compute_run_hash(
        "def_abc",
        Some("t=X"),
        std::iter::empty::<&String>(),
        &hashes,
        &HashMap::new(),
        None,
    );
    assert_ne!(h1, h2);
}

/// A sensor's output hash is folded into its consumer's run hash; an upstream without an
/// output entry (every non-sensor) contributes exactly what it did before (#183).
#[test]
fn sensor_output_is_folded_into_the_consumer_run_hash() {
    let mut hashes = HashMap::new();
    hashes.insert("upstream".to_string(), "h_up".to_string());
    let with = |out: Option<&str>| {
        let outputs: HashMap<String, String> = out
            .map(|o| HashMap::from([("upstream".to_string(), o.to_string())]))
            .unwrap_or_default();
        compute_run_hash(
            "def_abc",
            None,
            ["upstream".to_string()].iter(),
            &hashes,
            &outputs,
            None,
        )
    };
    // No output entry: the pinned pre-#183 hash.
    assert_eq!(
        with(None),
        "bc7c6531d8fe3452c9a9ac36fef43665103624231e112b5d87bf20376e2e9288"
    );
    assert_ne!(with(Some("etag_v1")), with(None));
    assert_ne!(with(Some("etag_v1")), with(Some("etag_v2")));
    assert_eq!(with(Some("etag_v1")), with(Some("etag_v1")));
}

#[test]
fn sensor_output_reaches_partitioned_consumers_and_fan_ins() {
    let mut hashes = HashMap::new();
    hashes.insert("s".to_string(), "h_s".to_string());
    hashes.insert("p[k=a]".to_string(), "h_pa".to_string());
    let out = |key: &str, v: &str| HashMap::from([(key.to_string(), v.to_string())]);
    // A partitioned consumer of an unpartitioned sensor.
    let keyed = |o: &HashMap<String, String>| {
        compute_run_hash("d", Some("k=a"), ["s"].iter(), &hashes, o, None)
    };
    assert_ne!(keyed(&out("s", "1")), keyed(&out("s", "2")));
    // Partition-aligned and fan-in lookups use the partition's own entry.
    let aligned = |o: &HashMap<String, String>| {
        compute_run_hash("d", Some("k=a"), ["p"].iter(), &hashes, o, None)
    };
    assert_ne!(aligned(&out("p[k=a]", "1")), aligned(&out("p[k=a]", "2")));
    let fan_in =
        |o: &HashMap<String, String>| compute_run_hash("d", None, ["p"].iter(), &hashes, o, None);
    assert_ne!(fan_in(&out("p[k=a]", "1")), fan_in(&HashMap::new()));
}

#[test]
fn disk_fan_in_hashes_match_all_held_hashes_with_mixed_inputs_and_lookup_precedence() {
    let dag = Dag::from_parts(barca_model::dag::DagParts {
        nodes: vec![],
        edges: vec![],
        groups: vec![],
        cannot_run: HashMap::new(),
    })
    .unwrap();
    let first = [
        ("a[k=z]".to_string(), [2; 32]),
        ("a[k=a]".to_string(), [1; 32]),
        ("a[k=a[]".to_string(), [2; 32]),
    ];
    let second = [
        ("b[k=z]".to_string(), [3; 32]),
        ("b[k=y]".to_string(), [0; 32]),
    ];
    let mut state = DecideState::default();
    state.run_hashes.insert("plain".into(), "00".into());
    state.sensor_outputs.insert("plain".into(), "ff".into());
    state.hold_fan_in(
        "a".into(),
        barca_store::sorted_tokens::SortedTokens::build(first.iter().cloned().map(Ok)).unwrap(),
    );
    state.hold_fan_in(
        "b".into(),
        barca_store::sorted_tokens::SortedTokens::build(second.iter().cloned().map(Ok)).unwrap(),
    );
    let mut all = state.run_hashes.clone();
    all.extend(
        first
            .iter()
            .chain(&second)
            .map(|(id, digest)| (id.clone(), barca_model::hash::hex(digest))),
    );
    let inputs = ["a", "plain", "b", "a"];
    let extra = vec!["extra".to_string(), "00+value".to_string()];
    for partition in [None, Some("k=z"), Some("k=missing")] {
        if partition == Some("k=z") {
            // A real window holds every aligned upstream before computing its hashes.
            state.hold_hash("a[k=z]".into(), barca_model::hash::hex(&[2; 32]));
            state.hold_hash("b[k=z]".into(), barca_model::hash::hex(&[3; 32]));
        }
        let expected = compute_run_hash_with(
            "definition",
            partition,
            inputs.iter(),
            &all,
            &state.sensor_outputs,
            Some("env"),
            extra.clone(),
            Some(&dag),
        );
        assert_eq!(
            state
                .compute_hash(
                    "definition",
                    partition,
                    inputs.iter().map(|up| (up, false)),
                    Some("env"),
                    extra.clone(),
                    &dag
                )
                .unwrap(),
            expected
        );
    }
    state.run_hashes.insert("a".into(), "direct".into());
    all.insert("a".into(), "direct".into());
    assert_eq!(
        state
            .compute_hash(
                "definition",
                None,
                inputs.iter().map(|up| (up, false)),
                None,
                vec![],
                &dag
            )
            .unwrap(),
        compute_run_hash_with(
            "definition",
            None,
            inputs.iter(),
            &all,
            &state.sensor_outputs,
            None,
            vec![],
            Some(&dag)
        )
    );
}
