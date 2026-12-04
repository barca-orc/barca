use super::*;

fn node(name: &str) -> ExtractedNode {
    ExtractedNode {
        kind: NodeKind::Asset,
        function_name: name.to_string(),
        explicit_name: None,
        freshness: barca_model::model::Freshness::Always,
        max_failures: None,
        schedule_timeout: None,
        inputs: smallvec::SmallVec::new(),
        partitions: HashMap::new(),
        sinks: smallvec::SmallVec::new(),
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
        source_text: "def a(): return 1".to_string(),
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
}

fn build_files(files: &[(&str, &str)]) -> Result<Dag, DagError> {
    let mut nodes = Vec::new();
    for (path, src) in files {
        nodes.extend(crate::parse::extract_nodes(src, path).unwrap());
    }
    crate::link::build(&nodes)
}

fn input_of(dag: &Dag, node: &str, param: &str) -> String {
    dag.get_node(node)
        .unwrap_or_else(|| panic!("no node {node}"))
        .resolved_inputs
        .get(param)
        .unwrap_or_else(|| panic!("{node} has no input {param}"))
        .clone()
}

const SRC_ASSET: &str = "from barca import asset\n\n@asset()\ndef src() -> int:\n    return 1\n";

#[test]
fn a_name_defined_in_the_same_file_wins_over_other_files() {
    for order in [["a.py", "b.py"], ["b.py", "a.py"]] {
        let a = format!(
            "{SRC_ASSET}\n@asset(inputs={{\"s\": src}})\ndef out(s: int) -> int:\n    return s\n"
        );
        let files: Vec<(&str, &str)> = order
            .iter()
            .map(|f| {
                if *f == "a.py" {
                    ("a.py", a.as_str())
                } else {
                    ("b.py", SRC_ASSET)
                }
            })
            .collect();
        let dag = build_files(&files).unwrap();
        assert_eq!(
            input_of(&dag, "a.py:out", "s"),
            "a.py:src",
            "order {order:?}"
        );
    }
}

#[test]
fn an_imported_name_resolves_to_the_module_it_is_imported_from() {
    let cases = [
        (
            "pipelines/reconcile.py",
            "from pipelines.sources import src\n",
            "src",
        ),
        (
            "pipelines/reconcile.py",
            "from .sources import src\n",
            "src",
        ),
        ("pipelines/reconcile.py", "from sources import src\n", "src"),
        (
            "pipelines/reconcile.py",
            "from pipelines.sources import src as up\n",
            "up",
        ),
        (
            "pipelines/reconcile.py",
            "import pipelines.sources as s\n",
            "s.src",
        ),
        (
            "pipelines/reconcile.py",
            "import pipelines.sources\n",
            "pipelines.sources.src",
        ),
        (
            "pipelines/deep/reconcile.py",
            "from ..sources import src\n",
            "src",
        ),
    ];
    for (path, import, expr) in cases {
        let consumer = format!(
            "from barca import asset\n{import}\n@asset(inputs={{\"s\": {expr}}})\ndef out(s: int) -> int:\n    return s\n"
        );
        // A decoy with the same function name elsewhere must not be picked.
        let dag = build_files(&[
            ("other/sources.py", SRC_ASSET),
            ("pipelines/sources.py", SRC_ASSET),
            (path, consumer.as_str()),
        ])
        .unwrap_or_else(|e| panic!("{import}: {e}"));
        assert_eq!(
            input_of(&dag, &format!("{path}:out"), "s"),
            "pipelines/sources.py:src",
            "{import}"
        );
    }
}

#[test]
fn collect_of_an_imported_attribute_resolves() {
    let up = "from barca import asset, partitions\n\n@asset(partitions={\"k\": partitions([\"a\", \"b\"])})\ndef src(k: str) -> int:\n    return 1\n";
    let consumer = "from barca import asset, collect\nimport up\n\n@asset(inputs={\"s\": collect(up.src)})\ndef total(s: list) -> int:\n    return sum(s)\n";
    let dag = build_files(&[("up.py", up), ("c.py", consumer)]).unwrap();
    let n = dag.get_node("c.py:total").unwrap();
    assert_eq!(
        n.resolved_collected.get("s").map(String::as_str),
        Some("up.py:src")
    );
}

#[test]
fn an_imported_name_that_is_not_a_node_there_is_an_error() {
    let helper = "def src():\n    return 1\n";
    let consumer = "from barca import asset\nfrom helpers import src\n\n@asset(inputs={\"s\": src})\ndef out(s: int) -> int:\n    return s\n";
    let err = build_files(&[("helpers.py", helper), ("c.py", consumer)]).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("'src' is imported from helpers"), "{msg}");
    assert!(msg.contains("no @asset/@task/@sensor named 'src'"), "{msg}");
}

#[test]
fn a_reexported_name_falls_back_to_the_unique_node_with_that_name() {
    // `from pkg import src` where pkg/__init__.py re-exports it from pkg/impl.py.
    let consumer = "from barca import asset\nfrom pkg import src\n\n@asset(inputs={\"s\": src})\ndef out(s: int) -> int:\n    return s\n";
    let dag = build_files(&[("pkg/impl.py", SRC_ASSET), ("c.py", consumer)]).unwrap();
    assert_eq!(input_of(&dag, "c.py:out", "s"), "pkg/impl.py:src");
}

#[test]
fn a_bare_name_defined_in_several_other_files_is_ambiguous() {
    let consumer = "from barca import asset\n\n@asset(inputs={\"s\": src})\ndef out(s: int) -> int:\n    return s\n";
    let err =
        build_files(&[("a.py", SRC_ASSET), ("b.py", SRC_ASSET), ("c.py", consumer)]).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("a.py:src") && msg.contains("b.py:src"),
        "{msg}"
    );
    assert!(msg.contains("asset_ref"), "{msg}");
}

#[test]
fn a_bare_name_defined_once_elsewhere_still_resolves() {
    let consumer = "from barca import asset\n\n@asset(inputs={\"s\": src})\ndef out(s: int) -> int:\n    return s\n";
    let dag = build_files(&[("a.py", SRC_ASSET), ("c.py", consumer)]).unwrap();
    assert_eq!(input_of(&dag, "c.py:out", "s"), "a.py:src");
}

#[test]
fn asset_ref_picks_the_named_file() {
    let consumer = "from barca import asset, asset_ref\n\n@asset(inputs={\"s\": asset_ref(\"b.py:src\")})\ndef out(s: int) -> int:\n    return s\n";
    let dag = build_files(&[("a.py", SRC_ASSET), ("b.py", SRC_ASSET), ("c.py", consumer)]).unwrap();
    assert_eq!(input_of(&dag, "c.py:out", "s"), "b.py:src");
    // A path relative to the referencing file's directory also works.
    let nested = "from barca import asset, asset_ref\n\n@asset(inputs={\"s\": asset_ref(\"b.py:src\")})\ndef out(s: int) -> int:\n    return s\n";
    let dag = build_files(&[
        ("p/b.py", SRC_ASSET),
        ("q/b.py", SRC_ASSET),
        ("p/c.py", nested),
    ])
    .unwrap();
    assert_eq!(input_of(&dag, "p/c.py:out", "s"), "p/b.py:src");
}

#[test]
fn partitions_from_an_imported_asset_resolves_to_that_file() {
    let up = "from barca import asset, partitions\n\n@asset(partitions={\"k\": partitions([\"a\", \"b\"])})\ndef src(k: str) -> int:\n    return 1\n";
    let consumer = "from barca import asset, partitions_from\nfrom up import src\n\n@asset(partitions={\"k\": partitions_from(src)})\ndef per(k: str, src: int) -> int:\n    return src\n";
    let dag = build_files(&[("decoy.py", up), ("up.py", up), ("c.py", consumer)]).unwrap();
    assert_eq!(input_of(&dag, "c.py:per", "src"), "up.py:src");
}

fn build_src(src: &str) -> Result<Dag, DagError> {
    crate::link::build(&crate::parse::extract_nodes(src, "t.py").unwrap())
}

const SALES: &str = "from barca import asset, collect, partitions, partitions_from\n\n\
@asset(partitions={\"region\": partitions([\"emea\", \"amer\"])})\n\
def sales(region: str) -> dict:\n    return {}\n\n";

#[test]
fn partitions_from_a_partitioned_asset_takes_its_keys_and_reads_it_per_key() {
    let dag = build_src(&format!(
        "{SALES}@asset(partitions={{\"region\": partitions_from(sales)}})\n\
def margin(region: str, sales: dict) -> dict:\n    return sales\n\n\
@asset(partitions={{\"region\": partitions_from(margin)}})\n\
def pct(region: str, margin: dict) -> dict:\n    return margin\n"
    ))
    .unwrap();
    let sales = &dag.get_node("t.py:sales").unwrap().decl.partitions;
    for (id, upstream) in [("t.py:margin", "sales"), ("t.py:pct", "margin")] {
        let n = dag.get_node(id).unwrap();
        assert_eq!(&n.decl.partitions, sales, "{id} has the keys of sales");
        assert_eq!(
            n.resolved_inputs.get(upstream).map(String::as_str),
            Some(format!("t.py:{upstream}").as_str()),
            "{id} reads {upstream} under its name"
        );
    }
}

#[test]
fn partitions_from_an_inputs_entry_names_the_parameter() {
    let dag = build_src(&format!(
            "{SALES}@asset(inputs={{\"s\": sales}}, partitions={{\"region\": partitions_from(sales)}})\n\
def margin(region: str, s: dict) -> dict:\n    return s\n"
        ))
        .unwrap();
    let n = dag.get_node("t.py:margin").unwrap();
    assert_eq!(n.resolved_inputs.len(), 1);
    assert_eq!(n.resolved_inputs["s"], "t.py:sales");
}

#[test]
fn partitions_from_a_list_asset_is_unchanged() {
    let dag = build_src(
        "from barca import asset, partitions_from\n\n\
@asset()\ndef keys() -> list:\n    return []\n\n\
@asset(partitions={\"k\": partitions_from(keys)})\ndef part(k: str) -> str:\n    return k\n",
    )
    .unwrap();
    let n = dag.get_node("t.py:part").unwrap();
    assert!(n.resolved_inputs.is_empty());
    assert!(matches!(
        n.decl.partitions["k"],
        barca_model::model::PartitionSpec::DerivedFrom { .. }
    ));
}

#[test]
fn partitions_from_under_another_dimension_name_is_an_error() {
    let err = build_src(&format!(
        "{SALES}@asset(partitions={{\"r\": partitions_from(sales)}})\n\
def margin(r: str, sales: dict) -> dict:\n    return sales\n"
    ))
    .unwrap_err();
    assert!(matches!(err, DagError::PartitionsFrom { .. }), "{err}");
    assert!(err.to_string().contains("'region'"), "{err}");
    assert!(
        err.remediation()
            .unwrap()
            .contains("partitions_from(sales)")
    );
}

#[test]
fn partitions_from_needs_one_dimension_on_both_sides() {
    let several = build_src(
        "from barca import asset, partitions, partitions_from\n\n\
@asset(partitions={\"a\": partitions([\"x\"]), \"b\": partitions([\"y\"])})\n\
def grid(a: str, b: str) -> str:\n    return a\n\n\
@asset(partitions={\"a\": partitions_from(grid)})\n\
def down(a: str, grid: str) -> str:\n    return grid\n",
    )
    .unwrap_err();
    assert!(
        several
            .to_string()
            .contains("2 partition dimensions (a, b)"),
        "{several}"
    );
    let mixed = build_src(&format!(
            "{SALES}@asset(partitions={{\"region\": partitions_from(sales), \"tier\": partitions([\"1\"])}})\n\
def margin(region: str, tier: str, sales: dict) -> dict:\n    return sales\n"
        ))
        .unwrap_err();
    assert!(
        mixed.to_string().contains("only partition dimension"),
        "{mixed}"
    );
}

#[test]
fn partitioned_input_to_unpartitioned_consumer_is_an_error() {
    let err = build_src(&format!(
        "{SALES}@asset(inputs={{\"xs\": sales}})\ndef total(xs: list) -> int:\n    return 0\n"
    ))
    .unwrap_err();
    assert!(
        matches!(err, DagError::PartitionedInputToUnpartitioned { .. }),
        "{err}"
    );
    let fix = err.remediation().unwrap();
    assert!(
        fix.contains("collect(sales)") && fix.contains("partitions_from(sales)"),
        "{fix}"
    );
    // collect() is the way to read every partition.
    build_src(&format!(
            "{SALES}@asset(inputs={{\"xs\": collect(sales)}})\ndef total(xs: list) -> int:\n    return 0\n"
        ))
        .unwrap();
}

#[test]
fn subgraph_many_is_the_union_of_cones_with_shared_upstream_once() {
    let src = "from barca import asset\n\n\
@asset()\ndef src() -> int:\n    return 1\n\n\
@asset(inputs={\"s\": src})\ndef a(s: int) -> int:\n    return s\n\n\
@asset(inputs={\"s\": src})\ndef b(s: int) -> int:\n    return s\n\n\
@asset()\ndef other() -> int:\n    return 2\n";
    let nodes = crate::parse::extract_nodes(src, "t.py").unwrap();
    let dag = crate::link::build(&nodes).unwrap();
    let union = dag.subgraph_many(&["t.py:a", "t.py:b"]);
    assert_eq!(union.len(), 3);
    assert_eq!(union[0], "t.py:src", "dependencies come first");
    assert!(union.contains(&"t.py:a") && union.contains(&"t.py:b"));
    assert!(!union.contains(&"t.py:other"));
    assert_eq!(dag.subgraph("t.py:a"), dag.subgraph_many(&["t.py:a"]));
    assert!(dag.subgraph_many(&["t.py:nope"]).is_empty());
}

/// The definition hash of `a` in a one-file pipeline, through the parser.
fn definition_hash_of(source: &str) -> String {
    let source = &format!(
        "from barca import asset, sensor, task, sink, partitions, partitions_from\n{source}"
    );
    let nodes = crate::parse::extract_nodes(source, "test.py").unwrap();
    let dag = crate::link::build(&nodes).unwrap();
    dag.get_node("test.py:a")
        .unwrap()
        .fingerprint
        .definition_hash
        .clone()
}

const A: &str = "def a():\n    return 1\n";

// Cached steps never reach a worker, so a new or edited sink has to change the hash, or it
// would silently not be written.
#[test]
fn definition_hash_changes_when_sink_added() {
    assert_ne!(
        definition_hash_of(&format!("@asset()\n{A}")),
        definition_hash_of(&format!("@asset()\n@sink(\"exports/a.parquet\")\n{A}")),
    );
}

#[test]
fn definition_hash_changes_when_sink_edited() {
    let hash = |sink: &str| definition_hash_of(&format!("@asset()\n@sink({sink})\n{A}"));
    assert_ne!(
        hash("\"exports/a.parquet\""),
        hash("\"exports/a.parquet\", serializer=\"pickle\""),
    );
    assert_ne!(hash("\"exports/a.parquet\""), hash("\"exports/b.parquet\""));
}

#[test]
fn definition_hash_changes_when_serializer_changed() {
    assert_ne!(
        definition_hash_of(&format!("@asset()\n{A}")),
        definition_hash_of(&format!("@asset(serializer=\"parquet\")\n{A}")),
    );
}

/// The definition hash is over `source_text` (the canonical definition, see
/// `crate::definition`), the cone and the kind. The fields the parser reads from arguments
/// that do not count (`freshness`, `retries`, `description`, ...) are not part of it.
#[test]
fn definition_hash_ignores_what_does_not_count() {
    let plain = node("a");
    let mut other = node("a");
    other.freshness = barca_model::model::Freshness::Manual;
    other.retries = 5;
    other.retry_backoff_seconds = 2.0;
    other.timeout_seconds = 10;
    other.description = Some("d".to_string());
    other.tags.insert("team".to_string(), "a".to_string());
    other.env.push("HOME".to_string());
    let d1 = crate::link::build(std::slice::from_ref(&plain)).unwrap();
    let d2 = crate::link::build(std::slice::from_ref(&other)).unwrap();
    assert_eq!(
        d1.get_node("test.py:a")
            .unwrap()
            .fingerprint
            .definition_hash,
        d2.get_node("test.py:a")
            .unwrap()
            .fingerprint
            .definition_hash,
    );

    let mut sensor = node("a");
    sensor.kind = NodeKind::Sensor;
    let d3 = crate::link::build(std::slice::from_ref(&sensor)).unwrap();
    assert_ne!(
        d1.get_node("test.py:a")
            .unwrap()
            .fingerprint
            .definition_hash,
        d3.get_node("test.py:a")
            .unwrap()
            .fingerprint
            .definition_hash,
        "the kind counts"
    );
}

/// Issue #283, end to end through the parser: decorator edits that do not change the
/// result leave the definition hash alone; edits that can change it do not.
#[test]
fn definition_hash_covers_the_result_and_nothing_else() {
    // The partition dimensions are parameters of the function (#549).
    const A: &str = "def a(region=None, area=None):\n    return 1\n";
    let base = definition_hash_of(&format!(
        "@asset(partitions={{\"region\": partitions([\"us\", \"eu\"])}})\n{A}"
    ));
    for same in [
        "@asset(partitions={\"region\": partitions([\"us\", \"eu\", \"apac\"])})\n",
        "@asset(partitions={\"region\": partitions([\"eu\"])})\n",
        "@asset(partitions={\"region\": partitions([\"eu\", \"us\"])})\n",
        "@asset(partitions={\"region\": partitions(REGIONS)})\n",
        "@asset(partitions={\"region\": partitions(regions())})\n",
        "@asset(partitions={\"region\": partitions([r for r in REGIONS])})\n",
        "@asset(\n    partitions = {'region': partitions(['us', 'eu',]),},  # keys\n)\n",
        "@asset(description=\"d\", partitions={\"region\": partitions([\"us\", \"eu\"])})\n",
        "@asset(partitions={\"region\": partitions([\"us\", \"eu\"])}, tags={\"a\": \"b\"}, retries=3)\n",
        "@asset(partitions={\"region\": partitions([\"us\", \"eu\"])}, freshness=Manual)\n",
        "@asset(partitions={\"region\": partitions([\"us\", \"eu\"])}, timeout_seconds=5, retry_backoff=1.5)\n",
    ] {
        assert_eq!(base, definition_hash_of(&format!("{same}{A}")), "{same}");
    }
    for different in [
        "@asset(partitions={\"area\": partitions([\"us\", \"eu\"])})\n",
        "@asset(partitions={\"region\": partitions([\"us\", \"eu\"])}, serializer=\"pickle\")\n",
        "@asset(partitions={\"region\": partitions([\"us\", \"eu\"])})\n@sink(\"a.json\")\n",
        "@asset(partitions={\"region\": partitions([\"us\", \"eu\"])})\n@functools.cache\n",
        "@asset()\n",
    ] {
        assert_ne!(
            base,
            definition_hash_of(&format!("{different}{A}")),
            "{different}"
        );
    }
    assert_ne!(
        base,
        definition_hash_of(
            "@asset(partitions={\"region\": partitions([\"us\", \"eu\"])})\ndef a(region=None, area=None):\n    return 2\n"
        ),
        "the body counts"
    );
}

/// The node the graph holds for a Python function (#1205, stage 2): the function and its frame
/// types are content, in the invocation; what barca reads of them is structure, beside it.
#[test]
fn a_function_becomes_content_and_what_barca_reads_of_it_is_structure() {
    let dag = build_files(&[(
        "sub/p.py",
        "import duckdb\nimport pandas as pd\nimport polars as pl\nimport pyarrow.dataset as ds\n\
         from barca import asset\n\n\
         @asset\ndef a() -> pd.DataFrame: ...\n\n\
         @asset(name=\"named\", inputs={\"a\": a})\ndef b(a: pl.LazyFrame) -> pl.DataFrame: ...\n\n\
         @asset(inputs={\"a\": a, \"named\": b, \"x\": a})\n\
         def c(a: duckdb.DuckDBPyRelation, named: ds.Dataset, x: pd.DataFrame): ...\n",
    )])
    .unwrap();

    // Content: exactly what the worker's step frame names, and nothing else.
    let b = dag.get_node("named").unwrap();
    assert_eq!(b.invoke.runtime, "python");
    assert_eq!(
        b.invoke.content,
        serde_json::json!({
            "source_file": "sub/p.py", "function_name": "b",
            "param_types": {"a": "polars_lazy"}, "return_type": "polars",
        })
    );

    // Structure, for people: where it is and the name it has there.
    let location = b.location.as_ref().unwrap();
    assert_eq!(
        (location.file.as_str(), location.symbol.as_str()),
        ("sub/p.py", "b")
    );
    assert_eq!(location.line, 10);
    assert_eq!(b.display_name(), "named");
    assert!(barca_model::batch_override::names_node(b, "b"));
    assert_eq!(dag.get_node("sub/p.py:a").unwrap().display_name(), "a");

    // Structure, for the planner and the store: the inputs not loaded whole. A dataset is lazy
    // on a local file and has no remote reader; a frame is loaded whole and is not listed.
    let lazy = |node: &str| {
        let mut lazy: Vec<(String, String, bool)> = dag
            .get_node(node)
            .unwrap()
            .lazy_inputs
            .iter()
            .map(|(param, l)| (param.clone(), l.reader.clone(), l.ranged))
            .collect();
        lazy.sort();
        lazy
    };
    assert_eq!(
        lazy("named"),
        [("a".to_string(), "polars_lazy".to_string(), true)]
    );
    assert_eq!(
        lazy("sub/p.py:c"),
        [
            ("a".to_string(), "duckdb".to_string(), true),
            ("named".to_string(), "pyarrow_dataset".to_string(), false),
        ]
    );
    assert!(lazy("sub/p.py:a").is_empty());
}
