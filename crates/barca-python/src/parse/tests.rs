use super::*;
use barca_model::model::SerializerKind;

#[test]
fn a_node_records_the_line_of_its_first_decorator() {
    let src = "from barca import asset\n\n\n@asset()\ndef a() -> int:\n    return 1\n\n@asset()\ndef b() -> int:\n    return 2\n";
    let nodes = extract_nodes(src, "p.py").unwrap();
    assert_eq!(nodes.iter().map(|n| n.line).collect::<Vec<_>>(), [4, 8]);
}

#[test]
fn a_syntax_error_names_its_line_and_column_not_a_byte_range() {
    let src = "from barca import asset\n\n\n@asset()\ndef raw() -> list\n    return [1]\n";
    let err = extract_nodes(src, "pipeline.py").unwrap_err().to_string();
    assert!(
        err.starts_with("syntax error in pipeline.py: line 5, column 18: "),
        "{err}"
    );
    assert!(!err.contains("byte range"), "{err}");
    // Columns count characters, not bytes.
    let src = "x = 'é'\ny = (\n";
    let err = extract_nodes(src, "p.py").unwrap_err().to_string();
    assert!(err.contains("line 3, column 1: "), "{err}");
}

#[test]
fn test_trivial_asset() {
    let src = r#"
from barca import asset

@asset()
def single_asset() -> dict:
    return {"status": "ok"}
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].kind, NodeKind::Asset);
    assert_eq!(nodes[0].function_name, "single_asset");
    assert_eq!(nodes[0].freshness, Freshness::Always);
}

#[test]
fn env_list_is_read_statically() {
    let src = r#"
from barca import asset, task

@asset(env=["SOURCE_CSV", "API_TOKEN", "SOURCE_CSV"])
def raw() -> dict:
    return {}

@task(env=["DEPLOY_TARGET"])
def deploy(raw):
    pass

@asset()
def plain() -> int:
    return 1
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].env, vec!["SOURCE_CSV", "API_TOKEN"]);
    assert_eq!(nodes[1].env, vec!["DEPLOY_TARGET"]);
    assert!(nodes[2].env.is_empty());
}

#[test]
fn env_must_be_a_literal_list_of_strings() {
    for decl in [
        "env=NAMES",
        "env=(\"A\",)",
        "env=\"A\"",
        "env=[\"A\", NAME]",
        "env=[\"A\", 1]",
        "env=[\"\"]",
        "env=[\"A=B\"]",
        "env=[f\"{X}\"]",
    ] {
        let src = format!("from barca import asset\n\n@asset({decl})\ndef a():\n    return 1\n");
        let err = extract_nodes(&src, "test.py").expect_err(decl).to_string();
        assert!(err.contains("test.py: a: invalid env="), "{decl}: {err}");
        assert!(err.contains("env=[\"SOURCE_CSV\""), "{decl}: {err}");
    }
}

#[test]
fn test_bare_asset() {
    let src = r#"
from barca import asset

@asset
def bare() -> dict:
    return {}
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].function_name, "bare");
}

#[test]
fn test_inputs() {
    let src = r#"
from barca import asset

@asset()
def a() -> str:
    return "hello"

@asset(inputs={"a": a})
def b(a: str) -> str:
    return a.upper()
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[1].inputs.len(), 1);
    assert_eq!(nodes[1].inputs[0].param_name, "a");
    assert!(!nodes[1].inputs[0].collected);
}

#[test]
fn schedule_max_failures_is_read_and_checked() {
    let src = |arg: &str| {
        format!(
            "from barca import asset, Schedule\n\n@asset(freshness=Schedule(\"0 * * * *\"{arg}))\ndef a():\n    return 1\n"
        )
    };
    let nodes = extract_nodes(&src(", max_failures=3"), "test.py").unwrap();
    assert_eq!(nodes[0].max_failures, Some(3));
    assert_eq!(
        nodes[0].freshness,
        Freshness::Schedule(CronExpr("0 * * * *".into()))
    );
    let nodes = extract_nodes(&src(""), "test.py").unwrap();
    assert_eq!(nodes[0].max_failures, None);
    for bad in [
        ", max_failures=0",
        ", max_failures=\"3\"",
        ", max_failures=n",
    ] {
        let err = extract_nodes(&src(bad), "test.py").unwrap_err().to_string();
        assert!(
            err.contains("invalid Schedule max_failures"),
            "{bad}: {err}"
        );
    }
}

#[test]
fn test_sensor_and_task() {
    let src = r#"
from barca import sensor, task, Schedule, Always

@sensor(freshness=Schedule("*/5 * * * *"))
def my_sensor():
    return (True, {})

@task(inputs={"data": my_sensor}, freshness=Always())
def my_task(data):
    print(data)
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].kind, NodeKind::Sensor);
    assert_eq!(
        nodes[0].freshness,
        Freshness::Schedule(CronExpr("*/5 * * * *".into()))
    );
    assert_eq!(nodes[1].kind, NodeKind::Task);
}

#[test]
fn type_annotations_extracted_from_signature() {
    use barca_model::model::ValueType;

    let src = r#"
from barca import asset

@asset()
def raw() -> pl.DataFrame:
    ...

@asset(inputs={"orders": raw, "meta": raw})
def stg(orders: pl.DataFrame, meta: pd.DataFrame) -> pd.DataFrame:
    ...

@asset(inputs={"parts": raw})
def collected(parts: list[pl.DataFrame]) -> pl.DataFrame:
    ...
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes.len(), 3);

    assert_eq!(nodes[0].return_type, Some(ValueType::Polars));
    assert!(nodes[0].param_types.is_empty());

    assert_eq!(nodes[1].return_type, Some(ValueType::Pandas));
    assert_eq!(nodes[1].param_types.get("orders"), Some(&ValueType::Polars));
    assert_eq!(nodes[1].param_types.get("meta"), Some(&ValueType::Pandas));

    assert_eq!(nodes[2].return_type, Some(ValueType::Polars));
    assert_eq!(nodes[2].param_types.get("parts"), Some(&ValueType::Polars));
}

#[test]
fn optional_annotations_keep_the_inner_reader_without_guessing_unions() {
    for annotation in [
        "list[ds.Dataset] | None",
        "None | list[ds.Dataset]",
        "Optional[list[ds.Dataset]]",
        "typing.Optional[list[ds.Dataset]]",
        "Union[list[ds.Dataset], None]",
        "typing.Union[None, list[ds.Dataset]]",
        "list[Optional[ds.Dataset]]",
        "dict[str, ds.Dataset | None]",
        "\"list[ds.Dataset] | None\"",
    ] {
        let parsed = ruff_python_parser::parse_expression(annotation).unwrap();
        assert_eq!(
            parse_value_type_expr(&parsed.syntax().body),
            Some(ValueType::PyArrowDataset),
            "{annotation}"
        );
    }
    for annotation in [
        "ds.Dataset | pd.DataFrame",
        "Union[ds.Dataset, pd.DataFrame, None]",
        "ds.Dataset | int | None",
    ] {
        let parsed = ruff_python_parser::parse_expression(annotation).unwrap();
        assert_eq!(
            parse_value_type_expr(&parsed.syntax().body),
            None,
            "{annotation}"
        );
    }
}

#[test]
fn lazyframe_annotation_is_its_own_value_type() {
    use barca_model::model::ValueType;

    let src = r#"
from barca import asset

@asset()
def raw() -> pl.LazyFrame:
    ...

@asset(inputs={"orders": raw, "eager": raw})
def stg(orders: pl.LazyFrame, eager: polars.DataFrame) -> dict:
    ...

@asset(inputs={"parts": raw})
def collected(parts: list[polars.LazyFrame]) -> dict:
    ...
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].return_type, Some(ValueType::PolarsLazy));
    assert_eq!(
        nodes[1].param_types.get("orders"),
        Some(&ValueType::PolarsLazy)
    );
    assert_eq!(nodes[1].param_types.get("eager"), Some(&ValueType::Polars));
    assert_eq!(
        nodes[2].param_types.get("parts"),
        Some(&ValueType::PolarsLazy)
    );
    assert_eq!(ValueType::PolarsLazy.as_str(), "polars_lazy");
    assert_eq!(
        serde_json::to_value(ValueType::PolarsLazy).unwrap(),
        "polars_lazy"
    );
}

#[test]
fn test_sink_stacking() {
    let src = r#"
from barca import asset, sink

@asset()
@sink("tmp/out.json", serializer="json")
@sink("s3://bucket/out.txt", serializer="text")
def my_asset() -> dict:
    return {}
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].sinks.len(), 2);
    assert_eq!(nodes[0].sinks[0].path, "tmp/out.json");
    assert_eq!(nodes[0].sinks[0].serializer, Some(SerializerKind::Json));
    assert_eq!(nodes[0].sinks[1].path, "s3://bucket/out.txt");
}

// ═══════════════════════════════════════════════════════════════════════
// Parallel call extraction
// ═══════════════════════════════════════════════════════════════════════

#[test]
fn parallel_static_partials_extracted() {
    let src = r#"
@task()
def deploy_all():
    parallel(partial(deploy_us, model), partial(deploy_eu, model))
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].parallel_calls.len(), 1);
    assert!(!nodes[0].parallel_calls[0].is_dynamic);
    assert_eq!(nodes[0].parallel_calls[0].static_refs.len(), 2);
}

#[test]
fn parallel_dynamic_generator_extracted() {
    let src = r#"
@task()
def deploy_all():
    parallel(*(partial(deploy, r) for r in regions))
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].parallel_calls.len(), 1);
    assert!(nodes[0].parallel_calls[0].is_dynamic);
    assert_eq!(nodes[0].parallel_calls[0].static_refs.len(), 1); // knows the function
}

#[test]
fn parallel_map_extracted() {
    let src = r#"
@task()
def deploy_all():
    parallel_map(deploy, regions)
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].parallel_calls.len(), 1);
    assert!(nodes[0].parallel_calls[0].is_dynamic);
    assert_eq!(nodes[0].parallel_calls[0].static_refs.len(), 1);
}

#[test]
fn parallel_fully_dynamic_extracted() {
    let src = r#"
@task()
def release():
    parallel(*work_items)
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].parallel_calls.len(), 1);
    assert!(nodes[0].parallel_calls[0].is_dynamic);
    assert!(nodes[0].parallel_calls[0].static_refs.is_empty());
}

#[test]
fn parallel_not_extracted_from_assets() {
    let src = r#"
@asset()
def compute():
    parallel(partial(a), partial(b))
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert!(nodes[0].parallel_calls.is_empty());
}

#[test]
fn parallel_multiple_calls_in_body() {
    let src = r#"
@task()
def pipeline():
    parallel(partial(a), partial(b))
    parallel(partial(c), partial(d))
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].parallel_calls.len(), 2);
}

#[test]
fn parallel_inside_if_else() {
    let src = r#"
@task()
def conditional():
    if True:
        parallel(partial(a), partial(b))
"#;
    let nodes = extract_nodes(src, "test.py").unwrap();
    assert_eq!(nodes[0].parallel_calls.len(), 1);
}
#[test]
fn qualified_and_aliased_nodes_helpers_are_extracted_consistently() {
    for (imports, prefix) in [
        ("import barca", "barca."),
        ("import barca as b", "b."),
        (
            "from barca import asset as a, sensor as s, task as t, sink as sk, unsafe as u, Schedule as S, partitions as p, partitions_from as pf, collect as c, asset_ref as ar",
            "",
        ),
    ] {
        let name = |canonical: &str, alias: &str| {
            if prefix.is_empty() {
                alias.to_string()
            } else {
                format!("{prefix}{canonical}")
            }
        };
        let source = format!(
            "{imports}\n@{}()\ndef up(): return 1\n@{}(\"out.json\")\n@{}\n@{}(inputs={{\"x\": {}(up), \"y\": {}(\"other.py:ref\")}}, partitions={{\"key\": {}([\"a\"]), \"derived\": {}(up)}}, freshness={}(\"0 5 * * *\"))\ndef rows(x, y, key, derived): return x\n@{}()\ndef finish(): pass\n",
            name("sensor", "s"),
            name("sink", "sk"),
            name("unsafe", "u"),
            name("asset", "a"),
            name("collect", "c"),
            name("asset_ref", "ar"),
            name("partitions", "p"),
            name("partitions_from", "pf"),
            name("Schedule", "S"),
            name("task", "t")
        );
        let nodes = extract_nodes(&source, "pipeline.py").unwrap();
        assert_eq!(nodes.len(), 3, "{imports}");
        let rows = &nodes[1];
        assert_eq!(rows.kind, NodeKind::Asset);
        assert!(rows.is_unsafe);
        assert_eq!(rows.sinks.len(), 1);
        assert!(rows.inputs[0].collected);
        assert_eq!(
            rows.inputs[1].upstream,
            NodeRef::Canonical("other.py:ref".into())
        );
        assert_eq!(rows.partitions.len(), 2);
        assert!(matches!(rows.freshness, Freshness::Schedule(_)));
    }
}

#[test]
fn explicit_foreign_and_shadowed_decorators_are_not_nodes() {
    for source in [
        "from foreign import asset\n@asset()\ndef f(): pass\n",
        "from barca import duckdb_connection as asset\n@asset()\ndef f(): pass\n",
        "from barca import task as a\nfrom barca import asset as a\n@a()\ndef f(): pass\n",
        "import foreign as b\n@b.asset()\ndef f(): pass\n",
        "from barca import asset as a\na = foreign\n@a()\ndef f(): pass\n",
        "import barca as b\nb = foreign\n@b.asset()\ndef f(): pass\n",
        "import barca as b\nb.asset = foreign\n@b.asset()\ndef f(): pass\n",
        "from barca import asset\nfrom foreign import *\n@asset()\ndef f(): pass\n",
    ] {
        assert!(
            extract_nodes(source, "pipeline.py").unwrap().is_empty(),
            "{source}"
        );
    }
}

#[test]
fn shared_module_export_writes_block_affected_helpers_and_aliases() {
    let source = "import barca as b\nimport barca as c\nfrom barca import partitions as old_p\nb.partitions = foreign\nfrom barca import partitions as new_p\n@b.asset(partitions={\"a\": c.partitions([1], custom=True), \"b\": new_p([2], custom=True), \"c\": old_p([3], custom=True)})\ndef f(): return 1\n";
    let nodes = extract_nodes(source, "pipeline.py").unwrap();
    assert_eq!(nodes.len(), 1);
    assert!(nodes[0].partitions.is_empty());
}

#[test]
fn aliased_decorator_and_helper_arguments_receive_validation() {
    for source in [
        "import barca as b\n@b.asset(input={})\ndef f(): pass\n",
        "from barca import asset as a\n@a(after=other)\ndef f(): pass\n",
        "import barca\n@barca.asset(partitions={\"p\": barca.partitions(values=[1])})\ndef f(p): pass\n",
    ] {
        assert!(
            matches!(
                extract_nodes(source, "pipeline.py"),
                Err(ParseError::InvalidArguments { .. })
            ),
            "{source}"
        );
    }
}

#[test]
fn task_helpers_resolve_aliases_without_local_shadowing() {
    let source = "import barca as b\nfrom barca import parallel as p\n@b.task()\ndef f():\n    b.parallel_map(work, items)\n    p(work)\n";
    let nodes = extract_nodes(source, "pipeline.py").unwrap();
    assert_eq!(nodes[0].parallel_calls.len(), 2);
    for body in [
        "def f(b):\n    b.parallel_map(work, items)",
        "def f(p):\n    p(work)",
        "def f():\n    p(work)\n    p = foreign",
    ] {
        let source =
            format!("import barca as b\nfrom barca import parallel as p\n@b.task()\n{body}\n");
        let nodes = extract_nodes(&source, "pipeline.py").unwrap();
        assert!(nodes[0].parallel_calls.is_empty(), "{body}");
    }
}

/// A literal key list that repeats a key declares it once, at its first position (#1342).
/// `1` and `"1"` are the same key: an integer is a key in its decimal form.
#[test]
fn a_literal_key_list_declares_a_repeated_key_once() {
    let source = "from barca import asset, partitions\n@asset(partitions={\"k\": partitions([\"b\", \"a\", \"b\", 1, \"1\", \"a\"])})\ndef f(k): return k\n";
    let nodes = extract_nodes(source, "pipeline.py").unwrap();
    assert_eq!(
        nodes[0].partitions["k"],
        PartitionSpec::Static {
            values: vec![
                PartitionValue::Str("b".into()),
                PartitionValue::Str("a".into()),
                PartitionValue::Int(1),
            ]
        }
    );
}
