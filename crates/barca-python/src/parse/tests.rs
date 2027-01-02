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
def my_asset() -> dict:
    return {}
sink("tmp/out.json", serializer="json", asset=my_asset)
sink("s3://bucket/out.txt", serializer="text", asset=my_asset)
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
            "{imports}\n@{}()\ndef up(): return 1\n@{}\n@{}(inputs={{\"x\": {}(up), \"y\": {}(\"other.py:ref\")}}, partitions={{\"key\": {}([\"a\"]), \"derived\": {}(up)}}, freshness={}(\"0 5 * * *\"))\ndef rows(x, y, key, derived): return x\n{}(\"out.json\", asset=rows)\n@{}()\ndef finish(): pass\n",
            name("sensor", "s"),
            name("unsafe", "u"),
            name("asset", "a"),
            name("collect", "c"),
            name("asset_ref", "ar"),
            name("partitions", "p"),
            name("partitions_from", "pf"),
            name("Schedule", "S"),
            name("sink", "sk"),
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

/// What `from b import *` binds, as the project resolver answers: `b` and `common` are
/// modules of the project with these sources, anything else is not the project's.
fn star_of(
    b: &'static str,
    common: &'static str,
) -> impl Fn(&ast::StmtImportFrom) -> Option<crate::decorator_args::StarExports> {
    move |import| {
        let (file, source) = match import.module.as_ref()?.as_str() {
            "b" => ("b.py", b),
            "common" => ("common.py", common),
            _ => return None,
        };
        let mut read = crate::decorator_args::star_exports(source).unwrap_or_else(|| {
            crate::decorator_args::StarExports {
                refused: crate::decorator_args::star_refusal(source),
                ..Default::default()
            }
        });
        read.file = file.to_string();
        Some(read)
    }
}

fn star_error(a: &str, b: &'static str) -> String {
    match extract_pipeline(a, "a.py", star_of(b, "from barca import asset\n")) {
        Ok((nodes, _)) => panic!("{a} loads with {} nodes", nodes.len()),
        // The first line: the remediation follows on the next.
        Err(error) => error.to_string().lines().next().unwrap_or("").to_string(),
    }
}

/// A helper the file takes through a star import barca does not read is not read as the
/// module's own function: the asset was planned without its partitions (#1373).
#[test]
fn a_helper_only_an_unread_star_import_can_bind_is_an_error() {
    const UNREAD: &str =
        "from barca import partitions, collect, Schedule, parallel\n\nN = globals()\n";
    let head = "from b import *\nfrom barca import asset, task, sensor\n\n\n";
    for (body, name, function, line) in [
        (
            "@asset(partitions={\"k\": partitions([\"x\", \"y\"])})\ndef per(k):\n    return k\n",
            "partitions",
            "per",
            5,
        ),
        (
            "@asset\ndef up():\n    return 1\n\n\n@asset(inputs={\"xs\": collect(up)})\ndef down(xs):\n    return xs\n",
            "collect",
            "down",
            10,
        ),
        (
            "@sensor(freshness=Schedule(\"0 5 * * *\"))\ndef tick():\n    return 1\n",
            "Schedule",
            "tick",
            5,
        ),
        (
            "@task\ndef fan():\n    return parallel(lambda: 1)\n",
            "parallel",
            "fan",
            7,
        ),
    ] {
        let error = star_error(&format!("{head}{body}"), UNREAD);
        assert_eq!(
            error,
            format!(
                "Parse error: a.py:{function} (line {line}): cannot tell whether `{name}` here \
                 is barca's: this file does not import `{name}`, only `from b import *` (line \
                 1) can bind it, and barca cannot read what it binds: b.py (line 3) uses \
                 `globals`"
            ),
            "{body}"
        );
        // Imported from barca in the file, it is barca's; read from the module, it is too.
        let imported = format!("{head}from barca import {name}\n{body}");
        let (nodes, _) = extract_pipeline(&imported, "a.py", star_of(UNREAD, ""))
            .ok()
            .unwrap();
        let read = "from barca import partitions, collect, Schedule, parallel\n";
        let through = extract_pipeline(&format!("{head}{body}"), "a.py", star_of(read, ""));
        assert_eq!(nodes.len(), through.ok().unwrap().0.len(), "{body}");
    }
    // The module's own function of that name, or a name no node uses, is left alone.
    let own = "def partitions(keys):\n    return keys\n\n\nN = globals()\n";
    let a = format!(
        "{head}KEYS = partitions([1])\n\n\n@asset(tags={{\"n\": \"1\"}})\ndef own():\n    return KEYS\n"
    );
    assert_eq!(
        extract_pipeline(&a, "a.py", star_of(own, ""))
            .unwrap()
            .0
            .len(),
        1
    );
    assert_eq!(
        extract_pipeline(&a, "a.py", star_of(UNREAD, ""))
            .unwrap()
            .0
            .len(),
        1
    );
}

/// A decorator's name the file never binds, with a star import of a module that is not the
/// project's beside the one barca does not read: the file listed no nodes (#1374). Star
/// imports of modules that are not the project's, alone, leave the file read as before.
#[test]
fn a_star_import_of_a_module_outside_the_project_is_named_among_those_that_can_bind() {
    const UNREAD: &str = "from barca import asset, task\n\nNAMES = globals()\n";
    let own = "\n\n@asset\ndef own():\n    return 1\n";
    let error = star_error(
        &format!("from os.path import *\nfrom b import *\n{own}"),
        UNREAD,
    );
    assert_eq!(
        error,
        "Parse error: a.py:own (line 5): cannot tell whether this decorator is barca's @asset: \
         this file does not import `asset`, only its star imports can bind it, and barca cannot \
         tell what they bind: `from os.path import *` (line 1): it is not a module of this \
         project (an installed or a missing one); `from b import *` (line 2): b.py (line 3) \
         uses `globals`"
    );
    // Alone, a star import of such a module is not a reason to stop: the name is taken for
    // that module's, as before, whatever uses it (a decorator, `parallel()` in a body, a
    // `group(...)` declaration). An invoke, fabric or celery file is read this way.
    for a in [
        format!("from nowhere import *\n{own}"),
        format!("from os.path import *\nfrom nowhere import *\n{own}"),
        "import barca\nfrom invoke import *\n\n\n@task\ndef deploy(c):\n    pass\n".to_string(),
        "from celery import *\n\njob = group(1, 2)\n".to_string(),
        "from joblib import *\nfrom barca import asset\n\n\n@asset\ndef own():\n    \
         return parallel(lambda: 1)\n"
            .to_string(),
        // Beside a module barca reads that does not bind the name.
        "from common import *\nfrom invoke import *\n\n\n@task\ndef deploy(c):\n    pass\n"
            .to_string(),
    ] {
        let read = extract_pipeline(&a, "a.py", star_of(UNREAD, "from barca import asset\n"));
        let (nodes, _) = read.ok().unwrap_or_else(|| panic!("{a}"));
        assert_eq!(
            nodes.len(),
            usize::from(a.contains("from barca import asset")),
            "{a}"
        );
    }
    // Beside a star import in a block of a module that binds barca's name, it is named.
    let error = star_error(
        &format!(
            "from nowhere import *\ntry:\n    from common import *\nexcept ImportError:\n    pass\n{own}"
        ),
        UNREAD,
    );
    assert!(
        error.contains(
            "`from nowhere import *` (line 1): it is not a module of this project (an installed \
             or a missing one); `from common import *` (line 3): it is inside a block that may \
             not run"
        ),
        "{error}"
    );
    // In a block, of a module that binds barca's: whether it runs is not in the source.
    let error = star_error(
        &format!("try:\n    from common import *\nexcept ImportError:\n    pass\n{own}"),
        UNREAD,
    );
    assert_eq!(
        error,
        "Parse error: a.py:own (line 7): cannot tell whether this decorator is barca's @asset: \
         this file does not import `asset`, only `from common import *` (line 2) can bind it, \
         and it is inside a block that may not run (common.py binds the name to barca's)"
    );
    // `@barca.asset` with the module's name only a star import can bind.
    let error = star_error(
        "from b import *\n\n\n@barca.asset\ndef own():\n    return 1\n",
        "import barca\n\nNAMES = globals()\n",
    );
    assert!(
        error.contains("this file does not import barca, only `from b import *` (line 1)"),
        "{error}"
    );
    // Nothing in doubt: the name is somebody else's by name, the file's own, the module's
    // own, or imported from barca below the star imports.
    for (a, nodes) in [
        (
            format!("from os.path import *\nfrom invoke import asset\n{own}"),
            0,
        ),
        (
            format!("from os.path import *\ndef asset(f):\n    return f\n{own}"),
            0,
        ),
        (
            "from functools import *\n\n\n@lru_cache\ndef own():\n    return 1\n".to_string(),
            0,
        ),
        (
            format!("from os.path import *\nfrom b import *\nfrom barca import asset\n{own}"),
            1,
        ),
        (format!("from common import *\n{own}"), 1),
    ] {
        let read = extract_pipeline(&a, "a.py", star_of(UNREAD, "from barca import asset\n"));
        assert_eq!(read.ok().unwrap().0.len(), nodes, "{a}");
    }
    let theirs = "def asset(f):\n    return f\n\n\nNAMES = globals()\n";
    let a = format!("from b import *\n{own}");
    assert_eq!(
        extract_pipeline(&a, "a.py", star_of(theirs, ""))
            .unwrap()
            .0
            .len(),
        0
    );
}

#[test]
fn a_terminal_sink_requires_an_existing_asset_and_valid_destination() {
    let imports = "from barca import asset, sink\n";
    let node = "@asset()\ndef report(): return 1\n";
    for declaration in [
        "sink('', asset=report)",
        "sink('a', asset=other)",
        "sink('a', asset=report, server_only=1)",
        "sink('a', asset=report, asset=report)",
        "sink('a', asset=report)\nsink('a', asset=report)",
    ] {
        assert!(extract_nodes(&format!("{imports}{node}{declaration}"), "p.py").is_err());
    }
    assert!(extract_nodes(&format!("{imports}sink('a', asset=report)\n{node}"), "p.py").is_err());
}
