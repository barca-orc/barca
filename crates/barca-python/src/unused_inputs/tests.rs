use crate::parse::extract_nodes;

/// The unused inputs of the last decorated function in `src`.
fn unused_in(src: &str) -> Vec<String> {
    let nodes = extract_nodes(src, "t.py").unwrap();
    nodes.last().unwrap().unused_inputs.clone()
}

const HEAD: &str = "import builtins, inspect, sys\nimport duckdb\nimport polars as pl\n\
                        from barca import asset, task\n\
                        from inspect import currentframe as cf\n\
                        @asset\ndef up(): return 1\n";

fn step(params: &str, body: &str, inputs: &str) -> String {
    format!("{HEAD}@asset(inputs={{{inputs}}})\ndef s({params}):\n{body}\n")
}

fn unused(params: &str, body: &str) -> Vec<String> {
    unused_in(&step(params, body, "\"a\": up"))
}

#[test]
fn never_mentioned_is_reported() {
    assert_eq!(unused("a", "    return 1"), ["a"]);
    assert_eq!(unused("a: dict", "    x = compute()\n    return x"), ["a"]);
}

#[test]
fn del_only_is_reported() {
    assert_eq!(unused("a", "    del a\n    return 1"), ["a"]);
    assert_eq!(unused("a", "    del (a)\n    return 1"), ["a"]);
}

#[test]
fn any_other_mention_is_a_use() {
    for body in [
        "    return a",
        "    return helper(a)",
        "    return helper(x=a)",
        "    del a[0]\n    return 1",
        "    del a.col\n    return 1",
        "    return f\"{a}\"",
        "    return [x for x in a]",
        "    def inner():\n        return a\n    return inner()",
        "    f = lambda: a\n    return f()",
        "    class C:\n        v = a\n    return C",
        "    _ = a\n    return 1",
        "    a = other()\n    return 1",
        "    if a is None:\n        raise ValueError\n    return 1",
        "    with a:\n        return 1",
    ] {
        assert!(unused("a", body).is_empty(), "{body}");
    }
}

/// One case per entry of DYNAMIC_ACCESS (and the spellings the review found): none warns.
#[test]
fn dynamic_access_is_never_reported() {
    for body in [
        "    return locals()",
        "    return helper(**locals())",
        "    return builtins.locals()",
        "    return __builtins__.locals()['a']",
        "    f = locals\n    return f()",
        "    return vars()",
        "    return builtins.vars()['a']",
        "    return eval('a')",
        "    exec('print(a)')\n    return 1",
        "    return inspect.currentframe().f_locals",
        "    return helper(inspect.currentframe())",
        "    return cf().f_back",
        "    return sys._getframe().f_locals['a']",
        "    return sys._getframe(0)",
        "    return frame_of().f_locals",
        "    return inspect.getargvalues(frame_of())",
        "    def inner():\n        return locals()\n    return inner()",
    ] {
        assert!(unused("a", body).is_empty(), "{body}");
    }
}

#[test]
fn every_dynamic_access_name_has_a_test_case_above() {
    // Each name, as a bare name and as an attribute, silences the check on its own.
    for name in super::DYNAMIC_ACCESS {
        assert!(
            unused("a", &format!("    return {name}")).is_empty(),
            "{name}"
        );
        assert!(
            unused("a", &format!("    return m.{name}")).is_empty(),
            "m.{name}"
        );
    }
    // A name that only looks similar does not.
    assert_eq!(unused("a", "    return local_values()"), ["a"]);
}

/// The unused inputs of a step `s(orders, threshold)` with this body.
fn unused_orders(annotation: &str, body: &str) -> Vec<String> {
    unused_in(&step(
        &format!("orders{annotation}, threshold"),
        body,
        "\"orders\": up, \"threshold\": up",
    ))
}

#[test]
fn a_name_inside_a_string_literal_is_a_mention() {
    // DuckDB replacement scans and polars SQL resolve local variables by name; pandas
    // `query` reads `@name`. Each of these ran and returned the right value while warning.
    for (annotation, body, unused) in [
        (
            ": pd.DataFrame",
            "    return duckdb.sql(\"select sum(amount) from orders\").fetchone()",
            "threshold",
        ),
        (
            ": pl.DataFrame",
            "    return duckdb.sql(\"select sum(amount) from orders\").fetchone()",
            "threshold",
        ),
        (
            "",
            "    return duckdb.sql(\"select sum(amount) from orders\").fetchone()",
            "threshold",
        ),
        (
            ": pl.LazyFrame",
            "    return pl.sql(\"select sum(amount) from orders\").collect()",
            "threshold",
        ),
        (
            "",
            "    return other.query(\"amount > @threshold['min']\")",
            "orders",
        ),
        // multi-line, concatenated, f-string text, bytes, any call or none at all
        (
            "",
            "    q = \"\"\"\n    select *\n    from orders\n    \"\"\"\n    return run(q)",
            "threshold",
        ),
        (
            "",
            "    return run(\"select * from \" \"orders\")",
            "threshold",
        ),
        (
            "",
            "    return run(\"select * \" + \"from orders\")",
            "threshold",
        ),
        (
            "",
            "    return run(f\"select * from orders limit {n}\")",
            "threshold",
        ),
        ("", "    return run(b\"select * from orders\")", "threshold"),
        ("", "    return {\"orders\": 1}", "threshold"),
        (
            "",
            "    return run(\"select o.x from orders o join t on o.id=t.id\")",
            "threshold",
        ),
        (
            "",
            "    return run(\"from 'orders'\"), run('(orders)'), run(\"x,orders;\")",
            "threshold",
        ),
    ] {
        assert_eq!(
            unused_orders(annotation, body),
            [unused],
            "{annotation} {body}"
        );
    }
    // Both named in strings: nothing to report.
    let body =
        "    return duckdb.sql(\"from orders where amount > 1\").df().query(\"a > @threshold\")";
    assert!(unused_orders("", body).is_empty());
}

#[test]
fn the_string_rule_matches_whole_identifiers_only() {
    for body in [
        "    return run(\"select * from reorders\")", // substring, prefix side
        "    return run(\"select * from orders_v2\")", // substring, suffix side
        "    return run(\"select * from orders2\")",
        "    return run(\"select * from Orders\")", // case-sensitive
        "    return run(\"select * from customers\")", // a different name
        "    return run(f\"select * from reorders {n}\")",
    ] {
        assert_eq!(unused_orders("", body), ["orders", "threshold"], "{body}");
    }
}

#[test]
fn a_docstring_or_a_comment_naming_the_input_is_not_a_use() {
    for body in [
        "    \"\"\"Summarise orders above threshold.\"\"\"\n    return 1",
        "    # reads orders and threshold\n    return 1",
        "    return 1  # orders, threshold",
        "    def inner():\n        \"\"\"Uses orders and threshold.\"\"\"\n        return 1\n    return inner()",
        "    x = 1\n    \"orders and threshold, as a stray string statement\"\n    return x",
    ] {
        assert_eq!(unused_orders("", body), ["orders", "threshold"], "{body}");
    }
    // The docstring does not hide a real mention after it.
    let body = "    \"\"\"Doc.\"\"\"\n    return run(\"from orders\")";
    assert_eq!(unused_orders("", body), ["threshold"]);
}

/// One case per entry of SQL_ENTRY_POINTS: the query is not a literal, so barca cannot
/// tell which inputs it reads and reports nothing.
#[test]
fn a_query_built_elsewhere_is_never_reported() {
    for body in [
        "    return duckdb.sql(QUERY)",
        "    return duckdb.sql(query=QUERY)",
        "    return con.execute(q).fetchall()",
        "    return con.executemany(q, rows)",
        "    return pl.sql(q).collect()",
        "    return pl.SQLContext(frames).execute(\"select 1\")",
        "    return other.query(expr)",
        "    return duckdb.query(build())",
        "    return duckdb.from_query(q)",
        "    return pd.read_sql(q, con)",
        "    return pd.read_sql_query(q, con)",
        "    return other.eval(expr)",
        "    return duckdb.sql(f\"select * from {table}\")",
        "    return duckdb.sql(\"select * from \" + table)",
        "    return sql(q)",
    ] {
        assert!(unused_orders("", body).is_empty(), "{body}");
    }
    for name in super::SQL_ENTRY_POINTS {
        assert!(
            unused_orders("", &format!("    return x.{name}(q)")).is_empty(),
            "{name}"
        );
        // A literal query is read instead: it names neither input here.
        assert_eq!(
            unused_orders("", &format!("    return x.{name}(\"select 1\")")),
            ["orders", "threshold"],
            "{name}"
        );
    }
    // Any non-literal argument, in any position or keyword, makes the call unreadable:
    // which argument is the query depends on the callee.
    for body in [
        "    return duckdb.sql(alias=\"x\", query=Q)",
        "    return duckdb.sql(\"select 1\", alias=name)",
        "    return rel.query(\"v\", q)",
        "    return con.execute(\"select * from t where a > ?\", [limit])",
        "    return duckdb.table(name)",
        "    return con.view(name)",
    ] {
        assert!(unused_orders("", body).is_empty(), "{body}");
    }
    // All-literal arguments are read: literals of other types do not hide anything.
    let body = "    return duckdb.sql(\"select * from orders\", alias=\"x\", limit=5, flag=True)";
    assert_eq!(unused_orders("", body), ["threshold"]);
    assert_eq!(
        unused_orders("", "    return duckdb.table(\"orders\")"),
        ["threshold"]
    );
}

#[test]
fn an_aliased_entry_point_or_dynamic_name_is_recognised() {
    let with = |imports: &str, body: &str| {
        let src = step(
            "orders, threshold",
            body,
            "\"orders\": up, \"threshold\": up",
        );
        unused_in(&format!("{imports}\n{src}"))
    };
    // Imported at the top of the file ...
    assert!(with("from duckdb import sql as dsql", "    return dsql(q)").is_empty());
    assert!(
        with(
            "from duckdb import query as run_query",
            "    return run_query(q)"
        )
        .is_empty()
    );
    assert!(with("import duckdb as d", "    return d.sql(q)").is_empty());
    // ... or inside the body, before or after the use, also in a nested function.
    for body in [
        "    from duckdb import sql as dsql\n    return dsql(q)",
        "    def inner():\n        return dsql(q)\n    from duckdb import sql as dsql\n    return inner()",
        "    def inner():\n        from duckdb import sql as dsql\n        return dsql(q)\n    return inner()",
        "    import duckdb as d\n    return d.sql(q)",
        "    from inspect import currentframe as cf\n    return cf()",
        "    from inspect import stack as st\n    return st()",
        "    import inspect as i\n    return i.stack()",
    ] {
        assert!(with("", body).is_empty(), "{body}");
    }
    // An aliased entry point with a literal query is read like any other.
    let body = "    return dsql(\"select * from orders\")";
    assert_eq!(with("from duckdb import sql as dsql", body), ["threshold"]);
    // An alias of something else is nothing special.
    assert_eq!(
        with("from mylib import compute as dsql", "    return dsql(q)"),
        ["orders", "threshold"]
    );
}

#[test]
fn an_entry_point_used_as_a_value_is_never_reported() {
    let with = |imports: &str, body: &str| {
        let src = step(
            "orders, threshold",
            body,
            "\"orders\": up, \"threshold\": up",
        );
        unused_in(&format!("{imports}\n{src}"))
    };
    for body in [
        "    q = duckdb.sql\n    return q(QUERY)",
        "    return functools.partial(duckdb.sql, QUERY)()",
        "    return list(map(con.execute, queries))",
        "    runners = [duckdb.sql, con.execute]\n    return runners[0](QUERY)",
        "    return helper(run=duckdb.query)",
        "    return {\"t\": con.table}[kind](name)",
        "    return apply(dsql, QUERY)",
        "    q = dsql\n    return q(QUERY)",
    ] {
        assert!(
            with("from duckdb import sql as dsql", body).is_empty(),
            "{body}"
        );
    }
    // A local variable that merely has such a name is not an entry point used as a value.
    for body in [
        "    query = build()\n    return run(query)",
        "    sql = 1\n    table = 2\n    return sql + table",
    ] {
        assert_eq!(with("", body), ["orders", "threshold"], "{body}");
    }
}

#[test]
fn a_call_on_a_known_unrelated_module_is_not_an_entry_point() {
    const IMPORTS: &str = "import pyarrow as pa\nimport numpy as np\nimport json\n\
                               import matplotlib.pyplot as plt\nimport duckdb as d\n\
                               import polars\nimport pandas as pd\n\
                               import mylib\nimport db\nimport mypkg.queries as mq\n\
                               import ibis\nfrom mypkg import queries\nfrom . import local_sql";
    let with = |body: &str| {
        let src = step(
            "orders, threshold",
            body,
            "\"orders\": up, \"threshold\": up",
        );
        unused_in(&format!("{IMPORTS}\n{src}"))
    };
    // Provably another module: reported again.
    for body in [
        "    return pa.table(d)",
        "    arr = np.asarray(x)\n    return np.view(arr, kind)",
        "    return plt.table(cellText=cells)",
        "    return json.query(doc, path)",
        "    f = pa.table\n    return f(data)",
        "    import pyarrow\n    return pyarrow.table(data)",
    ] {
        assert_eq!(with(body), ["orders", "threshold"], "{body}");
    }
    // Not provably so: every doubt stays silent.
    for body in [
        "    return con.table(name)", // a local or global of unknown origin
        "    return cur.execute(q)",
        "    return client.query(q)",
        "    return df.query(expr)",
        "    return rel.view(name)",
        // A module that is not on the allow-list may be the user's own, re-exporting
        // `duckdb.sql` or wrapping a connection: never narrowed.
        "    return mylib.sql(QUERY)",
        "    return db.query(QUERY)",
        "    return mq.execute(QUERY)",
        "    return queries.execute(QUERY)",
        "    return local_sql.sql(QUERY)",
        "    return ibis.table(name)", // a package the list has never heard of
        "    import helpers\n    return helpers.sql(QUERY)",
        "    f = mylib.sql\n    return f(QUERY)",
        "    return d.sql(q)", // duckdb under an alias
        "    return polars.sql(q)",
        "    return pd.read_sql(q, con)",
        "    return get_con().execute(q)", // a call result
        "    return self.con.execute(q)",  // an attribute chain
        "    return pa.thing.table(name)",
        "    return arr.view(np.int64)", // a local, whatever it holds
        "    pa = connect()\n    return pa.table(name)", // rebound in the body
        "    for np in cons:\n        np.execute(q)\n    return 1",
        "    def inner(json):\n        return json.query(q)\n    return inner(con)",
        "    f = lambda pa: pa.table(name)\n    return f(con)",
        "    with connect() as plt:\n        return plt.table(name)",
    ] {
        assert!(with(body).is_empty(), "{body}");
    }
}

#[test]
fn lexical_captures_and_definition_names_rebind_imported_modules() {
    let with = |body: &str| {
        let src = step("orders", body, "\"orders\": up");
        unused_in(&format!("import json\n{src}"))
    };
    for body in [
        "    match engine:\n        case json:\n            return json.table(name)",
        "    match engine:\n        case object() as json:\n            return json.table(name)",
        "    match engines:\n        case [*json]:\n            return json.table(name)",
        "    match engines:\n        case {\"first\": first, **json}:\n            return json.table(name)",
        "    def json():\n        pass\n    return json.table(name)",
        "    async def json():\n        pass\n    return json.table(name)",
        "    class json:\n        pass\n    return json.table(name)",
        "    def inner():\n        match engine:\n            case json:\n                return json.table(name)\n    return inner()",
    ] {
        assert!(with(body).is_empty(), "{body}");
    }
    // Value patterns read a name; they do not bind it. Non-shadowing definitions
    // likewise must not suppress a genuinely unused-input warning.
    for body in [
        "    match engine:\n        case json.VALUE:\n            return json.table(name)",
        "    def helper():\n        pass\n    return json.table(name)",
        "    class Helper:\n        pass\n    return json.table(name)",
    ] {
        assert_eq!(with(body), ["orders"], "{body}");
    }
}

#[test]
fn the_allow_list_is_the_standard_library_and_named_packages_only() {
    use crate::unrelated_modules::{STDLIB, THIRD_PARTY, is_unrelated};
    for module in [
        "json",
        "os.path",
        "pyarrow",
        "pyarrow.parquet",
        "matplotlib.pyplot",
    ] {
        assert!(is_unrelated(module), "{module}");
    }
    // The libraries that do read the caller's variables, and anything unknown.
    for module in [
        "duckdb",
        "polars",
        "pandas",
        "mylib",
        "db",
        "sqlalchemy",
        "ibis",
        "",
    ] {
        assert!(!is_unrelated(module), "{module}");
        assert!(!STDLIB.contains(&module) && !THIRD_PARTY.contains(&module));
    }
}

#[test]
fn a_parameter_named_like_an_imported_module_is_not_that_module() {
    let src = "import pyarrow as pa\n".to_string()
        + &step(
            "pa, orders",
            "    return pa.table(name)",
            "\"pa\": up, \"orders\": up",
        );
    assert!(unused_in(&src).is_empty());
}

/// Every string shape: text is collected per literal part, however the parts are combined.
#[test]
fn every_literal_part_of_any_string_shape_is_searched() {
    for body in [
        // plain + f-string, both orders
        "    return run(\"select sum(amount) from orders \" f\"where amount > {n}\")",
        "    return run(f\"select {col} \" \"from orders\")",
        // the f-string part itself names nothing: only its plain neighbour does
        "    return run(\"from orders \" f\"{n}\")",
        "    return run(f\"{n}\" \" from orders\")",
        // three parts, mixed
        "    return run(\"select * \" f\"from {schema}.t \" \"join orders using (id)\")",
        "    return run(\"select * \" \"from \" \"orders\")",
        "    return run(f\"a {x} \" f\"b {y} \" f\"from orders\")",
        // bytes + bytes
        "    return run(b\"select * \" b\"from orders\")",
        // a string inside an f-string's expression part (nested), and a nested f-string
        "    return run(f\"{lookup('orders')}\")",
        "    return run(f\"{f'from orders {n}'}\")",
        "    return run(f\"{tables['orders']!r:>10}\")",
        // a format spec's literal text
        "    return run(f\"{value:orders}\")",
        "    return run(f\"{value:{width}} orders\")",
        // multi-line concatenation in parentheses, and a raw string
        "    q = (\n        \"select *\"\n        f\" from {schema}.t\"\n        \" join orders\"\n    )\n    return run(q)",
        "    return run(r\"from orders\")",
    ] {
        assert_eq!(unused_orders("", body), ["threshold"], "{body}");
    }
    // The reproductions: through an entry point the mixed concatenation is also a
    // non-literal argument, so nothing at all is reported.
    for body in [
        "    return rel.query(\"v\", \"select sum(amount) from orders \" f\"where amount > {n}\")",
        "    from duckdb import sql as dsql\n    return dsql(\"select 1 from orders \" f\"where a > {n}\")",
    ] {
        assert!(unused_orders("", body).is_empty(), "{body}");
    }
    // Negative: none of these parts names the input.
    for body in [
        "    return run(\"select * \" f\"from reorders {n}\")",
        "    return run(f\"{value:>10}\" \" from customers\")",
        "    return run(b\"from \" b\"orders_v2\")",
    ] {
        assert_eq!(unused_orders("", body), ["orders", "threshold"], "{body}");
    }
}

#[test]
fn inspect_stack_is_dynamic_access_but_other_stacks_are_not() {
    for body in [
        "    return inspect.stack()[0].frame",
        "    return i.stack()",
        "    return stack()[0]",
        "    return helper(inspect.stack)",
    ] {
        let src = format!(
            "import inspect as i\nfrom inspect import stack\n{}",
            step("a", body, "\"a\": up")
        );
        assert!(unused_in(&src).is_empty(), "{body}");
    }
    for body in [
        "    return np.stack(parts)",
        "    return frame.stack()",
        "    return stack()",
    ] {
        assert_eq!(unused("a", body), ["a"], "{body}");
    }
}

#[test]
fn globals_cannot_reach_a_parameter_so_it_does_not_silence() {
    assert_eq!(unused("a", "    return globals()"), ["a"]);
}

#[test]
fn kwargs_is_never_reported() {
    assert!(unused("a, **kw", "    return helper(**kw)").is_empty());
    assert!(unused("**kw", "    return 1").is_empty());
}

#[test]
fn stub_and_gate_bodies_are_never_reported() {
    for body in [
        "    pass",
        "    ...",
        "    \"\"\"Docstring only.\"\"\"",
        "    \"\"\"Docstring.\"\"\"\n    pass",
        "    raise NotImplementedError",
        "    raise ValueError(\"check failed on purpose\")",
        "    \"\"\"Gate.\"\"\"\n    raise RuntimeError(\"stop\")",
    ] {
        assert!(unused("a", body).is_empty(), "{body}");
    }
}

#[test]
fn a_real_body_that_ignores_the_input_is_reported() {
    for body in [
        "    return None",
        "    return {}",
        "    print(\"hi\")",
        "    \"\"\"Docstring.\"\"\"\n    return 1",
        "    if flag():\n        raise ValueError\n    return 1",
    ] {
        assert_eq!(unused("a", body), ["a"], "{body}");
    }
}

#[test]
fn underscore_inputs_are_never_reported() {
    assert!(unused_in(&step("_a", "    return 1", "\"_a\": up")).is_empty());
    assert!(unused_in(&step("_a", "    del _a\n    return 1", "\"_a\": up")).is_empty());
}

#[test]
fn duckdb_relation_inputs_are_never_reported() {
    // Bound as a view named `a`: SQL in a helper reads it with no mention in the body at
    // all, which the string rule cannot see. That is why the annotation is exempt.
    for body in [
        "    return duckdb.sql(\"select * from a\")",
        "    return query_in_a_helper_module()",
    ] {
        assert!(
            unused("a: duckdb.DuckDBPyRelation", body).is_empty(),
            "{body}"
        );
    }
    // Other annotations, lazy or not, are judged by the Python name.
    assert_eq!(unused("a: pl.LazyFrame", "    return 1"), ["a"]);
    assert_eq!(unused("a: pl.DataFrame", "    return 1"), ["a"]);
}

#[test]
fn only_the_unused_ones_are_named_in_declaration_order() {
    let src = step("a, b, c", "    return b", "\"a\": up, \"b\": up, \"c\": up");
    assert_eq!(unused_in(&src), ["a", "c"]);
}

#[test]
fn an_input_missing_from_the_signature_is_an_error_not_a_warning() {
    // An `inputs=` key that is not a parameter is refused when the file is read (#549).
    let err = extract_nodes(&step("", "    return 1", "\"a\": up"), "t.py").unwrap_err();
    assert!(err.to_string().contains("`a` is not a parameter"), "{err}");
}

#[test]
fn collected_inputs_tasks_and_partition_parameters() {
    let collected = format!(
        "{HEAD}from barca import collect\n@asset(inputs={{\"parts\": collect(up)}})\n\
             def s(parts):\n    return 1\n"
    );
    assert_eq!(unused_in(&collected), ["parts"]);
    let a_task = format!("{HEAD}@task(inputs={{\"a\": up}})\ndef t(a):\n    return 1\n");
    assert_eq!(unused_in(&a_task), ["a"]);
    // A partition parameter is not an input: never reported, used or not.
    let partitioned = format!(
        "{HEAD}from barca import partitions\n\
             @asset(inputs={{\"a\": up}}, partitions={{\"k\": partitions([\"x\"])}})\n\
             def s(a, k):\n    return a\n"
    );
    assert!(unused_in(&partitioned).is_empty());
}

#[test]
fn a_task_that_only_fans_out_with_parallel_is_judged_like_any_body() {
    let src = format!(
        "{HEAD}from barca import parallel\n@task\ndef child(): return 1\n\
             @task(inputs={{\"a\": up}})\ndef fan(a):\n    return parallel(child)\n"
    );
    assert_eq!(unused_in(&src), ["a"]);
    let used = src.replace("return parallel(child)", "return parallel(child), a");
    assert!(unused_in(&used).is_empty());
}
