use super::*;
use ruff_python_ast::Stmt;
use ruff_python_parser::parse_module;

/// The definition text of the first function in `source`.
fn text(source: &str) -> String {
    definition_of(source, |d| d.text.clone())
}

fn definition_of<T>(source: &str, read: impl FnOnce(&Definition) -> T) -> T {
    let source = &format!("from barca import asset, sensor, task, sink, unsafe\n{source}");
    let parsed = parse_module(source).expect("test source parses");
    let func = parsed
        .syntax()
        .body
        .iter()
        .find_map(|stmt| match stmt {
            Stmt::FunctionDef(f) => Some(f),
            _ => None,
        })
        .expect("a function");
    read(
        &node_definition(
            func,
            source,
            &crate::decorator_args::BarcaNames::of(&parsed.syntax().body),
        )
        .expect("a node"),
    )
}

/// The canonical form of each followed expression.
fn followed(source: &str) -> Vec<String> {
    definition_of(source, |d| {
        d.followed
            .iter()
            .map(|e| canonical_expr(e, source))
            .collect()
    })
}

fn expr(source: &str) -> String {
    let parsed = ruff_python_parser::parse_expression(source).expect("expression parses");
    canonical_expr(&parsed.syntax().body, source)
}

const BODY: &str = "def sales(region: str) -> dict:\n    return {\"region\": region}\n";

#[test]
fn a_function_that_is_not_a_node_has_no_definition() {
    let source = "@functools.cache\ndef helper():\n    return 1\n";
    let parsed = parse_module(source).unwrap();
    let Stmt::FunctionDef(func) = &parsed.syntax().body[0] else {
        panic!("a function");
    };
    assert!(
        node_definition(
            func,
            source,
            &crate::decorator_args::BarcaNames::of(&parsed.syntax().body)
        )
        .is_none()
    );
}

/// The exact text, pinned: a change here changes every definition hash.
#[test]
fn the_text_is_the_counted_parts_then_the_function_from_def() {
    let source = "\
@functools.lru_cache(maxsize=None)
@asset(
    serializer='json',  # a comment
    inputs={\"b\": up_b, 'a': collect(up_a)},
    partitions={\"region\": partitions([\"us\", \"eu\"])},
    description=\"sales by region\",
    retries=3,
)
@sink(\"out.json\", serializer=\"json\")
def sales(region: str, a: list, b: int) -> dict:
    # the function is hashed as written, comments included
    return {'region': region}
";
    assert_eq!(
        text(source),
        "\
decorator functools.lru_cache(maxsize=None)
decorator sink(\"out.json\", serializer=\"json\")
argument inputs={\"a\": collect(up_a), \"b\": up_b}
argument partitions={\"region\": keys}
argument serializer=\"json\"
def sales(region: str, a: list, b: int) -> dict:
    # the function is hashed as written, comments included
    return {'region': region}"
            .to_string()
            + "\nconservative module\nfrom barca import asset, sensor, task, sink, unsafe\n"
            + source
    );
}

#[test]
fn a_bare_decorator_and_an_empty_call_are_the_same() {
    let bare = text(&format!("@asset\n{BODY}"));
    assert_eq!(bare, BODY.trim_end());
    assert_eq!(bare, text(&format!("@asset()\n{BODY}")));
    assert_eq!(bare, text(&format!("@asset(  )\n\n# note\n{BODY}")));
}

#[test]
fn formatting_of_the_decorator_does_not_change_the_text() {
    let one = text(&format!(
        "@asset(inputs={{\"x\": up}}, serializer=\"json\", partitions={{\"region\": partitions_from(up)}})\n{BODY}"
    ));
    let other = text(&format!(
        "@asset(\n    # which region\n    partitions = {{ 'region' : partitions_from( up ) , }},\n    serializer = ('json'),\n    inputs = {{\n        'x': up,  # upstream\n    }},\n)\n{BODY}"
    ));
    assert_eq!(one, other);
}

#[test]
fn arguments_that_do_not_count_do_not_change_the_text() {
    let plain = text(&format!("@asset()\n{BODY}"));
    for arguments in [
        "description=\"d\"",
        "tags={\"team\": \"a\"}",
        "retries=5",
        "retry_backoff=2.5",
        "timeout_seconds=10",
        "weight=4",
        "deterministic=False",
        "freshness=Manual",
        "freshness=Schedule(\"0 * * * *\")",
        "name=\"other\"",
        "env=[\"A\", \"B\"]",
        "description=DESCRIPTION, tags=TAGS, retries=RETRIES",
    ] {
        assert_eq!(
            plain,
            text(&format!("@asset({arguments})\n{BODY}")),
            "{arguments}"
        );
    }
    assert_eq!(plain, text(&format!("@asset()\n@unsafe\n{BODY}")));
}

#[test]
fn each_counted_part_changes_the_text() {
    let base = text(&format!(
        "@asset(inputs={{\"x\": up}}, serializer=\"json\", partitions={{\"region\": partitions([\"us\"])}})\n@sink(\"a.json\")\n{BODY}"
    ));
    for (what, changed) in [
        (
            "inputs: another upstream",
            "@asset(inputs={\"x\": other}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])})\n@sink(\"a.json\")\n",
        ),
        (
            "inputs: another parameter",
            "@asset(inputs={\"y\": up}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])})\n@sink(\"a.json\")\n",
        ),
        (
            "inputs: collect",
            "@asset(inputs={\"x\": collect(up)}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])})\n@sink(\"a.json\")\n",
        ),
        (
            "serializer",
            "@asset(inputs={\"x\": up}, serializer=\"pickle\", partitions={\"region\": partitions([\"us\"])})\n@sink(\"a.json\")\n",
        ),
        (
            "partitions: the dimension name",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"area\": partitions([\"us\"])})\n@sink(\"a.json\")\n",
        ),
        (
            "partitions: a second dimension",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"region\": partitions([\"us\"]), \"tier\": partitions([1])})\n@sink(\"a.json\")\n",
        ),
        (
            "partitions: partitions_from instead of partitions",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"region\": partitions_from(up)})\n@sink(\"a.json\")\n",
        ),
        (
            "sink: the path",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])})\n@sink(\"b.json\")\n",
        ),
        (
            "sink: its serializer",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])})\n@sink(\"a.json\", serializer=\"pickle\")\n",
        ),
        (
            "sink: removed",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])})\n",
        ),
        (
            "another decorator",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])})\n@sink(\"a.json\")\n@functools.cache\n",
        ),
        (
            "an argument barca does not know",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])}, mode=\"fast\")\n@sink(\"a.json\")\n",
        ),
        (
            "a **mapping",
            "@asset(inputs={\"x\": up}, serializer=\"json\", partitions={\"region\": partitions([\"us\"])}, **OPTIONS)\n@sink(\"a.json\")\n",
        ),
    ] {
        assert_ne!(base, text(&format!("{changed}{BODY}")), "{what}");
    }
}

#[test]
fn the_partitions_from_source_counts() {
    let from = |source: &str| {
        text(&format!(
            "@asset(partitions={{\"region\": partitions_from({source})}})\n{BODY}"
        ))
    };
    assert_ne!(from("sales"), from("orders"));
    assert_eq!(from("sales"), from(" sales "));
}

/// Issue #283: the keys of a dimension are not part of the definition, in any form.
#[test]
fn the_partition_keys_do_not_change_the_text() {
    let keys = |keys: &str| {
        text(&format!(
            "@asset(partitions={{\"region\": partitions({keys})}})\n{BODY}"
        ))
    };
    let base = keys("[\"us\", \"eu\"]");
    for other in [
        "[\"us\", \"eu\", \"apac\"]",
        "[\"us\"]",
        "[\"eu\", \"us\"]",
        "[]",
        "REGIONS",
        "REGIONS + [\"apac\"]",
        "regions()",
        "[r for r in (\"us\", \"eu\", \"apac\")]",
        "[1, 2, 3]",
    ] {
        assert_eq!(base, keys(other), "{other}");
    }
}

#[test]
fn foreign_decorators_conservatively_count_the_entire_module() {
    let a = text(&format!("@asset()\n@first\n@second(1)\n{BODY}"));
    let b = text(&format!("@first\n@asset()\n@second(1)\n{BODY}"));
    let c = text(&format!("@first\n@second(1)\n@asset()\n{BODY}"));
    assert_ne!(a, b);
    assert_ne!(a, c);
    assert!(a.contains("conservative module"));
    let swapped = text(&format!("@asset()\n@second(1)\n@first\n{BODY}"));
    assert_ne!(a, swapped);
}

#[test]
fn sensors_and_tasks_follow_the_same_rules() {
    for kind in ["sensor", "task"] {
        let plain = text(&format!("@{kind}()\n{BODY}"));
        assert_eq!(plain, BODY.trim_end());
        assert_eq!(
            plain,
            text(&format!(
                "@{kind}(freshness=Schedule(\"*/5 * * * *\"), description=\"d\", retries=2)\n{BODY}"
            ))
        );
        assert_ne!(plain, text(&format!("@{kind}()\n@traced\n{BODY}")));
    }
    assert_ne!(
        text(&format!("@task(inputs={{\"x\": a}})\n{BODY}")),
        text(&format!("@task(inputs={{\"x\": b}})\n{BODY}"))
    );
}

#[test]
fn the_function_starts_at_def_or_async() {
    assert_eq!(
        text("@asset()\n# a comment between\n\ndef f():\n    return 1\n"),
        "def f():\n    return 1"
    );
    assert_eq!(
        text("@asset()\nasync def f():\n    return 1\n"),
        "async def f():\n    return 1"
    );
    assert_eq!(
        text("@asset()\nasync  def  f():\n    return 1\n"),
        "async  def  f():\n    return 1"
    );
    // A name that ends in `def` or `async` is not the keyword.
    assert_eq!(
        text("@asset()\ndef undef():\n    return 1\n"),
        "def undef():\n    return 1"
    );
}

#[test]
fn names_in_counted_parts_are_followed_and_node_references_are_not() {
    let source = "\
@retry(times=ATTEMPTS)
@asset(
    inputs={\"a\": up, \"b\": collect(mod.up), \"c\": asset_ref(\"p.py:up\"), KEY: up},
    serializer=FMT,
    partitions={\"region\": partitions(REGIONS), DIM: partitions_from(keys)},
    description=DESCRIPTION,
    tags=TAGS,
    retries=RETRIES,
    freshness=Schedule(CRON),
    codec=make_codec(LEVEL),
)
@sink(\"out.json\", serializer=SINK_FMT)
def f(a, b, c):
    return 1
";
    let mut got = followed(source);
    got.sort();
    assert_eq!(
        got,
        [
            "\"out.json\"",
            "\"p.py:up\"",
            "DIM",
            "FMT",
            "KEY",
            "SINK_FMT",
            "make_codec(LEVEL)",
            "retry(times=ATTEMPTS)",
        ]
    );
}

#[test]
fn canonical_expressions() {
    for (a, b) in [
        ("'a'", "\"a\""),
        ("'a' 'b'", "\"ab\""),
        ("r'a'", "'a'"),
        ("[1,2,]", "[ 1 , 2 ]"),
        ("(x)", "x"),
        ("0x10", "16"),
        ("{'a':1}", "{ \"a\" : 1, }"),
        ("a+b*c", "a + (b * c)"),
        ("not a", "(not a)"),
        ("a.b . c", "a.b.c"),
        ("x[1:2]", "x[ 1 : 2 ]"),
        (
            "[i for i in range(3) if i]",
            "[ i  for  i  in  range( 3 )  if  i ]",
        ),
    ] {
        assert_eq!(expr(a), expr(b), "{a} / {b}");
    }
    for (a, b) in [
        ("'a'", "'b'"),
        ("'a'", "b'a'"),
        ("1", "1.0"),
        ("1", "'1'"),
        ("[1, 2]", "[2, 1]"),
        ("(1, 2)", "[1, 2]"),
        ("(1,)", "1"),
        ("f(1, 2)", "f(2, 1)"),
        ("f(b=1, a=2)", "f(a=2, b=1)"),
        ("f(a=1, **extras)", "f(**extras, a=1)"),
        ("f(a=1)", "f(1)"),
        ("a + b", "a - b"),
        ("(a + b) * c", "a + b * c"),
        ("a < b", "a <= b"),
        ("a and b", "a or b"),
        ("x[1]", "x(1)"),
        ("[*a]", "[a]"),
        ("{1}", "[1]"),
        ("True", "False"),
        ("None", "..."),
        ("a if b else c", "c if b else a"),
        ("{'a': 1, 'b': 2}", "{'b': 2, 'a': 1}"),
    ] {
        assert_ne!(expr(a), expr(b), "{a} / {b}");
    }
    // Written out, once, so the form itself is pinned.
    assert_eq!(
        expr("f(x, *rest, k = [1, 'two', 3.0, None, True], **{'a': -b.c[0]})"),
        "f(x, *rest, k=[1, \"two\", 3.0, None, True], **{\"a\": (- b.c[0])})"
    );
}

#[test]
fn node_hash_rules_match_exactly_the_accepted_signature_pairs() {
    use std::collections::BTreeSet;
    let accepted: BTreeSet<_> = crate::decorator_args::arguments()
        .filter(|argument| matches!(argument.call, "asset" | "sensor" | "task"))
        .map(|argument| (argument.call, argument.name))
        .collect();
    let mapped: Vec<_> = node_argument_rules().collect();
    let pairs: BTreeSet<_> = mapped
        .iter()
        .map(|(argument, _)| (argument.call, argument.name))
        .collect();
    assert_eq!(pairs, accepted);
    assert_eq!(mapped.len(), pairs.len(), "duplicate argument rules");
    for (argument, rule) in mapped {
        assert_eq!(argument.name, rule.part);
        assert_eq!(argument.passing, crate::decorator_args::Passing::Keyword);
    }
    // A rule for a removed keyword must not remain silently in the hash/manual table.
    let accepted_names: BTreeSet<_> = accepted.iter().map(|(_, name)| *name).collect();
    let keyword_rules: Vec<_> = RULES
        .iter()
        .filter(|rule| ![SINK, OTHER_DECORATOR, UNKNOWN_ARGUMENT, UNSAFE].contains(&rule.part))
        .map(|rule| rule.part)
        .collect();
    let names: BTreeSet<_> = keyword_rules.iter().copied().collect();
    assert_eq!(names, accepted_names);
    assert_eq!(keyword_rules.len(), names.len(), "duplicate keyword rules");
}

/// `barca docs hashing` lists exactly [`RULES`]: the same parts, in the same order, with the
/// same answer and the same reason.
#[test]
fn the_manual_lists_exactly_these_rules() {
    let manual = include_str!("../../../barca-cli/docs/hashing.md");
    let section = manual
        .split("## Which decorator arguments count")
        .nth(1)
        .expect("hashing.md has the section 'Which decorator arguments count'");
    let section = section.split("\n#").next().unwrap();
    let rows: Vec<Vec<String>> = section
        .lines()
        .filter(|line| line.starts_with('|'))
        .skip(2) // header and separator
        .map(|line| {
            line.trim_matches('|')
                .split('|')
                .map(|cell| cell.trim().to_string())
                .collect()
        })
        .collect();
    let expected: Vec<Vec<String>> = RULES
        .iter()
        .map(|rule| {
            let part = if rule.part.starts_with('@') || rule.part.starts_with("any ") {
                rule.part.to_string()
            } else {
                format!("{}=", rule.part)
            };
            let part = if rule.part.starts_with("any ") {
                part
            } else {
                format!("`{part}`")
            };
            let counts = match rule.counts {
                Counts::Yes => "yes",
                Counts::No => "no",
                Counts::PartitionShape => "the shape, not the keys",
            };
            vec![part, counts.to_string(), rule.reason.to_string()]
        })
        .collect();
    assert_eq!(rows, expected);
}
#[test]
fn mutated_partition_helpers_keep_their_arguments_in_definition_hash() {
    let definition = |keys: &str| {
        let source = format!(
            "import barca as b\nimport barca as c\nb.partitions = foreign\n@c.asset(partitions={{\"key\": c.partitions({keys})}})\ndef f(): return 1\n"
        );
        let parsed = parse_module(&source).unwrap();
        let func = parsed
            .syntax()
            .body
            .iter()
            .find_map(|s| match s {
                Stmt::FunctionDef(f) => Some(f),
                _ => None,
            })
            .unwrap();
        node_definition(
            func,
            &source,
            &crate::decorator_args::BarcaNames::of(&parsed.syntax().body),
        )
        .unwrap()
        .text
    };
    assert_ne!(definition("[1]"), definition("[2]"));
}

#[test]
fn aliased_nodes_share_metadata_and_partition_hash_rules() {
    let definition = |imports: &str, decorator: &str| {
        let source = format!("{imports}\n{decorator}\ndef f(key): return key\n");
        let parsed = parse_module(&source).unwrap();
        let func = parsed
            .syntax()
            .body
            .iter()
            .find_map(|s| match s {
                Stmt::FunctionDef(f) => Some(f),
                _ => None,
            })
            .unwrap();
        node_definition(
            func,
            &source,
            &crate::decorator_args::BarcaNames::of(&parsed.syntax().body),
        )
        .unwrap()
        .text
    };
    let bare = definition(
        "from barca import asset, partitions",
        "@asset(partitions={\"key\": partitions([\"a\"])}, retries=1)",
    );
    assert_eq!(
        bare,
        definition(
            "import barca as b",
            "@b.asset(partitions={\"key\": b.partitions([\"b\"])}, retries=8)"
        )
    );
    assert_eq!(
        bare,
        definition(
            "from barca import asset as a, partitions as p",
            "@a(partitions={\"key\": p([\"c\"])}, retries=3)"
        )
    );
    let foreign = |keys: &str| {
        definition(
            "from barca import asset\nfrom other import partitions",
            &format!("@asset(partitions={{\"key\": partitions({keys})}})"),
        )
    };
    assert_ne!(foreign("[1]"), foreign("[2]"));
}
