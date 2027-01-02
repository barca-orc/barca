//! Python source parsing — extracts decorated nodes using ruff's AST.
//!
//! Pure function: `(source, file_path) → Result<Vec<ExtractedNode>, ParseError>`.
//! No I/O, no side effects.

use ruff_python_ast::{self as ast, Expr, Keyword, Stmt};
use ruff_python_parser::parse_module;
use ruff_text_size::Ranged;
use smallvec::SmallVec;
use std::collections::HashMap;

use crate::arg_values::{
    Rejected, extract_string_literal, keyword, not_run, serializer_kind, snippet, unreadable,
};
use crate::decorators::{
    extract_cutoff, is_unsafe_decorator, match_node_decorator, try_extract_sink,
};
use crate::extracted::{DeclaredInput, ExtractedNode, ParallelCall};
use crate::file_names::{FileNames, dotted_expr};
use crate::syntax_problem::SyntaxProblem;
use barca_model::model::{
    CronExpr, Freshness, NodeKind, NodeRef, PartitionSpec, PartitionValue, ValueType,
};

/// Error from parsing a Python source file.
#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("syntax error in {file}: {message}")]
    SyntaxError { file: String, message: String },

    #[error("{file}: {function}: invalid Schedule cron {cron:?} — {reason}")]
    InvalidCron {
        file: String,
        function: String,
        cron: String,
        reason: String,
    },

    #[error(
        "{file}: {function}: invalid Schedule max_failures — write a positive integer literal, \
         e.g. Schedule(\"0 * * * *\", max_failures=3)"
    )]
    InvalidMaxFailures { file: String, function: String },

    #[error(
        "{file}: {function}: invalid Schedule timeout_seconds — write a whole number of seconds \
         (0 for no limit), e.g. Schedule(\"0 * * * *\", timeout_seconds=3600)"
    )]
    InvalidScheduleTimeout { file: String, function: String },

    #[error(
        "{file}: {function}: invalid env= — {reason}. Declare environment variables as a literal \
         list of strings, e.g. env=[\"SOURCE_CSV\", \"API_TOKEN\"]"
    )]
    InvalidEnv {
        file: String,
        function: String,
        reason: String,
    },

    /// A barca decorator or helper is called with an argument it does not define (#284).
    /// The first line says what is wrong, the second what to do.
    #[error("{file}:{function} (line {line}): {message}\n{fix}")]
    InvalidArguments {
        file: String,
        function: String,
        line: usize,
        message: String,
        fix: String,
    },
}

/// A syntax error as a person reads it: `line 12, column 18: Expected ':', found newline`.
/// The parser reports a byte range, which says nothing to someone looking at an editor.
fn syntax_message(source: &str, error: &ruff_python_parser::ParseError) -> String {
    SyntaxProblem::of(source, error).to_string()
}

/// Parse a Python source file and extract all barca-decorated nodes.
///
/// Pure function — no I/O, no side effects. Returns `Err` for unparseable Python.
/// Returns `Ok(vec![])` for valid Python with no barca decorators.
pub fn extract_nodes(source: &str, file_path: &str) -> Result<Vec<ExtractedNode>, ParseError> {
    let parsed = parse_module(source).map_err(|e| ParseError::SyntaxError {
        file: file_path.to_string(),
        message: syntax_message(source, &e),
    })?;

    let module = parsed.into_syntax();
    let mut nodes = Vec::new();
    let names = FileNames::collect(&module.body);

    for stmt in &module.body {
        if let Stmt::FunctionDef(func) = stmt
            && let Some(extracted) = try_extract_function(func, file_path, source, &names)?
        {
            // Cone hash computed later in build_dag with cached module definitions.
            nodes.push(extracted);
        }
    }
    attach_sinks(&module.body, &names, &mut nodes, source, file_path)?;
    fill_lines(&mut nodes, source);

    Ok(nodes)
}

/// What a module must be for barca to read the names its star import binds; the manual
/// (`assets.md`) has the same list.
const STAR_READABLE: &str = "either never mentions `__all__` or sets it once to a literal list, and \
     that uses none of: a star import of its own (other than `from barca import *`), \
     `globals`, `locals`, `vars`, `exec`, `eval`, `setattr`, `delattr`, `__dict__`, \
     `__builtins__`, `sys.modules`, `builtins` or `sys` bound to another name or reached \
     through one (`import builtins as b; b.eval`, `s = sys`, `os.sys.modules`, \
     `getattr(builtins, \"exec\")`), a dynamic import of `builtins`, `sys` or `__name__`, the \
     string `\"__all__\"`";

/// The import that binds `name` to barca's `export` again, as a remediation writes it: the
/// name the file uses, which is not the export after `from barca import collect as c`
/// (#1363).
fn import_again(export: &str, name: &str) -> String {
    if name == export {
        format!("from barca import {export}")
    } else {
        format!("from barca import {export} as {name}")
    }
}

/// The error for a barca name a star import may have bound again
/// ([`crate::decorator_args::BarcaNames::shadowed_by_star`]): the line of the use, the star
/// import's line and what in the star-imported module leaves the name in doubt, with the fix.
/// `function` is what the first line names after the file: the function, or a group's name.
fn star_doubt(
    file_path: &str,
    function: &str,
    source: &str,
    offset: usize,
    shadowed: &crate::decorator_args::Shadowed,
) -> ParseError {
    use crate::decorator_args::{MayBind, StarDoubt};
    let line_of = |offset: usize| source[..offset.min(source.len())].matches('\n').count() + 1;
    let star = shadowed.star;
    let written = source[star.min(source.len())..]
        .lines()
        .next()
        .unwrap_or("")
        .trim();
    let (export, name) = (shadowed.export, &shadowed.name);
    let star_line = line_of(star);
    let decorator = matches!(export, "asset" | "sensor" | "task");
    let what_is = if decorator {
        format!("this decorator is barca's @{export}")
    } else if name == "barca" {
        format!("`barca.{export}` here is barca's")
    } else if name == export {
        format!("`{name}` here is barca's")
    } else {
        format!("`{name}` here is barca's `{export}`")
    };
    let with_that = if decorator {
        "decorate with that"
    } else {
        "use that"
    };
    let again = if name == "barca" {
        format!(
            "Import barca again below the star import (`import barca`), or under another \
             name (`import barca as bc`) and {with_that}."
        )
    } else {
        format!(
            "Import the name from barca again below the star import (`{}`), or under \
             another name (`from barca import {export} as barca_{export}`) and {with_that}.",
            import_again(export, name)
        )
    };
    let (message, fix) = match &shadowed.doubt {
        StarDoubt::Unreadable => (
            format!(
                "cannot tell whether {what_is}: `{written}` \
                 (line {star_line}) comes after the import from barca and may bind the \
                 name again, and barca cannot read what it binds"
            ),
            format!(
                "barca reads a star import without running it only from a module of the \
                 project (not an installed or missing one) that {STAR_READABLE}. \
                 Move the star import above the import from barca, or import the names \
                 you use from it by name. See `barca docs assets`."
            ),
        ),
        StarDoubt::Refused { file, what, line } => (
            format!(
                "cannot tell whether {what_is}: `{written}` \
                 (line {star_line}) comes after the import from barca and may bind the \
                 name again, and barca cannot read what it binds: {file} (line {line}) \
                 uses {what}"
            ),
            format!(
                "barca reads a star import without running it only from a module that \
                 {STAR_READABLE}. \
                 Move the star import above the import from barca, or import the names \
                 you use from it by name. See `barca docs assets`."
            ),
        ),
        StarDoubt::SyntaxError { file, problem } => (
            format!(
                "cannot tell whether {what_is}: `{written}` \
                 (line {star_line}) comes after the import from barca and may bind the \
                 name again, and barca cannot read what it binds: {file} has a syntax \
                 error ({problem})"
            ),
            format!(
                "Fix the syntax error in {file}, or move the star import above the import \
                 from barca. See `barca docs assets`."
            ),
        ),
        StarDoubt::MayBind { file, at } => (
            format!(
                "cannot tell whether {what_is}: `{written}` \
                 (line {star_line}) comes after the import from barca, and {}",
                match at {
                    MayBind::Line(line) => format!(
                        "{file} (line {line}) may bind `{name}` or not, depending on \
                         what runs"
                    ),
                    MayBind::Submodule(path) => format!(
                        "`{name}` is also a submodule of that package ({path}), which \
                         Python binds in its place once the submodule is imported"
                    ),
                }
            ),
            format!(
                "barca takes a name from a star import as the module's own only when \
                 the module binds it at its top level, outside any block (`def`, \
                 `class`, an assignment or an import). {again} See `barca docs assets`."
            ),
        ),
        StarDoubt::OnlyFrom(stars) => {
            let (does_not_import, import) = if name == "barca" {
                (
                    "does not import barca".to_string(),
                    "import barca".to_string(),
                )
            } else {
                (
                    format!("does not import `{name}`"),
                    format!("from barca import {export}"),
                )
            };
            // Why one star import leaves the name in doubt, and what to do about its module.
            let why = |doubt: &StarDoubt| match doubt {
                StarDoubt::SyntaxError { file, problem } => (
                    format!("{file} has a syntax error ({problem})"),
                    Some(format!("Fix the syntax error in {file}, or import")),
                ),
                StarDoubt::Refused { file, what, line } => (
                    format!("{file} (line {line}) uses {what}"),
                    Some(format!(
                        "barca reads a star import without running it only from a module \
                         that {STAR_READABLE}. Import"
                    )),
                ),
                StarDoubt::MayNotRun { file } => (
                    format!(
                        "it is inside a block that may not run ({file} binds the name to \
                         barca's)"
                    ),
                    Some(
                        "barca does not decide whether an `if` or a `try` runs. Move the star \
                         import out of the block, or import"
                            .to_string(),
                    ),
                ),
                _ => (
                    "it is not a module of this project (an installed or a missing one)"
                        .to_string(),
                    None,
                ),
            };
            let written_at = |star: usize| {
                let text = source[star.min(source.len())..]
                    .lines()
                    .next()
                    .unwrap_or("")
                    .trim();
                format!("`{text}` (line {})", line_of(star))
            };
            let outside = "barca reads a star import without running it only from a module of \
                           the project. Import";
            let (cannot_read, fix_module, below) = match stars.as_slice() {
                [(star, doubt)] => {
                    let (reason, fix) = why(doubt);
                    let cannot = match doubt {
                        StarDoubt::MayNotRun { .. } => {
                            format!("only {} can bind it, and {reason}", written_at(*star))
                        }
                        _ => format!(
                            "only {} can bind it, and barca cannot read what it binds: {reason}",
                            written_at(*star)
                        ),
                    };
                    (
                        cannot,
                        fix.unwrap_or_else(|| outside.to_string()),
                        "the star import",
                    )
                }
                several => {
                    let each: Vec<String> = several
                        .iter()
                        .map(|(star, doubt)| format!("{}: {}", written_at(*star), why(doubt).0))
                        .collect();
                    // The first module of the project among them is the one to fix; with
                    // none, the rule.
                    let fix = several.iter().find_map(|(_, doubt)| why(doubt).1);
                    (
                        format!(
                            "only its star imports can bind it, and barca cannot tell what \
                             they bind: {}",
                            each.join("; ")
                        ),
                        fix.unwrap_or_else(|| outside.to_string()),
                        "the star imports",
                    )
                }
            };
            (
                format!(
                    "cannot tell whether {what_is}: this file {does_not_import}, {cannot_read}"
                ),
                format!(
                    "{fix_module} the name from barca in this file, below {below} \
                     (`{import}`), or by name from the module that defines it when it is not \
                     barca's. See `barca docs assets`."
                ),
            )
        }
        StarDoubt::MayNotRun { file } => (
            format!(
                "cannot tell whether {what_is}: `{written}` \
                 (line {star_line}) comes after the import from barca inside a block \
                 that may not run, and {file} binds `{name}`"
            ),
            format!(
                "barca does not decide whether an `if` or a `try` runs. {again} See \
                 `barca docs assets`."
            ),
        ),
    };
    ParseError::InvalidArguments {
        file: file_path.to_string(),
        function: function.to_string(),
        line: line_of(offset),
        message,
        fix,
    }
}

/// Each node's 1-based line, from one pass over the file: a project can put thousands of nodes
/// in one file, so a scan per node would be quadratic.
fn fill_lines(nodes: &mut [ExtractedNode], source: &str) {
    let newlines: Vec<usize> = source.match_indices('\n').map(|(at, _)| at).collect();
    for node in nodes {
        node.line = newlines.partition_point(|&at| at < node.byte_offset) + 1;
    }
}

/// Parse organizational metadata and nodes together, without importing the module.
pub(crate) fn extract_pipeline(
    source: &str,
    file: &str,
    star_exports: impl Fn(&ast::StmtImportFrom) -> Option<crate::decorator_args::StarExports>,
) -> Result<(Vec<ExtractedNode>, Vec<crate::groups::Declaration>), barca_model::BarcaError> {
    let parsed = parse_module(source).map_err(|e| {
        barca_model::BarcaError::Parse(
            ParseError::SyntaxError {
                file: file.to_string(),
                message: syntax_message(source, &e),
            }
            .to_string(),
        )
    })?;
    let body = &parsed.syntax().body;
    let names = FileNames::with_barca(
        body,
        crate::decorator_args::BarcaNames::with_star_exports(body, star_exports),
    );
    let mut nodes = Vec::new();
    for stmt in body {
        if let Stmt::FunctionDef(func) = stmt
            && let Some(node) = try_extract_function(func, file, source, &names)
                .map_err(|e| barca_model::BarcaError::Parse(e.to_string()))?
        {
            nodes.push(node);
        }
    }
    attach_sinks(body, &names, &mut nodes, source, file)
        .map_err(|e| barca_model::BarcaError::Parse(e.to_string()))?;
    fill_lines(&mut nodes, source);
    // A `group(...)` whose name is in doubt is not left undeclared in silence either. The
    // statements are the ones `groups` reads.
    for stmt in body {
        let (target, value) = match stmt {
            Stmt::Assign(a) if a.targets.len() == 1 => (Some(&a.targets[0]), a.value.as_ref()),
            Stmt::AnnAssign(a) => match a.value.as_deref() {
                Some(value) => (Some(a.target.as_ref()), value),
                None => continue,
            },
            Stmt::Expr(e) => (None, e.value.as_ref()),
            _ => continue,
        };
        if let Expr::Call(call) = value
            && let Some(shadowed) = names.barca.shadowed_by_star(&call.func)
            && shadowed.export == "group"
        {
            let name = match target {
                Some(Expr::Name(name)) => name.id.as_str(),
                _ => "group(...)",
            };
            let offset = call.func.range().start().to_usize();
            return Err(barca_model::BarcaError::Parse(
                star_doubt(file, name, source, offset, &shadowed).to_string(),
            ));
        }
    }
    Ok((
        nodes,
        crate::groups::extract_body_with_names(body, file, &names)?,
    ))
}

fn attach_sinks(
    body: &[Stmt],
    names: &FileNames,
    nodes: &mut [ExtractedNode],
    source: &str,
    file: &str,
) -> Result<(), ParseError> {
    for stmt in body {
        let Stmt::Expr(statement) = stmt else {
            continue;
        };
        let Expr::Call(call) = statement.value.as_ref() else {
            continue;
        };
        if let Some(shadowed) = names.barca.shadowed_by_star(&call.func)
            && shadowed.export == "sink"
        {
            return Err(star_doubt(
                file,
                "sink",
                source,
                call.func.range().start().to_usize(),
                &shadowed,
            ));
        }
        if names.barca.recognized(&call.func) != Some("sink") {
            continue;
        }
        let fail = |message: &str| ParseError::InvalidArguments {
            file: file.into(),
            function: "sink".into(),
            line: source[..call.range().start().to_usize()]
                .matches('\n')
                .count()
                + 1,
            message: message.into(),
            fix: "Use sink(\"out.json\", asset=report) after defining the asset in this file."
                .into(),
        };
        let signature = crate::decorator_args::Signature::named("sink").unwrap();
        if let Some(problem) = crate::decorator_args::check_call(call, signature) {
            return Err(ParseError::InvalidArguments {
                file: file.into(),
                function: "sink".into(),
                line: source[..problem.offset].matches('\n').count() + 1,
                message: problem.message,
                fix: problem.fix,
            });
        }
        let mut input = None;
        let mut seen = std::collections::HashSet::new();
        for kw in &call.arguments.keywords {
            if !seen.insert(kw.arg.as_deref()) {
                return Err(fail("duplicate sink argument"));
            }
            if kw.arg.as_deref() == Some("asset")
                && let Expr::Name(name) = &kw.value
            {
                input = Some(name.id.as_str());
            }
        }
        let name = input.ok_or_else(|| fail("sink requires asset=NAME"))?;
        let node = nodes
            .iter_mut()
            .find(|n| n.kind == NodeKind::Asset && n.function_name == name)
            .ok_or_else(|| fail("a sink must read an asset defined in this file"))?;
        let mut sink = try_extract_sink(&statement.value, &names.barca)
            .ok_or_else(|| fail("a sink requires a literal path"))?;
        let dims = body
            .iter()
            .take_while(|s| s.range().start() < statement.range().start())
            .find_map(|s| {
                let Stmt::FunctionDef(f) = s else { return None };
                if f.name.as_str() != name {
                    return None;
                }
                f.decorator_list.iter().find_map(|d| {
                    match_node_decorator(&d.expression, &names.barca)
                        .map(|(_, kw)| crate::sink_args::dimension_order(&kw))
                })
            })
            .ok_or_else(|| fail("define the asset before declaring its sink"))?;
        if let Some(problem) = crate::sink_args::check_call(call, &dims, source) {
            return Err(ParseError::InvalidArguments {
                file: file.into(),
                function: name.into(),
                line: source[..problem.offset].matches('\n').count() + 1,
                message: problem.message,
                fix: problem.fix,
            });
        }
        if sink.is_dataset() {
            sink.dims = dims
        }
        if node.sinks.iter().any(|s| s.path == sink.path) {
            return Err(fail("duplicate sink path"));
        }
        node.sinks.push(sink);
    }
    Ok(())
}

fn try_extract_function(
    func: &ast::StmtFunctionDef,
    file_path: &str,
    source: &str,
    names: &FileNames,
) -> Result<Option<ExtractedNode>, ParseError> {
    let mut kind = None;
    let mut keywords: Vec<&Keyword> = Vec::new();
    let mut is_unsafe = false;

    for decorator in &func.decorator_list {
        // Check for @unsafe
        if is_unsafe_decorator(&decorator.expression, &names.barca) {
            is_unsafe = true;
            continue;
        }

        // Check for @asset/@sensor/@task
        if let Some((k, kws)) = match_node_decorator(&decorator.expression, &names.barca) {
            kind = Some(k);
            keywords = kws;
        }
    }

    // A name imported from barca that a later star import may have bound again, when barca
    // cannot tell whether it did. The function is not left out in silence (#1345), and
    // neither is a helper read as somebody else's function: `partitions(...)` in the
    // decorator's arguments, a stacked `@sink`, `parallel()` in the body.
    let doubt = |offset: usize, shadowed: crate::decorator_args::Shadowed| {
        star_doubt(file_path, func.name.as_str(), source, offset, &shadowed)
    };
    let Some(kind) = kind else {
        if let Some(problem) =
            crate::sink_args::check(&func.decorator_list, &names.barca, &[], source)
        {
            return Err(ParseError::InvalidArguments {
                file: file_path.to_string(),
                function: func.name.to_string(),
                line: source[..problem.offset].matches('\n').count() + 1,
                message: problem.message,
                fix: problem.fix,
            });
        }
        if let Some((decorator, shadowed)) = func.decorator_list.iter().find_map(|d| {
            let shadowed = names.barca.node_decorator_shadowed_by_star(&d.expression)?;
            Some((d, shadowed))
        }) {
            return Err(doubt(decorator.range().start().to_usize(), shadowed));
        }
        return Ok(None);
    };
    if let Some((offset, shadowed)) = func
        .decorator_list
        .iter()
        .find_map(|d| names.barca.first_shadowed_in(&d.expression))
        .or_else(|| {
            names
                .barca
                .in_function(func)
                .first_shadowed_call(&func.body, &["parallel", "parallel_map"])
        })
    {
        return Err(doubt(offset, shadowed));
    }

    // Before anything is read from the arguments: an argument barca does not define is an
    // error, not something to ignore (`decorator_args`).
    if let Some(problem) =
        crate::decorator_args::check_decorators(&func.decorator_list, &names.barca)
    {
        return Err(ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..problem.offset].matches('\n').count() + 1,
            message: problem.message,
            fix: problem.fix,
        });
    }
    // A value barca cannot read from the source is an error naming the argument, never read as
    // "not written" (#665). Read before the parameter check, which would otherwise report the
    // parameters an unreadable `inputs=` or `partitions=` leaves unfilled.
    let rejected = |(offset, message, fix): Rejected| ParseError::InvalidArguments {
        file: file_path.to_string(),
        function: func.name.to_string(),
        line: source[..offset.min(source.len())].matches('\n').count() + 1,
        message,
        fix,
    };
    let inputs = extract_inputs(&keywords, source, names).map_err(rejected)?;
    let partitions = extract_partitions(&keywords, source, names).map_err(rejected)?;
    // What the worker passes the function must be what it takes (#549).
    if let Some(problem) = crate::input_params::check(func, kind, &keywords, &names.barca) {
        return Err(ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..problem.offset].matches('\n').count() + 1,
            message: problem.message,
            fix: problem.fix,
        });
    }

    let (freshness, max_failures, schedule_timeout) = extract_freshness(
        &keywords,
        file_path,
        func.name.as_str(),
        source,
        &names.barca,
    )?
    .unwrap_or((Freshness::default_for(kind), None, None));
    // A dataset sink's directory levels are the asset's dimensions, in the order written.
    let dims: Vec<String> = crate::sink_args::dimension_order(&keywords)
        .into_iter()
        .filter(|d| partitions.contains_key(d))
        .collect();
    if let Some(problem) =
        crate::sink_args::check(&func.decorator_list, &names.barca, &dims, source)
    {
        return Err(ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..problem.offset].matches('\n').count() + 1,
            message: problem.message,
            fix: problem.fix,
        });
    }
    let explicit_name = optional_string(&keywords, "name", source).map_err(rejected)?;
    let description = optional_string(&keywords, "description", source).map_err(rejected)?;
    let timeout_seconds = whole_number(&keywords, "timeout_seconds", source)
        .map_err(rejected)?
        .unwrap_or(300);
    // `retries` is the total number of attempts (1 = no retry). Clamp 0 → 1.
    let retries = whole_number(&keywords, "retries", source)
        .map_err(rejected)?
        .unwrap_or(1)
        .max(1);
    let retry_backoff_seconds = seconds(&keywords, "retry_backoff", source)
        .map_err(rejected)?
        .unwrap_or(0.0);
    let tags = extract_tags(&keywords, source).map_err(rejected)?;
    let weight = extract_weight(&keywords, source).map_err(|(offset, message)| {
        ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..offset].matches('\n').count() + 1,
            message,
            fix: "write weight= as a whole number of at least 1, e.g. @asset(weight=2) \
                  (see `barca docs assets`)"
                .to_string(),
        }
    })?;
    let deterministic = extract_deterministic(&keywords, source).map_err(|(offset, message)| {
        ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..offset].matches('\n').count() + 1,
            message,
            fix: "write deterministic=False (or True, the default), e.g. \
                  @asset(deterministic=False) (see `barca docs cache`)"
                .to_string(),
        }
    })?;
    let cutoff = extract_cutoff(&keywords, source).map_err(|(offset, message)| {
        ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..offset].matches('\n').count() + 1,
            message,
            fix: "write cutoff=True or cutoff=False (see `barca docs cache`)".to_string(),
        }
    })?;
    let drop_extra_keys = extract_extra_keys(&keywords, source).map_err(|(offset, message)| {
        ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..offset].matches('\n').count() + 1,
            message,
            fix: "write extra_keys=\"drop\" or extra_keys=\"error\" (the default), on a \
                      node that declares batch= (see `barca docs batched-partitions`)"
                .to_string(),
        }
    })?;
    let sort_by = extract_sort_by(&keywords, source).map_err(|(offset, message)| {
        ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..offset].matches('\n').count() + 1,
            message,
            fix: "write sort_by=[\"column\", ...]: a list of string literals, the columns \
                  that order the rows of the table the step returns (see `barca docs \
                  assets`, \"Row order: `sort_by=`\")"
                .to_string(),
        }
    })?;
    let batch = extract_batch(func, &keywords, source, &names.barca, &partitions).map_err(
        |(offset, message)| ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: func.name.to_string(),
            line: source[..offset].matches('\n').count() + 1,
            message,
            fix: crate::batch_spec::FIX.to_string(),
        },
    )?;
    let schedule_batch =
        extract_schedule_batch(&keywords, &names.barca).map_err(|(offset, message)| {
            ParseError::InvalidArguments {
                file: file_path.to_string(),
                function: func.name.to_string(),
                line: source[..offset].matches('\n').count() + 1,
                message,
                fix: "write Schedule(\"<cron>\", batch=\"all\"), batch=N or batch=\"none\" (see \
                      `barca docs scheduling`)"
                    .to_string(),
            }
        })?;
    let env = extract_env(&keywords, file_path, func.name.as_str())?;
    let artifact_serializer = match keyword(&keywords, "serializer") {
        Some(kw) => serializer_kind(&kw.value, source, "assets").map_err(rejected)?,
        None => None,
    };

    let parallel_calls = if kind == NodeKind::Task {
        extract_parallel_calls(&func.body, &names.barca.in_function(func))
    } else {
        Vec::new()
    };
    let (param_types, return_type) = extract_type_annotations(func);
    let unused_inputs =
        crate::unused_inputs::unused_inputs(func, &inputs, &param_types, &|local| {
            use crate::unused_inputs::Imported;
            if let Some((module, name)) = names.from_imports.get(local) {
                return Some(Imported::Name { module, name });
            }
            names.modules.get(local).map(|m| Imported::Module(m))
        });

    // Completed with the helper code the function reaches once the cone is known (`load`).
    let env_reads = crate::env_reads::in_function(func).into_iter().collect();

    let start = func.range().start().to_usize();
    // What the definition hash covers: the function from `def` on and the decorator parts that
    // count, in canonical form. Never the decorators as written (`crate::definition`).
    let source_text = crate::definition::node_definition(func, source, &names.barca)
        .map(|definition| definition.text)
        .unwrap_or_default();

    Ok(Some(ExtractedNode {
        kind,
        function_name: func.name.to_string(),
        explicit_name,
        freshness,
        max_failures,
        schedule_timeout,
        inputs,
        partitions,
        sinks: SmallVec::new(),
        timeout_seconds,
        retries,
        weight,
        deterministic,
        cutoff: kind == NodeKind::Asset && cutoff,
        drop_extra_keys,
        sort_by,
        retry_backoff_seconds,
        description,
        tags,
        is_unsafe,
        source_file: file_path.to_string(),
        byte_offset: start,
        line: 0, // filled from the file's line starts in `fill_lines`
        source_text,
        cone_hash: String::new(), // computed after extraction in extract_nodes()
        cone_parts: Vec::new(),
        artifact_serializer,
        param_types,
        return_type,
        parallel_calls,
        env,
        unused_inputs,
        env_reads,
        inherited_partitions: Vec::new(),
        batch,
        schedule_batch,
    }))
}

/// Extract parameter and return types from function annotations.
fn extract_type_annotations(
    func: &ast::StmtFunctionDef,
) -> (HashMap<String, ValueType>, Option<ValueType>) {
    let mut param_types = HashMap::new();
    let params = &func.parameters;

    for arg in params
        .posonlyargs
        .iter()
        .chain(&params.args)
        .chain(&params.kwonlyargs)
    {
        if let Some(vt) = arg.annotation().and_then(parse_value_type_expr) {
            param_types.insert(arg.name().id.to_string(), vt);
        }
    }

    let return_type = func.returns.as_deref().and_then(parse_value_type_expr);

    (param_types, return_type)
}

/// Map a type annotation expression to a supported [`ValueType`].
fn parse_value_type_expr(expr: &Expr) -> Option<ValueType> {
    match expr {
        Expr::StringLiteral(s) => {
            let parsed = ruff_python_parser::parse_expression(s.value.to_str()).ok()?;
            parse_value_type_expr(&parsed.syntax().body)
        }
        Expr::BinOp(bin) if bin.op == ast::Operator::BitOr => {
            if matches!(bin.left.as_ref(), Expr::NoneLiteral(_)) {
                parse_value_type_expr(&bin.right)
            } else if matches!(bin.right.as_ref(), Expr::NoneLiteral(_)) {
                parse_value_type_expr(&bin.left)
            } else {
                None
            }
        }
        Expr::Subscript(sub) => {
            let name = dotted_expr(&sub.value)?;
            if matches!(name.as_str(), "Optional" | "typing.Optional") {
                return parse_value_type_expr(&sub.slice);
            }
            if matches!(name.as_str(), "Union" | "typing.Union") {
                let Expr::Tuple(types) = sub.slice.as_ref() else {
                    return None;
                };
                let mut values = types
                    .elts
                    .iter()
                    .filter(|t| !matches!(t, Expr::NoneLiteral(_)));
                let value = values.next()?;
                return if values.next().is_none() {
                    parse_value_type_expr(value)
                } else {
                    None
                };
            }
            // list[pl.DataFrame] from collect() fan-in params.
            if is_list_annotation(sub.value.as_ref()) {
                parse_value_type_expr(&sub.slice)
            } else if let (Expr::Name(n), Expr::Tuple(t)) = (sub.value.as_ref(), sub.slice.as_ref())
                && matches!(n.id.as_str(), "dict" | "Dict" | "Mapping")
                && t.elts.len() == 2
            {
                // dict[str, pl.DataFrame]: a batched call's input, key to each key's value
                // (RFC-0013); each value is read as the value type.
                parse_value_type_expr(&t.elts[1])
            } else {
                None
            }
        }
        Expr::Attribute(attr) => {
            let module = dotted_expr(attr.value.as_ref())?;
            parse_type_path(&format!("{module}.{}", attr.attr))
        }
        Expr::Name(name) => parse_type_path(&name.id),
        _ => None,
    }
}

fn is_list_annotation(expr: &Expr) -> bool {
    matches!(expr, Expr::Name(n) if n.id.as_str() == "list")
}

fn parse_type_path(path: &str) -> Option<ValueType> {
    let path = path.trim();
    let (module, name) = match path.rsplit_once('.') {
        Some((m, n)) => (m, n),
        None => ("", path),
    };
    classify_type(module, name)
}

fn classify_type(module: &str, name: &str) -> Option<ValueType> {
    match (module, name) {
        ("pl" | "polars", "DataFrame") => Some(ValueType::Polars),
        ("pl" | "polars", "LazyFrame") => Some(ValueType::PolarsLazy),
        ("pd" | "pandas", "DataFrame") => Some(ValueType::Pandas),
        ("pa" | "pyarrow", "Table") => Some(ValueType::PyArrow),
        ("ds" | "pads" | "pyarrow.dataset" | "pa.dataset", "Dataset") => {
            Some(ValueType::PyArrowDataset)
        }
        ("duckdb", "DuckDBPyRelation") => Some(ValueType::DuckDB),
        _ => None,
    }
}

/// A `freshness=` argument: the policy, and `Schedule`'s `max_failures` and `timeout_seconds`.
type FreshnessArgs = (Freshness, Option<u32>, Option<u64>);

/// The `freshness=` argument, with `Schedule(..., max_failures=N, timeout_seconds=S)` when
/// they are written.
fn extract_freshness(
    keywords: &[&Keyword],
    file_path: &str,
    function_name: &str,
    source: &str,
    barca: &crate::decorator_args::BarcaNames,
) -> Result<Option<FreshnessArgs>, ParseError> {
    // `freshness=` that is not one of the three markers is refused rather than read as the
    // default (#665): a schedule kept in a variable would never fire.
    let unreadable_freshness = |expr: &Expr| {
        let (offset, message, fix) = unreadable(
            source,
            expr,
            "freshness",
            "`Always`, `Manual` or `Schedule(\"<cron>\")` written in the decorator",
            "Write it like `freshness=Schedule(\"0 5 * * *\")`, `freshness=Manual` or \
             `freshness=Always`. See `barca docs scheduling`."
                .to_string(),
        );
        ParseError::InvalidArguments {
            file: file_path.to_string(),
            function: function_name.to_string(),
            line: source[..offset.min(source.len())].matches('\n').count() + 1,
            message,
            fix,
        }
    };
    for kw in keywords {
        let Some(ref ident) = kw.arg else { continue };
        if ident.as_str() != "freshness" {
            continue;
        }
        let (callee, call) = match &kw.value {
            Expr::Call(call) => (call.func.as_ref(), Some(call)),
            expr => (expr, None),
        };
        let mut max_failures = None;
        let mut timeout = None;
        let freshness = match barca.recognized(callee) {
            Some("Always") => Freshness::Always,
            Some("Manual") => Freshness::Manual,
            Some("Schedule") => {
                let Some(call) = call else {
                    return Err(unreadable_freshness(&kw.value));
                };
                let cron = call
                    .arguments
                    .args
                    .first()
                    .and_then(extract_string_literal)
                    .unwrap_or_default();
                if let Err(reason) = CronExpr::validate(&cron) {
                    return Err(ParseError::InvalidCron {
                        file: file_path.to_string(),
                        function: function_name.to_string(),
                        cron,
                        reason,
                    });
                }
                let written: Vec<&Keyword> = call.arguments.keywords.iter().collect();
                if written.iter().any(|kw| {
                    kw.arg
                        .as_ref()
                        .is_some_and(|a| a.as_str() == "max_failures")
                }) {
                    match extract_int_kwarg(&written, "max_failures").filter(|n| *n > 0) {
                        Some(n) => max_failures = Some(n),
                        None => {
                            return Err(ParseError::InvalidMaxFailures {
                                file: file_path.to_string(),
                                function: function_name.to_string(),
                            });
                        }
                    }
                }
                if written.iter().any(|kw| {
                    kw.arg
                        .as_ref()
                        .is_some_and(|a| a.as_str() == "timeout_seconds")
                }) {
                    match extract_int_kwarg(&written, "timeout_seconds") {
                        Some(n) => timeout = Some(u64::from(n)),
                        None => {
                            return Err(ParseError::InvalidScheduleTimeout {
                                file: file_path.to_string(),
                                function: function_name.to_string(),
                            });
                        }
                    }
                }
                Freshness::Schedule(CronExpr(cron))
            }
            None if unidentified_helper(callee, &["Always", "Manual", "Schedule"], barca) => {
                return Ok(None);
            }
            _ => return Err(unreadable_freshness(&kw.value)),
        };
        return Ok(Some((freshness, max_failures, timeout)));
    }
    Ok(None)
}

/// Whether `callee` may be one of barca's `exports` without barca being able to tell: the name
/// is rebound or comes from elsewhere (`partitions = load_partitions`, `cron.Schedule`), or
/// the file reassigns barca's export. Such a `partitions=` or `freshness=` value is left
/// unread rather than refused, as the argument check leaves such a call alone (#355).
fn unidentified_helper(
    callee: &Expr,
    exports: &[&str],
    barca: &crate::decorator_args::BarcaNames,
) -> bool {
    let name = match callee {
        Expr::Name(n) => n.id.as_str(),
        Expr::Attribute(a) => a.attr.as_str(),
        _ => return false,
    };
    exports.contains(&name) || barca.uncertain(exports)
}

const INPUTS_FIX: &str = "Write it like `inputs={\"param\": upstream}`: a dict literal whose keys are \
                          parameter names as string literals and whose values name a step \
                          (`upstream`, `module.upstream`, `collect(upstream)` or \
                          `asset_ref(\"file.py:upstream\")`). See `barca docs assets`.";

/// `inputs={"param": upstream, ...}` (#665): a dict literal (or `None`). A key that is not a
/// string literal, or a value that does not name a step, is refused: dropped, the step would
/// run without that input, or be called without an argument it takes.
fn extract_inputs(
    keywords: &[&Keyword],
    source: &str,
    names: &FileNames,
) -> Result<SmallVec<[DeclaredInput; 4]>, Rejected> {
    let Some(kw) = keyword(keywords, "inputs") else {
        return Ok(SmallVec::new());
    };
    let dict = match &kw.value {
        Expr::NoneLiteral(_) => return Ok(SmallVec::new()),
        Expr::Dict(dict) => dict,
        other => {
            return Err(unreadable(
                source,
                other,
                "inputs",
                "a dict literal",
                INPUTS_FIX.to_string(),
            ));
        }
    };
    let mut inputs = SmallVec::new();
    for item in &dict.items {
        let Some(ref key_expr) = item.key else {
            return Err(unreadable(
                source,
                &item.value,
                "inputs",
                "a dict literal without `**`",
                INPUTS_FIX.to_string(),
            ));
        };
        let Some(param_name) = extract_string_literal(key_expr) else {
            return Err(unreadable(
                source,
                key_expr,
                "inputs",
                "a dict literal whose keys are string literals",
                INPUTS_FIX.to_string(),
            ));
        };
        let Some((upstream, collected)) = input_reference(&item.value, names) else {
            // `collect(x)` where a star import made `collect` its module's own: the usual
            // remediation would say to write what is written.
            if let Expr::Call(call) = &item.value
                && let Some((export @ ("collect" | "asset_ref"), name, star, module)) =
                    names.barca.taken_by_star(&call.func)
            {
                // The name as the file wrote it: `c` after `from barca import collect as c`.
                let was = if name == export {
                    "barca's".to_string()
                } else {
                    format!("barca's `{export}`")
                };
                let at = star.min(source.len());
                let written = source[at..].lines().next().unwrap_or("").trim();
                let line = source[..at].matches('\n').count() + 1;
                return Err((
                    item.value.range().start().to_usize(),
                    format!(
                        "the inputs= key `{param_name}` must name a step, got `{}`: \
                         `{name}` here is {module}'s, not {was}, since `{written}` \
                         (line {line}) comes after the import from barca and {module} \
                         binds `{name}`",
                        snippet(source, &item.value)
                    ),
                    format!(
                        "Import the name from barca again below the star import (`{}`), or \
                         under another name (`from barca import {export} as \
                         barca_{export}`) and use that. See `barca docs assets`.",
                        import_again(export, name)
                    ),
                ));
            }
            // A `collect` or `asset_ref` that is not barca's names no step either: refused
            // like any other value (before #665 it read as a step named `collect`).
            return Err((
                item.value.range().start().to_usize(),
                format!(
                    "the inputs= key `{param_name}` must name a step, got `{}`",
                    snippet(source, &item.value)
                ),
                INPUTS_FIX.to_string(),
            ));
        };
        inputs.push(DeclaredInput {
            param_name,
            upstream,
            collected,
        });
    }
    Ok(inputs)
}

/// The step an `inputs=` value names, and whether it is `collect()`ed.
fn input_reference(value: &Expr, names: &FileNames) -> Option<(NodeRef, bool)> {
    match value {
        Expr::Name(_) | Expr::Attribute(_) => Some((names.node_ref(value)?, false)),
        Expr::Call(call) => {
            let first = call.arguments.args.first()?;
            match names.barca.recognized(&call.func) {
                Some("collect") => Some((names.node_ref(first)?, true)),
                Some("asset_ref") => {
                    Some((NodeRef::Canonical(extract_string_literal(first)?), false))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

const PARTITIONS_FIX: &str = "Write it like `partitions={\"region\": partitions([\"us\", \"eu\"])}`: \
                              a dict literal whose keys are dimension names as string literals \
                              and whose values are `partitions(<keys>)` or \
                              `partitions_from(upstream)`. See `barca docs partitions`.";

/// `partitions={"dim": partitions(...) | partitions_from(upstream), ...}` (#665): a dict literal
/// (or `None`). The keys inside `partitions(...)` may be any expression (the resolver evaluates
/// one that is not a literal list, RFC-0013); the dict around them may not.
fn extract_partitions(
    keywords: &[&Keyword],
    source: &str,
    names: &FileNames,
) -> Result<HashMap<String, PartitionSpec>, Rejected> {
    let mut result = HashMap::new();
    let Some(kw) = keyword(keywords, "partitions") else {
        return Ok(result);
    };
    let dict = match &kw.value {
        Expr::NoneLiteral(_) => return Ok(result),
        Expr::Dict(dict) => dict,
        other => {
            return Err(unreadable(
                source,
                other,
                "partitions",
                "a dict literal",
                PARTITIONS_FIX.to_string(),
            ));
        }
    };
    for item in &dict.items {
        let Some(ref key_expr) = item.key else {
            return Err(unreadable(
                source,
                &item.value,
                "partitions",
                "a dict literal without `**`",
                PARTITIONS_FIX.to_string(),
            ));
        };
        let Some(key) = extract_string_literal(key_expr) else {
            return Err(unreadable(
                source,
                key_expr,
                "partitions",
                "a dict literal whose keys are string literals",
                PARTITIONS_FIX.to_string(),
            ));
        };
        let call = match &item.value {
            Expr::Call(call) => Some(call),
            _ => None,
        };
        let spec = match call.map(|c| (c, names.barca.recognized(&c.func))) {
            Some((call, Some("partitions"))) => extract_partition_spec(call, source),
            Some((call, Some("partitions_from"))) => {
                match call.arguments.args.first().and_then(|a| names.node_ref(a)) {
                    Some(source_ref) => PartitionSpec::DerivedFrom { source_ref },
                    None => {
                        let at: &Expr = call.arguments.args.first().unwrap_or(&item.value);
                        return Err((
                            at.range().start().to_usize(),
                            format!(
                                "partitions_from() must name a step, got `{}`",
                                snippet(source, at)
                            ),
                            "Write it like `partitions_from(upstream)`, naming the asset or \
                             sensor whose keys or values become this dimension's keys. See \
                             `barca docs partitions`."
                                .to_string(),
                        ));
                    }
                }
            }
            Some((call, None))
                if unidentified_helper(
                    &call.func,
                    &["partitions", "partitions_from"],
                    &names.barca,
                ) =>
            {
                continue;
            }
            _ => {
                return Err((
                    item.value.range().start().to_usize(),
                    format!(
                        "the partition dimension `{key}` must be `partitions(...)` or \
                         `partitions_from(...)`, got `{}`{}",
                        snippet(source, &item.value),
                        not_run(&item.value)
                    ),
                    PARTITIONS_FIX.to_string(),
                ));
            }
        };
        result.insert(key, spec);
    }
    Ok(result)
}

/// Extract a PartitionSpec from a `partitions(...)` call.
/// A literal list of string and integer literals is read statically. Anything else, a list
/// with an element that is not such a literal included, is the source text the resolver
/// evaluates at plan time (RFC-0013).
fn extract_partition_spec(call: &ast::ExprCall, source: &str) -> PartitionSpec {
    let Some(first_arg) = call.arguments.args.first() else {
        return PartitionSpec::Static { values: vec![] };
    };

    if let Some(values) = literal_partition_values(first_arg) {
        return PartitionSpec::Static {
            values: PartitionValue::distinct(values),
        };
    }

    let start = first_arg.range().start().to_usize();
    let end = first_arg.range().end().to_usize();
    let source_text = source[start..end].to_string();
    PartitionSpec::Dynamic { source_text }
}

/// The keys of a literal list whose every element is a string or integer literal.
fn literal_partition_values(expr: &Expr) -> Option<Vec<PartitionValue>> {
    let Expr::List(list) = expr else { return None };
    list.elts
        .iter()
        .map(|e| match e {
            Expr::StringLiteral(s) => Some(PartitionValue::Str(s.value.to_string())),
            Expr::NumberLiteral(n) => match &n.value {
                ast::Number::Int(i) => i.as_i64().map(PartitionValue::Int),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// `tags={"team": "growth"}` (#665): a dict literal of string literals (or `None`).
fn extract_tags(keywords: &[&Keyword], source: &str) -> Result<HashMap<String, String>, Rejected> {
    let mut tags = HashMap::new();
    let Some(kw) = keyword(keywords, "tags") else {
        return Ok(tags);
    };
    let fix = || {
        "Write it like `tags={\"team\": \"growth\"}`: a dict literal whose keys and values are \
         string literals. See `barca docs assets`."
            .to_string()
    };
    let dict = match &kw.value {
        Expr::NoneLiteral(_) => return Ok(tags),
        Expr::Dict(dict) => dict,
        other => return Err(unreadable(source, other, "tags", "a dict literal", fix())),
    };
    for item in &dict.items {
        let wants = "a dict literal of string literals";
        let Some(ref key_expr) = item.key else {
            return Err(unreadable(source, &item.value, "tags", wants, fix()));
        };
        let Some(k) = extract_string_literal(key_expr) else {
            return Err(unreadable(source, key_expr, "tags", wants, fix()));
        };
        let Some(v) = extract_string_literal(&item.value) else {
            return Err(unreadable(source, &item.value, "tags", wants, fix()));
        };
        tags.insert(k, v);
    }
    Ok(tags)
}

/// `env=["NAME", ...]`: a literal list of string literals, read statically. Anything else (a
/// variable, a call, a tuple, a non-string element) is a parse error, never silently ignored —
/// an undeclared variable would silently drop out of the run hash.
fn extract_env(
    keywords: &[&Keyword],
    file_path: &str,
    function_name: &str,
) -> Result<Vec<String>, ParseError> {
    let err = |reason: String| ParseError::InvalidEnv {
        file: file_path.to_string(),
        function: function_name.to_string(),
        reason,
    };
    let Some(kw) = keywords
        .iter()
        .find(|kw| kw.arg.as_ref().map(|a| a.as_str()) == Some("env"))
    else {
        return Ok(Vec::new());
    };
    let Expr::List(list) = &kw.value else {
        return Err(err("expected a list literal".to_string()));
    };
    let mut names = Vec::with_capacity(list.elts.len());
    for elt in &list.elts {
        let Some(name) = extract_string_literal(elt) else {
            return Err(err("every element must be a string literal".to_string()));
        };
        if name.is_empty() || name.contains('=') || name.contains('\0') {
            return Err(err(format!(
                "{name:?} is not a valid environment variable name"
            )));
        }
        if !names.contains(&name) {
            names.push(name);
        }
    }
    Ok(names)
}

/// `weight=N`: a whole-number literal of at least 1, 1 when not written (#436). Anything else
/// is refused with the byte offset of the value, rather than read as 1: a weight that silently
/// did nothing would let heavy steps run together again.
fn extract_weight(keywords: &[&Keyword], source: &str) -> Result<u32, (usize, String)> {
    let Some(kw) = keywords
        .iter()
        .find(|kw| kw.arg.as_ref().map(|a| a.as_str()) == Some("weight"))
    else {
        return Ok(1);
    };
    let offset = kw.value.range().start().to_usize();
    if let Expr::NumberLiteral(n) = &kw.value
        && let ast::Number::Int(i) = &n.value
        && let Some(w) = i.as_u32()
        && w >= 1
    {
        return Ok(w);
    }
    Err((
        offset,
        format!(
            "weight= must be a whole number of at least 1, got `{}`",
            source
                .get(kw.value.range().start().to_usize()..kw.value.range().end().to_usize())
                .unwrap_or("?")
        ),
    ))
}

/// `extra_keys="drop"|"error"` (#668): a string literal, `"error"` when not written. True for
/// `"drop"`. Anything else is refused rather than read as the default.
fn extract_extra_keys(keywords: &[&Keyword], source: &str) -> Result<bool, (usize, String)> {
    let Some(kw) = keywords
        .iter()
        .find(|kw| kw.arg.as_ref().map(|a| a.as_str()) == Some("extra_keys"))
    else {
        return Ok(false);
    };
    if let Expr::StringLiteral(s) = &kw.value {
        match s.value.to_str() {
            "drop" => return Ok(true),
            "error" => return Ok(false),
            _ => {}
        }
    }
    let range = kw.value.range();
    Err((
        range.start().to_usize(),
        format!(
            "extra_keys= must be \"drop\" or \"error\", got `{}`",
            source
                .get(range.start().to_usize()..range.end().to_usize())
                .unwrap_or("?")
        ),
    ))
}

/// `sort_by=["a", "b"]` (#1184, #1294): a list or tuple of string literals, with at least one and
/// none twice. Empty when not written. Anything else is refused rather than ignored.
fn extract_sort_by(keywords: &[&Keyword], source: &str) -> Result<Vec<String>, (usize, String)> {
    let Some(kw) = keywords
        .iter()
        .find(|kw| kw.arg.as_ref().map(|a| a.as_str()) == Some("sort_by"))
    else {
        return Ok(Vec::new());
    };
    let elts = match &kw.value {
        Expr::List(list) => Some(&list.elts),
        Expr::Tuple(tuple) => Some(&tuple.elts),
        _ => None,
    };
    let columns: Option<Vec<String>> =
        elts.and_then(|elts| elts.iter().map(extract_string_literal).collect());
    if let Some(columns) = columns
        && !columns.is_empty()
        && columns.iter().all(|c| !c.is_empty())
        && columns
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            == columns.len()
    {
        return Ok(columns);
    }
    let range = kw.value.range();
    Err((
        range.start().to_usize(),
        format!(
            "sort_by= must be a list of column names, each once, got `{}`",
            source
                .get(range.start().to_usize()..range.end().to_usize())
                .unwrap_or("?")
        ),
    ))
}

/// `deterministic=False`: a `True` or `False` literal, `True` when not written (#627). Anything
/// else is refused rather than read as `True`.
fn extract_deterministic(keywords: &[&Keyword], source: &str) -> Result<bool, (usize, String)> {
    let Some(kw) = keywords
        .iter()
        .find(|kw| kw.arg.as_ref().map(|a| a.as_str()) == Some("deterministic"))
    else {
        return Ok(true);
    };
    if let Expr::BooleanLiteral(b) = &kw.value {
        return Ok(b.value);
    }
    let range = kw.value.range();
    Err((
        range.start().to_usize(),
        format!(
            "deterministic= must be True or False, got `{}`",
            source
                .get(range.start().to_usize()..range.end().to_usize())
                .unwrap_or("?")
        ),
    ))
}

/// `cutoff=True|False` on `@asset` (#628): a boolean literal, `True` when not written.
/// Anything else is refused with the byte offset of the value: a cutoff that silently did
/// nothing would rerun everything below the asset, and one read as on by mistake would change
/// what its consumers' run hashes fold in.
/// `batch=` (RFC-0013), checked against the node: only a partitioned node takes it, and its
/// partition parameter receives a list, so it cannot be annotated as a scalar.
fn extract_batch(
    func: &ast::StmtFunctionDef,
    keywords: &[&Keyword],
    source: &str,
    barca: &crate::decorator_args::BarcaNames,
    partitions: &HashMap<String, PartitionSpec>,
) -> Result<Option<barca_model::model::BatchSpec>, (usize, String)> {
    let Some(kw) = keywords
        .iter()
        .find(|kw| kw.arg.as_ref().map(|a| a.as_str()) == Some("batch"))
    else {
        return Ok(None);
    };
    let mut dims: Vec<String> = partitions.keys().cloned().collect();
    dims.sort();
    let spec = crate::batch_spec::extract(&kw.value, source, barca, &dims)?;
    if spec.is_none() {
        return Ok(None);
    }
    let at = kw.range().start().to_usize();
    if partitions.is_empty() {
        return Err((
            at,
            "batch= groups the partition keys of a partitioned step into calls, and this step \
             declares no partitions="
                .to_string(),
        ));
    }
    let params = &func.parameters;
    for arg in params
        .posonlyargs
        .iter()
        .chain(&params.args)
        .chain(&params.kwonlyargs)
    {
        let name = arg.name().id.as_str();
        if !partitions.contains_key(name) {
            continue;
        }
        if let Some(scalar) = arg
            .annotation()
            .and_then(crate::batch_spec::scalar_annotation)
        {
            return Err((
                arg.range().start().to_usize(),
                format!(
                    "with batch= the parameter '{name}' receives the list of the call's keys, \
                     but it is annotated `{scalar}`; annotate it `list[{scalar}]`"
                ),
            ));
        }
    }
    Ok(spec)
}

/// `Schedule(..., batch=V)`: the `--batch` value a scheduled tick runs with, as the flag
/// takes it. `None` when not written.
fn extract_schedule_batch(
    keywords: &[&Keyword],
    barca: &crate::decorator_args::BarcaNames,
) -> Result<Option<String>, (usize, String)> {
    let Some(kw) = keywords
        .iter()
        .find(|kw| kw.arg.as_ref().map(|a| a.as_str()) == Some("freshness"))
    else {
        return Ok(None);
    };
    let Expr::Call(call) = &kw.value else {
        return Ok(None);
    };
    if barca.recognized(&call.func) != Some("Schedule") {
        return Ok(None);
    }
    let Some(b) = call
        .arguments
        .keywords
        .iter()
        .find(|k| k.arg.as_ref().is_some_and(|a| a.as_str() == "batch"))
    else {
        return Ok(None);
    };
    let at = b.value.range().start().to_usize();
    let value = match &b.value {
        Expr::NoneLiteral(_) => return Ok(None),
        Expr::StringLiteral(s) => s.value.to_string(),
        Expr::NumberLiteral(n) => match &n.value {
            ast::Number::Int(i) => i.to_string(),
            _ => String::new(),
        },
        _ => String::new(),
    };
    barca_model::batch_override::BatchOverride::parse(std::slice::from_ref(&value))
        .map_err(|e| (at, format!("Schedule(batch=): {e}")))?;
    Ok(Some(value))
}

/// `name="..."` / `description="..."` (#665): a string literal, or `None` (not written).
fn optional_string(
    keywords: &[&Keyword],
    name: &str,
    source: &str,
) -> Result<Option<String>, Rejected> {
    match keyword(keywords, name).map(|kw| &kw.value) {
        None | Some(Expr::NoneLiteral(_)) => Ok(None),
        Some(Expr::StringLiteral(s)) => Ok(Some(s.value.to_string())),
        Some(other) => Err(unreadable(
            source,
            other,
            name,
            "a string literal",
            format!("Write it like `{name}=\"...\"`. See `barca docs assets`."),
        )),
    }
}

/// `timeout_seconds=600` / `retries=3` (#665): a whole-number literal, `None` when not written.
/// Anything else is refused rather than read as the default.
fn whole_number(keywords: &[&Keyword], name: &str, source: &str) -> Result<Option<u32>, Rejected> {
    let Some(kw) = keyword(keywords, name) else {
        return Ok(None);
    };
    if let Expr::NumberLiteral(n) = &kw.value
        && let ast::Number::Int(i) = &n.value
        && let Some(v) = i.as_u32()
    {
        return Ok(Some(v));
    }
    let example = if name == "retries" { "3" } else { "600" };
    Err(unreadable(
        source,
        &kw.value,
        name,
        "a whole-number literal",
        format!("Write it like `{name}={example}`. See `barca docs assets`."),
    ))
}

/// `retry_backoff=2.0` (#665): a non-negative number literal (`2` or `2.0`), `None` when not
/// written.
fn seconds(keywords: &[&Keyword], name: &str, source: &str) -> Result<Option<f64>, Rejected> {
    let Some(kw) = keyword(keywords, name) else {
        return Ok(None);
    };
    if let Expr::NumberLiteral(n) = &kw.value {
        match &n.value {
            ast::Number::Float(f) if f.is_finite() => return Ok(Some(*f)),
            ast::Number::Int(i) if i.as_u32().is_some() => {
                return Ok(i.as_u32().map(f64::from));
            }
            _ => {}
        }
    }
    Err(unreadable(
        source,
        &kw.value,
        name,
        "a number literal of seconds",
        format!("Write it like `{name}=2.0`. See `barca docs assets`."),
    ))
}

fn extract_int_kwarg(keywords: &[&Keyword], name: &str) -> Option<u32> {
    for kw in keywords {
        let Some(ref ident) = kw.arg else { continue };
        if ident.as_str() == name
            && let Expr::NumberLiteral(n) = &kw.value
            && let ast::Number::Int(i) = &n.value
        {
            return i.as_u32();
        }
    }
    None
}

/// Scan a task function body for `parallel(...)` and `parallel_map(...)` calls.
/// Returns a list of ParallelCall structs describing each call.
fn extract_parallel_calls(
    body: &[Stmt],
    barca: &crate::decorator_args::BarcaNames,
) -> Vec<ParallelCall> {
    let mut results = Vec::new();
    collect_parallel_calls_from_stmts(body, &mut results, barca);
    results
}

/// Recursively walk statements looking for parallel()/parallel_map() calls.
fn collect_parallel_calls_from_stmts(
    stmts: &[Stmt],
    results: &mut Vec<ParallelCall>,
    barca: &crate::decorator_args::BarcaNames,
) {
    for stmt in stmts {
        match stmt {
            Stmt::Expr(expr_stmt) => {
                collect_parallel_calls_from_expr(&expr_stmt.value, results, barca);
            }
            Stmt::Assign(assign) => {
                collect_parallel_calls_from_expr(&assign.value, results, barca);
            }
            Stmt::AnnAssign(assign) => {
                if let Some(ref value) = assign.value {
                    collect_parallel_calls_from_expr(value, results, barca);
                }
            }
            Stmt::Return(ret) => {
                if let Some(ref value) = ret.value {
                    collect_parallel_calls_from_expr(value, results, barca);
                }
            }
            Stmt::If(if_stmt) => {
                collect_parallel_calls_from_stmts(&if_stmt.body, results, barca);
                for clause in &if_stmt.elif_else_clauses {
                    collect_parallel_calls_from_stmts(&clause.body, results, barca);
                }
            }
            Stmt::For(for_stmt) => {
                collect_parallel_calls_from_stmts(&for_stmt.body, results, barca);
                collect_parallel_calls_from_stmts(&for_stmt.orelse, results, barca);
            }
            Stmt::While(while_stmt) => {
                collect_parallel_calls_from_stmts(&while_stmt.body, results, barca);
                collect_parallel_calls_from_stmts(&while_stmt.orelse, results, barca);
            }
            Stmt::With(with_stmt) => {
                collect_parallel_calls_from_stmts(&with_stmt.body, results, barca);
            }
            Stmt::Try(try_stmt) => {
                collect_parallel_calls_from_stmts(&try_stmt.body, results, barca);
                for handler in &try_stmt.handlers {
                    let ast::ExceptHandler::ExceptHandler(h) = handler;
                    collect_parallel_calls_from_stmts(&h.body, results, barca);
                }
                collect_parallel_calls_from_stmts(&try_stmt.orelse, results, barca);
                collect_parallel_calls_from_stmts(&try_stmt.finalbody, results, barca);
            }
            Stmt::Match(m) => {
                for case in &m.cases {
                    collect_parallel_calls_from_stmts(&case.body, results, barca);
                }
            }
            Stmt::AugAssign(a) => {
                collect_parallel_calls_from_expr(&a.value, results, barca);
            }
            _ => {}
        }
    }
}

/// Check if an expression is a call to `parallel()` or `parallel_map()` and extract it.
/// Recursively descends into sub-expressions (call args, ternaries, lists, tuples,
/// list comprehensions) to find nested parallel() calls.
fn collect_parallel_calls_from_expr(
    expr: &Expr,
    results: &mut Vec<ParallelCall>,
    barca: &crate::decorator_args::BarcaNames,
) {
    if let Expr::Call(call) = expr {
        if let Some(name) = barca.recognized(&call.func) {
            match name {
                "parallel" => {
                    results.push(extract_parallel_call(call));
                    return;
                }
                "parallel_map" => {
                    results.push(extract_parallel_map_call(call));
                    return;
                }
                _ => {}
            }
        }
        // Not a parallel/parallel_map call — descend into call arguments
        for arg in &call.arguments.args {
            collect_parallel_calls_from_expr(arg, results, barca);
        }
        return;
    }

    // Descend into other expression forms
    match expr {
        Expr::If(e) => {
            collect_parallel_calls_from_expr(&e.body, results, barca);
            collect_parallel_calls_from_expr(&e.test, results, barca);
            collect_parallel_calls_from_expr(&e.orelse, results, barca);
        }
        Expr::List(l) => {
            for elt in &l.elts {
                collect_parallel_calls_from_expr(elt, results, barca);
            }
        }
        Expr::Tuple(t) => {
            for elt in &t.elts {
                collect_parallel_calls_from_expr(elt, results, barca);
            }
        }
        Expr::ListComp(lc) => {
            collect_parallel_calls_from_expr(&lc.elt, results, barca);
        }
        _ => {}
    }
}

/// Extract a ParallelCall from a `parallel(...)` call expression.
fn extract_parallel_call(call: &ast::ExprCall) -> ParallelCall {
    let mut static_refs = Vec::new();
    let mut is_dynamic = false;

    for arg in &call.arguments.args {
        match arg {
            // partial(func_name, ...) or functools.partial(func_name, ...) — extract func_name
            Expr::Call(inner_call) => {
                let is_partial = match inner_call.func.as_ref() {
                    Expr::Name(n) => n.id.as_str() == "partial",
                    Expr::Attribute(a) => a.attr.as_str() == "partial",
                    _ => false,
                };
                if is_partial
                    && let Some(first_arg) = inner_call.arguments.args.first()
                    && let Expr::Name(func_name) = first_arg
                {
                    static_refs.push(NodeRef::FunctionName(func_name.id.to_string()));
                }
            }
            // *expr — starred argument, always dynamic
            Expr::Starred(starred) => {
                is_dynamic = true;
                // Try to extract static_refs from the starred expression.
                // e.g., *(partial(deploy, r) for r in regions) — extract "deploy"
                extract_refs_from_starred(&starred.value, &mut static_refs);
            }
            _ => {}
        }
    }

    ParallelCall {
        static_refs,
        is_dynamic,
    }
}

/// Extract a ParallelCall from a `parallel_map(func, items, ...)` call expression.
fn extract_parallel_map_call(call: &ast::ExprCall) -> ParallelCall {
    let mut static_refs = Vec::new();

    // First arg is the function reference
    if let Some(first_arg) = call.arguments.args.first()
        && let Expr::Name(func_name) = first_arg
    {
        static_refs.push(NodeRef::FunctionName(func_name.id.to_string()));
    }

    // parallel_map is always dynamic (items resolved at runtime)
    ParallelCall {
        static_refs,
        is_dynamic: true,
    }
}

/// Try to extract function references from a starred expression.
/// Handles patterns like:
///   *(partial(deploy, r) for r in regions)  → extracts "deploy"
///   *work_items                              → no refs extractable
fn extract_refs_from_starred(expr: &Expr, refs: &mut Vec<NodeRef>) {
    match expr {
        // Generator expression: (partial(func, ...) for ... in ...)
        Expr::Generator(genexpr) => {
            if let Expr::Call(inner_call) = genexpr.elt.as_ref() {
                let is_partial = match inner_call.func.as_ref() {
                    Expr::Name(n) => n.id.as_str() == "partial",
                    Expr::Attribute(a) => a.attr.as_str() == "partial",
                    _ => false,
                };
                if is_partial
                    && let Some(first_arg) = inner_call.arguments.args.first()
                    && let Expr::Name(func_name) = first_arg
                {
                    refs.push(NodeRef::FunctionName(func_name.id.to_string()));
                }
            }
        }
        // List comprehension: [partial(func, ...) for ... in ...]
        Expr::ListComp(comp) => {
            if let Expr::Call(inner_call) = comp.elt.as_ref() {
                let is_partial = match inner_call.func.as_ref() {
                    Expr::Name(n) => n.id.as_str() == "partial",
                    Expr::Attribute(a) => a.attr.as_str() == "partial",
                    _ => false,
                };
                if is_partial
                    && let Some(first_arg) = inner_call.arguments.args.first()
                    && let Expr::Name(func_name) = first_arg
                {
                    refs.push(NodeRef::FunctionName(func_name.id.to_string()));
                }
            }
        }
        // Plain variable: *work_items — can't extract refs
        _ => {}
    }
}

#[cfg(test)]
mod tests;
