//! Which arguments barca's decorators and helpers take, and the plan-time check that a
//! pipeline passes no others (#284).
//!
//! An argument barca does not define used to be ignored: `@asset(after=other)` or a misspelt
//! `input=` planned and ran with exit 0 and did nothing. [`SIGNATURES`] is the one list of what
//! each call accepts. The check below reads it, the tests at the bottom hold the Python stubs
//! (`python/barca/__init__.py`) and the tables in the manual and on the site to it.
//!
//! The check works on the decorators of one function, already parsed: no second parse.
//!
//! Two rules keep it from rejecting a pipeline that worked:
//!
//! - **Only arguments that had no effect are rejected.** Every keyword the parser reads for a
//!   call is in [`SIGNATURES`] (`partitions=` and `serializer=` work on `@task` and `@sensor`
//!   as they do on `@asset`).
//! - **Only names that are positively barca's are checked** ([`BarcaNames`]): bound by a
//!   `from barca import ...` at the top of the module and bound by nothing else. A `task` that
//!   is Celery's, Prefect's or the file's own is not barca's to judge.
//!
//! # Sharing the list
//!
//! [`SIGNATURES`] is the single list of argument names; anything else that needs them (which
//! arguments count toward a definition hash, for instance) should be keyed to it rather than
//! repeat the names. [`arguments`] gives it flat, as `(call, argument, how it is passed)`,
//! and a test on the other table can assert that it names exactly these.

use ruff_python_ast::visitor::{self, Visitor};
use ruff_python_ast::{self as ast, Expr};
use ruff_text_size::Ranged;

/// What one barca call accepts.
pub(crate) struct Signature {
    /// The name as written in a pipeline: `asset`, `partitions`, `Schedule`.
    pub name: &'static str,
    /// Whether it is written with `@`.
    pub decorator: bool,
    /// The arguments it takes by position, by the name the Python signature gives them
    /// (they are positional-only there). The node decorators take none; the others take
    /// exactly these.
    pub positional: &'static [&'static str],
    /// The keyword arguments it accepts, in the order of the Python signature.
    pub keywords: &'static [&'static str],
    /// Keywords that are not accepted but are rejected later with a message of their own.
    deferred: &'static [&'static str],
    /// The call written out, for the fix.
    pub usage: &'static str,
    /// The manual topic that describes it.
    pub topic: &'static str,
}

/// Every barca call whose arguments are read from the source. `@unsafe` takes no call, and
/// `parallel()` / `parallel_map()` run inside a task body: their arguments are yours.
pub(crate) const SIGNATURES: &[Signature] = &[
    Signature {
        name: "group",
        decorator: false,
        positional: &["name"],
        keywords: &["members", "output", "description"],
        deferred: &[],
        usage: "group(\"training\", members=[features, model], output=model)",
        topic: "groups",
    },
    Signature {
        name: "asset",
        decorator: true,
        positional: &[],
        keywords: &[
            "name",
            "inputs",
            "partitions",
            "serializer",
            "freshness",
            "timeout_seconds",
            "retries",
            "retry_backoff",
            "description",
            "tags",
            "env",
            "weight",
            "deterministic",
            "cutoff",
            "batch",
            "extra_keys",
            "sort_by",
        ],
        deferred: &[],
        usage: "@asset(inputs={\"param\": upstream}, ...)",
        topic: "assets",
    },
    Signature {
        name: "sensor",
        decorator: true,
        positional: &[],
        keywords: &[
            "name",
            "partitions",
            "serializer",
            "freshness",
            "timeout_seconds",
            "retries",
            "retry_backoff",
            "description",
            "tags",
            "env",
            "weight",
        ],
        // "sensor '...' cannot have inputs", when the DAG is built.
        deferred: &["inputs"],
        usage: "@sensor(freshness=Schedule(\"<cron>\"), ...)",
        topic: "assets",
    },
    Signature {
        name: "task",
        decorator: true,
        positional: &[],
        keywords: &[
            "name",
            "inputs",
            "partitions",
            "serializer",
            "freshness",
            "timeout_seconds",
            "retries",
            "retry_backoff",
            "description",
            "tags",
            "env",
            "weight",
            "batch",
            "extra_keys",
            "sort_by",
        ],
        deferred: &[],
        usage: "@task(inputs={\"param\": upstream}, ...)",
        topic: "tasks",
    },
    Signature {
        name: "sink",
        decorator: false,
        positional: &["path"],
        keywords: &[
            "asset",
            "server_only",
            "serializer",
            "partition_by",
            "rows_per_file",
        ],
        deferred: &[],
        usage: "sink(\"path/to/file.json\", asset=report, serializer=\"json\")",
        topic: "sinks",
    },
    Signature {
        name: "partitions",
        decorator: false,
        positional: &["values"],
        keywords: &[],
        deferred: &[],
        usage: "partitions([\"a\", \"b\"])",
        topic: "partitions",
    },
    Signature {
        name: "partitions_from",
        decorator: false,
        positional: &["source"],
        keywords: &[],
        deferred: &[],
        usage: "partitions_from(upstream)",
        topic: "partitions",
    },
    Signature {
        name: "batches",
        decorator: false,
        positional: &["groups"],
        keywords: &["strict"],
        deferred: &[],
        usage: "batches([[\"r1\", \"r2\"], [\"r3\"]])",
        topic: "partitions",
    },
    Signature {
        name: "batches_by",
        decorator: false,
        positional: &["fn"],
        keywords: &["max_size"],
        deferred: &[],
        usage: "batches_by(region_of, max_size=20)",
        topic: "partitions",
    },
    Signature {
        name: "collect",
        decorator: false,
        positional: &["asset_fn"],
        keywords: &[],
        deferred: &[],
        usage: "collect(upstream)",
        topic: "partitions",
    },
    Signature {
        name: "asset_ref",
        decorator: false,
        positional: &["ref_string"],
        keywords: &[],
        deferred: &[],
        usage: "asset_ref(\"file.py:name\")",
        topic: "assets",
    },
    Signature {
        name: "Schedule",
        decorator: false,
        positional: &["cron"],
        keywords: &["max_failures", "timeout_seconds", "batch"],
        deferred: &[],
        usage: "Schedule(\"0 5 * * *\")",
        topic: "scheduling",
    },
];

/// How an argument is passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Passing {
    /// By position only (`partitions(values)`, the path of `@sink`).
    Positional,
    /// By keyword only (`inputs=`, `serializer=`).
    Keyword,
}

/// One argument of one barca call: the flat form of [`SIGNATURES`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Argument {
    /// The call as written in a pipeline: `asset`, `sink`, `partitions`, `Schedule`.
    pub call: &'static str,
    /// The argument's name in the Python signature.
    pub name: &'static str,
    pub passing: Passing,
}

/// Every argument of every barca call, in the order of [`SIGNATURES`]: positional arguments
/// first, then keywords in signature order. There is no "any other argument": a call with one
/// is rejected before anything else reads it.
pub fn arguments() -> impl Iterator<Item = Argument> {
    SIGNATURES.iter().flat_map(|sig| {
        let positional = sig.positional.iter().map(move |name| Argument {
            call: sig.name,
            name,
            passing: Passing::Positional,
        });
        let keywords = sig.keywords.iter().map(move |name| Argument {
            call: sig.name,
            name,
            passing: Passing::Keyword,
        });
        positional.chain(keywords)
    })
}

impl Signature {
    pub fn named(name: &str) -> Option<&'static Signature> {
        SIGNATURES.iter().find(|s| s.name == name)
    }

    /// `@asset` or `partitions()`.
    pub fn display(&self) -> String {
        if self.decorator {
            format!("@{}", self.name)
        } else {
            format!("{}()", self.name)
        }
    }

    /// "`@asset` accepts: `name`, `inputs`" or "`collect()` takes no keyword arguments".
    pub fn accepts(&self) -> String {
        if self.keywords.is_empty() {
            format!("{} takes no keyword arguments", self.display())
        } else {
            format!("{} accepts: {}", self.display(), self.keywords.join(", "))
        }
    }

    #[cfg(test)]
    /// The row of this call in the tables of the manual and the site.
    pub(crate) fn doc_row(&self) -> String {
        let keywords = if self.keywords.is_empty() {
            "none".to_string()
        } else {
            self.keywords
                .iter()
                .map(|k| format!("`{k}`"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let positional = match self.positional.len() {
            0 => "none",
            _ => "one",
        };
        format!("| `{}` | {positional} | {keywords} |", self.display())
    }

    /// The accepted keywords the user most likely meant (`input` -> `inputs`, `serialiser` ->
    /// `serializer`), by the one "did you mean" rule ([`barca_model::suggest::closest`]): the best
    /// match, or two that tie.
    pub fn closest(&self, unknown: &str) -> Vec<&'static str> {
        barca_model::suggest::closest(unknown, self.keywords.iter().copied())
    }
}

/// One argument a barca call does not take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Problem {
    /// Byte offset of the argument in the source, for the line number.
    pub offset: usize,
    /// What is wrong, ending with what the call accepts.
    pub message: String,
    /// What to do.
    pub fix: String,
}

pub(crate) fn check_call(call: &ast::ExprCall, sig: &Signature) -> Option<Problem> {
    let shown = sig.display();
    let see = format!("See `barca docs {}`.", sig.topic);
    let args = &call.arguments.args;
    let starred = args.iter().find(|a| matches!(a, Expr::Starred(_)));

    // Both node decorators and standalone sink declarations are resolved statically.
    let static_args = sig.decorator || sig.name == "sink";
    if static_args && let Some(star) = starred {
        return Some(Problem {
            offset: star.range().start().to_usize(),
            message: format!(
                "{shown} is called with `*` arguments. barca reads decorator arguments from \
                 the source without running it, so it cannot see what they are"
            ),
            fix: format!("Write the arguments out, like `{}`. {see}", sig.usage),
        });
    }
    // How many positional arguments. A helper called with `*values` is left alone: what it
    // receives is not in the source.
    if starred.is_none() && args.len() != sig.positional.len() {
        let takes = match sig.positional {
            [] => "takes keyword arguments only".to_string(),
            [only] => format!("takes one positional argument (`{only}`)"),
            many => format!("takes {} positional arguments", many.len()),
        };
        let given = match args.len() {
            0 => "none".to_string(),
            1 => "one".to_string(),
            n => n.to_string(),
        };
        let by_keyword = sig
            .positional
            .first()
            .filter(|_| args.is_empty())
            .and_then(|name| {
                call.arguments
                    .keywords
                    .iter()
                    .find(|kw| kw.arg.as_ref().is_some_and(|a| a.as_str() == *name))
                    .map(|kw| (*name, kw.range().start().to_usize()))
            });
        if let Some((name, offset)) = by_keyword {
            // `@sink(path="out.json")`, `partitions(values=[...])`: the value is there, under
            // the name the signature gives the positional argument.
            return Some(Problem {
                offset,
                message: format!(
                    "`{name}` is passed by keyword to {shown}, which takes it by position \
                     only. {}",
                    sig.accepts()
                ),
                fix: format!(
                    "Pass the value as the first argument, without `{name}=`, like `{}`. {see}",
                    sig.usage
                ),
            });
        }
        let offset = args
            .get(sig.positional.len())
            .map(|extra| extra.range().start())
            .unwrap_or(call.range().start())
            .to_usize();
        let fix = if args.len() < sig.positional.len() {
            format!("Write it like `{}`. {see}", sig.usage)
        } else if sig.keywords.is_empty() {
            format!(
                "Remove the extra argument: write it like `{}`. {see}",
                sig.usage
            )
        } else {
            format!(
                "Pass the extra argument by keyword, like `{}`, or remove it. {see}",
                sig.usage
            )
        };
        return Some(Problem {
            offset,
            message: format!(
                "{shown} {takes}, and is called with {given}. {}",
                sig.accepts()
            ),
            fix,
        });
    }

    for kw in call.arguments.keywords.iter() {
        let offset = kw.range().start().to_usize();
        let Some(name) = kw.arg.as_ref().map(|a| a.as_str()) else {
            if !static_args {
                continue; // a helper's `**options`: not in the source, left alone
            }
            return Some(Problem {
                offset,
                message: format!(
                    "{shown} is called with `**` arguments. barca reads decorator arguments \
                     from the source without running it, so it cannot see what they are. {}",
                    sig.accepts()
                ),
                fix: format!("Write the arguments out, like `{}`. {see}", sig.usage),
            });
        };
        if sig.keywords.contains(&name) || sig.deferred.contains(&name) {
            continue;
        }
        if sig.positional.contains(&name) {
            // The positional argument given twice: by position and by its name.
            return Some(Problem {
                offset,
                message: format!(
                    "`{name}` is passed by keyword to {shown}, which takes it by position \
                     only. {}",
                    sig.accepts()
                ),
                fix: format!(
                    "Remove `{name}=...`: the first argument is already `{name}`. Write it \
                     like `{}`. {see}",
                    sig.usage
                ),
            });
        }
        let guess = sig.closest(name);
        let meant = barca_model::suggest::did_you_mean(&guess, '`')
            .map(|m| format!(" {m}"))
            .unwrap_or_default();
        let fix = match guess.as_slice() {
            [g] => format!("Rename `{name}` to `{g}`, or remove it. {see}"),
            [a, b, ..] => format!("Rename `{name}` to `{a}` or `{b}`, or remove it. {see}"),
            [] if sig.keywords.is_empty() => {
                format!("Remove `{name}`: write it like `{}`. {see}", sig.usage)
            }
            [] => {
                format!("Remove `{name}`, or replace it with an argument {shown} accepts. {see}")
            }
        };
        return Some(Problem {
            offset,
            message: format!(
                "`{name}` is not an argument of {shown}.{meant} {}",
                sig.accepts()
            ),
            fix,
        });
    }
    None
}

/// Conservative static provenance for top-level Barca imports, including aliases.
/// Assignments, competing imports, globals, namespace reflection and writes to module
/// attributes invalidate provenance. No Python module is imported or executed.
/// Explicit competing bindings also prevent legacy bare-name discovery. Reflection alone
/// retains discovery candidates, while hashing and argument validation stay conservative.
#[derive(Debug, Default, Clone)]
pub struct BarcaNames {
    proven: std::collections::HashMap<String, &'static str>,
    candidates: std::collections::HashMap<String, &'static str>,
    bound: std::collections::HashSet<String>,
    /// Explicit writes affect the shared module object, regardless of import spelling.
    mutated_exports: std::collections::HashSet<&'static str>,
    /// Names imported from barca that a later star import may or may not have bound again:
    /// the name, with the export it was imported as, the offset of that star import and why
    /// barca cannot tell. Nothing else in the file rebinds them. Filled only when a project
    /// resolver was asked ([`Self::with_star_exports`]).
    shadowed: std::collections::HashMap<String, (&'static str, usize, StarDoubt)>,
    /// Names imported from barca that a later star import bound for certain to something of
    /// its module's own: the name, with the export it was imported as, the offset of that
    /// star import and the module's file. Filled like [`Self::shadowed`].
    taken: std::collections::HashMap<String, (&'static str, usize, String)>,
    /// The star imports that were read, by the offset of their statement.
    stars: std::collections::HashMap<usize, StarExports>,
}

/// What `from m import *` binds, read from the source of `m` without importing it
/// ([`star_exports`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StarExports {
    /// The names bound to anything that is not provably a barca export.
    pub(crate) names: Vec<String>,
    /// The names bound to a barca export, with the export (`"module"` for barca itself):
    /// `from barca import asset` in `m` makes `m`'s `asset` barca's.
    pub(crate) barca: Vec<(String, &'static str)>,
    /// The names `m` may or may not bind, each with where: inside an `if`, a `try` or a loop,
    /// by a `global` in a function, by a `del`, or as a submodule of the package `m`. Python
    /// binds such a name only when that code runs, which the source does not say.
    pub(crate) maybe: Vec<(String, MayBind)>,
    /// `m` sets a literal `__all__`: a name that is not listed is not bound, whatever else
    /// has it.
    pub(crate) literal_all: bool,
    /// The file of `m`, as an error names it. Filled in by the project resolver.
    pub(crate) file: String,
    /// `m` does not parse, and where: nothing else is filled in, and the star import counts
    /// as one that could not be read. Filled in by the project resolver.
    pub(crate) syntax_error: Option<String>,
    /// `m` parses and is not read, and why ([`star_refusal`]): nothing else is filled in, and
    /// the star import counts as one that could not be read. Filled in by the project
    /// resolver.
    pub(crate) refused: Option<StarRefusal>,
}

/// What in a module keeps barca from reading the names it binds, as an error names it
/// (`` `globals` ``, `a star import of its own`), and its line in the module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StarRefusal {
    pub(crate) what: String,
    pub(crate) line: usize,
    /// The barca names the module binds at its top level to something of its own (`def
    /// task`, `from invoke import task`): what its star import gives under such a name is
    /// not taken for barca's.
    pub(crate) own: Vec<String>,
}

/// Where a module may bind a name without the source saying whether it does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MayBind {
    /// A statement of the module, by its line.
    Line(usize),
    /// A submodule or subpackage of the package, by its file or directory: importing it
    /// binds its name on the package, whoever imports it.
    Submodule(String),
}

/// Why barca cannot tell whether a star import bound a name again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StarDoubt {
    /// What the star import binds could not be read.
    Unreadable,
    /// The module (`file`) does not parse: `problem` is where and why.
    SyntaxError { file: String, problem: String },
    /// The module (`file`) parses and is not read, for `what` on `line` of it.
    Refused {
        file: String,
        what: String,
        line: usize,
    },
    /// The module (`file`) may bind the name, at `at`.
    MayBind { file: String, at: MayBind },
    /// The module (`file`) binds the name, and the star import is inside a block of the
    /// importing file (`if`, `try`), which may not run.
    MayNotRun { file: String },
    /// The importing file never binds the name, and star imports are all that can: each one
    /// barca cannot answer for, by the offset of its statement, in source order, with why
    /// ([`Self::Refused`], [`Self::SyntaxError`], [`Self::Unreadable`] for a module that is
    /// not the project's, [`Self::MayNotRun`] for one in a block whose module binds the name
    /// to barca's).
    OnlyFrom(Vec<(usize, StarDoubt)>),
}

/// A barca name that a later star import may have bound again
/// ([`BarcaNames::shadowed_by_star`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Shadowed {
    /// The barca export the name would be.
    pub(crate) export: &'static str,
    /// The name in doubt, as the file wrote it (`task`, or `barca` for `@barca.task`).
    pub(crate) name: String,
    /// The offset of the star import.
    pub(crate) star: usize,
    pub(crate) doubt: StarDoubt,
}

pub(crate) fn exported_names() -> impl Iterator<Item = &'static str> {
    SIGNATURES.iter().map(|s| s.name).chain([
        "unsafe",
        "Always",
        "Manual",
        "parallel",
        "parallel_map",
    ])
}
fn exported(name: &str) -> Option<&'static str> {
    exported_names().find(|n| *n == name)
}

/// Only a single literal __all__ with no other reads/writes or namespace reflection
/// proves a project's star-export set. Computed/mutated sets stay unknown.
pub(crate) fn literal_star_exports(source: &str) -> Option<Vec<String>> {
    let parsed = ruff_python_parser::parse_module(source).ok()?;
    struct Safety {
        references: usize,
        uncertain: bool,
    }
    impl<'a> Visitor<'a> for Safety {
        fn visit_expr(&mut self, expr: &'a Expr) {
            let name = match expr {
                Expr::Name(n) => Some(n.id.as_str()),
                Expr::Attribute(a) => Some(a.attr.as_str()),
                _ => None,
            };
            if name == Some("__all__") {
                self.references += 1;
            }
            // A method of an object (`model.eval()`) is not the builtin.
            let method = matches!(expr, Expr::Attribute(a) if a.attr.as_str() == "eval"
                && !matches!(a.value.as_ref(), Expr::Name(n) if n.id.as_str() == "builtins"));
            if !method
                && name.is_some_and(|n| {
                    matches!(
                        n,
                        "globals"
                            | "locals"
                            | "vars"
                            | "exec"
                            | "eval"
                            | "__builtins__"
                            | "setattr"
                            | "delattr"
                    )
                })
            {
                self.uncertain = true;
            }
            if matches!(expr, Expr::StringLiteral(s) if s.value.to_str() == "__all__") {
                self.uncertain = true;
            }
            visitor::walk_expr(self, expr);
        }
        fn visit_except_handler(&mut self, handler: &'a ast::ExceptHandler) {
            let ast::ExceptHandler::ExceptHandler(h) = handler;
            if h.name.as_ref().is_some_and(|n| n.as_str() == "__all__") {
                self.uncertain = true;
            }
            visitor::walk_except_handler(self, handler);
        }
        fn visit_pattern(&mut self, pattern: &'a ast::Pattern) {
            let name = match pattern {
                ast::Pattern::MatchAs(p) => p.name.as_ref(),
                ast::Pattern::MatchStar(p) => p.name.as_ref(),
                ast::Pattern::MatchMapping(p) => p.rest.as_ref(),
                _ => None,
            };
            if name.is_some_and(|n| n.as_str() == "__all__") {
                self.uncertain = true;
            }
            visitor::walk_pattern(self, pattern);
        }
        fn visit_stmt(&mut self, stmt: &'a ast::Stmt) {
            match stmt {
                ast::Stmt::ImportFrom(i) => {
                    if i.names.iter().any(|a| {
                        matches!(
                            a.name.as_str(),
                            "*" | "__all__"
                                | "globals"
                                | "locals"
                                | "vars"
                                | "exec"
                                | "eval"
                                | "setattr"
                                | "delattr"
                        ) || a.asname.as_ref().is_some_and(|n| n.as_str() == "__all__")
                    }) {
                        self.uncertain = true;
                    }
                }
                ast::Stmt::FunctionDef(f) if f.name.as_str() == "__all__" => self.uncertain = true,
                ast::Stmt::ClassDef(c) if c.name.as_str() == "__all__" => self.uncertain = true,
                ast::Stmt::Import(i)
                    if i.names.iter().any(|a| {
                        a.name.as_str() == "__all__"
                            || a.asname.as_ref().is_some_and(|n| n.as_str() == "__all__")
                    }) =>
                {
                    self.uncertain = true
                }
                _ => {}
            }
            visitor::walk_stmt(self, stmt);
        }
    }
    let body = &parsed.syntax().body;
    let mut safety = Safety {
        references: 0,
        uncertain: false,
    };
    visitor::walk_body(&mut safety, body);
    if safety.uncertain || safety.references != 1 {
        return None;
    }
    // `builtins` under another name and a module named at run time reach `eval` and `exec`
    // as surely as their names do. `sys` does not count here, as `sys.modules` does not.
    if Reach::first(source, body, false).is_some() {
        return None;
    }
    let value = body.iter().find_map(|stmt| match stmt {
        ast::Stmt::Assign(a)
            if a.targets.len() == 1
                && matches!(&a.targets[0], Expr::Name(n) if n.id.as_str() == "__all__") =>
        {
            Some(a.value.as_ref())
        }
        ast::Stmt::AnnAssign(a)
            if matches!(a.target.as_ref(), Expr::Name(n) if n.id.as_str() == "__all__") => a.value.as_deref(),
        _ => None,
    })?;
    let elements = match value {
        Expr::List(l) => &l.elts,
        Expr::Tuple(t) => &t.elts,
        _ => return None,
    };
    elements
        .iter()
        .map(|e| match e {
            Expr::StringLiteral(s) => Some(s.value.to_str().to_string()),
            _ => None,
        })
        .collect()
}

/// What `from <this module> import *` binds, when the source says so without being run: the
/// names of a literal `__all__` ([`literal_star_exports`]), or, in a module that never
/// mentions `__all__`, every name bound at module scope that does not start with an
/// underscore, as Python has it. `None` when it cannot be read: a computed or mutated
/// `__all__`, namespace reflection, `sys.modules`, or a star import of its own of anything
/// but barca (what that binds is in another module): [`star_refusal`] says which.
///
/// A name is bound for certain only by a statement at the top level of the module, outside
/// any block: a `def`, a `class`, an assignment or an import ([`top_level_bindings`]). A name
/// that the module only may bind (inside an `if`, a `try` or a loop, by a `global` in a
/// function, deleted in a block) is in [`StarExports::maybe`]: whether the importing file's
/// name is still barca's afterwards is not something the source says (#1345).
pub(crate) fn star_exports(source: &str) -> Option<StarExports> {
    let parsed = ruff_python_parser::parse_module(source).ok()?;
    let body = &parsed.syntax().body;
    let listed = literal_star_exports(source);
    if listed.is_none() && refusal(source, body).is_some() {
        return None;
    }
    let bindings = top_level_bindings(body);
    let line_of = |index: usize, name: &str| {
        let offset = first_binding(&body[index], name);
        source[..offset.min(source.len())].matches('\n').count() + 1
    };
    let mut exports = StarExports {
        literal_all: listed.is_some(),
        ..StarExports::default()
    };
    match listed {
        // Python takes each listed name from the module, whatever binds it there, and fails
        // the import for one that is not there: a listed name is bound to something.
        Some(listed) => {
            for name in listed {
                match bindings.get(&name) {
                    Some(TopLevel::Barca(export)) => exports.barca.push((name, export)),
                    Some(TopLevel::Maybe(index)) => {
                        let at = MayBind::Line(line_of(*index, &name));
                        exports.maybe.push((name, at));
                    }
                    Some(TopLevel::Other | TopLevel::Unbound) | None => exports.names.push(name),
                }
            }
        }
        None => {
            let mut public: Vec<(&String, &TopLevel)> = bindings
                .iter()
                .filter(|(name, _)| !name.starts_with('_'))
                .collect();
            public.sort_unstable_by_key(|(name, _)| *name);
            for (name, binding) in public {
                match binding {
                    TopLevel::Barca(export) => exports.barca.push((name.clone(), export)),
                    TopLevel::Other => exports.names.push(name.clone()),
                    TopLevel::Maybe(index) => exports
                        .maybe
                        .push((name.clone(), MayBind::Line(line_of(*index, name)))),
                    TopLevel::Unbound => {}
                }
            }
        }
    }
    Some(exports)
}

/// Why [`star_exports`] does not read a module that parses, for the error to name: the
/// construct and its line. `None` for a module that is read, or does not parse.
pub(crate) fn star_refusal(source: &str) -> Option<StarRefusal> {
    let parsed = ruff_python_parser::parse_module(source).ok()?;
    if literal_star_exports(source).is_some() {
        return None;
    }
    refusal(source, &parsed.syntax().body)
}

/// What in a module without a literal `__all__` keeps its names from being read: namespace
/// reflection, a star import of its own of anything but barca, or an `__all__` that is not
/// one literal list. The first such construct other than `__all__` is the one named; a
/// literal `__all__` beside `globals()` is unreadable for the `globals()`.
fn refusal(source: &str, body: &[ast::Stmt]) -> Option<StarRefusal> {
    /// The first construct found with its offset, the statement that first mentions
    /// `__all__`, the innermost statement being visited and how deep it is nested.
    struct Refusal {
        found: Option<(String, usize)>,
        all: Option<usize>,
        stmt: usize,
        depth: usize,
    }
    impl Refusal {
        fn found(&mut self, what: String, at: usize) {
            self.found.get_or_insert((what, at));
        }
        fn all(&mut self) {
            self.all.get_or_insert(self.stmt);
        }
    }
    impl<'a> Visitor<'a> for Refusal {
        fn visit_expr(&mut self, expr: &'a Expr) {
            let at = expr.range().start().to_usize();
            match expr {
                Expr::Name(n) if n.id.as_str() == "__all__" => self.all(),
                Expr::Attribute(a) if a.attr.as_str() == "__all__" => self.all(),
                Expr::StringLiteral(s) if s.value.to_str() == "__all__" => {
                    self.found("the string `\"__all__\"`".to_string(), at)
                }
                Expr::Name(n) if REFLECTION.contains(&n.id.as_str()) => {
                    self.found(format!("`{}`", n.id), at)
                }
                Expr::Attribute(a) => {
                    let attr = a.attr.as_str();
                    let on = match a.value.as_ref() {
                        Expr::Name(n) => Some(n.id.as_str()),
                        _ => None,
                    };
                    // A method of an object (`model.eval()`, `net.modules()`) is neither the
                    // builtin `eval` nor `sys.modules`: only those change a module's names,
                    // and [`Reach`] finds them under every name `builtins` and `sys` go by.
                    let refused = !matches!(attr, "eval" | "modules") && REFLECTION.contains(&attr);
                    if refused {
                        let what = match on {
                            Some(on) => format!("`{on}.{attr}`"),
                            None => format!("`.{attr}`"),
                        };
                        self.found(what, a.attr.range().start().to_usize());
                    }
                }
                _ => {}
            }
            visitor::walk_expr(self, expr);
        }
        fn visit_stmt(&mut self, stmt: &'a ast::Stmt) {
            let at = stmt.range().start().to_usize();
            let (aliases, from): (&[ast::Alias], Option<&ast::StmtImportFrom>) = match stmt {
                // `from barca import *` at the top level binds barca's names to barca's
                // ([`top_level_bindings`]).
                ast::Stmt::ImportFrom(i) if self.depth == 0 && from_barca(i) => (&[], None),
                ast::Stmt::ImportFrom(i) => (&i.names[..], Some(i)),
                ast::Stmt::Import(i) => (&i.names[..], None),
                _ => (&[], None),
            };
            let outer = std::mem::replace(&mut self.stmt, at);
            if let ast::Stmt::Global(g) = stmt
                && g.names.iter().any(|n| n.as_str() == "__all__")
            {
                self.all();
            }
            self.depth += 1;
            for alias in aliases {
                let name = alias.name.as_str();
                let from_sys =
                    from.is_some_and(|i| i.level == 0 && i.module.as_deref() == Some("sys"));
                if name == "*" {
                    self.found("a star import of its own".to_string(), at);
                } else if name == "__all__"
                    || alias
                        .asname
                        .as_ref()
                        .is_some_and(|n| n.as_str() == "__all__")
                {
                    self.all();
                } else if from_sys && name == "modules" {
                    self.found("`sys.modules`".to_string(), at);
                } else if IMPORTED_REFLECTION.contains(&name) {
                    self.found(format!("`{name}`"), at);
                }
            }
            visitor::walk_stmt(self, stmt);
            self.depth -= 1;
            self.stmt = outer;
        }
    }
    let mut refusal = Refusal {
        found: None,
        all: None,
        stmt: 0,
        depth: 0,
    };
    visitor::walk_body(&mut refusal, body);
    let line_of = |offset: usize| source[..offset.min(source.len())].matches('\n').count() + 1;
    // The first of the two in the source is the one named.
    let found = [refusal.found, Reach::first(source, body, true)]
        .into_iter()
        .flatten()
        .min_by_key(|(_, at)| *at);
    let own = || {
        let bindings = top_level_bindings(body);
        let mut own: Vec<String> = exported_names()
            .chain(["barca"])
            .filter(|name| match bindings.get(*name) {
                Some(TopLevel::Other) => true,
                Some(TopLevel::Maybe(_)) => own_in_blocks(body, name),
                _ => false,
            })
            .map(str::to_string)
            .collect();
        own.sort_unstable();
        own
    };
    if let Some((what, at)) = found {
        return Some(StarRefusal {
            what,
            line: line_of(at),
            own: own(),
        });
    }
    // The statement that mentions `__all__` (#1363: not the first place the text is, which
    // can be a comment or a docstring). `__all__` bound by a `def`, a `class`, an
    // `except ... as` or a pattern is a name bound at module scope like any other, and the
    // statement is the one that binds it.
    let bound = || {
        body.iter()
            .find(|stmt| {
                BarcaNames::of(std::slice::from_ref(*stmt))
                    .bound
                    .contains("__all__")
            })
            .map(|stmt| first_binding(stmt, "__all__"))
    };
    let at = refusal.all.or_else(bound)?;
    Some(StarRefusal {
        what: "an `__all__` that is not set once to a literal list".to_string(),
        line: line_of(at),
        own: own(),
    })
}

/// The ways a module reaches the module object `builtins` or `sys` under another name
/// (#1363). [`refusal`] reads `builtins.<name>` and `sys.<name>` by the attribute's name;
/// through any of these `eval`, `exec` and `sys.modules` bind a name of the module with no
/// statement that names it:
///
/// - `.eval` or `.modules` on a name an import of the module gives `builtins` or `sys`
///   (`import builtins as b`, `from os import sys as s`), or on `sys` as an attribute of a
///   name `os` or `importlib` is imported as (`os.sys.modules`), or `os.path` or
///   `importlib.util` (`from os import path`; `path.sys.modules`);
/// - either module bound to another name: the value of an assignment or a walrus, what a
///   `for` iterates over, a parameter's default, what `with nullcontext(...) as` hands
///   back, the subject of a `match` with a case that captures (`B = builtins`,
///   `s = os.sys`, `for s in [sys]`). What happens to the name is not followed;
/// - `getattr` of either with a string literal that names what [`refusal`] refuses as an
///   attribute (`getattr(builtins, "exec")`, `getattr(sys, "modules")`);
/// - `__import__`, `import_module` imported from anywhere, an attribute of either name
///   (`importlib.import_module`) or `getattr(..., "__import__")`, called with a string
///   literal that names `builtins` or `sys`, as the module or as `package=`, or called
///   with `__name__`, which names this module. One use of such a call is read: an attribute
///   taken from it at once that is read on the module's name
///   (`__import__("sys").stdout` is `sys.stdout`; [`Reach::attribute_of_import`]).
///
/// Only what a module that loaded before could not have meant otherwise is refused. A name
/// `sys` or `builtins` that no import of the module binds, or that is a parameter, is the
/// module's own (`sys = control.tf(...)`); the module passed as an argument binds nothing
/// in the module (`mock.patch.object(sys, "argv", [])`, `type(sys)`), and neither does a
/// comparison; `getattr(sys, "frozen", False)` is `sys.frozen`. A dynamic import of a
/// module named at run time (`import_module(f"plugins.{name}")`) is not followed, and
/// neither is a module the source never names this way (`getattr(os, "sys")`, a frame's
/// `f_globals`): the manual states the limits.
struct Reach<'a> {
    source: &'a str,
    /// The names imports of this module give `builtins` and `sys`.
    builtins: Vec<&'a str>,
    sys: Vec<&'a str>,
    /// The names `import os` and `import importlib` give those modules: `os.sys` is `sys`.
    carriers: Vec<&'a str>,
    importers: Vec<&'a str>,
    /// Whether a way to `sys` counts: not beside a literal `__all__`, where `sys.modules`
    /// does not count either ([`literal_star_exports`]).
    count_sys: bool,
    /// The parameters of the functions and lambdas being visited: such a name is not the
    /// module an import bound.
    parameters: Vec<&'a str>,
    found: Option<(String, usize)>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reached {
    Builtins,
    Sys,
}

/// What `getattr(builtins, <literal>)` fetches that reaches a namespace: the names
/// [`refusal`] refuses as attributes of anything, and `eval`, which it refuses on
/// `builtins`. `"__import__"` is not one: `getattr(builtins, "__import__")` is
/// `builtins.__import__`, which is read, and a call of either is a dynamic import
/// ([`Reach::importer`]).
const BUILTINS_FETCHED: [&str; 8] = [
    "eval", "exec", "globals", "locals", "vars", "setattr", "delattr", "__dict__",
];

impl<'a> Reach<'a> {
    /// The first such construct of a module, as an error names it, with its offset.
    fn first(source: &'a str, body: &'a [ast::Stmt], count_sys: bool) -> Option<(String, usize)> {
        /// The names imports give `builtins`, `sys`, `os`, `importlib` and the two
        /// functions that import a module by name.
        struct Imported<'r, 'a>(&'r mut Reach<'a>);
        impl<'a> Visitor<'a> for Imported<'_, 'a> {
            fn visit_stmt(&mut self, stmt: &'a ast::Stmt) {
                let (aliases, from): (&'a [ast::Alias], bool) = match stmt {
                    ast::Stmt::Import(i) => (&i.names[..], false),
                    ast::Stmt::ImportFrom(i) => (&i.names[..], true),
                    _ => (&[], false),
                };
                // `from os import path` and `from importlib import util`: a submodule of
                // either has `sys` as `os` has (`path.sys`).
                let submodule = matches!(stmt, ast::Stmt::ImportFrom(i)
                    if i.level == 0 && matches!(i.module.as_deref(), Some("os" | "importlib")));
                for alias in aliases {
                    let name = alias.name.as_str();
                    let top = name.split('.').next().unwrap_or(name);
                    let local = alias.asname.as_ref().map_or(top, |n| n.as_str());
                    match name {
                        "builtins" => self.0.builtins.push(local),
                        "sys" => self.0.sys.push(local),
                        "import_module" | "__import__" if from => self.0.importers.push(local),
                        "path" | "util" if submodule => self.0.carriers.push(local),
                        _ if !from && matches!(top, "os" | "importlib") => {
                            self.0.carriers.push(local)
                        }
                        _ => {}
                    }
                }
                visitor::walk_stmt(self, stmt);
            }
        }
        let mut reach = Reach {
            source,
            builtins: Vec::new(),
            sys: Vec::new(),
            carriers: Vec::new(),
            importers: vec!["__import__"],
            count_sys,
            parameters: Vec::new(),
            found: None,
        };
        visitor::walk_body(&mut Imported(&mut reach), body);
        visitor::walk_body(&mut reach, body);
        reach.found
    }

    fn found(&mut self, what: String, at: usize) {
        if self.found.as_ref().is_none_or(|(_, first)| at < *first) {
            self.found = Some((what, at));
        }
    }

    /// `expr` as the source has it, for an error: on one line and short, or its last name.
    fn written(&self, expr: &Expr) -> String {
        let range = expr.range();
        let text = &self.source[range.start().to_usize()..range.end().to_usize()];
        match expr {
            Expr::Attribute(a) if text.contains('\n') || text.len() > 60 => format!(".{}", a.attr),
            _ if text.contains('\n') || text.len() > 60 => "...".to_string(),
            _ => text.to_string(),
        }
    }

    fn counted(&self, reached: Reached) -> Option<Reached> {
        (reached == Reached::Builtins || self.count_sys).then_some(reached)
    }

    /// Whether `expr`, where it is read, is the module `builtins` or `sys` under a name an
    /// import of this module gave it.
    fn module(&self, expr: &Expr) -> Option<Reached> {
        let own = |name: &str| self.parameters.contains(&name);
        let reached = match expr {
            Expr::Name(n) if !n.ctx.is_load() || own(n.id.as_str()) => return None,
            Expr::Name(n) if self.builtins.contains(&n.id.as_str()) => Reached::Builtins,
            Expr::Name(n) if self.sys.contains(&n.id.as_str()) => Reached::Sys,
            Expr::Attribute(a) if a.ctx.is_load() && a.attr.as_str() == "sys" => {
                // `os.sys`, `os.path.sys`, `importlib.util.sys`.
                let mut root = a.value.as_ref();
                while let Expr::Attribute(inner) = root {
                    root = inner.value.as_ref();
                }
                match root {
                    Expr::Name(n) if self.carriers.contains(&n.id.as_str()) && !own(&n.id) => {
                        Reached::Sys
                    }
                    _ => return None,
                }
            }
            _ => return None,
        };
        self.counted(reached)
    }

    /// The same for `.eval` and `.modules`, which the names `builtins` and `sys` have had
    /// refused whatever binds them.
    fn named(&self, expr: &Expr) -> Option<Reached> {
        match expr {
            Expr::Name(n) if n.id.as_str() == "builtins" => self.counted(Reached::Builtins),
            Expr::Name(n) if n.id.as_str() == "sys" => self.counted(Reached::Sys),
            _ => self.module(expr),
        }
    }

    /// Whether `expr` is a function that imports the module it is given the name of.
    fn importer(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Name(n) => self.importers.contains(&n.id.as_str()),
            Expr::Attribute(a) => matches!(a.attr.as_str(), "import_module" | "__import__"),
            // `getattr(builtins, "__import__")` is `builtins.__import__`.
            Expr::Call(call) if self.getattr(call) => matches!(
                &call.arguments.args[..],
                [_, Expr::StringLiteral(name), ..]
                    if matches!(name.value.to_str(), "import_module" | "__import__")
            ),
            _ => false,
        }
    }

    /// Whether `call` is a call of the builtin `getattr`.
    fn getattr(&self, call: &ast::ExprCall) -> bool {
        matches!(call.func.as_ref(), Expr::Name(n) if n.id.as_str() == "getattr")
            && !self.parameters.contains(&"getattr")
    }

    /// `__import__("sys").stdout`, `importlib.import_module("builtins").len`: an attribute,
    /// read at once, of a dynamic import of exactly `sys` or `builtins` by a string
    /// literal. It is `sys.stdout`, which is read; `.modules` and what `getattr` may not
    /// fetch from `builtins` are not, and neither is the module used in any other way (bound
    /// to a name, passed on, subscripted, left as a statement).
    fn attribute_of_import(&self, attribute: &ast::ExprAttribute) -> bool {
        let Expr::Call(call) = attribute.value.as_ref() else {
            return false;
        };
        if !self.importer(&call.func) {
            return false;
        }
        let arguments = &call.arguments;
        let named = |k: &&ast::Keyword| k.arg.as_ref().is_some_and(|a| a == "name");
        let module = arguments
            .args
            .first()
            .or_else(|| arguments.keywords.iter().find(named).map(|k| &k.value));
        let attr = attribute.attr.as_str();
        match module {
            Some(Expr::StringLiteral(module)) => match module.value.to_str() {
                "sys" => attr != "modules",
                "builtins" => !BUILTINS_FETCHED.contains(&attr),
                _ => false,
            },
            _ => false,
        }
    }

    /// Whether a case of `pattern` binds what is matched, or a part of it, to a name.
    fn captures(pattern: &ast::Pattern) -> bool {
        match pattern {
            ast::Pattern::MatchAs(p) => p.name.is_some(),
            ast::Pattern::MatchStar(p) => p.name.is_some(),
            ast::Pattern::MatchOr(p) => p.patterns.iter().any(Self::captures),
            ast::Pattern::MatchSequence(p) => p.patterns.iter().any(Self::captures),
            _ => false,
        }
    }

    /// `value` is bound to a name: the module in it, alone or in a display or a conditional,
    /// is then under that name. A call's arguments and an attribute's object are not.
    fn bound(&mut self, value: &Expr) {
        match value {
            Expr::Tuple(t) => t.elts.iter().for_each(|e| self.bound(e)),
            Expr::List(l) => l.elts.iter().for_each(|e| self.bound(e)),
            Expr::Set(s) => s.elts.iter().for_each(|e| self.bound(e)),
            Expr::Dict(d) => d.items.iter().for_each(|item| self.bound(&item.value)),
            Expr::Starred(s) => self.bound(&s.value),
            Expr::If(i) => {
                self.bound(&i.body);
                self.bound(&i.orelse);
            }
            Expr::BoolOp(b) => b.values.iter().for_each(|e| self.bound(e)),
            _ => {
                if self.module(value).is_some() {
                    let written = self.written(value);
                    let at = value.range().start().to_usize();
                    self.found(format!("`{written}` bound to another name"), at);
                }
            }
        }
    }

    fn defaults(&mut self, parameters: &ast::Parameters) {
        for parameter in parameters.iter_non_variadic_params() {
            if let Some(default) = parameter.default.as_deref() {
                self.bound(default);
            }
        }
    }

    /// A call of a function that imports a module by name: of `builtins` or `sys`, or of
    /// this module.
    fn dynamic_import(&mut self, call: &ast::ExprCall) {
        let arguments = &call.arguments;
        let keyword = |name: &str| {
            let named = |k: &&ast::Keyword| k.arg.as_ref().is_some_and(|a| a == name);
            arguments.keywords.iter().find(named).map(|k| &k.value)
        };
        let at = call.range().start().to_usize();
        let module = arguments.args.first().or_else(|| keyword("name"));
        let package = keyword("package").or_else(|| arguments.args.get(1));
        let count_sys = self.count_sys;
        let refused = |top: &str| top == "builtins" || (top == "sys" && count_sys);
        fn top(literal: &ast::ExprStringLiteral) -> &str {
            let text = literal.value.to_str();
            text.split('.').next().unwrap_or(text)
        }
        match module {
            Some(Expr::StringLiteral(module)) if !module.value.to_str().starts_with('.') => {
                let top = top(module);
                if refused(top) {
                    self.found(format!("a dynamic import of `{top}`"), at);
                }
                return;
            }
            Some(Expr::Name(n)) if n.id.as_str() == "__name__" && self.count_sys => {
                let what = "a dynamic import of the module itself (`__name__`)";
                self.found(what.to_string(), at);
            }
            _ => {}
        }
        // `import_module(".", package="sys")` is `sys`.
        if let Some(Expr::StringLiteral(package)) = package {
            let top = top(package);
            if refused(top) {
                self.found(format!("a dynamic import of `{top}`"), at);
            }
        }
    }
}

impl<'a> Visitor<'a> for Reach<'a> {
    fn visit_stmt(&mut self, stmt: &'a ast::Stmt) {
        match stmt {
            ast::Stmt::Assign(a) => self.bound(&a.value),
            ast::Stmt::AnnAssign(a) => {
                if let Some(value) = a.value.as_deref() {
                    self.bound(value);
                }
            }
            ast::Stmt::AugAssign(a) => self.bound(&a.value),
            ast::Stmt::For(f) => self.bound(&f.iter),
            // `with contextlib.nullcontext(sys) as s`: the one context manager that hands
            // back what it is given. Any other call only takes the module as an argument
            // (`with mock.patch.object(sys, "argv", []) as m`).
            ast::Stmt::With(w) => {
                for item in w.items.iter().filter(|item| item.optional_vars.is_some()) {
                    if let Expr::Call(call) = &item.context_expr
                        && match call.func.as_ref() {
                            Expr::Name(n) => n.id.as_str() == "nullcontext",
                            Expr::Attribute(a) => a.attr.as_str() == "nullcontext",
                            _ => false,
                        }
                    {
                        let arguments = &call.arguments;
                        let named =
                            |k: &&ast::Keyword| k.arg.as_ref().is_some_and(|a| a == "enter_result");
                        let given = arguments
                            .args
                            .first()
                            .or_else(|| arguments.keywords.iter().find(named).map(|k| &k.value));
                        if let Some(given) = given {
                            self.bound(given);
                        }
                    }
                }
            }
            // `match sys:` with a case that captures (`case s:`).
            ast::Stmt::Match(m) => {
                if m.cases.iter().any(|case| Self::captures(&case.pattern)) {
                    self.bound(&m.subject);
                }
            }
            ast::Stmt::FunctionDef(f) => {
                self.defaults(&f.parameters);
                let outer = self.parameters.len();
                self.parameters
                    .extend(f.parameters.iter().map(|p| p.name().as_str()));
                visitor::walk_stmt(self, stmt);
                self.parameters.truncate(outer);
                return;
            }
            _ => {}
        }
        visitor::walk_stmt(self, stmt);
    }

    fn visit_expr(&mut self, expr: &'a Expr) {
        match expr {
            Expr::Call(call) if self.importer(&call.func) => self.dynamic_import(call),
            // `getattr(sys, "frozen", False)` is `sys.frozen`, and `getattr(sys, "modules")`
            // is `sys.modules`.
            Expr::Call(call) if self.getattr(call) => {
                if let [object, Expr::StringLiteral(name), ..] = &call.arguments.args[..]
                    && let Some(reached) = self.module(object)
                {
                    let name = name.value.to_str();
                    let fetched = match reached {
                        Reached::Builtins => BUILTINS_FETCHED.contains(&name),
                        Reached::Sys => name == "modules",
                    };
                    if fetched {
                        let object = self.written(object);
                        let at = expr.range().start().to_usize();
                        self.found(format!("`getattr({object}, \"{name}\")`"), at);
                    }
                }
            }
            // `__import__("sys").stdout` is `sys.stdout`: the call is not visited as a
            // dynamic import, what it is called with is.
            Expr::Attribute(a) if self.attribute_of_import(a) => {
                if let Expr::Call(call) = a.value.as_ref() {
                    self.visit_expr(&call.func);
                    visitor::walk_arguments(self, &call.arguments);
                }
                return;
            }
            Expr::Attribute(a) => {
                if matches!(
                    (self.named(&a.value), a.attr.as_str()),
                    (Some(Reached::Builtins), "eval") | (Some(Reached::Sys), "modules")
                ) {
                    let what = format!("`{}`", self.written(expr));
                    self.found(what, a.attr.range().start().to_usize());
                }
            }
            Expr::Named(walrus) => self.bound(&walrus.value),
            Expr::ListComp(ast::ExprListComp { generators, .. })
            | Expr::SetComp(ast::ExprSetComp { generators, .. })
            | Expr::DictComp(ast::ExprDictComp { generators, .. })
            | Expr::Generator(ast::ExprGenerator { generators, .. }) => {
                generators.iter().for_each(|g| self.bound(&g.iter));
            }
            Expr::Lambda(lambda) => {
                let outer = self.parameters.len();
                if let Some(parameters) = lambda.parameters.as_deref() {
                    self.defaults(parameters);
                    self.parameters
                        .extend(parameters.iter().map(|p| p.name().as_str()));
                }
                visitor::walk_expr(self, expr);
                self.parameters.truncate(outer);
                return;
            }
            _ => {}
        }
        visitor::walk_expr(self, expr);
    }
}

/// The names that reach a module's namespace without a statement that binds a name, as a
/// name or as an attribute of anything (`builtins.exec`, `self.__dict__`). `eval` and
/// `modules` as attributes are narrower ([`refusal`]).
const REFLECTION: [&str; 9] = [
    "globals",
    "locals",
    "vars",
    "exec",
    "eval",
    "__builtins__",
    "__dict__",
    "setattr",
    "delattr",
];

/// The same, as names an import can bind (`from builtins import exec`).
const IMPORTED_REFLECTION: [&str; 7] = [
    "globals", "locals", "vars", "exec", "eval", "setattr", "delattr",
];

/// `from barca import ...`.
fn from_barca(import: &ast::StmtImportFrom) -> bool {
    import.level == 0
        && import
            .module
            .as_ref()
            .is_some_and(|m| m.as_str() == "barca")
}

/// What a module's own statements leave a name bound to once the module has run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TopLevel {
    /// A barca export, imported from barca at the top level (`"module"` for barca itself).
    Barca(&'static str),
    /// Something of the module's own: a `def`, a `class`, an assignment, another import.
    Other,
    /// Deleted at the top level.
    Unbound,
    /// Bound or unbound by code that may not run; the index of the first such statement of
    /// the module's body.
    Maybe(usize),
}

/// The names a module's body binds, each with what it is bound to in the end.
///
/// Only a statement at the top level, outside any block, is certain to run: a `def`, a
/// `class`, an assignment to a plain name, an import, a `del`. The last of them decides the
/// name. Everything else that may bind a name makes it uncertain, however it is bound before:
/// a statement inside an `if`, a `try`, a loop or a `with`, a loop variable, an `except ... as`
/// name, a walrus, a `global` in a function (which may be called at any time), an attribute
/// assignment (`name.x = ...`), when it comes after the last certain statement, or anywhere
/// for a function. `name = name` and a bare annotation (`name: int`) bind nothing new.
fn top_level_bindings(body: &[ast::Stmt]) -> std::collections::HashMap<String, TopLevel> {
    use ast::Stmt;
    use std::collections::HashMap;

    /// The plain names an assignment target binds.
    fn targets<'a>(target: &'a Expr, into: &mut Vec<&'a str>) {
        match target {
            Expr::Name(n) => into.push(n.id.as_str()),
            Expr::Tuple(t) => t.elts.iter().for_each(|e| targets(e, into)),
            Expr::List(l) => l.elts.iter().for_each(|e| targets(e, into)),
            Expr::Starred(s) => targets(&s.value, into),
            _ => {}
        }
    }
    let same_name = |target: &Expr, value: &Expr| matches!((target, value), (Expr::Name(t), Expr::Name(v)) if t.id == v.id);

    let mut last: HashMap<String, TopLevel> = HashMap::new();
    // The first uncertain statement since the name's last certain one.
    let mut since: HashMap<String, usize> = HashMap::new();
    // The first function or class that may bind the name whenever it is called.
    let mut any_time: HashMap<String, usize> = HashMap::new();
    for (index, stmt) in body.iter().enumerate() {
        // `None`: the statement names the name and binds nothing new.
        let mut certain: Vec<(&str, Option<TopLevel>)> = Vec::new();
        let mut own_scope = false;
        match stmt {
            Stmt::FunctionDef(f) => {
                certain.push((f.name.as_str(), Some(TopLevel::Other)));
                own_scope = true;
            }
            Stmt::ClassDef(c) => {
                certain.push((c.name.as_str(), Some(TopLevel::Other)));
                own_scope = true;
            }
            Stmt::Assign(a) => {
                if let [target] = &a.targets[..]
                    && same_name(target, &a.value)
                {
                    let mut names = Vec::new();
                    targets(target, &mut names);
                    certain.extend(names.into_iter().map(|n| (n, None)));
                } else {
                    let mut names = Vec::new();
                    a.targets.iter().for_each(|t| targets(t, &mut names));
                    certain.extend(names.into_iter().map(|n| (n, Some(TopLevel::Other))));
                }
            }
            Stmt::AnnAssign(a) => {
                if let Expr::Name(n) = a.target.as_ref() {
                    let bound = a
                        .value
                        .as_deref()
                        .filter(|value| !same_name(&a.target, value))
                        .map(|_| TopLevel::Other);
                    certain.push((n.id.as_str(), bound));
                }
            }
            Stmt::AugAssign(a) => {
                if let Expr::Name(n) = a.target.as_ref() {
                    certain.push((n.id.as_str(), Some(TopLevel::Other)));
                }
            }
            Stmt::TypeAlias(t) => {
                if let Expr::Name(n) = t.name.as_ref() {
                    certain.push((n.id.as_str(), Some(TopLevel::Other)));
                }
            }
            Stmt::Delete(d) => {
                // `del task`, `del (task, other)`, `del [task]`.
                let mut names = Vec::new();
                d.targets.iter().for_each(|t| targets(t, &mut names));
                certain.extend(names.into_iter().map(|n| (n, Some(TopLevel::Unbound))));
            }
            Stmt::Import(imp) => {
                for alias in &imp.names {
                    let local = match &alias.asname {
                        Some(asname) => asname.as_str(),
                        None => alias.name.as_str().split('.').next().unwrap_or(""),
                    };
                    let bound = if alias.name.as_str() == "barca" {
                        TopLevel::Barca("module")
                    } else {
                        TopLevel::Other
                    };
                    certain.push((local, Some(bound)));
                }
            }
            Stmt::ImportFrom(imp) => {
                let from_barca = from_barca(imp);
                for alias in &imp.names {
                    if alias.name.as_str() == "*" {
                        // Every name the frontend knows barca exports, bound to barca's.
                        if from_barca {
                            certain.extend(exported_names().map(|n| (n, Some(TopLevel::Barca(n)))));
                        }
                        continue;
                    }
                    let local = alias
                        .asname
                        .as_ref()
                        .map_or(alias.name.as_str(), |n| n.as_str());
                    let bound = match exported(alias.name.as_str()) {
                        Some(export) if from_barca => TopLevel::Barca(export),
                        _ => TopLevel::Other,
                    };
                    certain.push((local, Some(bound)));
                }
            }
            _ => {}
        }
        // Everything the statement may bind, by the rule a pipeline file's own names are
        // read with.
        for name in BarcaNames::of(std::slice::from_ref(stmt)).bound {
            if certain.iter().any(|(n, _)| *n == name) {
                continue;
            }
            if own_scope {
                any_time.entry(name).or_insert(index);
            } else {
                since.entry(name).or_insert(index);
            }
        }
        for (name, bound) in certain {
            if let Some(bound) = bound {
                last.insert(name.to_string(), bound);
                since.remove(name);
            }
        }
    }
    for (name, index) in any_time.into_iter().chain(since) {
        last.entry(name)
            .and_modify(|bound| match bound {
                TopLevel::Maybe(first) => *first = (*first).min(index),
                other => *other = TopLevel::Maybe(index),
            })
            .or_insert(TopLevel::Maybe(index));
    }
    last
}

/// Whether a module that only may bind `name` ([`TopLevel::Maybe`]) binds it to something of
/// its own whichever way it runs: every statement that binds the name is at module level,
/// alone or inside a `try` (its `except`, `else` and `finally` too), an `if` or a `with`,
/// and none of them binds it to barca's (`try: from invoke import task` /
/// `except ImportError: task = None`). A name bound in a loop, by a function (`global`) or a
/// class, deleted, or imported from barca in any branch is not: it may be barca's.
fn own_in_blocks(body: &[ast::Stmt], name: &str) -> bool {
    /// Whether an `as` target binds `name`.
    fn target(expr: &Expr, name: &str) -> bool {
        match expr {
            Expr::Name(n) => n.id.as_str() == name,
            Expr::Tuple(t) => t.elts.iter().any(|e| target(e, name)),
            Expr::List(l) => l.elts.iter().any(|e| target(e, name)),
            Expr::Starred(s) => target(&s.value, name),
            _ => false,
        }
    }
    /// The statements of the module with the blocks of `try`, `if` and `with` opened;
    /// `false` when an `except ... as` or a `with ... as` binds the name.
    fn flat<'a>(body: &'a [ast::Stmt], name: &str, into: &mut Vec<&'a ast::Stmt>) -> bool {
        body.iter().all(|stmt| match stmt {
            ast::Stmt::If(i) => {
                flat(&i.body, name, into)
                    && i.elif_else_clauses
                        .iter()
                        .all(|clause| flat(&clause.body, name, into))
            }
            ast::Stmt::Try(t) => {
                flat(&t.body, name, into)
                    && t.handlers.iter().all(|handler| {
                        let ast::ExceptHandler::ExceptHandler(h) = handler;
                        h.name.as_ref().is_none_or(|n| n.as_str() != name)
                            && flat(&h.body, name, into)
                    })
                    && flat(&t.orelse, name, into)
                    && flat(&t.finalbody, name, into)
            }
            ast::Stmt::With(w) => {
                let bound = |item: &ast::WithItem| {
                    item.optional_vars
                        .as_deref()
                        .is_some_and(|vars| target(vars, name))
                };
                !w.items.iter().any(bound) && flat(&w.body, name, into)
            }
            _ => {
                into.push(stmt);
                true
            }
        })
    }
    let mut statements = Vec::new();
    if !flat(body, name, &mut statements) {
        return false;
    }
    let mut bound = false;
    for stmt in statements {
        match top_level_bindings(std::slice::from_ref(stmt)).get(name) {
            None => {}
            Some(TopLevel::Other) => bound = true,
            Some(TopLevel::Barca(_) | TopLevel::Unbound | TopLevel::Maybe(_)) => return false,
        }
    }
    bound
}

/// The offset of the innermost statement of `stmt` that may bind `name`, the first in source
/// order; of an `except ... as name` clause when that is what binds it.
fn first_binding(stmt: &ast::Stmt, name: &str) -> usize {
    struct First<'n> {
        name: &'n str,
        at: Option<usize>,
        found: bool,
    }
    impl<'a> Visitor<'a> for First<'_> {
        fn visit_stmt(&mut self, stmt: &'a ast::Stmt) {
            if !self.found
                && BarcaNames::of(std::slice::from_ref(stmt))
                    .bound
                    .contains(self.name)
            {
                self.at = Some(stmt.range().start().to_usize());
                visitor::walk_stmt(self, stmt);
                self.found = true;
            }
        }
        fn visit_except_handler(&mut self, handler: &'a ast::ExceptHandler) {
            let ast::ExceptHandler::ExceptHandler(h) = handler;
            if !self.found && h.name.as_ref().is_some_and(|n| n.as_str() == self.name) {
                self.at = Some(h.range().start().to_usize());
                self.found = true;
            }
            visitor::walk_except_handler(self, handler);
        }
    }
    let mut first = First {
        name,
        at: None,
        found: false,
    };
    first.visit_stmt(stmt);
    first.at.unwrap_or_else(|| stmt.range().start().to_usize())
}

impl BarcaNames {
    #[cfg(test)]
    pub fn contains(&self, name: &str) -> bool {
        self.proven.contains_key(name)
    }

    /// A positively imported Barca export, with qualified/aliased spelling resolved.
    pub(crate) fn resolve(&self, expr: &Expr) -> Option<&'static str> {
        match expr {
            Expr::Name(n) => self
                .proven
                .get(n.id.as_str())
                .copied()
                .filter(|n| *n != "module"),
            Expr::Attribute(a) => {
                let Expr::Name(n) = a.value.as_ref() else {
                    return None;
                };
                (self.proven.get(n.id.as_str()) == Some(&"module"))
                    .then(|| exported(a.attr.as_str()))
                    .flatten()
                    .filter(|name| !self.mutated_exports.contains(name))
            }
            _ => None,
        }
    }

    /// Whether a call of any of `exports` could be barca's without barca being able to tell:
    /// the module's export was reassigned (`barca.partitions = other`). Such a value is left
    /// unread rather than refused, as an argument check leaves such a call alone.
    pub(crate) fn uncertain(&self, exports: &[&str]) -> bool {
        exports.iter().any(|e| self.mutated_exports.contains(e))
    }

    /// Compatibility for bare names in source snippets with no competing binding.
    pub(crate) fn recognized(&self, expr: &Expr) -> Option<&'static str> {
        self.resolve(expr)
            .or_else(|| match expr {
                Expr::Name(n) => self
                    .candidates
                    .get(n.id.as_str())
                    .copied()
                    .filter(|n| *n != "module"),
                Expr::Attribute(a) => {
                    let Expr::Name(n) = a.value.as_ref() else {
                        return None;
                    };
                    (self.candidates.get(n.id.as_str()) == Some(&"module"))
                        .then(|| exported(a.attr.as_str()))
                        .flatten()
                        .filter(|name| !self.mutated_exports.contains(name))
                }
                _ => None,
            })
            .or_else(|| {
                let Expr::Name(n) = expr else { return None };
                (!self.bound.contains(n.id.as_str()))
                    .then(|| exported(n.id.as_str()))
                    .flatten()
            })
    }

    /// Function-local stores/parameters/imports cannot stand for module exports.
    pub(crate) fn in_function(&self, func: &ast::StmtFunctionDef) -> Self {
        struct Locals(std::collections::HashSet<String>);
        impl<'a> Visitor<'a> for Locals {
            fn visit_parameter(&mut self, p: &'a ast::Parameter) {
                self.0.insert(p.name.to_string());
            }
            fn visit_expr(&mut self, e: &'a Expr) {
                if let Expr::Name(n) = e
                    && !n.ctx.is_load()
                {
                    self.0.insert(n.id.to_string());
                }
                visitor::walk_expr(self, e);
            }
            fn visit_stmt(&mut self, s: &'a ast::Stmt) {
                match s {
                    ast::Stmt::FunctionDef(f) => {
                        self.0.insert(f.name.to_string());
                        return;
                    }
                    ast::Stmt::ClassDef(c) => {
                        self.0.insert(c.name.to_string());
                        return;
                    }
                    ast::Stmt::Import(i) => {
                        for a in &i.names {
                            self.0.insert(
                                a.asname
                                    .as_ref()
                                    .map_or_else(
                                        || a.name.as_str().split('.').next().unwrap_or(""),
                                        |n| n.as_str(),
                                    )
                                    .to_string(),
                            );
                        }
                    }
                    ast::Stmt::ImportFrom(i) => {
                        for a in &i.names {
                            self.0.insert(
                                a.asname
                                    .as_ref()
                                    .map_or(a.name.as_str(), |n| n.as_str())
                                    .to_string(),
                            );
                        }
                    }
                    _ => {}
                }
                visitor::walk_stmt(self, s);
            }
            fn visit_except_handler(&mut self, handler: &'a ast::ExceptHandler) {
                let ast::ExceptHandler::ExceptHandler(h) = handler;
                if let Some(n) = &h.name {
                    self.0.insert(n.to_string());
                }
                visitor::walk_except_handler(self, handler);
            }
            fn visit_pattern(&mut self, p: &'a ast::Pattern) {
                match p {
                    ast::Pattern::MatchAs(p) => {
                        if let Some(n) = &p.name {
                            self.0.insert(n.to_string());
                        }
                    }
                    ast::Pattern::MatchStar(p) => {
                        if let Some(n) = &p.name {
                            self.0.insert(n.to_string());
                        }
                    }
                    ast::Pattern::MatchMapping(p) => {
                        if let Some(n) = &p.rest {
                            self.0.insert(n.to_string());
                        }
                    }
                    _ => {}
                }
                visitor::walk_pattern(self, p);
            }
        }
        let mut locals = Locals(Default::default());
        locals.visit_parameters(&func.parameters);
        visitor::walk_body(&mut locals, &func.body);
        let mut scoped = self.clone();
        scoped.proven.retain(|n, _| !locals.0.contains(n));
        scoped.candidates.retain(|n, _| !locals.0.contains(n));
        scoped.shadowed.retain(|n, _| !locals.0.contains(n));
        scoped.bound.extend(locals.0);
        scoped
    }

    pub fn of(body: &[ast::Stmt]) -> Self {
        Self::build(body, |_| None, false)
    }

    /// A project resolver can prove a star import's finite export set without importing it.
    /// A name that only a star import the resolver could not read keeps from being barca's
    /// is remembered ([`Self::node_decorator_shadowed_by_star`]), so that the caller can say so instead of
    /// leaving a decorated function out in silence (#1345).
    pub(crate) fn with_star_exports(
        body: &[ast::Stmt],
        exports: impl Fn(&ast::StmtImportFrom) -> Option<StarExports>,
    ) -> Self {
        Self::build(body, exports, true)
    }

    /// A decorator that would make a node (`@asset`, `@sensor`, `@task`, bare, called or as
    /// `barca.asset`) but for a later star import that may have bound its name again: barca
    /// could not read what the star import binds, or the module only may bind the name.
    pub(crate) fn node_decorator_shadowed_by_star(&self, decorator: &Expr) -> Option<Shadowed> {
        let callee = match decorator {
            Expr::Call(call) => call.func.as_ref(),
            other => other,
        };
        self.shadowed_by_star(callee)
            .filter(|shadowed| matches!(shadowed.export, "asset" | "sensor" | "task"))
    }

    /// A name (`partitions`, or `barca.partitions`) that would be a barca export but for a
    /// later star import that may have bound it, or the module's name, again. Any export:
    /// a helper read as somebody else's function changes what the node is as much as a
    /// decorator does (an asset without its partitions, a group that is not declared).
    pub(crate) fn shadowed_by_star(&self, expr: &Expr) -> Option<Shadowed> {
        let (name, attribute) = match expr {
            Expr::Name(name) => (name.id.as_str(), None),
            Expr::Attribute(attribute) => {
                let Expr::Name(module) = attribute.value.as_ref() else {
                    return None;
                };
                (module.id.as_str(), Some(attribute.attr.as_str()))
            }
            _ => return None,
        };
        let (export, star, doubt) = self.shadowed.get(name)?;
        let export = match (*export, attribute) {
            ("module", Some(attribute)) => exported(attribute)?,
            ("module", None) | (_, Some(_)) => return None,
            (export, None) => export,
        };
        Some(Shadowed {
            export,
            name: name.to_string(),
            star: *star,
            doubt: doubt.clone(),
        })
    }

    /// A name that was barca's `export` until a star import the file runs at its top level
    /// bound it to something of its module's own: the export, the name as the file wrote it
    /// (`c` after `from barca import collect as c`), the star import's offset and the
    /// module's file. The name is the module's, as after an import by name; this is for
    /// an error that would otherwise tell the user to write what they wrote.
    pub(crate) fn taken_by_star<'e>(
        &self,
        expr: &'e Expr,
    ) -> Option<(&'static str, &'e str, usize, &str)> {
        let Expr::Name(name) = expr else {
            return None;
        };
        let (export, star, file) = self.taken.get(name.id.as_str())?;
        Some((export, name.id.as_str(), *star, file))
    }

    /// The first name in doubt ([`Self::shadowed_by_star`]) anywhere inside `expr`, with its
    /// offset.
    pub(crate) fn first_shadowed_in(&self, expr: &Expr) -> Option<(usize, Shadowed)> {
        struct First<'n> {
            names: &'n BarcaNames,
            found: Option<(usize, Shadowed)>,
        }
        impl<'a> Visitor<'a> for First<'_> {
            fn visit_expr(&mut self, expr: &'a Expr) {
                if self.found.is_some() {
                    return;
                }
                if let Some(shadowed) = self.names.shadowed_by_star(expr) {
                    self.found = Some((expr.range().start().to_usize(), shadowed));
                    return;
                }
                visitor::walk_expr(self, expr);
            }
        }
        if self.shadowed.is_empty() {
            return None;
        }
        let mut first = First {
            names: self,
            found: None,
        };
        first.visit_expr(expr);
        first.found
    }

    /// The first call in `body` of a name in doubt that is one of `exports`, with its offset.
    pub(crate) fn first_shadowed_call(
        &self,
        body: &[ast::Stmt],
        exports: &[&str],
    ) -> Option<(usize, Shadowed)> {
        struct Calls<'n> {
            names: &'n BarcaNames,
            exports: &'n [&'n str],
            found: Option<(usize, Shadowed)>,
        }
        impl<'a> Visitor<'a> for Calls<'_> {
            fn visit_expr(&mut self, expr: &'a Expr) {
                if self.found.is_some() {
                    return;
                }
                if let Expr::Call(call) = expr
                    && let Some(shadowed) = self.names.shadowed_by_star(&call.func)
                    && self.exports.contains(&shadowed.export)
                {
                    self.found = Some((call.func.range().start().to_usize(), shadowed));
                    return;
                }
                visitor::walk_expr(self, expr);
            }
        }
        if self.shadowed.is_empty() {
            return None;
        }
        let mut calls = Calls {
            names: self,
            exports,
            found: None,
        };
        visitor::walk_body(&mut calls, body);
        calls.found
    }

    /// What the star import whose statement starts at `offset` binds, when it was read.
    pub(crate) fn star(&self, offset: usize) -> Option<&StarExports> {
        self.stars.get(&offset)
    }

    fn build(
        body: &[ast::Stmt],
        exports: impl Fn(&ast::StmtImportFrom) -> Option<StarExports>,
        remember_shadowed: bool,
    ) -> Self {
        use ast::Stmt;
        use std::collections::{HashMap, HashSet};

        // A module that does not parse is a star import that was not read; the error that
        // may follow names the syntax error.
        // Likewise a module that parses and is not read: the error names what in it.
        let unread: std::cell::RefCell<HashMap<usize, StarDoubt>> = Default::default();
        // The barca names such a module binds to something of its own.
        let own: std::cell::RefCell<HashSet<String>> = Default::default();
        let exports = |import: &ast::StmtImportFrom| {
            let mut read = exports(import)?;
            let doubt = match (read.syntax_error.take(), read.refused.take()) {
                (Some(problem), _) => StarDoubt::SyntaxError {
                    file: read.file,
                    problem,
                },
                (None, Some(refused)) => {
                    own.borrow_mut().extend(refused.own);
                    StarDoubt::Refused {
                        file: read.file,
                        what: refused.what,
                        line: refused.line,
                    }
                }
                (None, None) => return Some(read),
            };
            unread
                .borrow_mut()
                .insert(import.range().start().to_usize(), doubt);
            None
        };
        let mut imported: HashMap<String, (&'static str, usize)> = HashMap::new();
        let mut top_level_imports: HashSet<usize> = HashSet::new();
        let mut module_aliases = HashSet::new();
        let mut conflicting = HashSet::new();
        // Star imports whose barca names were recorded as imports of this file.
        let mut star_bindings: HashSet<usize> = HashSet::new();
        let mut record = |local: String, canonical: &'static str, at: usize| {
            if imported
                .get(&local)
                .is_some_and(|(old, _)| *old != canonical)
            {
                conflicting.insert(local.clone());
            }
            imported.insert(local, (canonical, at));
        };
        for stmt in body {
            let at = stmt.range().start().to_usize();
            match stmt {
                Stmt::Import(imp) => {
                    for alias in &imp.names {
                        if alias.name.as_str() == "barca" {
                            top_level_imports.insert(at);
                            let local = alias
                                .asname
                                .as_ref()
                                .map_or("barca", |n| n.as_str())
                                .to_string();
                            module_aliases.insert(local.clone());
                            record(local, "module", at);
                        }
                    }
                }
                Stmt::ImportFrom(imp)
                    if imp.level == 0
                        && imp.module.as_ref().is_some_and(|m| m.as_str() == "barca") =>
                {
                    top_level_imports.insert(at);
                    for alias in &imp.names {
                        if alias.name.as_str() == "*" {
                            for name in exported_names() {
                                record(name.to_string(), name, at);
                            }
                        } else if let Some(name) = exported(alias.name.as_str()) {
                            let local = alias
                                .asname
                                .as_ref()
                                .map_or(alias.name.as_str(), |n| n.as_str());
                            record(local.to_string(), name, at);
                        }
                    }
                }
                // A star import of a module that binds a name to a barca export binds it
                // here too: `from stages import *` where `stages` has `from barca import
                // asset`. Only a top-level statement: inside a block it may not run.
                Stmt::ImportFrom(imp) if imp.names.iter().any(|a| a.name.as_str() == "*") => {
                    if let Some(read) = exports(imp) {
                        for (local, export) in &read.barca {
                            if *export == "module" {
                                module_aliases.insert(local.clone());
                            }
                            record(local.clone(), export, at);
                        }
                        star_bindings.insert(at);
                    }
                }
                _ => {}
            }
        }

        /// Everything else that binds a name at module scope.
        struct Bindings<'s, F> {
            exports: &'s F,
            top_level_imports: &'s HashSet<usize>,
            module_aliases: HashSet<String>,
            mutated_exports: HashSet<&'static str>,
            /// Inside a `def` or `class`: only `global` reaches the module scope from there.
            nested: usize,
            rebound: HashSet<String>,
            /// Offsets of `from <not barca> import *`, with what each binds when it was read.
            foreign_stars: Vec<(usize, Option<StarExports>)>,
            reflective_namespace: bool,
        }
        impl<F> Bindings<'_, F> {
            fn bind(&mut self, name: &str) {
                if self.nested == 0 {
                    self.rebound.insert(name.to_string());
                }
            }
            fn bind_target(&mut self, target: &Expr) {
                match target {
                    Expr::Name(n) => self.bind(n.id.as_str()),
                    Expr::Tuple(t) => t.elts.iter().for_each(|e| self.bind_target(e)),
                    Expr::List(l) => l.elts.iter().for_each(|e| self.bind_target(e)),
                    Expr::Starred(s) => self.bind_target(&s.value),
                    Expr::Attribute(a) => {
                        // A known export is shared by every module alias and direct import.
                        if let Expr::Name(n) = a.value.as_ref() {
                            if self.module_aliases.contains(n.id.as_str())
                                && let Some(export) = exported(a.attr.as_str())
                            {
                                self.mutated_exports.insert(export);
                            } else {
                                self.rebound.insert(n.id.to_string());
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        impl<'a, F: Fn(&ast::StmtImportFrom) -> Option<StarExports>> Visitor<'a> for Bindings<'_, F> {
            fn visit_stmt(&mut self, stmt: &'a Stmt) {
                if let Stmt::ImportFrom(import) = stmt
                    && import.names.iter().any(|alias| {
                        matches!(
                            alias.name.as_str(),
                            "globals" | "locals" | "vars" | "exec" | "eval" | "__builtins__"
                        )
                    })
                {
                    self.reflective_namespace = true;
                }
                match stmt {
                    Stmt::FunctionDef(f) => {
                        self.bind(f.name.as_str());
                        self.nested += 1;
                        visitor::walk_stmt(self, stmt);
                        self.nested -= 1;
                        return;
                    }
                    Stmt::ClassDef(c) => {
                        self.bind(c.name.as_str());
                        self.nested += 1;
                        visitor::walk_stmt(self, stmt);
                        self.nested -= 1;
                        return;
                    }
                    Stmt::Global(g) => {
                        for name in &g.names {
                            self.rebound.insert(name.to_string());
                        }
                    }
                    Stmt::Assign(a) => a.targets.iter().for_each(|t| self.bind_target(t)),
                    Stmt::AnnAssign(a) => self.bind_target(&a.target),
                    Stmt::AugAssign(a) => self.bind_target(&a.target),
                    Stmt::TypeAlias(t) => self.bind_target(&t.name),
                    Stmt::Delete(d) => d.targets.iter().for_each(|t| self.bind_target(t)),
                    Stmt::For(f) => self.bind_target(&f.target),
                    Stmt::With(w) => {
                        for item in &w.items {
                            if let Some(vars) = &item.optional_vars {
                                self.bind_target(vars);
                            }
                        }
                    }
                    Stmt::Import(imp) => {
                        for alias in &imp.names {
                            let bound = match &alias.asname {
                                Some(asname) => asname.as_str(),
                                None => alias.name.as_str().split('.').next().unwrap_or(""),
                            };
                            if !self
                                .top_level_imports
                                .contains(&imp.range().start().to_usize())
                                || alias.name.as_str() != "barca"
                            {
                                self.bind(bound);
                            }
                        }
                    }
                    Stmt::ImportFrom(imp) => {
                        let at = imp.range().start().to_usize();
                        let positive = self.top_level_imports.contains(&at);
                        for alias in &imp.names {
                            if alias.name.as_str() == "*" {
                                if !positive && self.nested == 0 {
                                    self.foreign_stars.push((at, (self.exports)(imp)));
                                }
                            } else if (!positive || exported(alias.name.as_str()).is_none())
                                && let Some(asname) = &alias.asname
                            {
                                // `from barca import task as asset` makes `asset` a task.
                                self.bind(asname.as_str());
                            } else if !positive || exported(alias.name.as_str()).is_none() {
                                self.bind(alias.name.as_str());
                            }
                        }
                    }
                    _ => {}
                }
                visitor::walk_stmt(self, stmt);
            }

            fn visit_expr(&mut self, expr: &'a Expr) {
                // Explicit namespace reflection can escape through aliases and mutate any
                // imported name. Even a local/shadowed or qualified reference is treated
                // conservatively; resolving arbitrary runtime lookup is outside this rule.
                let name = match expr {
                    Expr::Name(name) => Some(name.id.as_str()),
                    Expr::Attribute(attribute) => Some(attribute.attr.as_str()),
                    _ => None,
                };
                if name.is_some_and(|name| {
                    matches!(
                        name,
                        "globals" | "locals" | "vars" | "exec" | "eval" | "__builtins__"
                    )
                }) {
                    self.reflective_namespace = true;
                }
                if let Expr::Named(walrus) = expr {
                    // Definition-time expressions can run outside the body scope that
                    // the AST visitor currently walks (defaults, decorators and bases).
                    // Treat every walrus target as uncertain, including local ones: a
                    // conservative recompute is safer than hiding a module rebinding.
                    let nested = self.nested;
                    self.nested = 0;
                    self.bind_target(&walrus.target);
                    self.nested = nested;
                }
                visitor::walk_expr(self, expr);
            }

            fn visit_except_handler(&mut self, handler: &'a ast::ExceptHandler) {
                let ast::ExceptHandler::ExceptHandler(h) = handler;
                if let Some(name) = &h.name {
                    self.bind(name.as_str());
                }
                visitor::walk_except_handler(self, handler);
            }

            fn visit_pattern(&mut self, pattern: &'a ast::Pattern) {
                match pattern {
                    ast::Pattern::MatchAs(p) => {
                        if let Some(name) = &p.name {
                            self.bind(name.as_str());
                        }
                    }
                    ast::Pattern::MatchStar(p) => {
                        if let Some(name) = &p.name {
                            self.bind(name.as_str());
                        }
                    }
                    ast::Pattern::MatchMapping(p) => {
                        if let Some(rest) = &p.rest {
                            self.bind(rest.as_str());
                        }
                    }
                    _ => {}
                }
                visitor::walk_pattern(self, pattern);
            }
        }

        let mut bindings = Bindings {
            exports: &exports,
            top_level_imports: &top_level_imports,
            module_aliases,
            mutated_exports: HashSet::new(),
            nested: 0,
            rebound: HashSet::new(),
            foreign_stars: Vec::new(),
            reflective_namespace: false,
        };
        visitor::walk_body(&mut bindings, body);
        bindings.rebound.extend(conflicting);

        let mut bound = bindings.rebound.clone();
        bound.extend(imported.keys().cloned());
        bound.extend(bindings.mutated_exports.iter().map(|name| name.to_string()));
        for (_, exports) in &bindings.foreign_stars {
            match exports {
                Some(read) => {
                    bound.extend(read.names.iter().cloned());
                    bound.extend(read.barca.iter().map(|(name, _)| name.clone()));
                    bound.extend(read.maybe.iter().map(|(name, _)| name.clone()));
                }
                None => bound.extend(exported_names().map(str::to_string)),
            }
        }
        // What the star imports after a name's import from barca do to it. One that was read
        // at the top level and binds the name to something of its module's own rebinds it for
        // certain (`Err`): the name is that module's, as if imported from it by name. One
        // barca cannot tell about leaves a doubt (`Ok`), the first of them: it was not read,
        // its module only may bind the name, or it is inside a block and may not run. A star
        // import that binds the name to the same barca export changes nothing.
        let after = |name: &str, canonical: &str, at: usize| {
            let mut doubt = None;
            for (star, exports) in &bindings.foreign_stars {
                if *star <= at {
                    continue;
                }
                let found = match exports {
                    None => Some(
                        unread
                            .borrow()
                            .get(star)
                            .cloned()
                            .unwrap_or(StarDoubt::Unreadable),
                    ),
                    Some(read) => {
                        let runs = star_bindings.contains(star);
                        let may_not_run = || StarDoubt::MayNotRun {
                            file: read.file.clone(),
                        };
                        if read.names.iter().any(|n| n == name) {
                            if runs {
                                return Err((*star, read.file.clone()));
                            }
                            Some(may_not_run())
                        } else if let Some((_, at)) = read.maybe.iter().find(|(n, _)| n == name) {
                            Some(StarDoubt::MayBind {
                                file: read.file.clone(),
                                at: at.clone(),
                            })
                        } else {
                            // Recorded as this file's import when the star import runs.
                            (!runs
                                && read
                                    .barca
                                    .iter()
                                    .any(|(n, export)| n == name && *export != canonical))
                            .then(may_not_run)
                        }
                    }
                };
                if doubt.is_none()
                    && let Some(found) = found
                {
                    doubt = Some((*star, found));
                }
            }
            Ok(doubt)
        };
        let mut shadowed = HashMap::new();
        let mut taken = HashMap::new();
        let candidates: HashMap<String, &'static str> = imported
            .iter()
            .filter(|(name, (canonical, at))| {
                if bindings.mutated_exports.contains(canonical) || bindings.rebound.contains(*name)
                {
                    return false;
                }
                match after(name, canonical, *at) {
                    Err((star, file)) => {
                        if remember_shadowed {
                            taken.insert((*name).clone(), (*canonical, star, file));
                        }
                        false
                    }
                    Ok(Some((star, doubt))) => {
                        if remember_shadowed {
                            shadowed.insert((*name).clone(), (*canonical, star, doubt));
                        }
                        false
                    }
                    Ok(None) => true,
                }
            })
            .map(|(name, (canonical, _))| (name.clone(), *canonical))
            .collect();
        // A barca name the file never binds, when star imports are all that can bind it and
        // barca cannot tell what they bind: a node that uses it is not read without it in
        // silence. A decorator (#1363): the function was left out. A helper (#1373): it was
        // read as the module's own, and the asset planned without its partitions. The star
        // imports that leave the doubt, in source order: one of a project module that was
        // not read, one inside a block, which may not run, of a module that binds the name to
        // barca's, and beside either of those one of a module that is not the project's
        // (#1374: an installed or a missing one may bind anything).
        if remember_shadowed && !bindings.foreign_stars.is_empty() {
            let unread = unread.borrow();
            let own = own.borrow();
            // What the star imports that were read bind to something of their module's own,
            // or only may bind: the name is taken for that module's, as before.
            let read: HashSet<&str> = bindings
                .foreign_stars
                .iter()
                .filter_map(|(_, read)| read.as_ref())
                .flat_map(|read| {
                    let names = read.names.iter().map(String::as_str);
                    let maybe = read.maybe.iter().map(|(name, _)| name.as_str());
                    names.chain(maybe)
                })
                .collect();
            let mut stars: Vec<&(usize, Option<StarExports>)> =
                bindings.foreign_stars.iter().collect();
            stars.sort_unstable_by_key(|(star, _)| *star);
            for (name, export) in exported_names()
                .map(|name| (name, name))
                .chain([("barca", "module")])
            {
                if imported.contains_key(name)
                    || bindings.rebound.contains(name)
                    || bindings.mutated_exports.contains(export)
                    || read.contains(name)
                    || own.contains(name)
                {
                    continue;
                }
                let doubts: Vec<(usize, StarDoubt)> = stars
                    .iter()
                    .filter_map(|(star, exports)| {
                        let doubt = match exports {
                            None => unread.get(star).cloned().unwrap_or(StarDoubt::Unreadable),
                            Some(read) => {
                                let binds =
                                    read.barca.iter().any(|(n, e)| n == name && *e == export);
                                (binds && !star_bindings.contains(star)).then(|| {
                                    StarDoubt::MayNotRun {
                                        file: read.file.clone(),
                                    }
                                })?
                            }
                        };
                        Some((*star, doubt))
                    })
                    .collect();
                // Star imports of modules that are not the project's, alone: the name is not
                // taken for barca's, as before. An installed library's own `task`, `group` or
                // `parallel` (`from invoke import *`, `from celery import *`) is the usual
                // reading, and a file that is not a pipeline must not stop a whole project.
                if doubts
                    .iter()
                    .all(|(_, doubt)| matches!(doubt, StarDoubt::Unreadable))
                {
                    continue;
                }
                if let Some((star, _)) = doubts.first() {
                    let star = *star;
                    shadowed.insert(
                        name.to_string(),
                        (export, star, StarDoubt::OnlyFrom(doubts)),
                    );
                }
            }
        }
        let proven = if bindings.reflective_namespace {
            HashMap::new()
        } else {
            candidates.clone()
        };
        let stars = bindings
            .foreign_stars
            .into_iter()
            .filter_map(|(at, read)| Some((at, read?)))
            .collect();
        Self {
            proven,
            candidates,
            bound,
            mutated_exports: bindings.mutated_exports,
            shadowed,
            taken,
            stars,
        }
    }
}

/// Check every barca call in the decorators of one function: the decorators themselves and
/// the helpers inside their arguments (`partitions(...)`, `collect(...)`, `Schedule(...)`).
/// Returns the first problem, in source order.
///
/// Only names in `barca` ([`BarcaNames`]) are checked: any other `asset`, `task` or `collect`
/// is somebody else's function, and its arguments are its own business.
pub(crate) fn check_decorators(
    decorators: &[ast::Decorator],
    barca: &BarcaNames,
) -> Option<Problem> {
    /// The helper calls inside a decorator's arguments.
    struct Helpers<'f> {
        barca: &'f BarcaNames,
        found: Option<Problem>,
    }
    impl<'a> Visitor<'a> for Helpers<'_> {
        fn visit_expr(&mut self, expr: &'a Expr) {
            if self.found.is_some() {
                return;
            }
            if let Expr::Call(call) = expr
                && let Some(name) = self.barca.resolve(&call.func)
                && let Some(sig) = Signature::named(name)
                && !sig.decorator
            {
                self.found = check_call(call, sig);
                if self.found.is_some() {
                    return;
                }
            }
            visitor::walk_expr(self, expr);
        }
    }

    for decorator in decorators {
        // Only a call to one of barca's decorators is looked at, and only its arguments.
        let Expr::Call(call) = &decorator.expression else {
            continue;
        };
        let Some(sig) = barca
            .resolve(&call.func)
            .and_then(Signature::named)
            .filter(|s| s.decorator || s.name == "sink")
        else {
            continue;
        };
        if let Some(problem) = check_call(call, sig) {
            return Some(problem);
        }
        let mut helpers = Helpers { barca, found: None };
        visitor::walk_arguments(&mut helpers, &call.arguments);
        if helpers.found.is_some() {
            return helpers.found;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruff_python_ast::Stmt;
    use std::path::{Path, PathBuf};

    fn repo_root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .unwrap()
    }

    /// A module that is not read says what in it and on which line; a method of an object
    /// that shares a builtin's name is not that builtin.
    #[test]
    fn a_module_that_is_not_read_names_the_construct_and_its_line() {
        let refused = |source: &str| {
            assert_eq!(
                star_exports(source).is_none(),
                star_refusal(source).is_some(),
                "{source}"
            );
            star_refusal(source).map(|r| (r.what, r.line))
        };
        let at = |what: &str, line: usize| Some((what.to_string(), line));
        assert_eq!(refused("X = 1\nglobals()['a'] = 1\n"), at("`globals`", 2));
        for name in ["locals", "vars", "exec", "eval", "setattr", "delattr"] {
            assert_eq!(
                refused(&format!("X = 1\n\n{name}(X)\n")),
                at(&format!("`{name}`"), 3)
            );
            assert_eq!(
                refused(&format!("from builtins import {name}\n")),
                at(&format!("`{name}`"), 1)
            );
        }
        assert_eq!(
            refused("class A:\n    def f(self):\n        return self.__dict__\n"),
            at("`self.__dict__`", 3)
        );
        assert_eq!(refused("X = f().__dict__\n"), at("`.__dict__`", 1));
        assert_eq!(refused("X = __builtins__\n"), at("`__builtins__`", 1));
        assert_eq!(
            refused("import builtins\nbuiltins.exec('a = 1')\n"),
            at("`builtins.exec`", 2)
        );
        assert_eq!(
            refused("import builtins\nbuiltins.eval('1')\n"),
            at("`builtins.eval`", 2)
        );
        assert_eq!(
            refused("X = '__all__'\n"),
            at("the string `\"__all__\"`", 1)
        );
        assert_eq!(
            refused("import sys\nsys.modules[__name__].a = 1\n"),
            at("`sys.modules`", 2)
        );
        assert_eq!(
            refused("def f():\n    s.modules\nimport sys as s\n"),
            at("`s.modules`", 2)
        );
        assert_eq!(refused("from sys import modules\n"), at("`sys.modules`", 1));
        assert_eq!(
            refused("X = 1\nfrom other import *\n"),
            at("a star import of its own", 2)
        );
        let all = "an `__all__` that is not set once to a literal list";
        assert_eq!(
            refused("X = 1\n__all__ = [n for n in ('a',)]\n"),
            at(all, 2)
        );
        assert_eq!(refused("__all__ = ['a']\n__all__ += ['b']\n"), at(all, 1));
        assert_eq!(refused("def __all__():\n    pass\n"), at(all, 1));
        // A literal `__all__` beside reflection is refused for the reflection.
        assert_eq!(
            refused("__all__ = ['a']\na = 1\nglobals()\n"),
            at("`globals`", 3)
        );
        // Not the builtin `eval`, and not `sys.modules`.
        for source in [
            "def f(model):\n    model.eval()\n",
            "def f(model):\n    return list(model.modules())\n",
            "import torch\nfor m in torch.modules:\n    pass\n",
            "__all__ = ['f']\ndef f(model):\n    model.eval()\n",
            "from barca import *\n",
            "X = 1\n",
        ] {
            assert_eq!(refused(source), None, "{source}");
        }
        // A module that does not parse has a syntax error, not a construct.
        assert_eq!(star_refusal("def f(:\n"), None);
    }

    /// `builtins` and `sys` under another name bind a name with no statement that names it
    /// (#1363). Up to 0.63.7 every module here was read.
    #[test]
    fn builtins_and_sys_under_another_name_are_not_read() {
        let refused = |source: &str| {
            assert_eq!(
                star_exports(source).is_none(),
                star_refusal(source).is_some(),
                "{source}"
            );
            star_refusal(source).map(|r| (r.what, r.line))
        };
        let at = |what: &str, line: usize| Some((what.to_string(), line));
        let cases = [
            (
                "import builtins as b\nb.eval('(task := 1)')\n",
                at("`b.eval`", 2),
            ),
            (
                "import builtins\nB = builtins\nB.eval('(task := 1)')\n",
                at("`builtins` bound to another name", 2),
            ),
            (
                "X = 1\n__import__('builtins').eval('(task := 1)')\n",
                at("a dynamic import of `builtins`", 2),
            ),
            (
                "import importlib\nimportlib.import_module('builtins').eval('(task := 1)')\n",
                at("a dynamic import of `builtins`", 2),
            ),
            (
                "import importlib\nimportlib.import_module(name='sys').modules\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "import importlib\nimportlib.import_module('.', package='sys')\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "from importlib import import_module as im\nim('.', 'builtins')\n",
                at("a dynamic import of `builtins`", 2),
            ),
            (
                "import sys\ns = sys\ns.modules[__name__].task = 1\n",
                at("`sys` bound to another name", 2),
            ),
            (
                "import sys\nfor s in [sys]:\n    pass\n",
                at("`sys` bound to another name", 2),
            ),
            (
                "import sys\nX = [s for s in (sys,)]\n",
                at("`sys` bound to another name", 2),
            ),
            (
                "import sys\n(s := sys)\n",
                at("`sys` bound to another name", 2),
            ),
            (
                "import sys\ndef f(s=sys):\n    pass\n",
                at("`sys` bound to another name", 2),
            ),
            (
                "import sys, os\nmods = {'sys': sys, 'os': os}\n",
                at("`sys` bound to another name", 2),
            ),
            (
                "import sys\nx = None\ny = x or sys\n",
                at("`sys` bound to another name", 3),
            ),
            (
                "import builtins\nb: object = builtins if True else None\n",
                at("`builtins` bound to another name", 2),
            ),
            (
                "from os import sys as s\ns.modules[__name__].task = 1\n",
                at("`s.modules`", 2),
            ),
            (
                "import builtins\ngetattr(builtins, 'exec')('task = 1')\n",
                at("`getattr(builtins, \"exec\")`", 2),
            ),
            // `getattr(builtins, "__import__")` is `builtins.__import__`: read alone, and a
            // dynamic import when called.
            (
                "import builtins as b\ngetattr(b, '__import__')('sys').modules\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "import builtins\nm = getattr(builtins, '__import__')('builtins')\n",
                at("a dynamic import of `builtins`", 2),
            ),
            (
                "import builtins\nbuiltins.__import__('sys').modules\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "import builtins\ngetattr(builtins, 'eval')('(task := 1)')\n",
                at("`getattr(builtins, \"eval\")`", 2),
            ),
            // A dynamic import of `sys` or `builtins` used as anything but an attribute
            // that `sys.<name>` / `builtins.<name>` would be read with.
            (
                "X = 1\n__import__('sys')\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\nm = __import__('sys')\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\nif (m := __import__('sys')):\n    pass\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\nfor m in [__import__('sys')]:\n    pass\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\nwith __import__('sys') as m:\n    pass\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\ndef f(m=__import__('sys')):\n    pass\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\nM = [__import__('sys')]\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\nf(__import__('sys'))\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\n__import__('sys')['modules']\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\n__import__('sys').modules[__name__].task = 1\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\ngetattr(__import__('sys'), 'modules')\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\n__import__('builtins').exec('task = 1')\n",
                at("a dynamic import of `builtins`", 2),
            ),
            (
                "X = 1\n__import__('builtins').globals()\n",
                at("a dynamic import of `builtins`", 2),
            ),
            (
                "import importlib\nimportlib.import_module('builtins').__dict__\n",
                at("a dynamic import of `builtins`", 2),
            ),
            (
                "import importlib\nimportlib.import_module('.', package='sys').platform\n",
                at("a dynamic import of `sys`", 2),
            ),
            // The safe attribute of one import does not cover another inside it.
            (
                "X = 1\n__import__('sys').stdout.write(__import__('sys').modules)\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\n__import__('builtins').__import__('sys').modules\n",
                at("a dynamic import of `sys`", 2),
            ),
            (
                "X = 1\n__import__(__name__).platform\n",
                at("a dynamic import of the module itself (`__name__`)", 2),
            ),
            // `with nullcontext(sys) as s` and a `match` that captures bind the module.
            (
                "import sys, contextlib\nwith contextlib.nullcontext(sys) as s:\n    s.modules[__name__].task = 1\n",
                at("`sys` bound to another name", 2),
            ),
            (
                "import sys\nfrom contextlib import nullcontext\nwith nullcontext(enter_result=sys) as s:\n    pass\n",
                at("`sys` bound to another name", 3),
            ),
            (
                "import sys\nmatch sys:\n    case s:\n        s.modules[__name__].task = 1\n",
                at("`sys` bound to another name", 2),
            ),
            (
                "import builtins\nmatch (builtins, 1):\n    case (b, _):\n        pass\n",
                at("`builtins` bound to another name", 2),
            ),
            // `sys` on a submodule of `os` or `importlib` imported by name.
            (
                "from os import path\npath.sys.modules[__name__].task = 1\n",
                at("`path.sys.modules`", 2),
            ),
            (
                "from importlib import util as u\nu.sys.modules[__name__].task = 1\n",
                at("`u.sys.modules`", 2),
            ),
            (
                "import sys\ngetattr(sys, 'modules')[__name__].task = 1\n",
                at("`getattr(sys, \"modules\")`", 2),
            ),
            (
                "import os\nos.sys.modules[__name__].task = 1\n",
                at("`os.sys.modules`", 2),
            ),
            (
                "import os.path as p\np.sys.modules[__name__].task = 1\n",
                at("`p.sys.modules`", 2),
            ),
            (
                "import importlib.util\nimportlib.util.sys.modules\n",
                at("`importlib.util.sys.modules`", 2),
            ),
            (
                "import os\ns = os.sys\n",
                at("`os.sys` bound to another name", 2),
            ),
            (
                "import importlib\nimportlib.import_module(__name__).task = 1\n",
                at("a dynamic import of the module itself (`__name__`)", 2),
            ),
            (
                "X = 1\n__import__(name=__name__).task = 1\n",
                at("a dynamic import of the module itself (`__name__`)", 2),
            ),
            // As on 0.63.7, whatever binds the name.
            ("sys.modules[__name__].task = 1\n", at("`sys.modules`", 1)),
            ("X = builtins.eval\n", at("`builtins.eval`", 1)),
        ];
        for (source, expected) in cases {
            assert_eq!(refused(source), expected, "{source}");
        }
        // Beside a literal `__all__` the ways to `builtins` count, and the ways to `sys` do
        // not, as `sys.modules` does not.
        let listed = |source: &str| literal_star_exports(&format!("__all__ = ['task']\n{source}"));
        for source in [
            "import builtins as b\nb.eval('(task := 1)')\n",
            "import builtins\nB = builtins\n",
            "__import__('builtins').eval('(task := 1)')\n",
            "import builtins\ngetattr(builtins, 'exec')\n",
        ] {
            assert_eq!(listed(source), None, "{source}");
            assert!(refused(&format!("__all__ = ['task']\n{source}")).is_some());
        }
        for source in [
            "import sys\nsys.modules[__name__].task = 1\n",
            "import sys\ns = sys\n",
            "from os import sys as s\ns.modules[__name__].task = 1\n",
            "import os\nos.sys.modules[__name__].task = 1\n",
            "__import__('sys')\n",
            "import sys\ngetattr(sys, 'modules')\n",
            "import importlib\nimportlib.import_module(__name__).task = 1\n",
        ] {
            assert_eq!(listed(source), Some(vec!["task".to_string()]), "{source}");
        }
    }

    /// What a module that names `builtins`, `sys` or `importlib` does without reaching the
    /// module under another name: read as on 0.63.7.
    #[test]
    fn plain_uses_of_builtins_sys_and_importlib_are_read() {
        for source in [
            "import builtins\nX = builtins.len([])\n",
            "import builtins as b\nopen = b.open\n",
            "import sys\nX = sys.argv\nsys.path.insert(0, '.')\nsys.exit\n",
            "import sys as s\nX = s.version_info >= (3, 12)\n",
            "from os import sys\nX = sys.platform\n",
            "import os\nX = os.sys.platform\n",
            "import sys\ndel sys\n",
            "import importlib\njson = importlib.import_module('json')\n",
            "import importlib\nm = importlib.import_module('.sibling', package='pkg')\n",
            "import importlib\nm = importlib.import_module('.sibling', __name__)\n",
            "import importlib\nm = importlib.import_module('json', package='sys')\n",
            "import importlib\nm = importlib.import_module(name='pkg.mod')\n",
            "from importlib import import_module\nm = import_module('pkg.mod')\n",
            "np = __import__('numpy')\n",
            "import importlib\nimportlib.reload\nimportlib.util.find_spec('json')\n",
            "def f(model, system):\n    return model.sysconfig, system.modules\n",
            "class A:\n    def import_modules(self):\n        return self.builtin\n",
            // `getattr` and `hasattr` with a literal are the attribute.
            "import sys\nF = getattr(sys, 'frozen', False)\nI = hasattr(sys, 'ps1')\n",
            "import sys\nM = hasattr(sys, 'modules')\n",
            "import builtins\nO = getattr(builtins, 'open')\nH = hasattr(builtins, 'exec')\n",
            // The module as an argument, or compared, binds nothing in the module.
            "import sys\nfrom unittest import mock\nP = mock.patch.object(sys, 'argv', [])\n",
            "import builtins\nfrom unittest import mock\nP = mock.patch.object(builtins, 'open')\n",
            "import sys\nprint(sys)\nT = type(sys)\nif sys is not None:\n    pass\n",
            "import sys\nY = sys is None\nZ = [sys.argv, sys.path]\n",
            // A name no import of the module binds is the module's own.
            "sys = control.tf(1)\nother = sys\n",
            "builtins = {}\nB = builtins\n",
            "def f(sys):\n    s = sys\n    return [sys for _ in [sys]]\n",
            "import sys\ndef f(sys, builtins=None):\n    s = sys\n    return getattr(sys, 'modules')\n",
            "import sys\nf = lambda sys: [s for s in [sys]]\n",
            "V = f(cfg.sys)\nW = cfg.sys\nB = cfg.builtins\n",
            "import os\nfrom app import cfg\nW = cfg.sys\nV = os.path.join(cfg.sys.root)\n",
            // A module named at run time is not followed.
            "import importlib\nm = importlib.import_module(f'plugins.{name}')\n",
            "from importlib import import_module\nm = import_module(name)\n",
            "m = __import__(name)\n",
            "import importlib\nm = importlib.import_module('stores.' + BACKEND)\n",
            "import importlib\nload = importlib.import_module\n",
            "import builtins\nload = builtins.__import__\n",
            "import builtins\nload = getattr(builtins, '__import__')\n",
            "import builtins as b\ngetattr(b, '__import__')\n",
            "import builtins\njson = getattr(builtins, '__import__')('json')\n",
            // An attribute of a dynamic import of `sys` or `builtins` is `sys.<name>`.
            "def say(m):\n    __import__('sys').stdout.write(m)\n",
            "import importlib\nP = importlib.import_module('sys').platform\n",
            "import importlib\nP = importlib.import_module(name='sys').argv[1:]\n",
            "from importlib import import_module as im\nL = im('builtins').len([])\n",
            "L = __import__('builtins').open\nI = __import__('builtins').__import__\n",
            "import builtins\nP = getattr(builtins, '__import__')('sys').platform\n",
            "__import__('sys').path.insert(0, __import__('os').getcwd())\n",
            // A context manager or a `match` that does not bind the module.
            "import sys\nfrom unittest import mock\nwith mock.patch.object(sys, 'argv', []) as m:\n    pass\n",
            "import sys, contextlib\nwith contextlib.nullcontext(sys):\n    pass\n",
            "import sys\nmatch sys.platform:\n    case 'darwin' | 'linux' as p:\n        pass\n",
            "import sys\nmatch sys:\n    case object(platform='darwin'):\n        pass\n",
            "from os import path\nX = path.join('a', 'b')\nfrom importlib import util\nS = util.find_spec('json')\n",
            "class L:\n    def import_module(self, n):\n        return n\n    def go(self, n):\n        return self.import_module(n)\n",
            "import importlib\nm = importlib.import_module(f'{__name__}.sub')\n",
        ] {
            assert_eq!(star_refusal(source), None, "{source}");
            assert!(star_exports(source).is_some(), "{source}");
            let listed = format!("__all__ = ['X']\n{source}");
            assert_eq!(
                literal_star_exports(&listed),
                Some(vec!["X".to_string()]),
                "{source}"
            );
        }
    }

    /// The barca names a module that is not read binds to something of its own: a file that
    /// gets such a name from its star import alone does not have barca's.
    #[test]
    fn a_refusal_lists_the_barca_names_the_module_binds_to_its_own() {
        let own = |source: &str| star_refusal(source).unwrap().own;
        assert_eq!(
            own("from barca import task, asset\nG = globals()\n"),
            [""; 0]
        );
        assert_eq!(
            own("from invoke import task\ndef asset(f):\n    return f\nG = globals()\n"),
            ["asset", "task"]
        );
        // Inside a `try`, an `if` or a `with` at module level too, when no branch binds
        // barca's.
        for source in [
            "try:\n    from invoke import task\nexcept ImportError:\n    task = None\nG = globals()\n",
            "try:\n    from invoke import task\nexcept ImportError as e:\n    task = None\nelse:\n    pass\nfinally:\n    G = globals()\n",
            "if X:\n    task = None\nG = globals()\n",
            "if X:\n    from invoke import task\nelif Y:\n    def task(f):\n        return f\nelse:\n    task = None\nG = globals()\n",
            "with open('x') as f:\n    task = f.read()\nG = globals()\n",
            "try:\n    if X:\n        from invoke import task\nfinally:\n    pass\nG = globals()\n",
        ] {
            assert_eq!(own(source), ["task"], "{source}");
        }
        for source in [
            // A branch that binds barca's.
            "try:\n    from barca import task\nexcept ImportError:\n    task = None\nG = globals()\n",
            "from barca import task\nif X:\n    task = None\nG = globals()\n",
            "if X:\n    from barca import *\nelse:\n    task = None\nG = globals()\n",
            // Not at module level, or not a statement that binds it for certain.
            "def f():\n    global task\n    task = None\nG = globals()\n",
            "class K:\n    task = None\nG = globals()\n",
            "for task in []:\n    pass\nG = globals()\n",
            "try:\n    pass\nexcept ImportError as task:\n    pass\nG = globals()\n",
            "with open('x') as task:\n    pass\nG = globals()\n",
            "if X:\n    task = None\n    del task\nG = globals()\n",
            "if X:\n    while Y:\n        task = None\nG = globals()\n",
        ] {
            assert_eq!(own(source), [""; 0], "{source}");
        }
    }

    /// The refusal for `__all__` names the line of the statement, not of the first place
    /// the text `__all__` is (#1363: a docstring, a comment).
    #[test]
    fn the_all_refusal_names_the_statement() {
        let line = |source: &str| {
            let refusal = star_refusal(source).expect(source);
            assert_eq!(
                refusal.what,
                "an `__all__` that is not set once to a literal list"
            );
            refusal.line
        };
        let head = "\"\"\"Sets __all__ below.\"\"\"\n# __all__ is computed\nX = 1\n\n";
        assert_eq!(line(&format!("{head}__all__ = [n for n in ('X',)]\n")), 5);
        assert_eq!(
            line(&format!("{head}__all__ = ['X']\n\n__all__ += ['Y']\n")),
            5
        );
        assert_eq!(line(&format!("{head}if X:\n    __all__ = ['X']\n")), 6);
        assert_eq!(
            line(&format!(
                "{head}def f():\n    global __all__\n    __all__ = []\n"
            )),
            6
        );
        assert_eq!(line(&format!("{head}from other import __all__\n")), 5);
        assert_eq!(line(&format!("{head}import other\nother.__all__\n")), 6);
        assert_eq!(line(&format!("{head}def __all__():\n    pass\n")), 5);
        assert_eq!(line(&format!("{head}class __all__:\n    pass\n")), 5);
        assert_eq!(
            line(&format!(
                "{head}try:\n    pass\nexcept E as __all__:\n    pass\n"
            )),
            7
        );
        assert_eq!(
            line(&format!(
                "{head}match X:\n    case [*__all__]:\n        pass\n"
            )),
            5
        );
    }

    #[test]
    fn a_modules_star_exports_are_read_or_refused() {
        let names = |source: &str| star_exports(source).map(|e| e.names);
        // No `__all__`: the public names bound at module scope.
        assert_eq!(
            names("import os\nX = 1\n_hidden = 2\ndef helper():\n    y = 3\n").map(|mut n| {
                n.sort();
                n
            }),
            Some(vec![
                "X".to_string(),
                "helper".to_string(),
                "os".to_string()
            ])
        );
        assert_eq!(names(""), Some(vec![]));
        // A literal `__all__` is the whole answer.
        assert_eq!(
            names("__all__ = ['a']\na = 1\nb = 2\n"),
            Some(vec!["a".to_string()])
        );
        // What cannot be read without running the module.
        for source in [
            "__all__ = [n for n in ('a',)]\n",
            "__all__ = ['a']\n__all__ += ['b']\n",
            "from other import *\n",
            "globals()['a'] = 1\n",
            "exec('a = 1')\n",
            "import sys\nsetattr(sys.modules[__name__], 'a', 1)\n",
            "import sys\nsys.modules[__name__].a = 1\n",
            "from sys import modules\nmodules[__name__].a = 1\n",
            "if X:\n    from barca import *\n",
        ] {
            assert_eq!(names(source), None, "{source}");
        }
        // A barca export the module passes on is known as barca's; its own `task` is not.
        let exports =
            star_exports("from barca import asset\ndef task(f):\n    return f\n").unwrap();
        assert_eq!(exports.barca, vec![("asset".to_string(), "asset")]);
        assert!(exports.names.contains(&"task".to_string()));
        // `from barca import *` at the top level binds barca's names to barca's; a later
        // statement of the module still decides.
        let exports = star_exports("from barca import *\npartitions = None\n").unwrap();
        assert!(exports.barca.contains(&("task".to_string(), "task")));
        assert_eq!(exports.names, vec!["partitions".to_string()]);
        // `del` of a tuple or a list unbinds each name.
        for source in [
            "task = 1\nother = 2\ndel (task, other)\n",
            "task = 1\ndel [task]\n",
        ] {
            let exports = star_exports(source).unwrap();
            assert_eq!((exports.names, exports.maybe), (vec![], vec![]), "{source}");
        }
    }

    /// Any barca name in doubt is found where it is used, not only a node decorator's.
    #[test]
    fn a_helper_in_doubt_is_found_in_a_decorator_and_in_a_body() {
        let file = "import barca\nfrom barca import asset, partitions as keys, parallel\n\
                    from b import *\n\n\
                    @asset(partitions={'k': keys(['x'])})\ndef one(k):\n    return parallel(f)\n\n\
                    @asset(partitions={'k': barca.partitions(['x'])})\ndef two(parallel):\n    \
                    return parallel(f)\n";
        let parsed = ruff_python_parser::parse_module(file).unwrap();
        let body = &parsed.syntax().body;
        let names = BarcaNames::with_star_exports(body, |_| {
            let mut read = star_exports("if X:\n    keys = parallel = barca = None\n")?;
            read.file = "b.py".to_string();
            Some(read)
        });
        let functions: Vec<&ast::StmtFunctionDef> = body
            .iter()
            .filter_map(|stmt| stmt.as_function_def_stmt())
            .collect();
        let found = |func: &ast::StmtFunctionDef| {
            let decorator = names
                .first_shadowed_in(&func.decorator_list[0].expression)
                .map(|(_, s)| (s.name, s.export));
            let call = names
                .in_function(func)
                .first_shadowed_call(&func.body, &["parallel", "parallel_map"])
                .map(|(_, s)| s.export);
            (decorator, call)
        };
        assert_eq!(
            found(functions[0]),
            (Some(("keys".to_string(), "partitions")), Some("parallel"))
        );
        // `barca.partitions` when the module's name is in doubt; a parameter is not it.
        assert_eq!(
            found(functions[1]),
            (Some(("barca".to_string(), "partitions")), None)
        );
        // `asset` itself is not in doubt.
        assert!(names.contains("asset"));
        // A module that does not parse is named.
        let names = BarcaNames::with_star_exports(body, |_| {
            Some(StarExports {
                file: "b.py".to_string(),
                syntax_error: Some("line 2, column 1: boom".to_string()),
                ..StarExports::default()
            })
        });
        assert_eq!(
            names
                .first_shadowed_in(&functions[0].decorator_list[0].expression)
                .map(|(_, s)| s.doubt),
            Some(StarDoubt::SyntaxError {
                file: "b.py".to_string(),
                problem: "line 2, column 1: boom".to_string()
            })
        );
    }

    /// What a star import of a module does to the name `task`: bound for certain to
    /// something of the module's own, to barca's export, perhaps (with the line), or not.
    #[test]
    fn a_name_is_the_modules_only_when_a_top_level_statement_binds_it() {
        #[derive(Debug, PartialEq)]
        enum Task {
            Own,
            Barcas,
            Perhaps(usize),
            Unbound,
        }
        let task = |source: &str| {
            let read = star_exports(source).unwrap();
            let own = read.names.iter().any(|n| n == "task");
            let barcas = read.barca.iter().any(|(n, e)| n == "task" && *e == "task");
            let perhaps = read.maybe.iter().find(|(n, _)| n == "task");
            match (own, barcas, perhaps) {
                (true, false, None) => Task::Own,
                (false, true, None) => Task::Barcas,
                (false, false, Some((_, MayBind::Line(line)))) => Task::Perhaps(*line),
                (false, false, None) => Task::Unbound,
                other => panic!("{source}: {other:?}"),
            }
        };
        for source in [
            "def task(f): return f\n",
            "class task: pass\n",
            "task = None\n",
            "task, other = 1, 2\n",
            "task: int = 1\n",
            "import json as task\n",
            "import task.sub\n",
            "from celery import task\n",
            "from barca import asset as task\ntask = None\n",
            // The last top-level statement decides, whatever was uncertain before it.
            "if X:\n    task = 1\ntask = 2\n",
            "for task in []:\n    pass\ndef task(f): return f\n",
        ] {
            assert_eq!(task(source), Task::Own, "{source}");
        }
        for source in [
            "from barca import task\n",
            "from barca import task\ntask = task\n",
            "from barca import task\ntask: object\n",
            "task = None\nfrom barca import task\n",
            "if X:\n    task = None\nfrom barca import task\n",
        ] {
            assert_eq!(task(source), Task::Barcas, "{source}");
        }
        for source in [
            "",
            "task: int\n",
            "task = 1\ndel task\n",
            "from barca import task\ndel task\n",
            "def f():\n    task = 1\n",
            "def f(task): return task\n",
            "_task = 1\n",
        ] {
            assert_eq!(task(source), Task::Unbound, "{source}");
        }
        for (source, line) in [
            (
                "try:\n    from fastjson import task\nexcept ImportError:\n    pass\n",
                2,
            ),
            ("if False:\n    task = None\n", 2),
            ("if False: task = None\n", 1),
            ("for task in []:\n    pass\n", 1),
            ("while X:\n    import task\n", 2),
            ("with open(p) as task:\n    pass\n", 1),
            ("try:\n    pass\nexcept Exception as task:\n    pass\n", 3),
            ("def f():\n    global task\n    task = 1\n", 2),
            ("def f():\n    return (task := 1)\n", 2),
            ("class C:\n    def m(self):\n        global task\n", 3),
            ("x = (task := 1)\n", 1),
            ("match X:\n    case task:\n        pass\n", 1),
            // Bound for certain, then perhaps bound again or deleted.
            ("from barca import task\nif X:\n    task = None\n", 3),
            ("from barca import task\nif X:\n    del task\n", 3),
            ("task = None\nif X:\n    from barca import task\n", 3),
            ("from barca import task\ntask.retries = 3\n", 2),
            // A function may run at any time: a later top-level statement settles nothing.
            (
                "def f():\n    global task\n    del task\nfrom barca import task\n",
                2,
            ),
        ] {
            assert_eq!(task(source), Task::Perhaps(line), "{source}");
        }
        // A literal `__all__` decides which names there are; how each is bound is read the
        // same way, and a listed name nothing binds is the module's (or the import fails).
        let listed = |body: &str| task(&format!("__all__ = ['task']\n{body}"));
        assert_eq!(listed("def task(f): return f\n"), Task::Own);
        assert_eq!(listed("from barca import task\n"), Task::Barcas);
        assert_eq!(listed(""), Task::Own);
        assert_eq!(
            listed("from barca import task\nif X:\n    task = None\n"),
            Task::Perhaps(4)
        );
        assert_eq!(
            task("__all__ = ['other']\ndef task(f): return f\n"),
            Task::Unbound
        );
    }

    /// What the importing file makes of it: a doubt is remembered for the error, a certain
    /// binding is not, and a star import in a block is in doubt only for a name its module
    /// binds to something else.
    #[test]
    fn a_star_import_shadows_a_barca_name_only_where_it_may_bind_it() {
        let shadowed = |file: &str, module: &str| {
            let parsed = ruff_python_parser::parse_module(file).unwrap();
            let names = BarcaNames::with_star_exports(&parsed.syntax().body, |_| {
                let mut read = star_exports(module)?;
                read.file = "b.py".to_string();
                Some(read)
            });
            let decorator = ruff_python_parser::parse_expression("task").unwrap();
            (
                names.contains("task"),
                names
                    .node_decorator_shadowed_by_star(decorator.expr())
                    .map(|s| s.doubt),
            )
        };
        let top = "from barca import task\nfrom b import *\n";
        let block = "from barca import task\nif X:\n    from b import *\n";
        let may_bind = |line| StarDoubt::MayBind {
            file: "b.py".to_string(),
            at: MayBind::Line(line),
        };
        let may_not_run = StarDoubt::MayNotRun {
            file: "b.py".to_string(),
        };
        assert_eq!(shadowed(top, "VALUE = 1\n"), (true, None));
        assert_eq!(shadowed(top, "from barca import task\n"), (true, None));
        assert_eq!(shadowed(top, "task = None\n"), (false, None));
        assert_eq!(
            shadowed(top, "if X:\n    task = None\n"),
            (false, Some(may_bind(2)))
        );
        assert_eq!(
            shadowed(top, "globals()\n"),
            (false, Some(StarDoubt::Unreadable))
        );
        assert_eq!(shadowed(block, "VALUE = 1\n"), (true, None));
        assert_eq!(shadowed(block, "from barca import task\n"), (true, None));
        assert_eq!(
            shadowed(block, "task = None\n"),
            (false, Some(may_not_run.clone()))
        );
        assert_eq!(
            shadowed(block, "from barca import asset as task\n"),
            (false, Some(may_not_run))
        );
        assert_eq!(
            shadowed(block, "if X:\n    task = None\n"),
            (false, Some(may_bind(2)))
        );
        assert_eq!(
            shadowed(block, "globals()\n"),
            (false, Some(StarDoubt::Unreadable))
        );
        // The import from barca below the star import binds the name last.
        let below = "from b import *\nfrom barca import task\n";
        assert_eq!(shadowed(below, "if X:\n    task = None\n"), (true, None));
        assert_eq!(shadowed(below, "globals()\n"), (true, None));
        // A certain binding by a later star import settles an earlier doubt.
        let two = "from barca import task\nfrom b import *\nfrom b import *\n";
        assert_eq!(shadowed(two, "task = None\n"), (false, None));
    }

    #[test]
    fn suggestions_are_offered_only_when_a_name_is_close() {
        let asset = Signature::named("asset").unwrap();
        assert_eq!(asset.closest("input"), ["inputs"]);
        assert_eq!(asset.closest("partition"), ["partitions"]);
        assert_eq!(asset.closest("serialiser"), ["serializer"]);
        assert_eq!(asset.closest("freshnes"), ["freshness"]);
        assert_eq!(asset.closest("tag"), ["tags"]);
        assert_eq!(asset.closest("evn"), ["env"]); // two neighbours swapped
        // The plural people reach for (`batch=` is the argument; #668).
        assert_eq!(asset.closest("batches"), ["batch"]);
        // Nothing close: no guess.
        assert_eq!(asset.closest("after"), Vec::<&str>::new());
        assert_eq!(asset.closest("when"), Vec::<&str>::new());
        assert_eq!(asset.closest("timeout"), Vec::<&str>::new());
        // `retry` is as far from `retries` as from nothing else, but three edits: no guess.
        assert_eq!(asset.closest("retry"), Vec::<&str>::new());
        // A short name gets one edit only: `tab` is two from `tags`.
        assert_eq!(asset.closest("tab"), Vec::<&str>::new());
        // The helpers take no keywords, so there is nothing to suggest.
        assert_eq!(
            Signature::named("collect").unwrap().closest("asset"),
            Vec::<&str>::new()
        );
    }

    /// The flat form other tables are meant to be keyed to: one row per argument, with no
    /// duplicates, covering exactly what `SIGNATURES` lists.
    #[test]
    fn the_flat_list_has_every_argument_once() {
        let all: Vec<Argument> = arguments().collect();
        let expected: usize = SIGNATURES
            .iter()
            .map(|s| s.positional.len() + s.keywords.len())
            .sum();
        assert_eq!(all.len(), expected);
        let unique: std::collections::HashSet<(&str, &str)> =
            all.iter().map(|a| (a.call, a.name)).collect();
        assert_eq!(unique.len(), all.len());
        assert!(all.contains(&Argument {
            call: "sink",
            name: "path",
            passing: Passing::Positional
        }));
        assert!(all.contains(&Argument {
            call: "task",
            name: "partitions",
            passing: Passing::Keyword
        }));
        // What the parser reads on one node kind it reads on all three, apart from
        // `deterministic`, which only an asset has (only an asset's bytes are checked), and
        // `cutoff`, also an asset's only (a sensor's output already counts below it, and a task
        // is never served from cache, #628), and `inputs` on a sensor, an error of its own.
        let keywords = |call: &str| -> Vec<&str> {
            all.iter()
                .filter(|a| a.call == call)
                .map(|a| a.name)
                .filter(|name| *name != "deterministic" || call != "asset")
                .collect()
        };
        assert!(all.contains(&Argument {
            call: "asset",
            name: "deterministic",
            passing: Passing::Keyword
        }));
        let mut asset = keywords("asset");
        asset.retain(|k| *k != "cutoff");
        assert_eq!(asset, keywords("task"));
        let mut sensor = asset.clone();
        sensor.retain(|k| *k != "inputs" && *k != "batch" && *k != "extra_keys" && *k != "sort_by");
        assert_eq!(keywords("sensor"), sensor);
    }

    #[test]
    fn the_closest_name_wins_and_a_tie_gives_both() {
        let sig = |keywords: &'static [&'static str]| Signature {
            name: "x",
            decorator: true,
            positional: &[],
            keywords,
            deferred: &[],
            usage: "",
            topic: "",
        };
        assert_eq!(sig(&["inputs", "input_s"]).closest("input"), ["inputs"]);
        assert_eq!(
            sig(&["inputs", "inputz"]).closest("input"),
            ["inputs", "inputz"]
        );
        assert_eq!(
            sig(&["inputs", "inputz", "inputy"]).closest("input"),
            Vec::<&str>::new()
        );
    }

    /// Parameters of a stub: (positional-only, accepted by keyword), `self` and the decorated
    /// function `fn` left out. Panics on `*args` / `**kwargs`: a stub that takes anything
    /// would run code that barca rejects.
    fn stub_parameters(name: &str, params: &ast::Parameters) -> (Vec<String>, Vec<String>) {
        assert!(
            params.vararg.is_none() && params.kwarg.is_none(),
            "the stub `{name}` takes *args or **kwargs: it would accept arguments barca rejects"
        );
        let own = |n: &str| n != "self" && (n != "fn" || name == "batches_by");
        let positional = params
            .posonlyargs
            .iter()
            .map(|p| p.name().to_string())
            .filter(|n| own(n))
            .collect();
        let keywords = params
            .args
            .iter()
            .chain(&params.kwonlyargs)
            .map(|p| p.name().to_string())
            .filter(|n| own(n))
            .collect();
        (positional, keywords)
    }

    /// The Python stubs are what a type checker, an IDE and `python pipeline.py` see. Their
    /// signatures must accept exactly what the check accepts.
    #[test]
    fn the_python_stubs_accept_exactly_these_arguments() {
        let path = repo_root().join("python/barca/__init__.py");
        let source = std::fs::read_to_string(&path).unwrap();
        let module = ruff_python_parser::parse_module(&source)
            .unwrap()
            .into_syntax();

        // `@overload` signatures type a decorator used bare and with arguments; the
        // implementation that follows them is the one stub.
        let is_overload = |f: &ast::StmtFunctionDef| {
            f.decorator_list.iter().any(|d| match &d.expression {
                Expr::Name(n) => n.id.as_str() == "overload",
                Expr::Attribute(a) => a.attr.as_str() == "overload",
                _ => false,
            })
        };
        let mut seen = Vec::new();
        for stmt in &module.body {
            let (name, params) = match stmt {
                Stmt::FunctionDef(f) if is_overload(f) => continue,
                Stmt::FunctionDef(f) => (f.name.as_str(), &*f.parameters),
                Stmt::ClassDef(c) => {
                    let init = c.body.iter().find_map(|s| match s {
                        Stmt::FunctionDef(f) if f.name.as_str() == "__init__" => Some(f),
                        _ => None,
                    });
                    match init {
                        Some(f) => (c.name.as_str(), &*f.parameters),
                        None => continue,
                    }
                }
                _ => continue,
            };
            let Some(sig) = Signature::named(name) else {
                continue;
            };
            let (positional, keywords) = stub_parameters(name, params);
            assert_eq!(
                keywords, sig.keywords,
                "keyword arguments of `{name}` in python/barca/__init__.py differ from \
                 SIGNATURES in crates/barca-python/src/decorator_args.rs"
            );
            assert_eq!(
                positional, sig.positional,
                "positional-only parameters of `{name}` in python/barca/__init__.py differ \
                 from SIGNATURES"
            );
            seen.push(name.to_string());
        }
        let expected: Vec<&str> = SIGNATURES.iter().map(|s| s.name).collect();
        seen.sort();
        let mut sorted = expected.clone();
        sorted.sort();
        assert_eq!(
            seen, sorted,
            "every entry of SIGNATURES needs a stub, and one only"
        );
    }

    #[test]
    fn walrus_bindings_are_conservative_in_every_definition_scope() {
        for statement in [
            "def install(x=(asset := custom)): pass",
            "@(asset := custom)\ndef install(): pass",
            "class Install((asset := custom)): pass",
            "@(asset := custom)\nclass Install: pass",
            "def install():\n    (asset := custom)",
            "def install():\n    global asset\n    asset = custom",
            "def outer():\n    asset = custom\n    def inner():\n        nonlocal asset\n        (asset := custom)",
        ] {
            let source = format!("from barca import asset\n{statement}\n");
            let parsed = ruff_python_parser::parse_module(&source).unwrap();
            assert!(
                !BarcaNames::of(&parsed.syntax().body).contains("asset"),
                "{statement}"
            );
        }
    }

    #[test]
    fn explicit_namespace_reflection_makes_every_imported_name_uncertain() {
        for expression in ["globals", "locals", "vars", "exec", "eval", "__builtins__"] {
            for use_ in [
                format!("namespace = {expression}"),
                format!("from builtins import {expression} as namespace"),
                format!("namespace = builtins.{expression}"),
                format!("def install(default={expression}): pass"),
                format!("def install():\n    return {expression}"),
                format!("def install():\n    return foreign.{expression}"),
            ] {
                let source =
                    format!("from barca import asset, sensor, task, collect, unsafe\n{use_}\n");
                let parsed = ruff_python_parser::parse_module(&source).unwrap();
                let names = BarcaNames::of(&parsed.syntax().body);
                for name in ["asset", "sensor", "task", "collect", "unsafe"] {
                    assert!(!names.contains(name), "{use_}: {name}");
                }
            }
        }
    }

    /// The manual and the site list the accepted arguments in one table, generated from
    /// [`Signature::doc_row`].
    #[test]
    fn the_manual_and_the_site_list_exactly_these_arguments() {
        for file in [
            "crates/barca-cli/docs/assets.md",
            "site/src/content/docs/reference/api/decorators.md",
        ] {
            let text = std::fs::read_to_string(repo_root().join(file)).unwrap();
            let rows: Vec<&str> = text
                .lines()
                .skip_while(|l| !l.starts_with("| Call | Positional arguments |"))
                .skip(2)
                .take_while(|l| l.starts_with('|'))
                .collect();
            let expected: Vec<String> = SIGNATURES.iter().map(Signature::doc_row).collect();
            assert_eq!(
                rows,
                expected,
                "the accepted-arguments table in {file} differs from SIGNATURES. It should \
                 read:\n| Call | Positional arguments | Keyword arguments |\n|---|---|---|\n{}",
                expected.join("\n")
            );
        }
    }
}
