//! Static check: which declared data inputs does a step's function never use? (#231)
//!
//! Pure function over the function's AST, called by the parser while it already holds the
//! parsed file, so the check costs two walks of each decorated function body that declares
//! data inputs (one for the imports made inside it, one for the uses) and no second parse.
//! Nothing is imported or executed.
//!
//! The rule is conservative: a warning must mean the input is really unused, so every case the
//! analysis cannot see through reports nothing. See `barca docs assets`, "Unused inputs".

use ruff_python_ast::visitor::{self, Visitor};
use ruff_python_ast::{self as ast, Expr, Stmt};

use std::collections::HashMap;

use crate::extracted::DeclaredInput;
use barca_model::model::ValueType;

/// Names through which a function can reach its own parameters without naming them. A body
/// that mentions any of these, as a bare name (also when imported under another name) or as an
/// attribute (`builtins.locals`, `frame.f_locals`, `sys._getframe`), is never reported.
/// `inspect.stack` belongs here too but `stack` alone is too common a name (`np.stack`,
/// `df.stack()`), so it is matched with its module: see [`STACK_MODULE`].
/// `globals` is not here: it cannot expose a parameter.
///
/// This is the one place the lists live; the manual (`assets.md`, "Unused inputs") repeats
/// them and a test keeps them in step.
pub(crate) const DYNAMIC_ACCESS: &[&str] = &[
    "locals",
    "vars",
    "eval",
    "exec",
    "currentframe",
    "_getframe",
    "f_locals",
    "f_back",
    "getargvalues",
];

/// `inspect.stack` (as `inspect.stack`, under a module alias, or `from inspect import stack`)
/// is dynamic access like [`DYNAMIC_ACCESS`]: the frames it returns hold the parameters.
pub(crate) const STACK_MODULE: (&str, &str) = ("inspect", "stack");

/// Calls that take a query, an expression or a table name as text and resolve names in it
/// against the caller's variables: DuckDB (`duckdb.sql`, `con.execute`, `duckdb.query`,
/// `duckdb.table("orders")`, `duckdb.view("orders")`), polars (`pl.sql`, `pl.SQLContext`),
/// pandas (`df.query`, `pd.read_sql` on a DuckDB connection; `df.eval` is covered by `eval` in
/// [`DYNAMIC_ACCESS`]). Matched by the called name: as an attribute (`d.sql`, whatever `d` is),
/// bare, or bare under an import alias (`from duckdb import sql as dsql`).
///
/// When every argument of such a call is a literal, the string literals are searched for input
/// names like any other string. When any argument is anything else (a variable, a constant
/// defined elsewhere, an f-string, a concatenation), the text cannot be read here, so the
/// function is never reported. The same holds when an entry point is used as a value instead
/// of being called (`q = duckdb.sql`, `map(con.execute, queries)`): where it is called, and
/// with what, is not followed.
///
/// One case is provably not an entry point: `module.name(...)` where `module` is bound by an
/// import to a module of [`crate::unrelated_modules`] (the standard library and a list of
/// well-known packages) and never rebound: `pa.table(d)`, `np.view(...)`, `json.query`. Every
/// other receiver silences: a local, a parameter, an attribute chain, a call result (it may be
/// a connection, a cursor, a frame or a relation), and any module not on that list, such as
/// a module of the project (`mylib.sql(QUERY)` may be a re-exported `duckdb.sql`).
pub(crate) const SQL_ENTRY_POINTS: &[&str] = &[
    "sql",
    "execute",
    "executemany",
    "query",
    "from_query",
    "table",
    "view",
    "read_sql",
    "read_sql_query",
    "SQLContext",
];

/// What a name at the top of the file was imported as, for seeing through aliases.
pub enum Imported<'n> {
    /// `from module import name [as local]`
    Name { module: &'n str, name: &'n str },
    /// `import module [as local]`
    Module(&'n str),
}

impl<'n> Imported<'n> {
    /// (module, name imported from it), the name being `None` for a module import.
    fn parts(&self) -> (&'n str, Option<&'n str>) {
        match *self {
            Imported::Name { module, name } => (module, Some(name)),
            Imported::Module(module) => (module, None),
        }
    }
}

/// The data inputs of `func` that its body never uses, in declaration order.
///
/// A data input is a parameter wired by `inputs=` whose name does not start with `_`
/// (`_`-prefixed inputs are ordering-only: declared unused on purpose, never reported).
/// It is unused when the body never mentions its name, or mentions it only as the target of
/// `del name`. A mention is
/// - the name in code, in any position and any nested scope: reading it, passing it to a
///   helper, a closure, a comprehension, an f-string, assigning to it;
/// - the name as a whole identifier inside any string or bytes literal of the body, f-string
///   text included (`"select * from orders"`, `"amount > @threshold"`): SQL and expression
///   strings read variables by name. `orders` does not match `reorders` or `orders_v2`, and
///   the match is case-sensitive. A string that is a statement on its own (a docstring) does
///   not count: describing a parameter is not using it. Comments are not part of the AST.
///
/// An input annotated `duckdb.DuckDBPyRelation` is never reported: barca binds it as a view
/// named after the parameter, so SQL in a helper function, which this check does not read,
/// can use it without the body naming it at all.
///
/// Nothing is reported for the whole function when
/// - it takes `**kwargs` (inputs are passed by keyword, so they can arrive there),
/// - its body has no real statement: only a docstring, `pass`, `...` or `raise` (a stub, or a
///   gate that only raises, uses nothing by definition),
/// - its body mentions one of [`DYNAMIC_ACCESS`] or `inspect.stack`,
/// - its body calls one of [`SQL_ENTRY_POINTS`] with any argument that is not a literal, or
///   uses one as a value.
///
/// `imported` says what a top-level name of the file was imported as, so
/// `from inspect import currentframe as cf` and `import inspect as i` are seen.
pub fn unused_inputs<'n>(
    func: &ast::StmtFunctionDef,
    inputs: &[DeclaredInput],
    param_types: &HashMap<String, ValueType>,
    imported: &'n dyn Fn(&str) -> Option<Imported<'n>>,
) -> Vec<String> {
    let params = &func.parameters;
    let mut candidates: Vec<&str> = Vec::new();
    for input in inputs {
        let name = input.param_name.as_str();
        if !name.starts_with('_')
            && !candidates.contains(&name)
            && param_types.get(name) != Some(&ValueType::DuckDB)
            && params
                .iter_non_variadic_params()
                .any(|p| p.parameter.name.as_str() == name)
        {
            candidates.push(name);
        }
    }
    if candidates.is_empty() || params.kwarg.is_some() || is_stub(&func.body) {
        return Vec::new();
    }

    let mut scope = Bindings::default();
    scope.visit_parameters(params);
    visitor::walk_body(&mut scope, &func.body);
    let mut uses = Uses {
        candidates: &candidates,
        used: vec![false; candidates.len()],
        dynamic: false,
        imported,
        local: scope.imports,
        rebound: scope.rebound,
        callee: std::ptr::null(),
    };
    visitor::walk_body(&mut uses, &func.body);
    if uses.dynamic {
        return Vec::new();
    }
    candidates
        .iter()
        .zip(&uses.used)
        .filter(|(_, used)| !**used)
        .map(|(name, _)| name.to_string())
        .collect()
}

/// A body with no real statement: every statement is `pass`, `raise`, or a bare constant
/// (a docstring, `...`).
fn is_stub(body: &[Stmt]) -> bool {
    body.iter().all(|stmt| match stmt {
        Stmt::Pass(_) | Stmt::Raise(_) => true,
        Stmt::Expr(e) => matches!(
            &*e.value,
            Expr::StringLiteral(_)
                | Expr::EllipsisLiteral(_)
                | Expr::NoneLiteral(_)
                | Expr::NumberLiteral(_)
                | Expr::BooleanLiteral(_)
                | Expr::BytesLiteral(_)
        ),
        _ => false,
    })
}

/// Whether `name` occurs in `text` as a whole identifier: not preceded or followed by a
/// letter, a digit or `_`. (`@name`, pandas' spelling of a local, matches: `@` is neither.)
fn mentions_identifier(text: &str, name: &str) -> bool {
    let is_ident = |c: char| c.is_alphanumeric() || c == '_';
    text.match_indices(name).any(|(at, _)| {
        !text[..at].chars().next_back().is_some_and(is_ident)
            && !text[at + name.len()..].chars().next().is_some_and(is_ident)
    })
}

/// What the body binds: the imports made inside it, and every name that is a parameter or is
/// assigned, captured or defined somewhere in it (so an imported name may have changed).
#[derive(Default)]
struct Bindings<'a> {
    imports: Vec<(&'a str, Imported<'a>)>,
    rebound: Vec<&'a str>,
}

impl<'a> Visitor<'a> for Bindings<'a> {
    fn visit_stmt(&mut self, stmt: &'a Stmt) {
        match stmt {
            Stmt::FunctionDef(definition) => {
                self.rebound.push(definition.name.as_str());
                visitor::walk_stmt(self, stmt);
            }
            Stmt::ClassDef(definition) => {
                self.rebound.push(definition.name.as_str());
                visitor::walk_stmt(self, stmt);
            }
            Stmt::ImportFrom(import) => {
                let module = import.module.as_ref().map_or("", |m| m.as_str());
                for alias in &import.names {
                    let name = alias.name.as_str();
                    let local = alias.asname.as_ref().map_or(name, |a| a.as_str());
                    self.imports.push((local, Imported::Name { module, name }));
                }
            }
            Stmt::Import(import) => {
                for alias in &import.names {
                    let module = alias.name.as_str();
                    let local = alias.asname.as_ref().map_or(module, |a| a.as_str());
                    self.imports.push((local, Imported::Module(module)));
                }
            }
            _ => visitor::walk_stmt(self, stmt),
        }
    }

    fn visit_expr(&mut self, expr: &'a Expr) {
        if let Expr::Name(n) = expr
            && !n.ctx.is_load()
        {
            self.rebound.push(n.id.as_str());
        }
        visitor::walk_expr(self, expr);
    }

    fn visit_pattern(&mut self, pattern: &'a ast::Pattern) {
        // Capture/as names, sequence stars and mapping rest names bind identifiers.
        // Value/class patterns merely read names, so continue into their children.
        let captured = match pattern {
            ast::Pattern::MatchAs(p) => p.name.as_ref(),
            ast::Pattern::MatchStar(p) => p.name.as_ref(),
            ast::Pattern::MatchMapping(p) => p.rest.as_ref(),
            _ => None,
        };
        if let Some(name) = captured {
            self.rebound.push(name.as_str());
        }
        visitor::walk_pattern(self, pattern);
    }

    fn visit_parameter(&mut self, parameter: &'a ast::Parameter) {
        self.rebound.push(parameter.name.as_str());
        visitor::walk_parameter(self, parameter);
    }

    fn visit_except_handler(&mut self, handler: &'a ast::ExceptHandler) {
        let ast::ExceptHandler::ExceptHandler(h) = handler;
        if let Some(name) = &h.name {
            self.rebound.push(name.as_str());
        }
        visitor::walk_except_handler(self, handler);
    }
}

struct Uses<'c, 'n, 'a> {
    candidates: &'c [&'c str],
    used: Vec<bool>,
    dynamic: bool,
    /// Imports at the top of the file.
    imported: &'n dyn Fn(&str) -> Option<Imported<'n>>,
    /// Imports inside the body; they shadow the file's.
    local: Vec<(&'a str, Imported<'a>)>,
    /// Parameters and names assigned in the body: not reliably what an import bound them to.
    rebound: Vec<&'a str>,
    /// The callee of the call being walked, so that it is not also taken for a value.
    callee: *const Expr,
}

impl Uses<'_, '_, '_> {
    /// The text of one string literal part of the body: every input named in it is mentioned.
    fn text(&mut self, text: &str) {
        for (i, name) in self.candidates.iter().enumerate() {
            if !self.used[i] && mentions_identifier(text, name) {
                self.used[i] = true;
            }
        }
    }

    /// What the local name `local` was imported as: (module, original name) for a
    /// from-import, (module, None) for a module import.
    fn import_of<'s>(&'s self, local: &str) -> Option<(&'s str, Option<&'s str>)> {
        if let Some((_, imported)) = self.local.iter().rev().find(|(l, _)| *l == local) {
            return Some(imported.parts());
        }
        (self.imported)(local).map(|imported| imported.parts())
    }

    /// Whether `expr` refers to one of [`SQL_ENTRY_POINTS`]: `anything.sql`, a from-imported
    /// `sql` under any local name, or (`bare` only, for a callee) an unimported name `sql`.
    /// `module.sql` is not one when `module` is provably an unrelated module.
    fn is_entry_point(&self, expr: &Expr, bare: bool) -> bool {
        match expr {
            Expr::Name(n) => {
                let name = n.id.as_str();
                match self.import_of(name) {
                    Some((_, Some(original))) if !self.rebound.contains(&name) => {
                        SQL_ENTRY_POINTS.contains(&original)
                    }
                    _ => bare && SQL_ENTRY_POINTS.contains(&name),
                }
            }
            Expr::Attribute(a) => {
                SQL_ENTRY_POINTS.contains(&a.attr.as_str()) && !self.is_other_module(&a.value)
            }
            _ => false,
        }
    }

    /// `receiver` is a name that an import binds to a module of [`crate::unrelated_modules`]
    /// (absolute import, known not to be the user's code), and nothing in the function rebinds
    /// it. Anything less certain is `false`.
    fn is_other_module(&self, receiver: &Expr) -> bool {
        let Expr::Name(n) = receiver else {
            return false;
        };
        let name = n.id.as_str();
        match self.import_of(name) {
            Some((module, None)) if !self.rebound.contains(&name) => {
                crate::unrelated_modules::is_unrelated(module)
            }
            _ => false,
        }
    }

    /// A call of one of [`SQL_ENTRY_POINTS`] with an argument that is not a literal: the
    /// names it reads cannot be known here.
    fn is_unreadable_query(&self, call: &ast::ExprCall) -> bool {
        if !self.is_entry_point(&call.func, true) {
            return false;
        }
        let literal = |e: &Expr| {
            matches!(
                e,
                Expr::StringLiteral(_)
                    | Expr::BytesLiteral(_)
                    | Expr::NumberLiteral(_)
                    | Expr::BooleanLiteral(_)
                    | Expr::NoneLiteral(_)
            )
        };
        let args = &call.arguments;
        !(args.args.iter().all(literal) && args.keywords.iter().all(|k| literal(&k.value)))
    }
}

impl<'a> Visitor<'a> for Uses<'_, '_, 'a> {
    fn visit_stmt(&mut self, stmt: &'a Stmt) {
        match stmt {
            Stmt::Delete(del) => {
                // `del df` is not a use; `del df[0]` and `del df.x` read `df`.
                for target in &del.targets {
                    if !matches!(target, Expr::Name(_)) {
                        self.visit_expr(target);
                    }
                }
            }
            // A string that is a whole statement does nothing: a docstring (of the step or of
            // a nested function), which may describe an input without using it.
            Stmt::Expr(e) if matches!(&*e.value, Expr::StringLiteral(_)) => {}
            _ => visitor::walk_stmt(self, stmt),
        }
    }

    fn visit_expr(&mut self, expr: &'a Expr) {
        // An entry point used as a value (assigned, passed, stored) may be called anywhere
        // with anything. The callee of a call is judged with its arguments instead.
        let is_callee = std::ptr::eq(expr, self.callee);
        if !is_callee && self.is_entry_point(expr, false) {
            self.dynamic = true;
        }
        match expr {
            Expr::Name(n) => {
                let name = n.id.as_str();
                if DYNAMIC_ACCESS.contains(&name) {
                    self.dynamic = true;
                }
                if let Some(i) = self.candidates.iter().position(|c| *c == name) {
                    self.used[i] = true;
                }
                if let Some((module, Some(original))) = self.import_of(name)
                    && (DYNAMIC_ACCESS.contains(&original) || (module, original) == STACK_MODULE)
                {
                    self.dynamic = true;
                }
            }
            Expr::Attribute(a) => {
                let attr = a.attr.as_str();
                if DYNAMIC_ACCESS.contains(&attr) {
                    self.dynamic = true;
                }
                if attr == STACK_MODULE.1
                    && let Expr::Name(receiver) = &*a.value
                {
                    let local = receiver.id.as_str();
                    let module = match self.import_of(local) {
                        Some((module, None)) => module,
                        _ => local,
                    };
                    if module == STACK_MODULE.0 {
                        self.dynamic = true;
                    }
                }
            }
            Expr::Call(call) => {
                if self.is_unreadable_query(call) {
                    self.dynamic = true;
                }
                // The walk below visits the callee first.
                self.callee = &*call.func;
            }
            _ => {}
        }
        visitor::walk_expr(self, expr);
    }

    // Text is collected where the AST hands out every literal part, however the parts are
    // combined: a plain string, each part of an implicit concatenation (also one that mixes
    // plain strings with f-strings), bytes, and the literal text between the `{...}` of an
    // f-string or t-string (a format spec included). No expression shape is matched.
    fn visit_string_literal(&mut self, literal: &'a ast::StringLiteral) {
        self.text(&literal.value);
    }

    fn visit_bytes_literal(&mut self, literal: &'a ast::BytesLiteral) {
        self.text(&String::from_utf8_lossy(&literal.value));
    }

    fn visit_interpolated_string_element(&mut self, element: &'a ast::InterpolatedStringElement) {
        if let ast::InterpolatedStringElement::Literal(literal) = element {
            self.text(&literal.value);
        }
        // The `{...}` parts are code: walked as expressions (nested strings included).
        visitor::walk_interpolated_string_element(self, element);
    }
}

#[cfg(test)]
mod tests;
