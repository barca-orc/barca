//! Which node a reference means. Works on extracted nodes alone, before any graph exists: the
//! graph ([`barca_model::dag`]) builds its edges with it, groups ([`crate::groups`]) resolve their
//! members with it, and loading ([`crate::load`]) asks it where an import points.

use std::collections::HashMap;

use crate::extracted::ExtractedNode;
use barca_model::dag_error::DagError;

/// Resolves a reference written in one file (`inputs=`, `collect(...)`, `partitions_from(...)`)
/// to the node it means. In order:
///
/// - `asset_ref("file.py:name")`: the node with that id, else `name` in that file (root-relative,
///   then relative to the referencing file), else the one node named `name`.
/// - an imported name (`from m import name`, `m.name`): `name` in the file the import points at
///   (relative imports from the file's package; absolute ones from the file's directory, then
///   the root), else the one node named `name` (a re-export).
/// - a bare name: the function in the same file, else the one node with that name anywhere.
///
/// Several candidates and nothing more specific is an error, never a guess (#202): before,
/// the last file read silently won.
pub(crate) struct Resolver {
    pub(crate) ids: Vec<String>,
    pub(crate) by_id: HashMap<String, usize>,
    by_file: HashMap<(String, String), usize>,
    by_name: HashMap<String, Vec<usize>>,
}

pub(crate) enum Miss {
    NotFound,
    Ambiguous(Vec<String>),
    NotInModule { module: String, file: String },
}

/// For a bare name that no file defines: the star imports in `file` that may have been meant
/// to provide it, as a clause to end the error with (`; ...`), or nothing. A star import that
/// could be read is followed when the file is parsed (`file_names::FileNames`), so a name
/// that reaches here was not among its names, or the star import could not be read. The file
/// and the modules it star-imports are read again only on this error path, the modules where
/// Python would usually find them (beside the file, then in the working directory): only the
/// wording depends on it.
pub(crate) fn star_import_hint(file: &str, name: &str) -> String {
    use ruff_python_ast::{Stmt, visitor, visitor::Visitor};
    use ruff_text_size::Ranged;
    struct Stars(Vec<(usize, u32, String)>);
    impl<'a> Visitor<'a> for Stars {
        fn visit_stmt(&mut self, stmt: &'a Stmt) {
            match stmt {
                // Another scope: not a binding of the module.
                Stmt::FunctionDef(_) | Stmt::ClassDef(_) => return,
                Stmt::ImportFrom(import)
                    if import.names.iter().any(|alias| alias.name.as_str() == "*") =>
                {
                    let module = import.module.as_ref().map_or("", |m| m.as_str());
                    if import.level > 0 || module != "barca" {
                        self.0.push((
                            import.range().start().to_usize(),
                            import.level,
                            module.to_string(),
                        ));
                    }
                }
                _ => {}
            }
            visitor::walk_stmt(self, stmt);
        }
    }
    let Ok(source) = std::fs::read_to_string(file) else {
        return String::new();
    };
    let Ok(parsed) = ruff_python_parser::parse_module(&source) else {
        return String::new();
    };
    let mut stars = Stars(Vec::new());
    visitor::walk_body(&mut stars, &parsed.syntax().body);
    if stars.0.is_empty() {
        return String::new();
    }
    let dir = match std::path::Path::new(file).parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => std::path::PathBuf::from("."),
    };
    // Whether the module is known not to bind `name`: it was found, its names can be read,
    // and `name` is none of them, for certain or perhaps.
    let lacks = |level: u32, module: &str| {
        let mut bases = Vec::new();
        if level == 0 {
            bases.extend([dir.clone(), std::path::PathBuf::from(".")]);
        } else {
            let mut base = dir.clone();
            for _ in 1..level {
                base = base.join("..");
            }
            bases.push(base);
        }
        let relative: std::path::PathBuf = module.split('.').filter(|p| !p.is_empty()).collect();
        let found = bases.iter().find_map(|base| {
            let path = base.join(&relative);
            [path.with_extension("py"), path.join("__init__.py")]
                .into_iter()
                .find_map(|candidate| std::fs::read_to_string(candidate).ok())
        });
        found
            .and_then(|source| crate::decorator_args::star_exports(&source))
            .is_some_and(|read| {
                !read.names.iter().any(|n| n == name)
                    && !read.barca.iter().any(|(n, _)| n == name)
                    && !read.maybe.iter().any(|(n, _)| n == name)
            })
    };
    let written = |(offset, level, module): &(usize, u32, String)| {
        let line = source[..*offset].matches('\n').count() + 1;
        format!(
            "`from {}{module} import *` (line {line})",
            ".".repeat(*level as usize)
        )
    };
    let (without, possible): (Vec<_>, Vec<_>) = stars
        .0
        .iter()
        .partition(|(_, level, module)| lacks(*level, module));
    let list = |stars: &[&(usize, u32, String)]| {
        stars
            .iter()
            .map(|star| written(star))
            .collect::<Vec<_>>()
            .join(", ")
    };
    match &possible[..] {
        [] => format!(
            "; {file} does not define '{name}', and no star import in it binds that name: \
             {} {}",
            list(&without),
            if without.len() == 1 {
                format!("was read, and no '{name}' is bound at the top level of what it imports")
            } else {
                format!("were read, and no '{name}' is bound at the top level of what they import")
            },
        ),
        possible => {
            let by_name = match possible {
                [(_, level, module)] => format!(
                    " (`from {}{module} import {name}`)",
                    ".".repeat(*level as usize)
                ),
                _ => " from the module that defines it".to_string(),
            };
            format!(
                "; {file} does not define '{name}', and barca did not find it through {}: it \
                 follows a star import only into a project module whose names it can read \
                 without running it, and only to a name that module binds at its top level. \
                 Import it by name{by_name}",
                list(possible),
            )
        }
    }
}

pub(crate) fn norm_path(p: &std::path::Path) -> String {
    barca_model::config::normalize_lexically(p)
        .to_string_lossy()
        .replace('\\', "/")
}

/// Whether `dir` (root-relative; the root is the working directory) is a package: every
/// directory from the root down to it has an `__init__.py`. The root itself is not.
fn in_package(dir: &std::path::Path) -> bool {
    use std::path::Component;
    let mut current = std::path::PathBuf::new();
    let mut any = false;
    for component in dir.components() {
        match component {
            Component::CurDir => continue,
            Component::Normal(part) => current.push(part),
            _ => return false,
        }
        if !current.join("__init__.py").is_file() {
            return false;
        }
        any = true;
    }
    any
}

pub(crate) fn file_dir(file: &str) -> std::path::PathBuf {
    std::path::Path::new(file)
        .parent()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_default()
}

impl Resolver {
    pub(crate) fn new(nodes: &[ExtractedNode]) -> Self {
        let mut r = Resolver {
            ids: Vec::with_capacity(nodes.len()),
            by_id: HashMap::new(),
            by_file: HashMap::new(),
            by_name: HashMap::new(),
        };
        for (i, n) in nodes.iter().enumerate() {
            let id = n.continuity_key();
            r.by_id.insert(id.clone(), i);
            r.ids.push(id);
            r.by_file.insert(
                (
                    norm_path(std::path::Path::new(&n.source_file)),
                    n.function_name.clone(),
                ),
                i,
            );
            r.by_name
                .entry(n.function_name.clone())
                .or_default()
                .push(i);
        }
        r
    }

    pub(crate) fn resolve_id(
        &self,
        file: &str,
        reference: &barca_model::model::NodeRef,
    ) -> Option<String> {
        self.resolve(file, reference)
            .ok()
            .map(|i| self.ids[i].clone())
    }

    pub(crate) fn in_file(&self, file: &std::path::Path, name: &str) -> Option<usize> {
        self.by_file
            .get(&(norm_path(file), name.to_string()))
            .copied()
    }

    fn unique(&self, name: &str) -> Result<usize, Miss> {
        match self.by_name.get(name).map(Vec::as_slice) {
            Some([one]) => Ok(*one),
            Some(many) if !many.is_empty() => Err(Miss::Ambiguous(
                many.iter().map(|&i| self.ids[i].clone()).collect(),
            )),
            _ => Err(Miss::NotFound),
        }
    }

    /// Candidate files for `module` imported from `from_file`, most specific first.
    pub(crate) fn module_files(from_file: &str, module: &str) -> Vec<std::path::PathBuf> {
        let level = module.chars().take_while(|c| *c == '.').count();
        let rest = module[level..].replace('.', "/");
        let mut bases = Vec::new();
        if level > 0 {
            let mut base = file_dir(from_file);
            for _ in 1..level {
                base = base.join("..");
            }
            bases.push(base);
        } else if in_package(&file_dir(from_file)) {
            // A file inside a package is imported by its dotted name with only the root on
            // the import path (`project_modules::PipelineLayout`), so `from pkg.mod import x`
            // in `pkg/a.py` is `pkg/mod.py`, never `pkg/pkg/mod.py`.
            bases.push(std::path::PathBuf::new());
        } else {
            bases.push(file_dir(from_file));
            bases.push(std::path::PathBuf::new());
        }
        let mut out = Vec::new();
        for base in bases {
            if rest.is_empty() {
                out.push(base.join("__init__.py"));
            } else {
                out.push(base.join(format!("{rest}.py")));
                out.push(base.join(&rest).join("__init__.py"));
            }
        }
        out
    }

    pub(crate) fn resolve(
        &self,
        from_file: &str,
        r: &barca_model::model::NodeRef,
    ) -> Result<usize, Miss> {
        use barca_model::model::NodeRef;
        match r {
            NodeRef::FunctionName(name) => self
                .in_file(std::path::Path::new(from_file), name)
                .map_or_else(|| self.unique(name), Ok),
            NodeRef::Canonical(s) => {
                if let Some(&i) = self.by_id.get(s) {
                    return Ok(i);
                }
                let Some((path, name)) = s.rsplit_once(':') else {
                    return self.unique(s);
                };
                let rel = file_dir(from_file).join(path);
                self.in_file(std::path::Path::new(path), name)
                    .or_else(|| self.in_file(&rel, name))
                    .map_or_else(|| self.unique(name), Ok)
            }
            NodeRef::Imported { module, name } => {
                let files = Self::module_files(from_file, module);
                if let Some(i) = files.iter().find_map(|f| self.in_file(f, name)) {
                    return Ok(i);
                }
                match self.unique(name) {
                    // Name the file the import reaches, not the first path tried (#551).
                    Err(Miss::NotFound) => Err(Miss::NotInModule {
                        module: module.clone(),
                        file: norm_path(files.iter().find(|f| f.is_file()).unwrap_or(&files[0])),
                    }),
                    other => other,
                }
            }
        }
    }

    /// `resolve`, as the DagError for input `param` of `node`.
    pub(crate) fn resolve_input(
        &self,
        node: &ExtractedNode,
        param: &str,
        r: &barca_model::model::NodeRef,
    ) -> Result<usize, DagError> {
        self.resolve(&node.source_file, r).map_err(|miss| {
            let node_id = node.continuity_key();
            let upstream = match r {
                barca_model::model::NodeRef::Canonical(s) => s.clone(),
                other => other.resolution_name().to_string(),
            };
            match miss {
                Miss::NotFound => DagError::UnresolvedInput {
                    node: node_id,
                    param: param.to_string(),
                    hint: match r {
                        barca_model::model::NodeRef::FunctionName(name) => {
                            star_import_hint(&node.source_file, name)
                        }
                        _ => String::new(),
                    },
                    upstream,
                },
                Miss::Ambiguous(ids) => DagError::AmbiguousInput {
                    node: node_id,
                    param: param.to_string(),
                    upstream,
                    candidates: ids.join(", "),
                },
                Miss::NotInModule { module, file } => DagError::UnresolvedImport {
                    node: node_id,
                    param: param.to_string(),
                    name: upstream,
                    module,
                    file,
                },
            }
        })
    }
}
