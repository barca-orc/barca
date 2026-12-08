//! The functions a submitted graph may call: the public top-level functions of the files a
//! server lists under `[server] operations`. Each carries a digest of its own source and of
//! the project code it reaches, so an edit on the host changes what a submitted node computes.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use barca_model::hash;
use ruff_text_size::Ranged;

use crate::project_modules::ProjectCones;

/// One callable function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operation {
    pub digest: String,
    /// Environment variables the code it reaches reads.
    pub env_reads: Vec<String>,
    pub line: u32,
}

/// By `(file as listed, function name)`, each file read under `root`. A file that cannot be
/// read or parsed is reported beside the others and offers nothing.
pub fn operations(
    root: &Path,
    files: &[String],
) -> (HashMap<(String, String), Operation>, Vec<String>) {
    let mut problems = Vec::new();
    let mut sources = Vec::new();
    for file in files {
        match std::fs::read_to_string(root.join(file)) {
            Ok(source) => sources.push((file, std::rc::Rc::<str>::from(source))),
            Err(error) => problems.push(format!("{file}: {error}")),
        }
    }
    let paths: Vec<PathBuf> = sources.iter().map(|(file, _)| root.join(file)).collect();
    let mut cones = ProjectCones::new(
        root,
        paths
            .iter()
            .zip(&sources)
            .map(|(path, (_, source))| (path.as_path(), source.clone())),
    );
    let mut out = HashMap::new();
    let mut env_scanned = HashMap::new();
    for (index, (file, source)) in sources.iter().enumerate() {
        let module = match ruff_python_parser::parse_module(source) {
            Ok(parsed) => parsed.into_syntax(),
            Err(error) => {
                problems.push(format!("{file}: {error}"));
                continue;
            }
        };
        let pipeline = cones.pipeline(index);
        for statement in &module.body {
            let ruff_python_ast::Stmt::FunctionDef(function) = statement else {
                continue;
            };
            let name = function.name.as_str();
            if name.starts_with('_') {
                continue;
            }
            let (cone, _, env_reads) = pipeline.hash_parts_and_env_reads(name, &mut env_scanned);
            let range = function.range();
            let text = &source[range];
            out.insert(
                ((*file).clone(), name.to_string()),
                Operation {
                    digest: hash::definition_hash(text, &cone, "operation"),
                    env_reads: env_reads.into_iter().collect(),
                    line: source[..usize::from(range.start())].matches('\n').count() as u32 + 1,
                },
            );
        }
    }
    (out, problems)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_top_level_functions_with_a_digest_of_the_code_they_reach() {
        let dir = tempfile::tempdir().unwrap();
        let file = "ops.py".to_string();
        let write = |factor: u8| {
            std::fs::write(
                dir.path().join(&file),
                format!(
                    "from os import system\nK = {factor}\n\ndef _helper():\n    return K\n\n\
                     def double():\n    return _helper()\n\ndef other():\n    return 1\n\n\
                     class C:\n    def method(self):\n        pass\n"
                ),
            )
            .unwrap();
        };
        write(2);
        let (before, problems) = operations(dir.path(), std::slice::from_ref(&file));
        assert!(problems.is_empty(), "{problems:?}");
        let mut names: Vec<_> = before.keys().map(|(_, name)| name.as_str()).collect();
        names.sort_unstable();
        // Not the import, the private helper or the method.
        assert_eq!(names, ["double", "other"]);
        write(3);
        let (after, _) = operations(dir.path(), std::slice::from_ref(&file));
        let key = |name: &str| (file.clone(), name.to_string());
        assert_ne!(before[&key("double")].digest, after[&key("double")].digest);
        assert_eq!(before[&key("other")].digest, after[&key("other")].digest);
    }
}
