//! The sensors and `freshness=Manual` nodes of a project, read from its files without building a graph.
//! Garbage collection asks for them (`barca_store::gc::ManualNodes`): it runs after commands
//! that loaded one file, and in `barca gc`, which loads none.

use std::collections::HashSet;
use std::path::Path;

/// The sensors and `freshness=Manual` nodes of the project at `root`, read statically (no import) from the
/// files a walk of the project finds and those of `named` (root-relative) that exist. `None`
/// when one of those files cannot be read or parsed: then the protected set is unknown.
pub fn manual_nodes(root: &Path, named: &HashSet<String>) -> Option<HashSet<String>> {
    retained_nodes(root, named, false)
}

/// Automatic cleanup cannot tell whether a key produced upstream will ever
/// come back. Preserve the latest result per key without running its source.
pub fn retained_nodes(
    root: &Path,
    named: &HashSet<String>,
    automatic: bool,
) -> Option<HashSet<String>> {
    let toml = barca_model::config::load_toml(root)
        .ok()?
        .unwrap_or_default();
    let mut files: HashSet<String> =
        crate::discover::discover(root, &[], &toml.discovery.unwrap_or_default())
            .unwrap_or_default()
            .into_iter()
            .collect();
    for file in named {
        if !files.contains(file) && root.join(file).is_file() {
            files.insert(file.clone());
        }
    }
    let mut out = HashSet::new();
    for file in files {
        let source = std::fs::read_to_string(root.join(&file)).ok()?;
        for node in crate::parse::extract_nodes(&source, &file).ok()? {
            if node.freshness.retain_current_result(node.kind)
                || automatic
                    && node.partitions.values().any(|spec| {
                        matches!(spec, barca_model::model::PartitionSpec::DerivedFrom { .. })
                    })
            {
                out.insert(node.continuity_key());
            }
        }
    }
    Some(out)
}
