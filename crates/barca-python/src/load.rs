//! Loading a project: from source files to a [`Dag`], with dynamic partitions resolved.
//!
//! Parsing is static (ruff's AST); the only Python that runs is the subprocess that lists a
//! dynamic partition's values.

use crate::parse::extract_pipeline;
use barca_model::BarcaError;
use barca_model::dag::Dag;
use barca_model::file_state::FileState;
use barca_model::graph_document::ExternalInput;
use barca_model::process::Until;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

/// Build the DAG from source files. The work is genuinely blocking (file I/O,
/// parsing, and a Python subprocess for dynamic partitions), so it runs on the
/// blocking pool rather than an async worker thread.
pub async fn build_dag(file_args: &[String], python: &std::path::Path) -> Result<Dag, BarcaError> {
    build_dag_until(file_args, python, Until::done()).await
}

/// Build a run's graph with cancellation reaching its resolver subprocesses.
pub async fn build_dag_until(
    file_args: &[String],
    python: &std::path::Path,
    until: Until<'_>,
) -> Result<Dag, BarcaError> {
    let files = file_args.to_vec();
    let py = python.to_path_buf();
    let cancel = until.cancel.cloned();
    let deadline = until.deadline;
    tokio::task::spawn_blocking(move || {
        build_dag_blocking_until(
            &files,
            &py,
            Until {
                cancel: cancel.as_ref(),
                deadline,
            },
        )
    })
    .await
    .map_err(|e| BarcaError::Other(format!("DAG analysis task failed: {e}")))?
}

/// Load source without importing it or evaluating dynamic partition expressions.
/// Cached reads use literal keys, recorded keys or an explicit selection instead.
pub async fn build_static_dag(files: &[String]) -> Result<Dag, BarcaError> {
    let files = files.to_vec();
    tokio::task::spawn_blocking(move || {
        load_files(
            &files,
            &ImportedSources::default(),
            std::path::Path::new("python"),
            false,
            false,
            &Default::default(),
            Until::done(),
        )
        .map(|loaded| loaded.dag)
    })
    .await
    .map_err(|e| BarcaError::Other(format!("static DAG analysis failed: {e}")))?
}

/// A source or definition that could not join the served graph.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct LoadError {
    pub file: String,
    pub error: String,
    pub affected_nodes: Vec<String>,
}

/// Serve-only loading: retain valid definitions and report invalid sources/dependents.
pub async fn build_partial_dag(
    files: &[String],
    python: &std::path::Path,
) -> Result<(Dag, Vec<LoadError>), BarcaError> {
    build_partial_dag_until(files, python, Until::done()).await
}

/// Serve-only loading for an accepted run, with cancellable resolvers.
pub async fn build_partial_dag_until(
    files: &[String],
    python: &std::path::Path,
    until: Until<'_>,
) -> Result<(Dag, Vec<LoadError>), BarcaError> {
    let files = files.to_vec();
    let python = python.to_path_buf();
    let cancel = until.cancel.cloned();
    let deadline = until.deadline;
    tokio::task::spawn_blocking(move || {
        load_blocking(
            &files,
            &python,
            true,
            Until {
                cancel: cancel.as_ref(),
                deadline,
            },
        )
    })
    .await
    .map_err(|e| BarcaError::Other(format!("DAG analysis task failed: {e}")))?
}

/// [`build_partial_dag_until`] for a server that also holds submitted graphs: `supplied` are
/// their node ids, and the inputs that name one come back instead of failing.
pub async fn build_host_dag_until(
    files: &[String],
    supplied: std::collections::HashSet<String>,
    python: &std::path::Path,
    until: Until<'_>,
) -> Result<(Dag, Vec<ExternalInput>, Vec<LoadError>), BarcaError> {
    let files = files.to_vec();
    let python = python.to_path_buf();
    let cancel = until.cancel.cloned();
    let deadline = until.deadline;
    tokio::task::spawn_blocking(move || {
        load_files(
            &files,
            &ImportedSources::default(),
            &python,
            true,
            true,
            &supplied,
            Until {
                cancel: cancel.as_ref(),
                deadline,
            },
        )
        .map(|loaded| (loaded.dag, loaded.external, loaded.errors))
    })
    .await
    .map_err(|e| BarcaError::Other(format!("DAG analysis task failed: {e}")))?
}

/// The directory a pipeline file lives in, as a path that can be read: the directory its helper
/// modules are scanned from (static analysis), and the one `barca serve --watch` watches.
///
/// `Path::new("p.py").parent()` is `Some("")`, an empty path that `read_dir` cannot open, so a
/// bare filename used to scan no helpers at all (#178). Every spelling of the same file must
/// scan the same directory: `p.py` and `./p.py` give `.`, `sub/p.py` gives `sub`, and an
/// absolute path gives its parent. (The CLI already normalizes file arguments to root-relative
/// paths, so node ids do not depend on the spelling either.)
pub fn source_dir(file: &std::path::Path) -> PathBuf {
    match file.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

/// The pipeline files that the loaded nodes take inputs from but that were not given: the
/// files named in `from pipelines.transforms import daily_revenue` (used in `inputs=` or
/// `partitions_from`) or `asset_ref("pipelines/transforms.py:daily_revenue")`, followed
/// transitively (#551).
///
/// Naming files on the command line selects what is read, but such an input cannot be resolved
/// without reading the file that defines it. Each candidate is the file the DAG resolver would
/// look in (`node_refs::Resolver::module_files`: a packaged file's absolute import from the root;
/// otherwise its own directory, then the root), kept only when it defines an
/// `@asset`/`@task`/`@sensor` of that name. With the whole project loaded every candidate is
/// already in `loaded`, so nothing is read from disk. Paths are root-relative (the working
/// directory), in the order found.
///
/// A `group(...)` in a given file names its members and output the same way (`group_refs`: the
/// file, what it names), so the file that defines one is read too (#1334).
///
/// With them, every path looked at for a node that is in no loaded file, whether a file was
/// there or not: a module created there later changes what is loaded.
///
/// `within` is the project root of a server's load, with symlinks resolved: a server reads no
/// file outside it for an input or a member, so such a candidate is not looked at and the
/// reference is returned in `refused` instead ([`inside`]). A one-shot command passes `None`
/// and follows wherever the reference leads, as it always has.
fn imported_sources(
    loaded_nodes: &[(String, Vec<crate::extracted::ExtractedNode>)],
    group_refs: &[(String, Vec<barca_model::model::NodeRef>)],
    loaded: &std::collections::HashSet<String>,
    within: Option<&std::path::Path>,
) -> ImportedSources {
    use barca_model::model::{NodeRef, PartitionSpec};
    use std::collections::{HashMap, HashSet};
    let norm = |p: &std::path::Path| {
        barca_model::config::normalize_lexically(p)
            .to_string_lossy()
            .replace('\\', "/")
    };
    let parse = |file: &str| -> Option<Vec<crate::extracted::ExtractedNode>> {
        let source = fs::read_to_string(file).ok()?;
        extract_pipeline(&source, file, |_| None)
            .ok()
            .map(|(nodes, _)| nodes)
    };
    let mut loaded: HashSet<String> = loaded.clone();
    // Files probed on disk: their nodes, `None` when missing or unparseable. With the
    // file's state just before it was read, `None` when no file was there at all.
    let mut probed: HashMap<
        String,
        (
            Option<FileState>,
            Option<Vec<crate::extracted::ExtractedNode>>,
        ),
    > = HashMap::new();
    let mut refused = Vec::new();
    // Each file with what it names: its nodes' inputs and partition sources, its groups' members.
    let refs_of = |nodes: &[crate::extracted::ExtractedNode]| -> Vec<NodeRef> {
        nodes
            .iter()
            .flat_map(|node| {
                node.inputs
                    .iter()
                    .map(|i| &i.upstream)
                    .chain(node.partitions.values().filter_map(|p| match p {
                        PartitionSpec::DerivedFrom { source_ref } => Some(source_ref),
                        _ => None,
                    }))
            })
            .cloned()
            .collect()
    };
    let mut queue: Vec<(String, Vec<NodeRef>)> = group_refs.to_vec();
    queue.extend(
        loaded_nodes
            .iter()
            .map(|(file, nodes)| (file.clone(), refs_of(nodes))),
    );
    let mut added = Vec::new();
    while let Some((file, refs)) = queue.pop() {
        for r in &refs {
            let (candidates, name) = match r {
                NodeRef::Imported { module, name } => (
                    crate::node_refs::Resolver::module_files(&file, module),
                    name.as_str(),
                ),
                NodeRef::Canonical(value) => match value.rsplit_once(':') {
                    Some((path, name)) => (
                        vec![
                            PathBuf::from(path),
                            source_dir(std::path::Path::new(&file)).join(path),
                        ],
                        name,
                    ),
                    None => continue,
                },
                NodeRef::FunctionName(_) => continue,
            };
            let candidates: Vec<String> = candidates.iter().map(|c| norm(c)).collect();
            if candidates.iter().any(|c| loaded.contains(c)) {
                continue;
            }
            let (candidates, outside): (Vec<String>, Vec<String>) = match within {
                Some(root) => candidates
                    .into_iter()
                    .partition(|c| inside(root, std::path::Path::new(c))),
                None => (candidates, Vec::new()),
            };
            let found = candidates.into_iter().find(|c| {
                probed
                    .entry(c.clone())
                    .or_insert_with(|| {
                        let state = FileState::of(std::path::Path::new(c));
                        let nodes = state.is_some().then(|| parse(c)).flatten();
                        (state, nodes)
                    })
                    .1
                    .as_ref()
                    .is_some_and(|nodes| nodes.iter().any(|n| n.function_name == name))
            });
            if let Some(found) = found {
                loaded.insert(found.clone());
                let nodes = probed
                    .get(&found)
                    .and_then(|(_, nodes)| nodes.clone())
                    .unwrap_or_default();
                queue.push((found.clone(), refs_of(&nodes)));
                added.push(found);
            } else if let Some(path) = outside.into_iter().next() {
                refused.push(Refused {
                    file: file.clone(),
                    reference: r.clone(),
                    path,
                });
            }
        }
    }
    let mut looked_at: Vec<(PathBuf, Option<FileState>)> = probed
        .into_iter()
        .map(|(path, (state, _))| (PathBuf::from(path), state))
        .collect();
    looked_at.sort_by(|a, b| a.0.cmp(&b.0));
    ImportedSources {
        files: added,
        looked_at,
        refused,
    }
}

/// True when `path` (relative to the working directory, which is the project root) is under
/// `root` once `..` and symlinks are resolved. `root` is already resolved. A path that does not
/// exist yet is resolved as far as it exists.
fn inside(root: &std::path::Path, path: &std::path::Path) -> bool {
    let path = root.join(path);
    if let Ok(real) = path.canonicalize() {
        return real.starts_with(root);
    }
    let path = barca_model::config::normalize_lexically(&path);
    let mut rest = Vec::new();
    let mut existing = path.as_path();
    loop {
        if let Ok(mut real) = existing.canonicalize() {
            real.extend(rest.iter().rev());
            return real.starts_with(root);
        }
        match (existing.parent(), existing.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name);
                existing = parent;
            }
            _ => return false,
        }
    }
}

/// A reference a server's load did not follow: `path`, where its node would be looked for, is
/// outside the project root.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Refused {
    /// The loaded file that names it.
    file: String,
    reference: barca_model::model::NodeRef,
    path: String,
}

impl Refused {
    /// What is added to the message of the input or the group that names it.
    fn note(&self) -> String {
        format!(
            "'{}' is outside the project root: a server reads a file it was not started with \
             only under the root (`barca docs discovery`)",
            self.path
        )
    }
}

/// What [`imported_sources`] found: the pipeline files to read besides the given ones, and
/// every path it looked at for them.
#[derive(Default)]
struct ImportedSources {
    files: Vec<String>,
    /// Each with its state just before it was looked at, `None` when no file was there. For
    /// the second pass of a load, every path the first pass looked at as well, the given
    /// files included: the second pass reads them again, and a file that changed in between
    /// was followed from one text and loaded from another.
    looked_at: Vec<(PathBuf, Option<FileState>)>,
    refused: Vec<Refused>,
}

pub fn build_dag_blocking(
    file_args: &[String],
    python: &std::path::Path,
) -> Result<Dag, BarcaError> {
    build_dag_blocking_until(file_args, python, Until::done())
}

/// [`build_dag_blocking`] with cancellation reaching its resolver subprocesses. A run is handed
/// this function (`barca_run::execution::Frontend::load`) and calls it on the blocking pool,
/// as [`build_dag_until`] does.
pub fn build_dag_blocking_until(
    file_args: &[String],
    python: &std::path::Path,
    until: Until<'_>,
) -> Result<Dag, BarcaError> {
    load_blocking(file_args, python, false, until).map(|(dag, _)| dag)
}

/// [`build_dag_blocking`], with the Python frontend's nodes the graph was built from: what the
/// parser extracted, cones hashed and partition keys evaluated. For tests that check the
/// frontend against the graph; nothing that plans or runs reads extracted nodes.
#[doc(hidden)]
pub fn build_dag_and_extracted_blocking(
    file_args: &[String],
    python: &std::path::Path,
) -> Result<(Dag, Vec<crate::extracted::ExtractedNode>), BarcaError> {
    load_files(
        file_args,
        &ImportedSources::default(),
        python,
        false,
        true,
        &Default::default(),
        Until::done(),
    )
    .map(|loaded| (loaded.dag, loaded.nodes))
}

fn load_blocking(
    file_args: &[String],
    python: &std::path::Path,
    partial: bool,
    until: Until<'_>,
) -> Result<(Dag, Vec<LoadError>), BarcaError> {
    load_files(
        file_args,
        &ImportedSources::default(),
        python,
        partial,
        true,
        &Default::default(),
        until,
    )
    .map(|loaded| (loaded.dag, loaded.errors))
}

struct Loaded {
    dag: Dag,
    errors: Vec<LoadError>,
    nodes: Vec<crate::extracted::ExtractedNode>,
    external: Vec<ExternalInput>,
}

/// [`load_blocking`] of `file_args`, after `imported`: pipeline files read only because a
/// node in `file_args` takes an input from them (#551) or a group in `file_args` names a node
/// in them (#1334). Only their nodes upstream of a node in `file_args`, the nodes such a group
/// names and what is upstream of those are kept, so naming one file never runs another file's
/// unrelated assets. A server's load (`partial`) reads them the same way: the files it was
/// started with are the given ones.
fn load_files(
    file_args: &[String],
    imported: &ImportedSources,
    python: &std::path::Path,
    partial: bool,
    evaluate: bool,
    supplied: &std::collections::HashSet<String>,
    until: Until<'_>,
) -> Result<Loaded, BarcaError> {
    let ImportedSources {
        files: imported,
        looked_at,
        refused,
    } = imported;
    let mut refused = refused.clone();
    let file_args: Vec<String> = imported.iter().chain(file_args).cloned().collect();
    let file_args = file_args.as_slice();
    let mut errors = Vec::new();
    // Read pipeline sources first, so discovery and hashing share the import-path cache.
    let mut sources: Vec<(PathBuf, std::rc::Rc<str>)> = Vec::with_capacity(file_args.len());
    let mut group_declarations = Vec::new();
    let mut nodes_by_file: Vec<Vec<crate::extracted::ExtractedNode>> = Vec::new();
    // Every project file this load looks at, with its state just before the first look. An
    // earlier pass looked first.
    // In the order looked at while it is filled; sorted, and each path left with its first
    // look, once at the end ([`sorted_by_path`]): a project with a pipeline file per
    // directory looks at a path per pair of directories (#1376).
    let mut looked: Vec<(PathBuf, Option<FileState>)> = Vec::new();
    let look = |looked: &mut Vec<(PathBuf, Option<FileState>)>,
                paths: &[(PathBuf, Option<FileState>)]| {
        looked.extend_from_slice(paths);
    };
    look(&mut looked, looked_at);
    for arg in file_args {
        let path = PathBuf::from(arg);
        look(&mut looked, &[(path.clone(), FileState::of(&path))]);
        match fs::read_to_string(&path) {
            Ok(source) => sources.push((path, source.into())),
            Err(error) if partial => errors.push(LoadError {
                file: arg.clone(),
                error: error.to_string(),
                affected_nodes: Vec::new(),
            }),
            Err(error) => return Err(BarcaError::Usage(format!("{}: {error}", path.display()))),
        }
    }

    // Dependency cones. The project root is the working directory (the CLI changes into it),
    // and the workers' too, so it is where their imports resolve from. Helper modules are read
    // only when a step's cone reaches them, each at most once (`project_modules`).
    let root = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut cones = crate::project_modules::ProjectCones::new(
        &root,
        sources
            .iter()
            .map(|(path, source)| (path.as_path(), source.clone())),
    );
    for (index, (path, source)) in sources.iter().enumerate() {
        let file = path.to_string_lossy();
        let pipeline = cones.pipeline(index);
        match extract_pipeline(source, &file, |import| pipeline.star_exports(import)) {
            Ok((nodes, groups)) => {
                nodes_by_file.push(nodes);
                group_declarations.extend(groups);
            }
            Err(error) if partial => {
                errors.push(LoadError {
                    file: file.into_owned(),
                    error: error.to_string(),
                    affected_nodes: Vec::new(),
                });
                nodes_by_file.push(Vec::new());
            }
            Err(error) => return Err(error),
        }
    }
    let import_errors = cones.validate_imports(&nodes_by_file);
    // Project modules that do not parse, by the pipeline file that imports them (#550). The
    // file's steps are refused when a command plans one of them (`cannot_run`).
    let broken_imports: std::collections::HashMap<String, _> = sources
        .iter()
        .enumerate()
        .filter_map(|(index, (path, _))| {
            let broken = cones.broken_import(index)?.clone();
            Some((path.to_string_lossy().into_owned(), broken))
        })
        .collect();
    if !partial && let Some(error) = import_errors.values().next() {
        return Err(BarcaError::Usage(error.clone()));
    }
    // Nodes in command-line order (the last asset is `get file.py`'s final value).
    let mut all_nodes: Vec<crate::extracted::ExtractedNode> = Vec::new();
    // Each helper's environment reads, parsed once however many steps reach it.
    let mut env_scanned = std::collections::HashMap::new();
    for (index, nodes) in nodes_by_file.into_iter().enumerate() {
        if partial && !import_errors.is_empty() {
            let path = &sources[index].0;
            let canonical = path.canonicalize().unwrap_or_else(|_| path.clone());
            if let Some(error) = import_errors.get(&canonical) {
                errors.push(LoadError {
                    file: path.to_string_lossy().into_owned(),
                    error: error.clone(),
                    affected_nodes: nodes.iter().map(|node| node.continuity_key()).collect(),
                });
                continue;
            }
        }
        let pipeline = cones.pipeline(index);
        for mut node in nodes {
            let reads;
            (node.cone_hash, node.cone_parts, reads) =
                pipeline.hash_parts_and_env_reads(&node.function_name, &mut env_scanned);
            if !reads.is_empty() {
                let mut all: std::collections::BTreeSet<String> =
                    std::mem::take(&mut node.env_reads).into_iter().collect();
                all.extend(reads);
                node.env_reads = all.into_iter().collect();
            }
            all_nodes.push(node);
        }
    }
    // Every step's cone has been hashed: these are all the project files it looked at.
    looked.extend(cones.paths_probed());

    if imported.is_empty() {
        let loaded_nodes: Vec<(String, Vec<crate::extracted::ExtractedNode>)> = sources
            .iter()
            .map(|(path, _)| {
                let file = path.to_string_lossy();
                let nodes = all_nodes
                    .iter()
                    .filter(|n| n.source_file == file)
                    .cloned()
                    .collect();
                (file.into_owned(), nodes)
            })
            .collect();
        let loaded = sources
            .iter()
            .map(|(path, _)| {
                barca_model::config::normalize_lexically(path)
                    .to_string_lossy()
                    .replace('\\', "/")
            })
            .collect();
        let group_refs: Vec<(String, Vec<barca_model::model::NodeRef>)> = group_declarations
            .iter()
            .map(|d| (d.file.clone(), d.references().cloned().collect()))
            .collect();
        // A server follows only under its project root; a one-shot command wherever it leads.
        let within = partial.then(|| root.canonicalize().unwrap_or_else(|_| root.clone()));
        let mut more = imported_sources(&loaded_nodes, &group_refs, &loaded, within.as_deref());
        if !more.files.is_empty() {
            // Dependencies first, so the given files' nodes stay last.
            more.files.reverse();
            look(&mut looked, &more.looked_at);
            more.looked_at = sorted_by_path(looked);
            return load_files(file_args, &more, python, partial, evaluate, supplied, until);
        }
        // Nothing to read, but where a missing node's file was looked for is still part of
        // what this graph was loaded from.
        look(&mut looked, &more.looked_at);
        refused = more.refused;
    }
    let looked = sorted_by_path(looked);
    let files_read: Vec<PathBuf> = looked.iter().map(|(path, _)| path.clone()).collect();
    let files_seen: std::collections::HashMap<PathBuf, FileState> = looked
        .into_iter()
        .filter_map(|(path, state)| Some((path, state?)))
        .collect();
    if !imported.is_empty() {
        // Groups are declared for the files named; an imported file's would name pruned nodes.
        group_declarations.retain(|d| !imported.contains(&d.file));
        let resolver = crate::node_refs::Resolver::new(&all_nodes);
        let given: Vec<String> = all_nodes
            .iter()
            .filter(|n| !imported.contains(&n.source_file))
            .map(|n| n.continuity_key())
            .chain(group_declarations.iter().flat_map(|d| {
                d.references()
                    .filter_map(|r| resolver.resolve_id(&d.file, r))
                    .collect::<Vec<_>>()
            }))
            .collect();
        let given: Vec<&str> = given.iter().map(String::as_str).collect();
        // `isolate` rather than `build`: a broken definition elsewhere in an imported file must
        // not fail a command that does not use it. The given files' nodes are always kept, so
        // their own errors are reported below.
        let keep: std::collections::HashSet<String> = crate::link::isolate(&all_nodes, &[])
            .0
            .subgraph_many(&given)
            .into_iter()
            .map(str::to_string)
            .collect();
        all_nodes
            .retain(|n| !imported.contains(&n.source_file) || keep.contains(&n.continuity_key()));
    }

    if !partial {
        crate::link::validate_partition_dimensions(&all_nodes)?;
        // Like a file that does not parse: the command cannot plan with a node whose keys are
        // unknown, so it stops with the node named (exit 2).
        let unevaluated = if evaluate {
            resolve_dynamic_partitions(&mut all_nodes, python, until)?
        } else {
            Vec::new()
        };
        if !unevaluated.is_empty() {
            let detail: Vec<String> = unevaluated
                .iter()
                .map(|(node, error)| format!("{node}: {error}"))
                .collect();
            return Err(BarcaError::Usage(format!(
                "could not load the partition keys of {}\nThe keys are evaluated when barca \
                 plans, importing the module as a worker does (the file's directory and the \
                 project root on sys.path): fix the error, or list the keys literally or with \
                 partitions_from(...) (barca docs partitions).",
                detail.join("\n")
            )));
        }
        let groups = crate::groups::resolve(group_declarations, &all_nodes)?;
        let mut dag = crate::link::build(&all_nodes)?;
        dag.groups = groups;
        dag.cannot_run = cannot_run(&dag, &broken_imports);
        dag.files_read = files_read;
        dag.files_seen = files_seen;
        return Ok(Loaded {
            dag,
            errors,
            nodes: all_nodes,
            external: Vec::new(),
        });
    }
    let failed_files = errors.iter().map(|e| e.file.clone()).collect::<Vec<_>>();
    let (dag, mut failures, _) =
        crate::link::isolate_with(&all_nodes, &failed_files, Vec::new(), supplied);
    // The healthy nodes as written, as the full load above evaluates them: before building the
    // graph copies a source's keys onto each `partitions_from` consumer. Evaluated after, a
    // consumer in another file evaluated its source's expression in its own module, where the
    // names it reads are not defined, and every consumer evaluated it again.
    let mut healthy: Vec<_> = all_nodes
        .iter()
        .filter(|node| dag.get_node(&node.continuity_key()).is_some())
        .cloned()
        .collect();
    let unevaluated = resolve_dynamic_partitions(&mut healthy, python, until)?;
    let (mut dag, additional, external) =
        crate::link::isolate_with(&healthy, &failed_files, unevaluated, supplied);
    dag.cannot_run = cannot_run(&dag, &broken_imports);
    dag.files_read = files_read;
    dag.files_seen = files_seen;
    failures.extend(additional);
    // Why a reference that was not followed stayed unknown, by the file that names it.
    let group_notes: std::collections::HashMap<String, String> = refused
        .iter()
        .filter(|r| {
            group_declarations
                .iter()
                .any(|d| d.file == r.file && d.references().any(|named| *named == r.reference))
        })
        .map(|r| (r.file.clone(), r.note()))
        .collect();
    for (id, mut error) in failures {
        let node = all_nodes.iter().find(|n| n.continuity_key() == id);
        let file = node.map(|n| n.source_file.clone()).unwrap_or_default();
        let note = node.and_then(|node| {
            refused.iter().find(|r| {
                r.file == node.source_file
                    && node
                        .inputs
                        .iter()
                        .map(|input| &input.upstream)
                        .chain(node.partitions.values().filter_map(|p| match p {
                            barca_model::model::PartitionSpec::DerivedFrom { source_ref } => {
                                Some(source_ref)
                            }
                            _ => None,
                        }))
                        .any(|named| *named == r.reference)
            })
        });
        if let Some(note) = note {
            error = format!("{error}. {}", note.note());
        }
        errors.push(LoadError {
            file,
            error,
            affected_nodes: vec![id],
        });
    }
    let retained: Vec<_> = healthy
        .into_iter()
        .filter(|node| dag.get_node(&node.continuity_key()).is_some())
        .collect();
    // Groups decorate only the retained definitions. An invalid hierarchy must not
    // suppress healthy execution or unrelated files' organizational metadata.
    let mut declarations_by_file = std::collections::BTreeMap::<String, Vec<_>>::new();
    for declaration in group_declarations {
        declarations_by_file
            .entry(declaration.file.clone())
            .or_default()
            .push(declaration);
    }
    let mut owners = std::collections::HashSet::new();
    for (file, declarations) in declarations_by_file {
        match crate::groups::resolve(declarations, &retained) {
            Ok(groups) => {
                if groups
                    .iter()
                    .flat_map(|g| &g.members)
                    .any(|member| owners.contains(member))
                {
                    errors.push(LoadError {
                        file,
                        error: "group members already belong to a group in another source file"
                            .into(),
                        affected_nodes: Vec::new(),
                    });
                } else {
                    owners.extend(groups.iter().flat_map(|g| g.members.iter().cloned()));
                    dag.groups.extend(groups);
                }
            }
            Err(error) => errors.push(LoadError {
                error: match group_notes.get(&file) {
                    Some(note) => format!("{error} {note}"),
                    None => error.to_string(),
                },
                file,
                affected_nodes: Vec::new(),
            }),
        }
    }
    Ok(Loaded {
        dag,
        errors,
        nodes: retained,
        external,
    })
}

/// The paths looked at, in the order of `Path` (component by component, as the sorted map
/// this replaces kept them), each once with the state of its first look.
///
/// `Path`'s own comparison walks the components of both paths each time, which at the half
/// million paths of a long chain of directories was a third of the load. Paths written
/// plainly ([`plain_path`]: every one a load makes from a canonical directory) are in that
/// same order by their bytes when the separator sorts before every other byte, so they are
/// compared so; a list with any other path in it is compared by `Path`.
fn sorted_by_path(
    mut looked: Vec<(PathBuf, Option<FileState>)>,
) -> Vec<(PathBuf, Option<FileState>)> {
    #[cfg(unix)]
    let plain = looked.iter().all(|(path, _)| plain_path(path));
    #[cfg(not(unix))]
    let plain = false;
    // Stable: the first look of a path stays first of its equals, and is the one kept.
    if plain {
        #[cfg(unix)]
        looked.sort_by(|a, b| plain_path_order(&a.0, &b.0));
    } else {
        looked.sort_by(|a, b| a.0.cmp(&b.0));
    }
    looked.dedup_by(|later, first| later.0 == first.0);
    looked
}

/// Whether the bytes of `path` are its components joined by one separator each: no empty
/// component (`a//b`, `a/`), no `.` or `..`, no NUL. `/` alone and the empty path are not.
#[cfg(unix)]
fn plain_path(path: &std::path::Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    let relative = bytes.strip_prefix(b"/").unwrap_or(bytes);
    !bytes.contains(&0)
        && relative
            .split(|byte| *byte == b'/')
            .all(|component| !matches!(component, b"" | b"." | b".."))
}

/// `a.cmp(b)` for two [`plain_path`]s: the first byte that differs decides, a separator
/// before any other byte, and a path before the paths under it.
#[cfg(unix)]
fn plain_path_order(a: &std::path::Path, b: &std::path::Path) -> std::cmp::Ordering {
    use std::os::unix::ffi::OsStrExt;
    let (a, b) = (a.as_os_str().as_bytes(), b.as_os_str().as_bytes());
    // The paths of one project share a long prefix: skip it a block at a time.
    const BLOCK: usize = 32;
    let shorter = a.len().min(b.len());
    let mut at = 0;
    while at + BLOCK <= shorter && a[at..at + BLOCK] == b[at..at + BLOCK] {
        at += BLOCK;
    }
    while at < shorter && a[at] == b[at] {
        at += 1;
    }
    if at == shorter {
        return a.len().cmp(&b.len());
    }
    (a[at] != b'/', a[at]).cmp(&(b[at] != b'/', b[at]))
}

/// The nodes of `dag` that cannot run because their file imports a project module that does
/// not parse (#550), each with the message a command that plans it stops with: the worker's
/// import of the file would fail, after the steps before it had run.
fn cannot_run(
    dag: &Dag,
    broken_imports: &std::collections::HashMap<String, crate::project_modules::BrokenImport>,
) -> std::collections::HashMap<String, String> {
    if broken_imports.is_empty() {
        return Default::default();
    }
    dag.graph
        .node_weights()
        .filter_map(|node| {
            let (id, file) = (&node.id, node.location_file());
            let broken = broken_imports.get(file)?;
            let via = if broken.imported_by == *file {
                String::new()
            } else {
                format!(" through {}", broken.imported_by)
            };
            let why = format!(
                "syntax error in {}: {} (imported by {file}{via}, so step '{id}' cannot run)\n\
                 {}:{}:{}:\n{}\n\
                 Fix the syntax error: the worker imports {} when it loads {file}, so no step of \
                 {file} can run until it parses.",
                broken.file,
                broken.problem,
                broken.file,
                broken.problem.line,
                broken.problem.column,
                broken.problem.excerpt(),
                broken.file,
            );
            Some((id.clone(), why))
        })
        .collect()
}

/// A Python traceback on stderr as (its last line, the exception; the frames of the user's
/// code, without barca's loader, importlib and the `-c` script).
fn user_traceback(stderr: &str) -> (String, String) {
    let lines: Vec<&str> = stderr.trim_end().lines().collect();
    let exception = lines
        .iter()
        .rev()
        .find(|l| !l.trim().is_empty() && !l.starts_with(' '))
        .map_or_else(|| "an error".to_string(), |l| l.trim().to_string());
    let mut frames = String::new();
    let mut keep = false;
    for line in &lines {
        if let Some(rest) = line.strip_prefix("  File ") {
            keep = !(rest.starts_with("\"<")
                || rest.contains("/barca/_source_import.py")
                || rest.contains("/importlib/"));
        } else if !line.starts_with(' ') {
            keep = false;
        }
        if keep {
            frames.push_str(line);
            frames.push('\n');
        }
    }
    (exception, frames.trim_end().to_string())
}

/// Evaluate each `partitions(<expression>)` in a Python subprocess, which imports the node's
/// module the way a worker does (`load_pipeline_module`: the file's directory and the project
/// root, the cwd, on `sys.path`, so sibling modules and project packages import). A node whose
/// expression cannot be evaluated is returned as (node id, error) for a load error naming it,
/// with the traceback (#628), instead of being left with no keys.
fn resolve_dynamic_partitions(
    nodes: &mut [crate::extracted::ExtractedNode],
    python: &std::path::Path,
    until: Until<'_>,
) -> Result<Vec<(String, String)>, BarcaError> {
    let mut failures = Vec::new();
    // Each expression is evaluated once per module and load: several nodes of a file that read
    // the same keys (`partitions(KEYS)`) start one interpreter, not one each.
    let mut evaluated: std::collections::HashMap<(PathBuf, String), Result<Vec<_>, KeysError>> =
        std::collections::HashMap::new();
    for node in nodes.iter_mut() {
        let mut resolved: Vec<(String, Vec<barca_model::model::PartitionValue>)> = Vec::new();
        let mut failed = None;
        for (dim, spec) in &node.partitions {
            let barca_model::model::PartitionSpec::Dynamic { source_text } = spec else {
                continue;
            };
            let module_path = std::path::Path::new(&node.source_file)
                .canonicalize()
                .unwrap_or_else(|_| PathBuf::from(&node.source_file));
            let key = (module_path, source_text.clone());
            let outcome = match evaluated.get(&key) {
                Some(outcome) => outcome.clone(),
                None => {
                    let outcome = evaluate_keys(python, &key.0, source_text, until).map_err(|e| {
                        if matches!(e, BarcaError::Cancelled) { return e; }
                        // Not the pipeline's fault: barca's own Python is missing (exit 3).
                        BarcaError::Other(format!(
                            "cannot evaluate partitions({source_text}) of {}: cannot run {}: {e}",
                            node.continuity_key(),
                            python.display()
                        ))
                    })?;
                    evaluated.insert(key, outcome.clone());
                    outcome
                }
            };
            match outcome {
                Ok(values) => resolved.push((dim.clone(), values)),
                Err(KeysError::Raised { exception, frames }) => {
                    let mut error = format!(
                        "partitions({source_text}) for dimension '{dim}' raised {exception}"
                    );
                    if !frames.is_empty() {
                        error.push_str("\nTraceback (most recent call last):\n");
                        error.push_str(&frames);
                    }
                    failed = Some(error);
                    break;
                }
                Err(KeysError::NotAList(e)) => {
                    failed = Some(format!(
                        "partitions({source_text}) for dimension '{dim}' did not give a list of \
                         keys: {e}"
                    ));
                    break;
                }
            }
        }
        if let Some(error) = failed {
            failures.push((node.continuity_key(), error));
            continue;
        }
        for (dim, values) in resolved {
            let values = barca_model::model::PartitionValue::distinct(values);
            node.partitions
                .insert(dim, barca_model::model::PartitionSpec::Static { values });
        }
        // `batches(<expression>)` and `batches_by(<function>)` (RFC-0013): evaluated with the
        // project importable, like the keys above; an error is a load error naming the node.
        let mut dims: Vec<String> = node.partitions.keys().cloned().collect();
        dims.sort();
        match node.batch.clone() {
            Some(barca_model::model::BatchSpec::GroupsExpr {
                source_text,
                strict,
            }) => {
                match crate::batch_spec::evaluate_groups(
                    python,
                    &node.source_file,
                    &source_text,
                    &dims,
                    until,
                ) {
                    Ok(groups) => {
                        node.batch = Some(barca_model::model::BatchSpec::Groups { groups, strict });
                    }
                    Err(error) => failures.push((node.continuity_key(), error)),
                }
            }
            Some(barca_model::model::BatchSpec::By { source_text, .. }) => {
                if let Err(error) = crate::batch_spec::check_label_function(
                    python,
                    &node.source_file,
                    &source_text,
                    until,
                ) {
                    failures.push((node.continuity_key(), error));
                }
            }
            _ => {}
        }
    }
    until.check()?;
    Ok(failures)
}

/// Why a `partitions(<expression>)` gave no keys.
#[derive(Clone)]
enum KeysError {
    /// It raised: the exception line and the user's frames of the traceback.
    Raised { exception: String, frames: String },
    /// It printed something that is not a JSON list.
    NotAList(String),
}

/// Evaluate `source_text` in the module at `module_path`, imported as a worker imports it.
/// The outer error is not the pipeline's: `python` could not be run.
fn evaluate_keys(
    python: &std::path::Path,
    module_path: &std::path::Path,
    source_text: &str,
    until: Until<'_>,
) -> Result<Result<Vec<barca_model::model::PartitionValue>, KeysError>, BarcaError> {
    // `-c`: the cwd (the project root) is first on sys.path, as for a worker.
    const SCRIPT: &str = "import json, sys\n\
        from barca._source_import import load_pipeline_module\n\
        _ns = dict(vars(load_pipeline_module(sys.argv[1])))\n\
        _ns['__builtins__'] = __builtins__\n\
        print(json.dumps(list(eval(sys.argv[2], _ns))))\n";
    let mut eval = Command::new(python);
    eval.arg("-c")
        .arg(SCRIPT)
        .arg(module_path.to_string_lossy().as_ref())
        .arg(source_text)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let output = barca_model::spawn_lock::output_until(&mut eval, Vec::new(), until)?;
    if !output.status.success() {
        let (exception, frames) = user_traceback(&String::from_utf8_lossy(&output.stderr));
        return Ok(Err(KeysError::Raised { exception, frames }));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let values: Vec<serde_json::Value> = match serde_json::from_str(stdout.trim()) {
        Ok(values) => values,
        Err(e) => return Ok(Err(KeysError::NotAList(e.to_string()))),
    };
    Ok(Ok(values
        .into_iter()
        .filter_map(|v| match v {
            serde_json::Value::String(s) => Some(barca_model::model::PartitionValue::Str(s)),
            serde_json::Value::Number(n) => n.as_i64().map(barca_model::model::PartitionValue::Int),
            _ => None,
        })
        .collect()))
}

#[cfg(test)]
mod dynamic_key_tests {
    use super::{build_dag, build_partial_dag};

    /// A `python` that logs each key evaluation (module and expression) to `calls`, and runs
    /// the real interpreter with this checkout's `barca` importable.
    fn logging_python(dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../python")
            .canonicalize()
            .unwrap();
        let calls = dir.join("calls");
        let python = dir.join("python");
        std::fs::write(
            &python,
            format!(
                "#!/bin/sh\necho \"$3 $4\" >> '{}'\nPYTHONPATH='{}' exec python3 \"$@\"\n",
                calls.display(),
                source.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&python, std::fs::Permissions::from_mode(0o755)).unwrap();
        (python, calls)
    }

    /// The server loads partially (`build_partial_dag`), the CLI fully (`build_dag`): either way
    /// the nodes that read the same expression, and the `partitions_from` chain below them,
    /// have its keys from one evaluation, not one per node (the partial load evaluated each
    /// consumer's copy of its source's expression, a thousand interpreters for a thousand
    /// partitioned nodes).
    #[tokio::test]
    async fn keys_from_an_expression_are_evaluated_once_per_module() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.py");
        std::fs::write(
            &file,
            "from barca import asset, partitions, partitions_from\nKEYS = ['k1', 'k2', 'k3']\n\
             @asset(partitions={'key': partitions(KEYS)})\ndef src(key: str) -> str:\n    return key\n\
             @asset(partitions={'key': partitions(KEYS)})\ndef other(key: str) -> str:\n    return key\n\
             @asset(partitions={'key': partitions_from(src)})\ndef down(key: str, src: str) -> str:\n    return src\n\
             @asset(partitions={'key': partitions_from(down)})\ndef further(key: str, down: str) -> str:\n    return down\n",
        )
        .unwrap();
        let (python, calls) = logging_python(dir.path());
        let files = vec![file.display().to_string()];
        for partial in [true, false] {
            let _ = std::fs::remove_file(&calls);
            let dag = if partial {
                let (dag, errors) = build_partial_dag(&files, &python).await.unwrap();
                assert!(errors.is_empty(), "{errors:?}");
                dag
            } else {
                build_dag(&files, &python).await.unwrap()
            };
            for node in ["src", "other", "down", "further"] {
                let id = format!("{}:{node}", files[0]);
                match &dag.get_node(&id).expect(&id).decl.partitions["key"] {
                    barca_model::model::PartitionSpec::Static { values } => {
                        assert_eq!(values.len(), 3, "partial={partial}: {node}")
                    }
                    spec => panic!("partial={partial}: {node}: {spec:?}"),
                }
            }
            let evaluated = std::fs::read_to_string(&calls).unwrap();
            assert_eq!(
                evaluated.lines().count(),
                1,
                "partial={partial}: one evaluation, not one per node: {evaluated}"
            );
        }
    }
}

#[cfg(test)]
mod source_dir_tests {
    use super::{build_dag, build_partial_dag, source_dir};
    use std::path::{Path, PathBuf};

    #[tokio::test]
    async fn partial_loading_keeps_colocated_healthy_nodes_without_imports() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("p.py").display().to_string();
        std::fs::write(&file, "from barca import asset, asset_ref\nraise RuntimeError('must not import')\n@asset(inputs={\"x\": asset_ref('missing.py:bad')})\ndef blocked(x): return x\n@asset(inputs={\"x\": blocked})\ndef dependent(x): return x\n@asset()\ndef healthy(): return 3\n").unwrap();
        assert!(
            build_dag(
                std::slice::from_ref(&file),
                std::path::Path::new("/nonexistent-python")
            )
            .await
            .is_err()
        );
        let (dag, errors) = build_partial_dag(
            std::slice::from_ref(&file),
            std::path::Path::new("/nonexistent-python"),
        )
        .await
        .unwrap();
        assert_eq!(dag.topo_order(), vec![format!("{file}:healthy")]);
        assert_eq!(errors.len(), 2);
        assert!(
            errors
                .iter()
                .any(|e| e.affected_nodes == vec![format!("{file}:dependent")])
        );
    }

    #[tokio::test]
    async fn unloaded_source_cannot_redirect_to_another_same_named_node() {
        let dir = tempfile::tempdir().unwrap();
        let broken = dir.path().join("broken.py").display().to_string();
        let valid = dir.path().join("valid.py").display().to_string();
        std::fs::write(&broken, "from barca import asset\ndef broken(: pass").unwrap();
        // Canonical refs are literal; no dynamic concatenation is accepted.
        std::fs::write(&valid, format!("from barca import asset, asset_ref\n@asset()\ndef bad(): return 999\n@asset(inputs={{'x': asset_ref({:?})}})\ndef dependent(x): return x\n", format!("{broken}:bad"))).unwrap();
        let (dag, errors) = build_partial_dag(
            &[broken.clone(), valid.clone()],
            std::path::Path::new("/nonexistent-python"),
        )
        .await
        .unwrap();
        assert_eq!(dag.topo_order(), vec![format!("{valid}:bad")]);
        assert!(
            errors
                .iter()
                .any(|e| e.file == broken && e.affected_nodes.is_empty())
        );
        assert!(errors.iter().any(|e| e.error.contains("unloaded source")
            && e.affected_nodes == vec![format!("{valid}:dependent")]));
    }

    #[test]
    fn partial_reference_guards_preserve_candidate_priority() {
        use crate::parse::extract_nodes;
        // Imports prefer siblings; canonical refs prefer their literal path.
        for imported in [true, false] {
            for earlier_healthy in [true, false] {
                let (earlier, later) = if imported {
                    ("sub/shared.py", "shared.py")
                } else {
                    ("shared.py", "sub/shared.py")
                };
                let (healthy, failed) = if earlier_healthy {
                    (earlier, later)
                } else {
                    (later, earlier)
                };
                let mut nodes = extract_nodes(
                    "from barca import asset\n@asset()\ndef value(): return 7\n",
                    healthy,
                )
                .unwrap();
                let declaration = if imported {
                    "from shared import value\n@asset(inputs={'x': value})"
                } else {
                    "@asset(inputs={'x': asset_ref('shared.py:value')})"
                };
                nodes.extend(extract_nodes(&format!("from barca import asset, asset_ref\n{declaration}\ndef consumer(x): return x+1\n"), "sub/p.py").unwrap());
                let (dag, errors) = crate::link::isolate(&nodes, &[failed.to_string()]);
                assert_eq!(
                    dag.get_node("sub/p.py:consumer").is_some(),
                    earlier_healthy,
                    "imported={imported}, earlier_healthy={earlier_healthy}: {errors:?}"
                );
                assert_eq!(
                    dag.get_node("sub/p.py:consumer")
                        .map(|n| n.resolved_inputs["x"].as_str()),
                    earlier_healthy
                        .then_some(format!("{healthy}:value"))
                        .as_deref()
                );
            }
        }
    }

    #[tokio::test]
    async fn partial_loading_removes_cycle_and_dependents_but_keeps_neighbour() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("p.py").display().to_string();
        std::fs::write(&file, "from barca import asset, asset_ref\n@asset(inputs={'x': asset_ref('b')})\ndef a(x): return x\n@asset(inputs={'x': a})\ndef b(x): return x\n@asset(inputs={'x': b})\ndef dependent(x): return x\n@asset()\ndef healthy(): return 3\n").unwrap();
        let (dag, errors) = build_partial_dag(
            std::slice::from_ref(&file),
            std::path::Path::new("/nonexistent-python"),
        )
        .await
        .unwrap();
        assert_eq!(dag.topo_order(), vec![format!("{file}:healthy")]);
        assert_eq!(errors.len(), 3);
    }

    #[tokio::test]
    async fn ambiguous_and_duplicate_definitions_do_not_become_valid_after_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.py").display().to_string();
        let b = dir.path().join("b.py").display().to_string();
        let c = dir.path().join("c.py").display().to_string();
        std::fs::write(&a, "from barca import asset, asset_ref\n@asset(inputs={'x': asset_ref('missing')})\ndef named(x): return x\n").unwrap();
        std::fs::write(
            &b,
            "from barca import asset\n@asset()\ndef named(): return 2\n",
        )
        .unwrap();
        std::fs::write(&c, "from barca import asset, asset_ref\n@asset(inputs={'x': asset_ref('named')})\ndef ambiguous(x): return x\n@asset(name='same')\ndef one(): return 1\n@asset(name='same')\ndef two(): return 2\n@asset()\ndef healthy(): return 3\n").unwrap();
        let (dag, errors) = build_partial_dag(
            &[a, b.clone(), c.clone()],
            std::path::Path::new("/nonexistent-python"),
        )
        .await
        .unwrap();
        let ids = dag.topo_order();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&format!("{b}:named").as_str()));
        assert!(ids.contains(&format!("{c}:healthy").as_str()));
        assert!(errors.iter().any(|e| e.error.contains("ambiguous")));
        assert!(
            errors
                .iter()
                .any(|e| e.error.contains("duplicate continuity key"))
        );
    }

    /// Every spelling of a pipeline file names a directory that can be read (#178): a bare
    /// filename used to give an empty path, so no helper module was scanned or hashed.
    #[test]
    fn every_spelling_of_a_file_names_a_readable_directory() {
        assert_eq!(source_dir(Path::new("p.py")), PathBuf::from("."));
        assert_eq!(source_dir(Path::new("./p.py")), PathBuf::from("."));
        assert_eq!(source_dir(Path::new("sub/p.py")), PathBuf::from("sub"));
        assert_eq!(
            source_dir(Path::new("/abs/sub/p.py")),
            PathBuf::from("/abs/sub")
        );
        assert!(std::fs::read_dir(source_dir(Path::new("p.py"))).is_ok());
    }
}

#[cfg(test)]
mod following_tests {
    use super::{Refused, build_dag, build_partial_dag, imported_sources, inside};
    use barca_model::model::NodeRef;
    use std::collections::HashSet;
    use std::path::{Path, PathBuf};

    const HEAD: &str = "from barca import asset, asset_ref, group\n";

    fn write(root: &Path, file: &str, source: &str) -> String {
        let path = root.join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, source).unwrap();
        path.display().to_string()
    }

    /// The given file as the loader hands it to `imported_sources`: its nodes, and itself as
    /// the one file loaded.
    type Given = (
        Vec<(String, Vec<crate::extracted::ExtractedNode>)>,
        HashSet<String>,
    );

    fn given(file: &str) -> Given {
        let source = std::fs::read_to_string(file).unwrap();
        let nodes = crate::parse::extract_nodes(&source, file).unwrap();
        (
            vec![(file.to_string(), nodes)],
            HashSet::from([file.into()]),
        )
    }

    fn ids(dag: &barca_model::dag::Dag) -> Vec<String> {
        let mut ids: Vec<String> = dag.topo_order().into_iter().map(String::from).collect();
        ids.sort();
        ids
    }

    /// A project under the working directory, which is the root a load resolves imports from:
    /// its directory, root-relative, and the name its modules are imported under.
    fn project() -> (tempfile::TempDir, String) {
        let dir = tempfile::Builder::new()
            .prefix("following_")
            .tempdir_in(".")
            .unwrap();
        let name = dir
            .path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        (dir, name)
    }

    /// A load of a group file and a file with an input brings the files that define what they
    /// name, with what those nodes depend on and nothing else of those files, and records each
    /// file it read for them. A server's load (partial) and a one-shot load do the same.
    #[tokio::test]
    async fn a_group_member_and_an_input_bring_their_files_and_only_the_nodes_named() {
        let (_dir, p) = project();
        let root = Path::new(&p);
        let a = write(
            root,
            "a.py",
            &format!(
                "{HEAD}from {p}.b import up\n@asset(inputs={{'v': up}})\ndef down(v): return v\n"
            ),
        );
        let b = write(
            root,
            "b.py",
            &format!("{HEAD}@asset()\ndef up(): return 1\n@asset()\ndef other(): return 2\n"),
        );
        let g = write(
            root,
            "g.py",
            &format!(
                "{HEAD}from {p}.c import member\ngroup('G', members=[member], output=member)\n"
            ),
        );
        let c = write(
            root,
            "c.py",
            &format!(
                "{HEAD}from {p}.d import deep\n@asset(inputs={{'v': deep}})\ndef member(v): return v\n\
                 @asset()\ndef sibling(): return 3\n"
            ),
        );
        let d = write(
            root,
            "d.py",
            &format!("{HEAD}@asset()\ndef deep(): return 4\n"),
        );
        let mut expected = vec![
            format!("{a}:down"),
            format!("{b}:up"),
            format!("{c}:member"),
            format!("{d}:deep"),
        ];
        expected.sort();
        let files = [a.clone(), g.clone()];
        let python = Path::new("/nonexistent-python");
        for partial in [true, false] {
            let dag = if partial {
                let (dag, errors) = build_partial_dag(&files, python).await.unwrap();
                assert!(errors.is_empty(), "{errors:?}");
                dag
            } else {
                build_dag(&files, python).await.unwrap()
            };
            assert_eq!(
                ids(&dag),
                expected,
                "partial={partial}: no other, no sibling"
            );
            assert_eq!(dag.groups.len(), 1, "partial={partial}");
            assert_eq!(dag.groups[0].members, vec![format!("{c}:member")]);
            for followed in [&b, &c, &d] {
                let followed = PathBuf::from(followed);
                assert!(dag.files_read.contains(&followed), "{followed:?}");
                assert!(dag.files_seen.contains_key(&followed), "{followed:?}");
            }
            assert!(dag.files_seen.keys().all(|p| dag.files_read.contains(p)));
            // The files the load was given are among them, each with its state.
            for given in &files {
                assert!(
                    dag.files_seen.contains_key(&PathBuf::from(given)),
                    "{given}"
                );
            }
        }

        // While the member's module is missing, a server's load says so, keeps the rest, and
        // records where it looked: the path whose appearing changes what is loaded.
        std::fs::remove_file(&c).unwrap();
        let (dag, errors) = build_partial_dag(&files, python).await.unwrap();
        assert_eq!(ids(&dag), vec![format!("{a}:down"), format!("{b}:up")]);
        let [error] = errors.as_slice() else {
            panic!("{errors:?}")
        };
        assert_eq!(error.file, g);
        let expected = format!("unknown or ambiguous member member (from {p}.c)");
        assert!(error.error.contains(&expected), "{}", error.error);
        assert!(dag.files_read.contains(&PathBuf::from(&c)));
        assert!(!dag.files_seen.contains_key(&PathBuf::from(&c)));
        assert_eq!(
            dag.files_seen.get(&PathBuf::from(&b)),
            barca_model::file_state::FileState::of(Path::new(&b)).as_ref(),
            "a file nothing wrote since is in the state the load saw"
        );
    }

    /// Where a node's file was looked for is part of what the graph was loaded from, whether
    /// a file was there or not: its state then is what tells a file deleted during a load from
    /// one that was never there.
    #[test]
    fn each_path_looked_at_is_recorded_with_whether_a_file_was_there() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let a = write(
            root,
            "a.py",
            &format!(
                "{HEAD}from b import up\nfrom gone import lost\n\
                 @asset(inputs={{'v': up, 'w': lost}})\ndef down(v, w): return v\n"
            ),
        );
        let b = write(
            root,
            "b.py",
            &format!("{HEAD}@asset()\ndef up(): return 1\n"),
        );
        // A file that is there but does not define the node is looked at and not followed.
        let (nodes, loaded) = given(&a);
        let found = imported_sources(&nodes, &[], &loaded, None);
        assert_eq!(found.files, vec![b.clone()]);
        assert!(found.refused.is_empty());
        let looked = |file: &str| {
            let path = root.join(file);
            found
                .looked_at
                .iter()
                .find(|(p, _)| *p == path)
                .map(|(_, state)| state.is_some())
        };
        assert_eq!(looked("b.py"), Some(true));
        assert_eq!(looked("gone.py"), Some(false));
        assert_eq!(looked("gone/__init__.py"), Some(false));
        assert_eq!(looked("a.py"), None, "a given file is not looked for");

        // A group's member is looked for the same way, with no node naming it.
        let refs = vec![(
            a.clone(),
            vec![NodeRef::Imported {
                module: "b".into(),
                name: "up".into(),
            }],
        )];
        let by_group = imported_sources(&[], &refs, &loaded, None);
        assert_eq!(by_group.files, vec![b]);
    }

    /// A server's load (`within`) follows an input or a member only under its root, however
    /// the reference is written, and reads nothing outside it. A one-shot load follows.
    #[test]
    fn a_server_load_follows_nothing_outside_its_root() {
        let dir = tempfile::tempdir().unwrap();
        let top = dir.path().canonicalize().unwrap();
        let root = top.join("project");
        let x = write(
            &top,
            "outside/x.py",
            &format!("{HEAD}@asset()\ndef up(): return 1\n"),
        );
        write(
            &root,
            "inside.py",
            &format!("{HEAD}@asset()\ndef up(): return 1\n"),
        );
        write(&root, "pkg/__init__.py", "");
        std::os::unix::fs::symlink(&x, root.join("link.py")).unwrap();
        let down = "def down(v): return v\n";
        let cases = [
            (
                "a.py",
                format!("{HEAD}@asset(inputs={{'v': asset_ref('../outside/x.py:up')}})\n{down}"),
            ),
            (
                "a.py",
                format!("{HEAD}@asset(inputs={{'v': asset_ref('{x}:up')}})\n{down}"),
            ),
            (
                "pkg/a.py",
                format!("{HEAD}from ...outside.x import up\n@asset(inputs={{'v': up}})\n{down}"),
            ),
            (
                "a.py",
                format!("{HEAD}from link import up\n@asset(inputs={{'v': up}})\n{down}"),
            ),
        ];
        for (file, source) in cases {
            let a = write(&root, file, &source);
            let (nodes, loaded) = given(&a);
            let served = imported_sources(&nodes, &[], &loaded, Some(&root));
            assert!(served.files.is_empty(), "{source}: {:?}", served.files);
            let [Refused { file, path, .. }] = served.refused.as_slice() else {
                panic!("{source}: {:?}", served.refused)
            };
            assert_eq!(*file, a);
            assert!(!inside(&root, Path::new(path)), "{path}");
            assert!(
                served.looked_at.iter().all(|(p, _)| inside(&root, p)),
                "{source}: {:?}",
                served.looked_at
            );
            let one_shot = imported_sources(&nodes, &[], &loaded, None);
            assert_eq!(one_shot.files.len(), 1, "{source}");
            assert!(one_shot.refused.is_empty());
        }
        // Under the root it follows, and a path that is not there yet is under it or not by
        // the part of it that exists.
        let a = write(
            &root,
            "a.py",
            &format!("{HEAD}from inside import up\n@asset(inputs={{'v': up}})\n{down}"),
        );
        let (nodes, loaded) = given(&a);
        let served = imported_sources(&nodes, &[], &loaded, Some(&root));
        assert_eq!(
            served.files,
            vec![root.join("inside.py").display().to_string()]
        );
        assert!(served.refused.is_empty());
        assert!(inside(&root, Path::new("new/later.py")));
        assert!(inside(&root, Path::new("pkg/../new/later.py")));
        assert!(!inside(&root, Path::new("../new/later.py")));
        assert!(!inside(&root, &top.join("outside/later.py")));
    }

    /// The server's message for a reference it did not follow says why. (The project root is
    /// the working directory, which this temporary directory is outside of.)
    #[tokio::test]
    async fn a_server_says_why_an_input_or_a_member_outside_its_root_is_not_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let x = write(
            root,
            "x.py",
            &format!("{HEAD}@asset()\ndef up(): return 1\n"),
        );
        let a = write(
            root,
            "a.py",
            &format!("{HEAD}from x import up\n@asset(inputs={{'v': up}})\ndef down(v): return v\n"),
        );
        let g = write(
            root,
            "g.py",
            &format!("{HEAD}from x import up\ngroup('G', members=[up], output=up)\n"),
        );
        let python = Path::new("/nonexistent-python");
        let (dag, errors) = build_partial_dag(&[a.clone(), g.clone()], python)
            .await
            .unwrap();
        assert!(dag.topo_order().is_empty(), "{:?}", dag.topo_order());
        let why = format!("'{x}' is outside the project root");
        let of = |file: &str| {
            let error = errors.iter().find(|e| e.file == file).expect(file);
            error.error.clone()
        };
        assert!(of(&a).contains("'up' is imported from x"), "{}", of(&a));
        assert!(of(&a).contains(&why), "{}", of(&a));
        assert!(
            of(&g).contains("unknown or ambiguous member up (from x)"),
            "{}",
            of(&g)
        );
        assert!(of(&g).contains(&why), "{}", of(&g));
        // None of `x.py`'s nodes is loaded (above). The file is still read: it is the module
        // `a.py` imports from its own directory, hashed into its steps' cones, so a change to
        // it is a change of the sources. Under its resolved name: a temporary directory is
        // behind a symlink on macOS, where the path as written is never in the list.
        let real = Path::new(&x).canonicalize().unwrap();
        assert!(dag.files_read.contains(&real), "{:?}", dag.files_read);
    }
}

#[cfg(test)]
mod looked_order_tests {
    use super::sorted_by_path;
    use barca_model::file_state::FileState;
    use std::path::{Path, PathBuf};

    /// Paths of a few short components over an alphabet that sorts on both sides of the
    /// separator, so that every pair of neighbours in byte order is tried.
    fn generated(absolute: bool) -> Vec<PathBuf> {
        const PARTS: [&str; 9] = [
            "a",
            "a.b",
            "a-b",
            "a b",
            "ab",
            "A",
            "a.",
            "__init__.py",
            "é",
        ];
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = |below: usize| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((state >> 33) as usize) % below
        };
        (0..400)
            .map(|_| {
                let parts: Vec<&str> = (0..1 + next(4)).map(|_| PARTS[next(9)]).collect();
                let joined = parts.join("/");
                PathBuf::from(if absolute {
                    format!("/{joined}")
                } else {
                    joined
                })
            })
            .collect()
    }

    #[cfg(unix)]
    #[test]
    fn plain_paths_sort_as_path_orders_them() {
        use super::{plain_path, plain_path_order};
        let mut paths = generated(true);
        paths.extend(generated(false));
        // Long enough to be compared a block at a time, differing at and after a block's end.
        let long = "d".repeat(70);
        for tail in ["x", "x/y", "x.y", "xy", ""] {
            paths.push(PathBuf::from(
                format!("/{long}/{tail}").trim_end_matches('/'),
            ));
            paths.push(PathBuf::from(format!("/{long}{tail}")));
        }
        for a in &paths {
            assert!(plain_path(a), "{a:?}");
            for b in &paths {
                assert_eq!(plain_path_order(a, b), a.cmp(b), "{a:?} {b:?}");
            }
        }
        for other in [
            "/", "", "a//b", "a/", "/a/./b", "./a", "a/..", "../a", "a/\0b",
        ] {
            assert!(!plain_path(Path::new(other)), "{other:?}");
        }
    }

    #[test]
    fn looked_paths_are_sorted_as_a_map_of_them_and_keep_the_first_look() {
        let here = FileState::of(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("Cargo.toml")
                .as_path(),
        );
        assert!(here.is_some());
        // Every path twice, the first look with a state: with plain paths only, then with
        // paths `Path` reads otherwise than they are written.
        for odd in [&[][..], &["a//b", "./a", "a/../a.b", "/"]] {
            let mut paths = generated(true);
            paths.extend(generated(false));
            paths.extend(odd.iter().map(PathBuf::from));
            let mut looked: Vec<(PathBuf, Option<FileState>)> = paths
                .iter()
                .map(|path| (path.clone(), here.clone()))
                .collect();
            looked.extend(paths.iter().map(|path| (path.clone(), None)));
            let expected: std::collections::BTreeMap<PathBuf, Option<FileState>> = paths
                .iter()
                .map(|path| (path.clone(), here.clone()))
                .collect();
            let sorted = sorted_by_path(looked);
            let expected: Vec<(PathBuf, Option<FileState>)> = expected.into_iter().collect();
            assert_eq!(sorted.len(), expected.len());
            assert!(sorted == expected, "odd {odd:?}");
        }
    }
}
