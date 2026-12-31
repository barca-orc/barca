//! The graphs submitted to a server (`POST /dynamic`): which one of each `graph_id` is in
//! force, and the one graph they make with the project's own definitions
//! (`specs/behavior/submitted-graphs.md`).
//!
//! A submitted node names a Python function or SQL query file the project lists under `[server] operations`.
//! No code travels in a document.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{ErrorKind, Write};
use std::path::{Component, Path, PathBuf};

use barca_model::config::{ResolvedConfig, normalize_lexically};
use barca_model::dag::Dag;
use barca_model::graph_document::{DocumentSource, Host, link_onto};
use barca_model::ir::{DagNode, LazyInput, SourceLocation};
use barca_model::model::ValueType;
use barca_model::process::Until;
use barca_model::python_content::PythonFunction;
use barca_python::load::{LoadError, build_host_dag_until, build_partial_dag_until};
use barca_python::operations::{Operation, operations};
use serde::Deserialize;

use crate::BarcaError;

/// `graph_id` to the revision (SHA-256 of the submitted bytes) in force.
pub type Active = BTreeMap<String, String>;

/// Where the submitted documents are kept, shared by every environment: a revision names its
/// bytes.
pub fn documents_dir(cfg: &ResolvedConfig) -> PathBuf {
    cfg.project_root.join(".barca/dynamic")
}

/// The file that says which revisions are in force in this environment. Not beside the
/// metadata database: a read may be given a temporary copy of that.
pub fn active_path(cfg: &ResolvedConfig) -> PathBuf {
    documents_dir(cfg).join(format!("active-{}.json", cfg.env))
}

pub fn read_active(cfg: &ResolvedConfig) -> Result<Active, BarcaError> {
    let path = active_path(cfg);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|e| BarcaError::Other(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Active::new()),
        Err(e) => Err(BarcaError::Io(e)),
    }
}

/// Replace `path` with `bytes`, durably: a crash leaves the old content or the new.
fn replace(path: &Path, bytes: &[u8]) -> Result<(), BarcaError> {
    let dir = path.parent().expect("a file in a directory");
    std::fs::create_dir_all(dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| BarcaError::Io(e.error))?;
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

/// Keep the submitted bytes under their revision. True when they were not there yet.
fn keep(cfg: &ResolvedConfig, revision: &str, body: &str) -> Result<bool, BarcaError> {
    let path = documents_dir(cfg).join(revision);
    if path.is_file() {
        return Ok(false);
    }
    replace(&path, body.as_bytes())?;
    Ok(true)
}

/// A graph and what did not join it.
pub struct Combined {
    pub dag: Dag,
    pub errors: Vec<LoadError>,
    /// The `graph_id`s whose nodes are in `dag`.
    pub linked: BTreeSet<String>,
}

/// One submitted document, read and parsed.
#[derive(Clone)]
struct Document {
    text: std::sync::Arc<str>,
    nodes: Vec<String>,
}

impl Document {
    fn parse(text: String) -> Result<(String, Self), BarcaError> {
        let source = DocumentSource::parse(&text)
            .map_err(|e| BarcaError::Usage(format!("graph document: {e}")))?;
        let graph_id = source.graph_id().to_string();
        let nodes = source.node_ids().map(str::to_string).collect();
        Ok((
            graph_id,
            Self {
                text: text.into(),
                nodes,
            },
        ))
    }
}

struct Project<'a> {
    cfg: &'a ResolvedConfig,
    files: &'a [String],
    python: &'a Path,
}

impl Project<'_> {
    /// The project's files alone, as a server without submissions loads them.
    async fn alone(&self, until: Until<'_>) -> Result<(Dag, Vec<LoadError>), BarcaError> {
        build_partial_dag_until(self.files, self.python, until).await
    }

    /// The project's files with every one of `documents`, or the first thing wrong.
    async fn link(
        &self,
        documents: &BTreeMap<String, Document>,
        until: Until<'_>,
    ) -> Result<(Dag, Vec<LoadError>), BarcaError> {
        let supplied: HashSet<String> = documents
            .values()
            .flat_map(|d| d.nodes.iter().cloned())
            .collect();
        let (host, external, errors) =
            build_host_dag_until(self.files, supplied.clone(), self.python, until).await?;
        let (files_read, files_seen) = (host.files_read.clone(), host.files_seen.clone());
        let sources = documents
            .values()
            .map(|d| DocumentSource::parse(&d.text))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| BarcaError::Usage(format!("graph document: {e}")))?;
        let mut dag = link_onto(
            Host {
                parts: host.to_parts(),
                external,
            },
            sources,
        )
        .map_err(|e| BarcaError::Usage(format!("graph document: {e}")))?;
        dag.files_read = files_read;
        dag.files_seen = files_seen;
        if !supplied.is_empty() {
            self.bind(&mut dag, &supplied)?;
        }
        Ok((dag, errors))
    }

    /// Check each submitted node against the functions the project offers, and make its
    /// fingerprint follow that function's code.
    fn bind(&self, dag: &mut Dag, submitted: &HashSet<String>) -> Result<(), BarcaError> {
        let listed: Vec<String> = self
            .cfg
            .server_operations
            .iter()
            .map(|f| normal(f))
            .collect();
        // Each file's state before `operations` reads it, as loading records its own.
        for file in listed.iter().map(|f| self.cfg.project_root.join(f)) {
            if let Some(state) = barca_model::file_state::FileState::of(&file) {
                dag.files_seen.entry(file.clone()).or_insert(state);
            }
            if !dag.files_read.contains(&file) {
                dag.files_read.push(file);
            }
        }
        let python: Vec<_> = listed
            .iter()
            .filter(|f| !f.ends_with(".sql"))
            .cloned()
            .collect();
        let (offered, problems) = operations(&self.cfg.project_root, &python);
        for node in dag.graph.node_weights_mut() {
            if !submitted.contains(&node.id) {
                continue;
            }
            let refused =
                |why: String| BarcaError::Usage(format!("graph node '{}': {why}", node.id));
            if listed.is_empty() {
                return Err(refused(
                    "this server runs no submitted graph. List the files whose functions one \
                     may call under [server] operations in barca.toml"
                        .into(),
                ));
            }
            if !node.decl.sinks.is_empty() {
                return Err(refused("a submitted node cannot declare sinks".into()));
            }
            if node.invoke.runtime == barca_engine::runtime::duckdb::RUNTIME {
                // Never evaluate SQL supplied over HTTP. Resolve one exact
                // operator-approved file and bind its bytes into this revision.
                let name = node.invoke.content.get("source_file").and_then(|f|f.as_str())
                    .filter(|_|node.invoke.content.as_object().is_some_and(|o|o.len()==1))
                    .and_then(|file|listed.iter().find(|p|p.as_str()==file && p.ends_with(".sql")))
                    .ok_or_else(||refused("this server runs no 'duckdb' runtime with inline SQL. Name a listed .sql operation in source_file".into()))?;
                let sql = std::fs::read_to_string(self.cfg.project_root.join(name))
                    .map_err(|_| refused(format!("cannot read deployed operation {name}")))?;
                node.fingerprint.definition_hash = barca_model::hash::definition_hash(
                    &node.fingerprint.definition_hash,
                    &barca_model::hash::sha256_hex(sql.as_bytes()),
                    "submitted-sql",
                );
                node.invoke.content = serde_json::json!({"sql":sql});
                continue;
            }
            let Some(mut function) = python_content(node)? else {
                return Err(refused(format!(
                    "this server runs no '{}' runtime; it runs 'python'",
                    node.invoke.runtime
                )));
            };
            function.source_file = normal(&function.source_file);
            let key = (function.source_file.clone(), function.function_name.clone());
            let Some(Operation {
                digest,
                env_reads,
                line,
            }) = offered.get(&key)
            else {
                let unread = if problems.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", problems.join("; "))
                };
                return Err(refused(format!(
                    "'{}:{}' is not an operation of this server: [server] operations lists {}, \
                     and only their public top-level functions can be called{unread}",
                    key.0,
                    key.1,
                    listed.join(", ")
                )));
            };
            node.fingerprint.definition_hash = barca_model::hash::definition_hash(
                &node.fingerprint.definition_hash,
                digest,
                "submitted",
            );
            node.findings.env_reads = env_reads.clone();
            node.location = Some(SourceLocation {
                file: function.source_file.clone(),
                line: *line as usize,
                symbol: function.function_name.clone(),
            });
            node.lazy_inputs = function
                .param_types
                .iter()
                .filter(|(_, t)| t.is_lazy())
                .map(|(param, t)| {
                    let lazy = LazyInput {
                        reader: t.as_str().to_string(),
                        ranged: matches!(t, ValueType::DuckDB | ValueType::PolarsLazy),
                    };
                    (param.clone(), lazy)
                })
                .collect::<HashMap<_, _>>();
            node.invoke = function.into_invocation();
        }
        for node in dag
            .graph
            .node_weights()
            .filter(|n| submitted.contains(&n.id))
        {
            check_duckdb(dag, node)?;
        }
        Ok(())
    }

    /// The graph with as many of `documents` as link: all of them, else each that can be added
    /// to those before it. What is left out is reported, and never takes the project's own
    /// definitions with it.
    async fn combine(
        &self,
        mut documents: BTreeMap<String, Document>,
        mut errors: Vec<LoadError>,
        until: Until<'_>,
    ) -> Result<Combined, BarcaError> {
        let mut linked = BTreeMap::new();
        let mut best = None;
        if !documents.is_empty() {
            match self.link(&documents, until).await {
                Ok(graph) => {
                    best = Some(graph);
                    linked = std::mem::take(&mut documents);
                }
                Err(BarcaError::Usage(_)) => {}
                Err(e) => return Err(e),
            }
        }
        let mut refused = BTreeMap::new();
        let mut progress = true;
        while progress && !documents.is_empty() {
            progress = false;
            for id in documents.keys().cloned().collect::<Vec<_>>() {
                let mut with = linked.clone();
                with.insert(id.clone(), documents[&id].clone());
                match self.link(&with, until).await {
                    Ok(graph) => {
                        best = Some(graph);
                        linked = with;
                        documents.remove(&id);
                        progress = true;
                    }
                    Err(BarcaError::Usage(why)) => {
                        refused.insert(id, why);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        for (id, document) in &documents {
            errors.push(LoadError {
                file: format!("graph:{id}"),
                error: refused.remove(id).unwrap_or_default(),
                affected_nodes: document.nodes.clone(),
            });
        }
        let (dag, load_errors) = match best {
            Some(graph) => graph,
            None => self.alone(until).await?,
        };
        errors.splice(0..0, load_errors);
        Ok(Combined {
            dag,
            errors,
            linked: linked.into_keys().collect(),
        })
    }

    /// The documents `active` names. One that cannot be read is reported.
    fn read(&self, active: &Active) -> (BTreeMap<String, Document>, Vec<LoadError>) {
        let mut documents = BTreeMap::new();
        let mut errors = Vec::new();
        for (graph_id, revision) in active {
            let read = std::fs::read_to_string(documents_dir(self.cfg).join(revision))
                .map_err(BarcaError::Io)
                .and_then(Document::parse);
            match read {
                Ok((_, document)) => {
                    documents.insert(graph_id.clone(), document);
                }
                Err(e) => errors.push(LoadError {
                    file: format!("graph:{graph_id}"),
                    error: e.to_string(),
                    affected_nodes: Vec::new(),
                }),
            }
        }
        (documents, errors)
    }
}

/// A listed or submitted file path in one spelling.
fn normal(file: &str) -> String {
    normalize_lexically(Path::new(file))
        .to_string_lossy()
        .replace('\\', "/")
}

/// The graph of `files` with the revisions `active` names. With none it is the files' graph,
/// loaded as before there were submissions.
pub async fn load(
    cfg: &ResolvedConfig,
    files: &[String],
    active: &Active,
    python: &Path,
    until: Until<'_>,
) -> Result<Combined, BarcaError> {
    let project = Project { cfg, files, python };
    let (documents, errors) = project.read(active);
    project.combine(documents, errors, until).await
}

/// An accepted submission.
#[derive(Debug)]
pub struct Receipt {
    pub graph_id: String,
    pub revision: String,
    pub nodes: usize,
    /// False when these exact bytes had been submitted before.
    pub created: bool,
}

/// Validate `body` against the project and the other submissions, then put it in force in
/// place of its `graph_id`'s previous revision; a document with no nodes takes that graph
/// out. A refusal changes nothing. The caller serializes calls.
pub async fn activate(
    cfg: &ResolvedConfig,
    files: &[String],
    python: &Path,
    body: String,
) -> Result<Receipt, BarcaError> {
    let project = Project { cfg, files, python };
    let revision = barca_model::hash::sha256_hex(body.as_bytes());
    let (graph_id, document) = Document::parse(body)?;
    let mut active = read_active(cfg)?;
    let (documents, _) = project.read(&active);
    let current = project
        .combine(documents.clone(), Vec::new(), Until::done())
        .await?;

    let mut candidate: BTreeMap<String, Document> = documents
        .iter()
        .filter(|(id, _)| current.linked.contains(*id) && **id != graph_id)
        .map(|(id, d)| (id.clone(), d.clone()))
        .collect();
    let replaced: HashSet<&String> = documents
        .get(&graph_id)
        .iter()
        .flat_map(|d| &d.nodes)
        .collect();
    let nodes = document.nodes.len();
    if nodes > 0 {
        candidate.insert(graph_id.clone(), document.clone());
    }
    let (dag, _) = project.link(&candidate, Until::done()).await?;
    let lost: Vec<&str> = current
        .dag
        .graph
        .node_weights()
        .map(|n| &n.id)
        .filter(|id| !replaced.contains(id) && dag.get_node(id).is_none())
        .map(String::as_str)
        .collect();
    if !lost.is_empty() {
        return Err(BarcaError::Usage(format!(
            "graph document: this revision of '{graph_id}' removes a node that {} still reads",
            lost.join(", ")
        )));
    }

    let created = keep(cfg, &revision, &document.text)?;
    if nodes > 0 {
        active.insert(graph_id.clone(), revision.clone());
    } else {
        active.remove(&graph_id);
    }
    let bytes = serde_json::to_vec(&active).expect("a map of strings is JSON");
    replace(&active_path(cfg), &bytes)?;
    Ok(Receipt {
        graph_id,
        revision,
        nodes,
        created,
    })
}

/// The function a Python node's content names, `None` for a node of another runtime. The graph
/// model carries runtime payloads as opaque JSON, so this is where they are validated.
pub(crate) fn python_content(node: &DagNode) -> Result<Option<PythonFunction>, BarcaError> {
    if node.invoke.runtime != barca_model::python_content::RUNTIME {
        return Ok(None);
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Content {
        source_file: PathBuf,
        function_name: String,
        #[serde(default)]
        param_types: HashMap<String, String>,
        return_type: Option<String>,
    }
    let invalid =
        |detail| BarcaError::Usage(format!("graph node '{}', content: {detail}", node.id));
    let Content {
        source_file,
        function_name,
        param_types,
        return_type,
    } = serde_json::from_value(node.invoke.content.clone()).map_err(|e| invalid(e.to_string()))?;
    if source_file.extension().is_none_or(|ext| ext != "py")
        || source_file
            .components()
            .any(|c| !matches!(c, Component::CurDir | Component::Normal(_)))
    {
        return Err(invalid(
            "source_file must be a project-relative .py path".into(),
        ));
    }
    if function_name.trim().is_empty() {
        return Err(invalid("function_name must name a Python function".into()));
    }
    use barca_model::model::ValueType::*;
    let frame_type = |field: &str, value: &str| {
        [Pandas, Polars, PolarsLazy, PyArrow, PyArrowDataset, DuckDB]
            .into_iter()
            .find(|t| t.as_str() == value)
            .ok_or_else(|| invalid(format!("{field} has unsupported frame type '{value}'")))
    };
    let param_types = param_types
        .into_iter()
        .map(|(name, value)| {
            let found = frame_type(&format!("param_types.{name}"), &value)?;
            Ok((name, found))
        })
        .collect::<Result<_, BarcaError>>()?;
    let return_type = return_type
        .map(|value| frame_type("return_type", &value))
        .transpose()?;
    Ok(Some(PythonFunction {
        source_file: source_file.to_string_lossy().into_owned(),
        function_name,
        param_types,
        return_type,
    }))
}

/// [`barca_python::manual::manual_nodes`] in a project that may hold submitted graphs: the
/// files cannot say which of their nodes are `Manual`, so then none is known not to be.
pub(crate) fn manual_nodes(root: &Path, named: &HashSet<String>) -> Option<HashSet<String>> {
    let submitted = std::fs::read_dir(root.join(".barca/dynamic"))
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("active-"))
        .any(|entry| std::fs::read(entry.path()).is_ok_and(|bytes| bytes != b"{}"));
    if submitted {
        return None;
    }
    barca_python::manual::manual_nodes(root, named)
}

pub(crate) fn check_duckdb(dag: &Dag, node: &barca_model::ir::DagNode) -> Result<(), BarcaError> {
    if node.invoke.runtime == barca_engine::runtime::duckdb::RUNTIME {
        use barca_model::model::{NodeKind, SerializerKind};
        let parquet = Some(SerializerKind::Parquet);
        let decl = &node.decl;
        if node.invoke.content["sql"]
            .as_str()
            .is_none_or(|q| q.trim().is_empty())
            || node
                .invoke
                .content
                .as_object()
                .is_none_or(|obj| obj.len() != 1)
            || decl.kind != NodeKind::Asset
            || decl.artifact_serializer != parquet
            || decl.batch.is_some()
            || decl.sinks.iter().any(|s| {
                s.is_dataset()
                    || s.serializer
                        .is_some_and(|kind| kind != SerializerKind::Parquet)
                    || (s.serializer.is_none()
                        && !s.path.to_ascii_lowercase().ends_with(".parquet"))
            })
            || node
                .resolved_inputs
                .values()
                .chain(node.resolved_collected.values())
                .any(|id| {
                    dag.get_node(id)
                        .is_none_or(|n| n.decl.artifact_serializer != parquet)
                })
        {
            return Err(BarcaError::Usage(format!(
                "{}: DuckDB requires content.sql, a Parquet asset, Parquet inputs, Parquet file sinks and no batching",
                node.id
            )));
        }
    }
    Ok(())
}
