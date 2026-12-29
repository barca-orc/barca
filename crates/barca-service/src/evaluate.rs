//! `barca evaluate` (experimental; `specs/proposals/request-inputs.md`): what the target assets
//! would be if each given node had the supplied value.
//!
//! A given value is a pin that lasts one request. The nodes that read a given value on the way
//! to a target (the *slice*) are computed; every other input of the slice (a *boundary* node)
//! is read at the result the project recorded, stale or not, and never computed. The run
//! records in a scratch state of its own beside the environment's metadata database
//! ([`Scratch`]): nothing is written to the project's database or artifacts.

use crate::BarcaError;
use crate::dag::Dag;
use crate::dispatch::OutputRef;
use crate::pins::{Seed, Seeded};
use crate::targets::short_name;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

/// The most bytes one given value may be.
pub const MAX_GIVEN_BYTES: usize = 16 * 1024 * 1024;
/// The scratch state is emptied once it is this old...
const SCRATCH_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(3600);
/// ...or holds this much.
const SCRATCH_MAX_BYTES: u64 = 1 << 30;

/// A value supplied for a node.
#[derive(Debug, Clone, PartialEq)]
pub enum Supplied {
    /// A JSON value: the value of a node that writes json, or the rows of a table (a list of
    /// row objects) for a node that writes parquet or csv.
    Json(serde_json::Value),
    /// The bytes of a table in the format the node writes.
    Table { format: TableFormat, bytes: Vec<u8> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFormat {
    Parquet,
    Csv,
}

impl TableFormat {
    fn as_str(self) -> &'static str {
        match self {
            TableFormat::Parquet => "parquet",
            TableFormat::Csv => "csv",
        }
    }
}

impl Supplied {
    /// The value in a file named `name`, by its extension: `.json`, `.parquet` or `.csv`.
    pub fn from_file(name: &str, bytes: Vec<u8>) -> Result<Self, BarcaError> {
        let ext = Path::new(name)
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or_default()
            .to_ascii_lowercase();
        match ext.as_str() {
            "json" => Self::from_json(&bytes)
                .map_err(|e| BarcaError::Usage(format!("'{name}' is not valid JSON: {e}"))),
            "parquet" => Ok(Supplied::Table {
                format: TableFormat::Parquet,
                bytes,
            }),
            "csv" => Ok(Supplied::Table {
                format: TableFormat::Csv,
                bytes,
            }),
            _ => Err(BarcaError::Usage(format!(
                "'{name}' cannot be given: a value is a .json, .parquet or .csv file (a pickle \
                 is never accepted: loading one runs the code it names)"
            ))),
        }
    }

    /// The JSON value `text` is.
    pub fn from_json(text: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(text).map(Supplied::Json)
    }
}

/// One `NODE=VALUE`.
#[derive(Debug, Clone, PartialEq)]
pub struct Given {
    /// The node, named as a target is.
    pub node: String,
    pub value: Supplied,
}

/// What a request evaluates, checked against the graph ([`slice`]). Ids are node ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slice {
    /// Each target as named, with its id, in request order.
    pub targets: Vec<(String, String)>,
    /// The given nodes, in request order.
    pub given: Vec<String>,
    /// The nodes computed: those that read a given node on the way to a target, in
    /// dependency order.
    pub nodes: Vec<String>,
    /// The inputs of [`Self::nodes`] that are neither given nor computed, each with a node
    /// that reads it.
    pub boundary: Vec<(String, String)>,
}

fn usage(message: String) -> BarcaError {
    BarcaError::Usage(message)
}

/// Why a node that would be computed cannot be: `None` for an unpartitioned, deterministic
/// `@asset` with no sink that is computed on request.
fn not_evaluable(node: &barca_model::ir::DagNode) -> Option<&'static str> {
    let decl = &node.decl;
    if node.kind() != crate::NodeKind::Asset {
        return Some(match node.kind() {
            crate::NodeKind::Task => "it is a task",
            crate::NodeKind::Sensor => "it is a sensor",
            _ => "it is not an asset",
        });
    }
    if !decl.partitions.is_empty() {
        return Some("it is partitioned");
    }
    if !node.resolved_collected.is_empty() {
        return Some("it reads a collect()");
    }
    if decl.batch.is_some() {
        return Some("it is batched");
    }
    if !decl.hashed_sinks().is_empty() {
        return Some("it has a sink");
    }
    if !decl.deterministic {
        return Some("it is declared deterministic=False");
    }
    if decl.freshness == crate::Freshness::Manual {
        return Some("it is Manual, so it is read as it was last computed");
    }
    None
}

/// Check a request against the graph: which nodes it computes and which it reads as recorded.
/// Every refusal is a usage error naming the node and the rule. It reads no state: what
/// depends on recorded results (a boundary node never run, a pin) is checked by [`evaluate`].
pub fn slice(dag: &Dag, targets: &[String], given: &[String]) -> Result<Slice, BarcaError> {
    if targets.is_empty() {
        return Err(usage("name at least one asset to evaluate".into()));
    }
    if given.is_empty() {
        return Err(usage(
            "give at least one value (NODE=VALUE): without one there is nothing to evaluate\n\
             `barca get` returns an asset as the pipeline has it."
                .into(),
        ));
    }
    let targets = crate::targets::resolve_targets(dag, targets, "get")?;
    let mut given_ids: Vec<String> = Vec::with_capacity(given.len());
    for name in given {
        let id = crate::targets::find_target_id(dag, name)?;
        if given_ids.contains(&id) {
            return Err(usage(format!("'{}' is given twice", short_name(&id))));
        }
        let node = dag.get_node(&id).expect("resolved node exists");
        if node.kind() != crate::NodeKind::Asset || !node.decl.partitions.is_empty() {
            return Err(usage(format!(
                "'{}' cannot be given: only an unpartitioned asset can be given a value",
                short_name(&id)
            )));
        }
        if let Some(kind) = node.decl.artifact_serializer {
            declared_format(&id, kind)?;
        }
        given_ids.push(id);
    }
    let given_set: HashSet<&str> = given_ids.iter().map(String::as_str).collect();
    if let Some((name, _)) = targets
        .iter()
        .find(|(_, id)| given_set.contains(id.as_str()))
    {
        return Err(usage(format!(
            "'{name}' is given: an evaluation returns the assets that read a given value, not \
             the value itself"
        )));
    }
    // What the targets read, not looking past a given node: its value replaces it.
    let mut reached: HashSet<&str> = HashSet::new();
    let mut queue: Vec<&str> = Vec::new();
    for (_, id) in &targets {
        if reached.insert(id.as_str()) {
            queue.push(id.as_str());
        }
    }
    while let Some(id) = queue.pop() {
        if given_set.contains(id) {
            continue;
        }
        for up in dag.upstream(id) {
            if reached.insert(up) {
                queue.push(up);
            }
        }
    }
    if let Some(unused) = given_ids.iter().find(|id| !reached.contains(id.as_str())) {
        let names: Vec<String> = targets.iter().map(|(n, _)| format!("'{n}'")).collect();
        return Err(usage(format!(
            "'{}' is given, but {} {} not read it",
            short_name(unused),
            names.join(", "),
            if names.len() == 1 { "does" } else { "do" }
        )));
    }
    let mut computed: HashSet<&str> = HashSet::new();
    let mut nodes: Vec<String> = Vec::new();
    for id in dag.order_for(reached.iter().copied()) {
        if !given_set.contains(id)
            && dag
                .upstream(id)
                .iter()
                .any(|up| given_set.contains(up) || computed.contains(up))
        {
            computed.insert(id);
            nodes.push(id.to_string());
        }
    }
    if let Some((name, _)) = targets
        .iter()
        .find(|(_, id)| !computed.contains(id.as_str()))
    {
        return Err(usage(format!(
            "'{name}' reads no given node, so no given value changes it\n\
             Use `barca get {name}` for the pipeline's own value."
        )));
    }
    let mut boundary: Vec<(String, String)> = Vec::new();
    for id in &nodes {
        let node = dag.get_node(id).expect("a node of the graph");
        if let Some(why) = not_evaluable(node) {
            return Err(usage(format!(
                "'{}' cannot be evaluated: {why}\nEvery node between a given value and a \
                 target must be an unpartitioned, deterministic @asset with no sink.",
                short_name(id)
            )));
        }
        let mut inputs = dag.upstream(id);
        inputs.sort_unstable();
        for up in inputs {
            if given_set.contains(up)
                || computed.contains(up)
                || boundary.iter().any(|(seen, _)| seen == up)
            {
                continue;
            }
            if dag
                .get_node(up)
                .is_some_and(|n| !n.decl.partitions.is_empty())
            {
                return Err(usage(format!(
                    "'{}' cannot be evaluated: its input '{}' is partitioned",
                    short_name(id),
                    short_name(up)
                )));
            }
            boundary.push((up.to_string(), id.clone()));
        }
    }
    Ok(Slice {
        targets,
        given: given_ids,
        nodes,
        boundary,
    })
}

/// The format a declared serializer writes, when a value can be given in it.
fn declared_format(
    id: &str,
    kind: crate::model::SerializerKind,
) -> Result<&'static str, BarcaError> {
    use crate::model::SerializerKind as K;
    match kind {
        K::Json => Ok("json"),
        K::Parquet => Ok("parquet"),
        K::Csv => Ok("csv"),
        K::Pickle => Err(pickle_refused(id)),
        K::Text | K::Yaml => Err(usage(format!(
            "'{}' cannot be given: a value is given as json, parquet or csv, and it writes \
             another format",
            short_name(id)
        ))),
    }
}

fn pickle_refused(id: &str) -> BarcaError {
    usage(format!(
        "'{}' cannot be given: it writes pickle, and loading a pickle runs the code it names",
        short_name(id)
    ))
}

/// The run hash of a given value: a hash of its bytes under a prefix of its own, never equal
/// to a computed run hash or an uploaded pin's.
fn given_run_hash(format: &str, bytes: &[u8]) -> String {
    let mut tagged = b"barca-given\0".to_vec();
    tagged.extend_from_slice(format.as_bytes());
    tagged.push(0);
    tagged.extend_from_slice(bytes);
    crate::hash::sha256_hex(&tagged)
}

/// The scratch state of an environment's evaluations, `evaluate/` beside its metadata
/// database: a metadata database and artifacts of its own, and the given values. While this
/// lives the directory is not emptied.
pub struct Scratch {
    /// The configuration an evaluation runs with: this state, no store, no ledger, no backup.
    pub cfg: crate::config::ResolvedConfig,
    given: PathBuf,
    _lock: std::fs::File,
}

impl Scratch {
    /// Open (and create) the scratch state of `cfg`'s environment. When no other evaluation
    /// is using it and it is older than an hour or larger than 1 GiB, it is emptied first.
    pub fn open(cfg: &crate::config::ResolvedConfig) -> Result<Self, BarcaError> {
        let root = Path::new(&cfg.db_path)
            .parent()
            .unwrap_or(Path::new("."))
            .join("evaluate");
        let failed = |e: std::io::Error| {
            BarcaError::Io(std::io::Error::new(
                e.kind(),
                format!("the evaluation scratch directory {}: {e}", root.display()),
            ))
        };
        std::fs::create_dir_all(&root).map_err(failed)?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(root.join("lock"))
            .map_err(failed)?;
        // Exclusive only when no evaluation, of this process or another, is under way: each
        // holds the lock shared until it has read its results.
        if lock.try_lock().is_ok() {
            sweep(&root).map_err(failed)?;
            lock.unlock().map_err(failed)?;
        }
        lock.lock_shared().map_err(failed)?;
        let artifacts = root.join("artifacts");
        let given = root.join("given");
        std::fs::create_dir_all(&artifacts).map_err(failed)?;
        std::fs::create_dir_all(&given).map_err(failed)?;
        let mut scratch = cfg.clone();
        scratch.db_path = root.join("metadata.db").display().to_string();
        scratch.artifact_root = artifacts.display().to_string();
        scratch.local_artifact_dir = scratch.artifact_root.clone();
        scratch.ledger = None;
        scratch.backup_uri = None;
        scratch.check_store = false;
        scratch.returned_uploads_only = false;
        // The size check after a run measures and evicts the project's `.barca/`: an
        // evaluation changes nothing there. The scratch is bounded here instead.
        scratch.cache_max_size = barca_model::cache_size::MaxSize::Off;
        scratch.cache_pack_small = false;
        Ok(Self {
            cfg: scratch,
            given,
            _lock: lock,
        })
    }
}

fn dir_bytes(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| match entry.metadata() {
            Ok(m) if m.is_dir() => dir_bytes(&entry.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

/// Empty the scratch at `root` when it is too old or too large. The caller holds its lock
/// exclusively. Everything goes at once, the database with the artifacts it names, so no
/// recorded result is left without its file.
fn sweep(root: &Path) -> std::io::Result<()> {
    let since = root.join("since");
    let old = std::fs::metadata(&since)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|at| at.elapsed().ok())
        .is_some_and(|age| age > SCRATCH_MAX_AGE);
    if old || dir_bytes(root) > SCRATCH_MAX_BYTES {
        // A long-lived process may keep a connection to the scratch database.
        crate::db::close_connections();
        for entry in std::fs::read_dir(root)?.flatten() {
            if entry.file_name() == "lock" {
                continue;
            }
            let path = entry.path();
            if path.is_dir() {
                std::fs::remove_dir_all(&path)?;
            } else {
                std::fs::remove_file(&path)?;
            }
        }
    }
    if !since.exists() {
        std::fs::write(&since, b"")?;
    }
    Ok(())
}

/// The project's recorded results, read in place: nothing is written to them.
struct Recorded {
    reader: Option<crate::db::CacheReader>,
    pins: std::collections::BTreeMap<String, crate::db::AssetPin>,
    _read: crate::db::MetadataRead,
}

impl Recorded {
    async fn open(cfg: &crate::config::ResolvedConfig) -> Result<Self, BarcaError> {
        let read = crate::db::read_metadata(cfg, false).await?;
        // An empty file is a database nothing was recorded in.
        let reader = if std::fs::metadata(read.path()).is_ok_and(|m| m.len() > 0) {
            Some(crate::db::CacheReader::for_config(read.cfg()).await?)
        } else {
            None
        };
        let pins = match &reader {
            Some(reader) => crate::db::pins_on(reader.conn()).await?,
            None => Default::default(),
        };
        Ok(Self {
            reader,
            pins,
            _read: read,
        })
    }

    /// The result a run of the project reads `id` at: its pinned one, else its latest
    /// successful one.
    async fn result(&self, id: &str) -> Option<(String, OutputRef)> {
        let reader = self.reader.as_ref()?;
        match self.pins.get(id) {
            Some(pin) => crate::db::success_at(reader, id, &pin.run_hash)
                .await
                .map(|output| (pin.run_hash.clone(), output)),
            None => crate::db::latest_success(reader, id)
                .await
                .map(|row| (row.run_hash, row.output)),
        }
    }
}

/// `recorded` as a file this machine has: itself, or its local copy when it names an object
/// of the project's store. `None` when it is not on this disk.
fn local_copy(cfg: &crate::config::ResolvedConfig, recorded: &str) -> Option<String> {
    if barca_model::uri::local_path(recorded).is_some() {
        return crate::packs::is_file(recorded).then(|| recorded.to_string());
    }
    let rel = recorded
        .strip_prefix(cfg.artifact_root.trim_end_matches('/'))?
        .strip_prefix('/')?;
    if rel
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return None;
    }
    let local = Path::new(&cfg.local_artifact_dir).join(rel);
    local.is_file().then(|| local.display().to_string())
}

/// Each boundary node held at the result the project recorded.
async fn boundary_seeds(
    cfg: &crate::config::ResolvedConfig,
    recorded: &Recorded,
    boundary: &[(String, String)],
) -> Result<Vec<Seed>, BarcaError> {
    let mut seeds = Vec::with_capacity(boundary.len());
    for (id, reader) in boundary {
        let name = short_name(id);
        let Some((run_hash, mut output)) = recorded.result(id).await else {
            return Err(usage(format!(
                "'{name}', an input of '{}', is not given and has no recorded result: an \
                 evaluation reads such an input as the pipeline last computed it and never \
                 computes it\nCompute it first: barca get {name}",
                short_name(reader)
            )));
        };
        let Some(local) = local_copy(cfg, &output.path) else {
            return Err(usage(format!(
                "'{name}', an input of '{}', is recorded at {}, which is not on this machine's \
                 disk: an evaluation reads its inputs from local files and fetches nothing\n\
                 Bring it back first: barca get {name}",
                short_name(reader),
                barca_model::uri::diagnostic_uri(&output.path)
            )));
        };
        output.path = local;
        seeds.push(Seed {
            node_id: id.clone(),
            run_hash,
            output,
            kind: Seeded::Recorded,
        });
    }
    Ok(seeds)
}

/// `python -m barca._value` for the scratch state.
fn value_helper(python: &Path, cfg: &crate::config::ResolvedConfig) -> tokio::process::Command {
    crate::helper_proc::python_module(python, "barca._value", cfg.storage_options_json.as_deref())
}

/// Write `rows` (a list of row objects) as a table in `format` at `path`.
async fn write_rows(
    python: &Path,
    cfg: &crate::config::ResolvedConfig,
    rows: &serde_json::Value,
    path: &str,
    format: &str,
) -> Result<(), String> {
    let request = serde_json::json!({
        "op": "rows",
        "artifacts": [{"rows": rows, "path": path, "format": format}],
    });
    let answers =
        crate::store_inspect::run_json_helper(value_helper(python, cfg), python, &request)
            .await
            .map_err(|e| format!("could not run the table writer: {e}"))?;
    match answers.first() {
        Some(a) if a.get("ok").and_then(serde_json::Value::as_bool) == Some(true) => Ok(()),
        Some(a) => Err(a
            .get("error")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("the table writer returned an unexpected result")
            .to_string()),
        None => Err("the table writer returned an unexpected result".into()),
    }
}

/// Write a given value into the scratch and hold its node at it. `known` is the format the
/// node writes, when that is declared or recorded.
async fn given_seed(
    scratch: &Scratch,
    python: &Path,
    id: &str,
    known: Option<&str>,
    value: &Supplied,
) -> Result<Seed, BarcaError> {
    let name = short_name(id);
    let (supplied, bytes): (&str, std::borrow::Cow<'_, [u8]>) = match value {
        Supplied::Json(v) => (
            "json",
            serde_json::to_vec(v)
                .map_err(|e| BarcaError::Other(format!("the value given for '{name}': {e}")))?
                .into(),
        ),
        Supplied::Table { format, bytes } => (format.as_str(), bytes.as_slice().into()),
    };
    if bytes.len() > MAX_GIVEN_BYTES {
        return Err(usage(format!(
            "the value given for '{name}' is {} bytes, more than the {} a given value may be",
            bytes.len(),
            crate::text::human(MAX_GIVEN_BYTES as u64)
        )));
    }
    let format = match (known, supplied) {
        (None, supplied) => supplied,
        (Some(known), supplied) if known == supplied => supplied,
        // Rows for a table: written in the format the node's readers get from it.
        (Some(known @ ("parquet" | "csv")), "json") => known,
        (Some(known), supplied) => {
            return Err(usage(format!(
                "'{name}' writes {known}, and the value given for it is {supplied}\n\
                 Give {}.",
                match known {
                    "json" => "a JSON value".to_string(),
                    _ => format!("a .{known} file, or its rows as a JSON list of objects"),
                }
            )));
        }
    };
    let run_hash = given_run_hash(format, &bytes);
    let dest = scratch.given.join(format!("{run_hash}.{format}"));
    let dest_str = dest.display().to_string();
    let io = |e: std::io::Error| {
        BarcaError::Io(std::io::Error::new(
            e.kind(),
            format!("could not write the value given for '{name}' to {dest_str}: {e}"),
        ))
    };
    // The same value given before is already there, checked.
    if !dest.is_file() {
        let tmp = scratch.given.join(format!(
            ".{run_hash}.{}.{}.tmp",
            std::process::id(),
            barca_model::time::now_secs_f64().to_bits()
        ));
        let tmp_str = tmp.display().to_string();
        let checked = if format != supplied {
            write_rows(python, &scratch.cfg, value_json(value), &tmp_str, format)
                .await
                .map_err(|why| {
                    format!(
                        "the value given for '{name}' could not be written as {format}: {why}\n\
                         A table is given as a JSON list of row objects, or as a .{format} file."
                    )
                })
        } else {
            std::fs::write(&tmp, &bytes).map_err(io)?;
            match value {
                // Parsed already: it loads.
                Supplied::Json(_) => Ok(()),
                Supplied::Table { .. } => {
                    crate::pins::check_loads(python, &scratch.cfg, &tmp_str, format)
                        .await
                        .map_err(|why| {
                            format!("the value given for '{name}' does not load as {format}: {why}")
                        })
                }
            }
        };
        if let Err(why) = checked {
            let _ = std::fs::remove_file(&tmp);
            return Err(usage(why));
        }
        std::fs::rename(&tmp, &dest).map_err(io)?;
    }
    let size_bytes = std::fs::metadata(&dest).map_err(io)?.len();
    Ok(Seed {
        node_id: id.to_string(),
        run_hash,
        output: OutputRef {
            path: dest_str,
            format: format.to_string(),
            size_bytes,
            elapsed_seconds: None,
            content_hash: None,
        },
        kind: Seeded::Given,
    })
}

fn value_json(value: &Supplied) -> &serde_json::Value {
    match value {
        Supplied::Json(v) => v,
        Supplied::Table { .. } => &serde_json::Value::Null,
    }
}

/// How one target ended.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TargetStatus {
    /// `success` or `failed`.
    pub status: String,
    /// The step that failed: the target, or a step it reads.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed_node: Option<String>,
    /// That step's error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn as_map<S: serde::Serializer, T: Serialize>(
    entries: &[(String, T)],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(entries.iter().map(|(k, v)| (k, v)))
}

/// What an evaluation answers with. Serialized, it is the command's JSON.
#[derive(Debug, Serialize)]
pub struct Evaluation {
    pub run_id: String,
    /// `success`, or `failed` when a step failed.
    pub status: &'static str,
    pub elapsed_seconds: f64,
    /// Steps computed; 0 when every value was given before.
    pub steps_executed: usize,
    /// The value of each target that succeeded, by the name it was given, in request order.
    #[serde(serialize_with = "as_map")]
    pub values: Vec<(String, serde_json::Value)>,
    /// Every target, by the name it was given, in request order.
    #[serde(serialize_with = "as_map")]
    pub targets: Vec<(String, TargetStatus)>,
    pub warnings: Vec<crate::warnings::PlanWarning>,
    /// The first failed target as the error a command ends with (exit 1).
    #[serde(skip)]
    pub failure: Option<BarcaError>,
}

/// What a request asks.
pub struct Request<'a> {
    /// The assets to return, named as `get` targets are.
    pub targets: &'a [String],
    pub given: &'a [Given],
    /// The files the graph was loaded from, for messages.
    pub files: &'a [String],
}

/// How the evaluation's run is driven.
pub struct Run {
    pub interrupt: crate::interrupt::Interrupt,
    /// The run's live events (step logs), as for `get`.
    pub event_tx: Option<tokio::sync::mpsc::UnboundedSender<crate::RunEvent>>,
    /// Print the `--agent` progress lines.
    pub agent_mode: bool,
    /// The run's id, host and trigger. Its `given` is filled in here.
    pub options: crate::outcome::RunOptions,
}

/// Evaluate `request` over `dag` in `cfg`'s environment. `cfg` is the project's own
/// configuration: its recorded results are read, and nothing is written to them.
pub async fn evaluate(
    cfg: &crate::config::ResolvedConfig,
    dag: std::sync::Arc<Dag>,
    python: &Path,
    request: Request<'_>,
    run: Run,
) -> Result<Evaluation, BarcaError> {
    let names: Vec<String> = request.given.iter().map(|g| g.node.clone()).collect();
    let checked = slice(&dag, request.targets, &names)?;
    let recorded = Recorded::open(cfg).await?;
    if let Some(pinned) = checked
        .nodes
        .iter()
        .find(|id| recorded.pins.contains_key(*id))
    {
        let name = short_name(pinned);
        return Err(usage(format!(
            "'{name}' cannot be evaluated: it is pinned, so it is read as pinned whatever is \
             given\nRemove the pin first: barca unpin {name}"
        )));
    }
    // The format each given node writes: declared, else what it last wrote.
    let mut known: HashMap<&str, String> = HashMap::new();
    for id in &checked.given {
        let node = dag.get_node(id).expect("resolved node exists");
        let format = match node.decl.artifact_serializer {
            Some(kind) => Some(declared_format(id, kind)?.to_string()),
            None => recorded.result(id).await.map(|(_, output)| output.format),
        };
        match format.as_deref() {
            Some("pickle") => return Err(pickle_refused(id)),
            Some("json" | "parquet" | "csv") | None => {}
            Some(_) => {
                return Err(usage(format!(
                    "'{}' cannot be given: a value is given as json, parquet or csv, and it \
                     writes another format",
                    short_name(id)
                )));
            }
        }
        if let Some(format) = format {
            known.insert(id.as_str(), format);
        }
    }
    let mut seeds = boundary_seeds(cfg, &recorded, &checked.boundary).await?;
    // Its reader and view close before the run: the project's database is not held meanwhile.
    drop(recorded);
    let scratch = Scratch::open(cfg)?;
    for (id, given) in checked.given.iter().zip(request.given) {
        seeds.push(
            given_seed(
                &scratch,
                python,
                id,
                known.get(id.as_str()).map(String::as_str),
                &given.value,
            )
            .await?,
        );
    }
    let mut options = run.options;
    options.given = seeds;
    let result = barca_run::commands::evaluate(
        crate::commands::FRONTEND,
        barca_run::commands::Evaluated {
            dag,
            cfg: &scratch.cfg,
            targets: request.targets,
            files: request.files,
            python,
            agent_mode: run.agent_mode,
            interrupt: run.interrupt,
            event_tx: run.event_tx,
            options,
        },
    )
    .await?;
    let returned: Vec<(&str, &OutputRef)> = result
        .targets
        .iter()
        .filter(|(_, t)| !t.failed())
        .filter_map(|(name, t)| Some((name.as_str(), t.final_output.as_ref()?)))
        .collect();
    let refs: Vec<&OutputRef> = returned.iter().map(|(_, o)| *o).collect();
    let mut values = Vec::with_capacity(returned.len());
    for ((name, _), value) in returned
        .iter()
        .zip(crate::values::read_values(python, &scratch.cfg, &refs).await)
    {
        values.push((
            name.to_string(),
            value.map_err(|e| {
                BarcaError::Other(format!("could not read the value of '{name}': {e}"))
            })?,
        ));
    }
    let failure = crate::results::first_multi_failure(&result);
    Ok(Evaluation {
        status: if failure.is_some() {
            "failed"
        } else {
            "success"
        },
        run_id: result.run_id,
        elapsed_seconds: result.elapsed_seconds,
        steps_executed: result.steps_executed,
        values,
        targets: result
            .targets
            .into_iter()
            .map(|(name, t)| {
                (
                    name,
                    TargetStatus {
                        status: t.status,
                        failed_node: t.failed_node,
                        error: t.error,
                    },
                )
            })
            .collect(),
        warnings: result.warnings,
        failure,
    })
}

#[cfg(test)]
mod tests;
