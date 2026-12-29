//! `barca evaluate` (experimental; `specs/behavior/evaluate.md`): what the target assets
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
/// A generation of the scratch state takes no new evaluation once it is this old...
const SCRATCH_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(3600);
/// ...or holds this much ([`Scratch`]).
const SCRATCH_MAX_BYTES: u64 = 1 << 30;
/// How long an evaluation may take when its request does not say (`timeout_seconds`,
/// `--timeout`), in seconds.
pub const DEFAULT_TIMEOUT_SECS: f64 = 60.0;
/// The longest `timeout_seconds` a request may ask for: a day.
pub const MAX_TIMEOUT_SECS: f64 = 86_400.0;
/// The most bytes the body of `POST /evaluate` may be.
pub const MAX_REQUEST_BYTES: usize = 4 * MAX_GIVEN_BYTES;
/// How often a generation of the scratch is measured against [`SCRATCH_MAX_BYTES`] at most:
/// measuring walks every file of it.
const SCRATCH_MEASURE_EVERY: std::time::Duration = std::time::Duration::from_secs(30);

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
        match Self::file_format(name)? {
            None => Self::from_json(&bytes).map_err(|why| usage(format!("'{name}' {why}"))),
            Some(format) => Ok(Supplied::Table { format, bytes }),
        }
    }

    /// What the file named `name` holds, by its extension: `None` for JSON, else the table
    /// format. Any other extension is refused.
    fn file_format(name: &str) -> Result<Option<TableFormat>, BarcaError> {
        let ext = Path::new(name)
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or_default()
            .to_ascii_lowercase();
        match ext.as_str() {
            "json" => Ok(None),
            "parquet" => Ok(Some(TableFormat::Parquet)),
            "csv" => Ok(Some(TableFormat::Csv)),
            _ => Err(BarcaError::Usage(format!(
                "'{name}' cannot be given: a value is a .json, .parquet or .csv file (a pickle \
                 is never accepted: loading one runs the code it names)"
            ))),
        }
    }

    /// Read the value for `node` from the file at `path`. Its extension, that it is a regular
    /// file and its size are checked before a byte of it is read.
    pub fn read_file(node: &str, path: &str) -> Result<Self, BarcaError> {
        Self::file_format(path)?;
        let bytes = read_given_file(node, path)?;
        Self::from_file(path, bytes)
    }

    /// The JSON value `text` is, or why it is not one that can be given (the rest of a
    /// sentence that names the value: `is not valid JSON: ...`).
    pub fn from_json(text: &[u8]) -> Result<Self, String> {
        json_value(text).map(Supplied::Json)
    }
}

/// The bytes of the file at `path`, given for `node`: a regular file of at most
/// [`MAX_GIVEN_BYTES`], checked before it is read (a device or a pipe is never opened).
pub fn read_given_file(node: &str, path: &str) -> Result<Vec<u8>, BarcaError> {
    let cannot = |why: String| {
        BarcaError::Usage(format!(
            "cannot read the value given for '{node}' from {path}: {why}"
        ))
    };
    let meta = std::fs::metadata(path).map_err(|e| cannot(e.to_string()))?;
    if !meta.is_file() {
        return Err(cannot("it is not a regular file".into()));
    }
    if meta.len() > MAX_GIVEN_BYTES as u64 {
        return Err(usage(format!(
            "the value given for '{node}' ({path}) is {} bytes, more than the {} a given value \
             may be",
            meta.len(),
            crate::text::human(MAX_GIVEN_BYTES as u64)
        )));
    }
    std::fs::read(path).map_err(|e| cannot(e.to_string()))
}

/// The JSON value `text` is, or why it cannot be given, as the rest of a sentence that names
/// the value. An integer outside 64 bits is refused: it would be read as a float, and reach
/// the step rounded (`12345678901234567890123` as `1.2345678901234568e+22`), where the
/// pipeline's own JSON artifact keeps the integer.
pub fn json_value(text: &[u8]) -> Result<serde_json::Value, String> {
    let value = serde_json::from_slice(text).map_err(|e| format!("is not valid JSON: {e}"))?;
    match inexact_integer(text) {
        Some(integer) => Err(format!(
            "holds the integer {integer}, which is outside the 64-bit range a given value \
             keeps exactly (-9223372036854775808 to 18446744073709551615): it would reach the \
             step as a rounded float\nGive it as a string, or as a float if the rounding is \
             meant ({integer}.0)."
        )),
        None => Ok(value),
    }
}

/// The first integer literal of the valid JSON `text` that neither an `i64` nor a `u64`
/// holds: what `serde_json` reads as a float.
fn inexact_integer(text: &[u8]) -> Option<String> {
    let mut at = 0;
    while at < text.len() {
        match text[at] {
            b'"' => {
                at += 1;
                while at < text.len() && text[at] != b'"' {
                    at += if text[at] == b'\\' { 2 } else { 1 };
                }
                at += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = at;
                while at < text.len()
                    && matches!(text[at], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    at += 1;
                }
                let token = std::str::from_utf8(&text[start..at]).unwrap_or_default();
                if !token.contains(['.', 'e', 'E'])
                    && token.parse::<i64>().is_err()
                    && token.parse::<u64>().is_err()
                {
                    return Some(token.to_string());
                }
            }
            _ => at += 1,
        }
    }
    None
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
/// `format` is the format of `bytes`, or `<format>-rows` for the JSON of rows that were
/// converted to a table: a `.csv` file whose text is that JSON is another value.
fn given_run_hash(format: &str, bytes: &[u8]) -> String {
    let mut tagged = b"barca-given\0".to_vec();
    tagged.extend_from_slice(format.as_bytes());
    tagged.push(0);
    tagged.extend_from_slice(bytes);
    crate::hash::sha256_hex(&tagged)
}

/// The scratch state of an environment's evaluations, under `evaluate/` beside its metadata
/// database: a *generation* directory (`evaluate/g<unix seconds>/`) with a metadata database
/// and artifacts of its own, and the given values. While this lives its generation is not
/// deleted.
///
/// The scratch is bounded by generations, not by one reset of the whole: an evaluation uses
/// the newest generation while that is younger than an hour and smaller than 1 GiB, and starts
/// a new one otherwise. A generation no evaluation holds any more (in this process or another)
/// is deleted by the next evaluation that opens the scratch, so under a steady stream of
/// overlapping evaluations the old generation still empties and goes. What is kept is at most
/// the current generation (1 GiB plus what the evaluations under way add) and the generations
/// evaluations that started before it are still using.
pub struct Scratch {
    /// The configuration an evaluation runs with: this state, no store, no ledger, no backup.
    pub cfg: crate::config::ResolvedConfig,
    given: PathBuf,
    _lock: std::fs::File,
}

/// The generations under `root`, oldest first: when each began (unix seconds, its name) and
/// its directory.
fn generations(root: &Path) -> Vec<(u64, PathBuf)> {
    let mut found: Vec<(u64, PathBuf)> = std::fs::read_dir(root)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let born = entry
                .file_name()
                .to_str()?
                .strip_prefix('g')?
                .parse()
                .ok()?;
            Some((born, entry.path()))
        })
        .collect();
    found.sort();
    found
}

/// Whether `file` is still the file at `path`: a generation deleted while this process waited
/// for its lock leaves a lock on a file no path names.
fn still_at(file: &std::fs::File, path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match (file.metadata(), std::fs::metadata(path)) {
            (Ok(held), Ok(named)) => held.dev() == named.dev() && held.ino() == named.ino(),
            _ => false,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        path.is_file()
    }
}

/// Delete the generation at `dir` when no evaluation holds it. Its database's kept connection
/// (this process may have one) is closed first; no other connection is.
fn retire(dir: &Path) {
    // The lock is created when it is missing (a generation half deleted before, or one an
    // evaluation is creating right now): whoever is about to use the directory takes the
    // same lock, and either holds it already (nothing is deleted) or waits for this to end
    // and finds its lock file gone ([`still_at`]).
    let Ok(lock) = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(dir.join("lock"))
    else {
        // The directory itself is gone, or cannot be written: nothing to delete here.
        let _ = std::fs::remove_dir(dir);
        return;
    };
    if lock.try_lock().is_err() {
        return;
    }
    crate::db::close_connection(&dir.join("metadata.db").display().to_string());
    let _ = std::fs::remove_dir_all(dir);
}

/// Whether the generation at `dir` holds more than `max_bytes`, measured at most once in
/// `every`: the time of the last measurement is the modification time of `measured` in it.
fn over_size(dir: &Path, max_bytes: u64, every: std::time::Duration) -> bool {
    let mark = dir.join("measured");
    let recent = std::fs::metadata(&mark)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|at| at.elapsed().ok())
        .is_some_and(|age| age < every);
    if recent {
        return false;
    }
    let _ = std::fs::write(&mark, b"");
    dir_bytes(dir) > max_bytes
}

impl Scratch {
    /// Open the scratch state of `cfg`'s environment: its current generation, or a new one
    /// when that is an hour old or holds 1 GiB. The generations nothing holds are deleted.
    pub fn open(cfg: &crate::config::ResolvedConfig) -> Result<Self, BarcaError> {
        let root = Path::new(&cfg.db_path)
            .parent()
            .unwrap_or(Path::new("."))
            .join(barca_store::gc::EVALUATE_DIR);
        Self::open_at(
            cfg,
            &root,
            SCRATCH_MAX_AGE,
            SCRATCH_MAX_BYTES,
            SCRATCH_MEASURE_EVERY,
        )
    }

    fn open_at(
        cfg: &crate::config::ResolvedConfig,
        root: &Path,
        max_age: std::time::Duration,
        max_bytes: u64,
        measure_every: std::time::Duration,
    ) -> Result<Self, BarcaError> {
        let failed = |e: std::io::Error| {
            BarcaError::Io(std::io::Error::new(
                e.kind(),
                format!("the evaluation scratch directory {}: {e}", root.display()),
            ))
        };
        std::fs::create_dir_all(root).map_err(failed)?;
        // A generation chosen here can be deleted by another evaluation before its lock is
        // held (it turned an hour old in between): then choose again.
        for _ in 0..16 {
            let now = barca_model::time::now_secs_f64() as u64;
            let found = generations(root);
            let current = found.last().filter(|(born, dir)| {
                now.saturating_sub(*born) <= max_age.as_secs() && !dir.join("full").exists()
            });
            let current = match current {
                Some((_, dir)) if over_size(dir, max_bytes, measure_every) => {
                    // Said once, so the next evaluation does not measure it again.
                    let _ = std::fs::write(dir.join("full"), b"");
                    None
                }
                other => other,
            };
            let dir = match current {
                Some((_, dir)) => dir.clone(),
                None => {
                    let born = found.last().map_or(now, |(last, _)| now.max(last + 1));
                    root.join(format!("g{born}"))
                }
            };
            std::fs::create_dir_all(&dir).map_err(failed)?;
            let lock = match std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(dir.join("lock"))
            {
                Ok(lock) => lock,
                // Deleted by another evaluation between the two lines above.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(failed(e)),
            };
            lock.lock_shared().map_err(failed)?;
            // Checked with the lock held: from here no other evaluation deletes it.
            if !still_at(&lock, &dir.join("lock")) {
                continue;
            }
            for (_, other) in found.iter().filter(|(_, other)| *other != dir) {
                retire(other);
            }
            let artifacts = dir.join("artifacts");
            let given = dir.join("given");
            std::fs::create_dir_all(&artifacts).map_err(failed)?;
            std::fs::create_dir_all(&given).map_err(failed)?;
            let mut scratch = cfg.clone();
            scratch.db_path = dir.join("metadata.db").display().to_string();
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
            // No sink is written, whatever the project's setting says: the nodes computed
            // have none (`not_evaluable`), and a held node's sink is the project's to
            // publish. Without this, a held node's cache hit would be published again at
            // its real destination, because this state has no record that it ever was.
            scratch.sinks = barca_model::sinks_mode::SinksMode::Off;
            return Ok(Self {
                cfg: scratch,
                given,
                _lock: lock,
            });
        }
        Err(BarcaError::Other(format!(
            "the evaluation scratch directory {} kept being emptied by other evaluations; \
             run the evaluation again",
            root.display()
        )))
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
    /// successful one. With the id of its row.
    async fn result(&self, id: &str) -> Option<(String, OutputRef, i64)> {
        let reader = self.reader.as_ref()?;
        match self.pins.get(id) {
            Some(pin) => crate::db::success_row_at(reader, id, &pin.run_hash)
                .await
                .map(|(row, output)| (pin.run_hash.clone(), output, row)),
            None => crate::db::latest_success(reader, id)
                .await
                .map(|row| (row.run_hash, row.output, row.id)),
        }
    }
}

/// The run hash a boundary node is held at: its recorded run hash with which materialization
/// of it is read, so that a result written again under the same run hash (`barca get
/// --refresh NODE` of unchanged code) is another input and what was computed from the old
/// bytes is not a cache hit. The materialization is named by the hash of its bytes when that
/// was recorded, else by its row. Only the scratch state ever sees this hash.
fn recorded_run_hash(run_hash: &str, output: &OutputRef, row: i64) -> String {
    let which = match &output.content_hash {
        Some(digest) => format!("content\0{digest}"),
        None => format!("row\0{row}"),
    };
    crate::hash::sha256_hex(format!("barca-recorded\0{run_hash}\0{which}").as_bytes())
}

/// `recorded` as a file this machine has: itself, or its local copy when it names an object
/// of the project's store. `None` when it is not on this disk.
fn local_copy(cfg: &crate::config::ResolvedConfig, recorded: &str) -> Option<String> {
    // The local copy of an object of the project's store first: it is what a run reads.
    let mirrored = || {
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
    };
    if recorded.contains("://")
        && let Some(local) = mirrored()
    {
        return Some(local);
    }
    // A plain path, or a `file://` store's object: the file it names.
    let path = barca_model::uri::local_path(recorded)?.to_str()?;
    crate::packs::is_file(path).then(|| path.to_string())
}

/// Each boundary node held at the result the project recorded, and the run hashes the
/// project recorded those results under.
async fn boundary_seeds(
    cfg: &crate::config::ResolvedConfig,
    recorded: &Recorded,
    boundary: &[(String, String)],
) -> Result<(Vec<Seed>, Vec<String>), BarcaError> {
    let mut seeds = Vec::with_capacity(boundary.len());
    let mut run_hashes = Vec::with_capacity(boundary.len());
    for (id, reader) in boundary {
        let name = short_name(id);
        let Some((run_hash, mut output, row)) = recorded.result(id).await else {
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
            run_hash: recorded_run_hash(&run_hash, &output, row),
            output,
            kind: Seeded::Recorded,
        });
        run_hashes.push(run_hash);
    }
    Ok((seeds, run_hashes))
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
    let run_hash = if format == supplied {
        given_run_hash(format, &bytes)
    } else {
        given_run_hash(&format!("{format}-rows"), &bytes)
    };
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
        // Its own name, also among the requests of this process that give the same value
        // at the same moment.
        static WRITES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let tmp = scratch.given.join(format!(
            ".{run_hash}.{}.{}.{}.tmp",
            std::process::id(),
            WRITES.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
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

/// The body of `POST /evaluate` (experimental).
#[derive(Clone, Debug, PartialEq, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EvaluateRequest {
    /// The assets to return, named as `get` targets are. At least one.
    pub targets: Vec<String>,
    /// The value of each given node, by its name: a JSON value for a node that writes json, a
    /// list of row objects for a node that writes a table. At least one.
    pub given: GivenValues,
    /// The deployed files to read (`[]`: all of them).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    /// Where the evaluation joins the run queue: `next` (the default) or `first`.
    #[serde(default, skip_serializing_if = "crate::outcome::QueuePlace::is_next")]
    pub queue: crate::outcome::QueuePlace,
    /// How long the evaluation may take from when it is accepted, in seconds
    /// ([`DEFAULT_TIMEOUT_SECS`] when absent): past it, it is cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<f64>,
    /// Hold the request until the evaluation has ended (the default), or answer `202` at once.
    #[serde(default = "yes", skip_serializing_if = "is_yes")]
    pub wait: bool,
    /// Why, in one line, as `reason` of `POST /runs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

fn yes() -> bool {
    true
}

fn is_yes(value: &bool) -> bool {
    *value
}

impl EvaluateRequest {
    /// `timeout_seconds`, checked: more than 0 and at most [`MAX_TIMEOUT_SECS`].
    pub fn timeout(&self) -> Result<std::time::Duration, String> {
        timeout_of(self.timeout_seconds, "`timeout_seconds`")
    }

    /// The given values as [`Given`]s, taken out of the request.
    pub fn take_given(&mut self) -> Vec<Given> {
        std::mem::take(&mut self.given.0)
            .into_iter()
            .map(|(node, value)| Given {
                node,
                value: Supplied::Json(value),
            })
            .collect()
    }
}

/// `given` of a request: each node named once, with its JSON value, in the order written.
/// Read from JSON, a node named twice is refused (a JSON object read into a map keeps the
/// last and says nothing), and so is a value with an integer outside 64 bits
/// ([`json_value`]).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GivenValues(pub Vec<(String, serde_json::Value)>);

impl GivenValues {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The nodes, as the request names them.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|(name, _)| name.as_str())
    }

    /// Add `value` for `name`; `false` when the node is already given.
    pub fn insert(&mut self, name: String, value: serde_json::Value) -> bool {
        if self.0.iter().any(|(given, _)| *given == name) {
            return false;
        }
        self.0.push((name, value));
        true
    }
}

impl Serialize for GivenValues {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        as_map(&self.0, serializer)
    }
}

impl<'de> serde::Deserialize<'de> for GivenValues {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = GivenValues;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an object of node to JSON value")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<GivenValues, A::Error> {
                use serde::de::Error;
                let mut given = GivenValues::default();
                while let Some((name, raw)) =
                    map.next_entry::<String, Box<serde_json::value::RawValue>>()?
                {
                    let value = json_value(raw.get().as_bytes()).map_err(|why| {
                        let why = why.lines().next().unwrap_or_default();
                        A::Error::custom(format!("the value given for '{name}' {why}"))
                    })?;
                    if !given.insert(name.clone(), value) {
                        return Err(A::Error::custom(format!("'{name}' is given twice")));
                    }
                }
                Ok(given)
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

/// A timeout in seconds as given by `what` (`--timeout`, `timeout_seconds`), or the default.
pub fn timeout_of(seconds: Option<f64>, what: &str) -> Result<std::time::Duration, String> {
    let seconds = seconds.unwrap_or(DEFAULT_TIMEOUT_SECS);
    if !(seconds.is_finite() && seconds > 0.0 && seconds <= MAX_TIMEOUT_SECS) {
        // As JSON writes it: `1e308`, not its 309 digits.
        let shown = serde_json::Number::from_f64(seconds)
            .map_or_else(|| seconds.to_string(), |n| n.to_string());
        return Err(format!(
            "{what} must be more than 0 and at most {MAX_TIMEOUT_SECS} seconds, not {shown}"
        ));
    }
    Ok(std::time::Duration::from_secs_f64(seconds))
}

/// The error of an evaluation stopped at its timeout: an infrastructure failure (exit 3), as
/// a run stopped at a server's run timeout is.
pub fn timed_out(limit: std::time::Duration, what: &str) -> BarcaError {
    BarcaError::Other(format!(
        "the evaluation timed out after {}s ({what}) and was cancelled\nGive it longer with \
         {what}, or see why it waits: a step that takes long, or a server whose run slots or \
         capacity are taken.",
        limit.as_secs_f64()
    ))
}

/// What is wrong with `[server] given`, entry by entry, against the loaded graph: an entry
/// that names no node or several, a node that is not an unpartitioned asset, or one whose
/// declared format cannot be given. Reported under `load_errors` of `GET /health`; the server
/// keeps running, and an evaluation that gives such a node is refused when it is asked.
pub fn given_setting_errors(dag: &Dag, given: &[String]) -> Vec<crate::load::LoadError> {
    let mut errors = Vec::new();
    for name in given {
        let (why, affected) = match crate::targets::find_target_id(dag, name) {
            Err(e) => (
                e.to_string().lines().next().unwrap_or_default().to_string(),
                Vec::new(),
            ),
            Ok(id) => {
                let node = dag.get_node(&id).expect("resolved node exists");
                let why =
                    if node.kind() != crate::NodeKind::Asset || !node.decl.partitions.is_empty() {
                        Some("only an unpartitioned asset can be given a value".to_string())
                    } else {
                        node.decl
                            .artifact_serializer
                            .and_then(|kind| declared_format(&id, kind).err())
                            .map(|e| {
                                let text = e.to_string();
                                let line = text.lines().next().unwrap_or_default();
                                line.split_once("cannot be given: ")
                                    .map_or(line, |(_, why)| why)
                                    .to_string()
                            })
                    };
                match why {
                    Some(why) => (why, vec![id]),
                    None => continue,
                }
            }
        };
        errors.push(crate::load::LoadError {
            file: "barca.toml".into(),
            error: format!("[server] given: '{name}' cannot be given: {why}"),
            affected_nodes: affected,
        });
    }
    errors
}

/// Whether `[server] given` (`setting`) lists the node a request names `name`: the same node,
/// however either spells it.
pub fn given_allowed(dag: &Dag, setting: &[String], name: &str) -> bool {
    if setting.iter().any(|listed| listed == name) {
        return true;
    }
    let Ok(id) = crate::targets::find_target_id(dag, name) else {
        return false;
    };
    setting
        .iter()
        .any(|listed| crate::targets::find_target_id(dag, listed).is_ok_and(|l| l == id))
}

impl Evaluation {
    /// The evaluation as a run's [`crate::outcome::Outcome`]: its JSON, with the error
    /// envelope of its first failed target as the last key when a step failed (taken out of
    /// `self`).
    pub fn outcome(&mut self, ctx: &crate::envelope::Context) -> crate::outcome::Outcome {
        let mut text = serde_json::to_string(&*self).expect("an evaluation is JSON");
        if let Some(error) = self.failure.take() {
            text.pop();
            text.push_str(",\"envelope\":");
            text.push_str(
                &crate::outcome::envelope_of(error, ctx)
                    .to_json()
                    .to_string(),
            );
            text.push('}');
        }
        crate::outcome::Outcome::from_text(text).expect("a status is in it")
    }
}

/// Compact JSON `text` laid out as `serde_json::to_string_pretty` lays a value out, with the
/// keys of every object in the order written: a parsed value would list the targets by
/// name. `text` must be valid JSON without insignificant whitespace (what a server answers).
pub fn pretty_json(text: &str) -> String {
    let mut out = String::with_capacity(text.len() * 2);
    let mut depth = 0usize;
    let mut chars = text.chars().peekable();
    let indent = |out: &mut String, depth: usize| {
        out.push('\n');
        out.extend(std::iter::repeat_n("  ", depth));
    };
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                out.push(c);
                while let Some(c) = chars.next() {
                    out.push(c);
                    match c {
                        '\\' => out.extend(chars.next()),
                        '"' => break,
                        _ => {}
                    }
                }
            }
            '{' | '[' => {
                out.push(c);
                match chars.peek() {
                    Some('}' | ']') => out.extend(chars.next()),
                    _ => {
                        depth += 1;
                        indent(&mut out, depth);
                    }
                }
            }
            '}' | ']' => {
                depth = depth.saturating_sub(1);
                indent(&mut out, depth);
                out.push(c);
            }
            ',' => {
                out.push(c);
                indent(&mut out, depth);
            }
            ':' => out.push_str(": "),
            c if c.is_whitespace() => {}
            c => out.push(c),
        }
    }
    out
}

/// The entries of the JSON object `text`, each as it is written, in the order written: a
/// parsed value would list the targets by name, not in the order they were asked for.
fn entries(text: &str) -> Option<Vec<(String, Box<serde_json::value::RawValue>)>> {
    struct Entries(Vec<(String, Box<serde_json::value::RawValue>)>);
    impl<'de> serde::Deserialize<'de> for Entries {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct Visitor;
            impl<'de> serde::de::Visitor<'de> for Visitor {
                type Value = Entries;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("a JSON object")
                }
                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<Entries, A::Error> {
                    let mut entries = Vec::new();
                    while let Some(entry) = map.next_entry()? {
                        entries.push(entry);
                    }
                    Ok(Entries(entries))
                }
            }
            deserializer.deserialize_map(Visitor)
        }
    }
    serde_json::from_str::<Entries>(text).ok().map(|e| e.0)
}

/// The targets of an evaluation's JSON `text`, in the order it lists them.
pub fn target_names(text: &str) -> Vec<String> {
    entries(text)
        .unwrap_or_default()
        .into_iter()
        .find(|(key, _)| key == "targets")
        .and_then(|(_, targets)| entries(targets.get()))
        .unwrap_or_default()
        .into_iter()
        .map(|(name, _)| name)
        .collect()
}

/// `entries` as a JSON object again, without the key `without`.
fn object_without(entries: &[(String, Box<serde_json::value::RawValue>)], without: &str) -> String {
    let kept: Vec<String> = entries
        .iter()
        .filter(|(key, _)| key != without)
        .map(|(key, value)| format!("{}:{}", serde_json::Value::from(key.as_str()), value.get()))
        .collect();
    format!("{{{}}}", kept.join(","))
}

/// An evaluation's outcome as it is recorded: without the values it returned.
pub fn recorded_outcome(outcome: &crate::outcome::Outcome) -> crate::outcome::Outcome {
    match entries(outcome.text()) {
        Some(entries) if entries.iter().any(|(key, _)| key == "values") => {
            crate::outcome::Outcome::from_text(object_without(&entries, "values"))
                .unwrap_or_else(|_| outcome.clone())
        }
        _ => outcome.clone(),
    }
}

/// What `POST /evaluate` answers `200` with, from the outcome of an evaluation that ran: the
/// evaluation's JSON text (without the envelope), `values` and `targets` in the order the
/// targets were asked for. `None` for an outcome that is only an error (a refusal found when
/// it started, a cancel, a timeout).
pub fn answer_of(outcome: &crate::outcome::Outcome) -> Option<String> {
    let entries = entries(outcome.text())?;
    let has = |name: &str| entries.iter().any(|(key, _)| key == name);
    (has("targets") && has("values")).then(|| object_without(&entries, "envelope"))
}

/// What a request asks.
pub struct Request<'a> {
    /// The assets to return, named as `get` targets are.
    pub targets: &'a [String],
    /// The given values. They are dropped once written to the scratch: the run reads the
    /// files, so a server holds a request's values in memory no longer than that.
    pub given: Vec<Given>,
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
            None => recorded
                .result(id)
                .await
                .map(|(_, output, _)| output.format),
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
    // From before the inputs are looked up until the values are read, an eviction in this
    // process (a server's `POST /gc`, the size check after another run) leaves the recorded
    // results this evaluation reads where they are: the run takes its own hold only when it
    // starts, and a run in the scratch state names no result of the project.
    let hold = barca_store::gc::pin("evaluation");
    let (mut seeds, recorded_hashes) = boundary_seeds(cfg, &recorded, &checked.boundary).await?;
    hold.run_hashes(recorded_hashes.iter());
    hold.nodes(seeds.iter().map(|seed| seed.node_id.clone()));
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
        // Written (or refused): this copy of the value is not needed again.
        drop(given);
    }
    let mut options = run.options;
    // What a seeded node's missing file is reported as (a file removed while the run read it).
    let lost: Vec<(String, BarcaError)> = seeds
        .iter()
        .map(|seed| {
            let name = short_name(&seed.node_id);
            let said = barca_decide::freshness::pin_lost(&seed.node_id);
            let means = match seed.kind {
                Seeded::Given => format!(
                    "the value given for '{name}' is no longer in the evaluation's scratch \
                     directory: it was removed while the evaluation ran\nRun the evaluation \
                     again."
                ),
                Seeded::Recorded => format!(
                    "'{name}', an input read as the pipeline recorded it, lost its artifact \
                     while the evaluation ran\nBring it back and evaluate again: barca get \
                     {name}"
                ),
            };
            (said, usage(means))
        })
        .collect();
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
    .await
    .map_err(|e| match e {
        // Written for `barca pin`: it tells the user to unpin a node nobody pinned.
        BarcaError::Usage(said) => match lost.into_iter().find(|(pinned, _)| *pinned == said) {
            Some((_, means)) => means,
            None => BarcaError::Usage(said),
        },
        other => other,
    })?;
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
    drop(hold);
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
