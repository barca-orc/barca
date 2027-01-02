//! `barca sql` — query cached artifacts with DuckDB.
//!
//! Every node with a result on disk becomes a view: assets and sensors at their cached artifact
//! (or, when stale, their last successful one, with a note), tasks at their last result, and a
//! partitioned asset as one view over its current known keys with a `partition` column.
//! The view uses the declared name, or the function name when unset. Duplicate names use
//! full node IDs. The query runs
//! in `python -m barca._sql`, an in-memory DuckDB that opens artifact files only: user code is
//! never imported and nothing is recorded. An artifact in remote storage is fetched, when the
//! query names its view, into [`CACHE_DIR`] and queried from there.
//!
//! Two steps: [`Catalog`] resolves which result each view reads (on this machine from its
//! metadata DB, or on a server from its ledger: `GET /sql/views` serves [`catalog_from_dag`]),
//! and [`run`] queries it here. barca's own records are tables in the `barca` schema
//! ([`tables`]): `barca.runs`, `barca.materializations`, `barca.nodes` and the others.

use crate::BarcaError;
use crate::cache_state::CacheState;
use crate::config::ResolvedConfig;
use crate::status;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

pub mod tables;

/// Local copies of remote artifacts, laid out as `<scheme>/<bucket>/<path>`. Every environment
/// shares it: the object's full URI is the key.
pub(crate) const CACHE_DIR: &str = ".barca/sql-cache";

/// One file of a view: a stored result, and for a partitioned asset its key.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ViewFile {
    /// Where the result is stored (a store path with a remote store).
    pub path: String,
    /// The partition key (`week=w1`); `null` for an unpartitioned node.
    pub partition: Option<String>,
    /// SHA-256 of the result's bytes as recorded, when it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_hash: Option<String>,
}

/// A queryable view: a node and the results it reads.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct View {
    /// The view's name in SQL: the node's name, or its id when two nodes share the name.
    pub name: String,
    /// Node id.
    pub node: String,
    /// `asset`, `task` or `sensor`.
    pub kind: String,
    pub partitioned: bool,
    /// `parquet`, `csv`, `json` or `pickle`.
    pub format: String,
    pub files: Vec<ViewFile>,
    /// The code or inputs changed since the result was computed: the view shows the last one.
    pub stale: bool,
    /// Upstream bytes are needed to establish freshness.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cutoff_pending: bool,
    /// The run hash the node's code and inputs give now, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_hash: Option<String>,
    /// Of a partitioned asset: how many of `files` are a key's latest successful result
    /// because the key has none for the run hash its code and inputs give now (#1388). The
    /// other files are the results for those run hashes. `None` for any other view, and from
    /// a server that does not count them (its files are every key's latest success).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_keys: Option<u64>,
    /// Of a partitioned asset: how many current keys have no successful result, and so no
    /// file. `None` as for `fallback_keys`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub absent_keys: Option<u64>,
}

/// A node with no queryable result: no view.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Missing {
    pub name: String,
    pub node: String,
    pub kind: String,
    pub partitioned: bool,
    /// The command that produces it (`barca get revenue`).
    pub command: String,
    /// A partitioned node whose current keys are not known until a source materializes: why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys_unknown: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_hash: Option<String>,
}

/// Several nodes with one name: their views are named by id.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Duplicate {
    pub name: String,
    pub ids: Vec<String>,
}

/// Which result every view reads: `GET /sql/views`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Catalog {
    pub views: Vec<View>,
    pub missing: Vec<Missing>,
    pub duplicates: Vec<Duplicate>,
}

/// Where the catalog came from, for the notes and errors.
#[derive(Debug, Clone)]
pub enum Origin {
    /// This machine's metadata DB.
    Local,
    /// A server's ledger. `pending` holds this machine's results whose post to it is pending
    /// (with a configured server; empty for `--server`).
    Server {
        url: String,
        pending: Vec<status::PendingPost>,
    },
}

pub use crate::results::{SqlResult, SqlScript, SqlStatement};

#[derive(Deserialize)]
struct HelperError {
    kind: String,
    message: String,
    table: Option<String>,
}

/// Why a remote view could not be fetched: a missing fsspec driver (`driver`, the caller's
/// environment) or anything else (`fetch`: credentials, the network, a missing object).
#[derive(Deserialize, Clone)]
struct Unreachable {
    kind: String,
    reason: String,
}

#[derive(Deserialize, Default)]
struct Fetched {
    #[serde(default)]
    files: u64,
    #[serde(default)]
    bytes: u64,
}

#[derive(Deserialize)]
struct HelperOutput {
    #[serde(default)]
    columns: Vec<String>,
    #[serde(default)]
    rows: Vec<serde_json::Value>,
    #[serde(default)]
    total: u64,
    #[serde(default)]
    truncated: bool,
    #[serde(default)]
    unavailable: BTreeMap<String, String>,
    #[serde(default)]
    unreachable: BTreeMap<String, Unreachable>,
    #[serde(default)]
    fetched: Fetched,
    error: Option<HelperError>,
    /// A script's statements that ran, the failing one last.
    #[serde(default)]
    statements: Vec<HelperStatement>,
    #[serde(default)]
    statements_total: usize,
}

/// One statement of a script: its text, and its answer or its error.
#[derive(Deserialize)]
struct HelperStatement {
    statement: String,
    #[serde(default)]
    columns: Vec<String>,
    #[serde(default)]
    rows: Vec<serde_json::Value>,
    #[serde(default)]
    total: u64,
    #[serde(default)]
    truncated: bool,
    error: Option<HelperError>,
}

/// An artifact's format from its file name ([`crate::artifact_format::format_of`]).
fn format_of(path: &str) -> String {
    crate::artifact_format::format_of(path).to_string()
}

/// Whether `query` names the view `name`: the name as a whole word, in any case (the same rule
/// `barca._sql` uses to decide which remote views to fetch).
pub fn names(query: &str, name: &str) -> bool {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let (query, name) = (query.to_lowercase(), name.to_lowercase());
    query.match_indices(&name).any(|(at, _)| {
        let before = query[..at].chars().next_back();
        let after = query[at + name.len()..].chars().next();
        !before.is_some_and(word) && !after.is_some_and(word)
    })
}

/// Whether `query` can read which views exist without naming them: `show tables`, a bare
/// `describe`, DuckDB's catalog (`information_schema`, `duckdb_views()`, `pg_catalog`), a
/// table named at run time (`query(...)`, `query_table(...)`), an export of the database.
/// Such a query is given every view; any other only the views it names ([`names`]).
///
/// The rule errs towards every view: a word of this list anywhere in the query, a string or
/// a column name included, is enough.
pub fn lists_views(query: &str) -> bool {
    let lower = query.to_lowercase();
    const PARTS: &[&str] = &["information_schema", "duckdb_", "pg_", "sqlite_"];
    PARTS.iter().any(|part| lower.contains(part))
        || names(&lower, "show")
        || reads_unnamed(&lower)
        // A bare `describe` is `show tables`.
        || lower
            .split(';')
            .any(|statement| matches!(statement.trim(), "describe" | "desc"))
}

/// Whether `query` can read the rows of a view it does not name: a table named at run time
/// (`query(...)`, `query_table(...)`), `pragma`, `call`, an export or a copy of the database,
/// `attach`. Such a query is given every view whole. A query that [`lists_views`] and cannot
/// do this reads only that the other views exist and what their columns are, so a partitioned
/// view it does not name is given with one of its files ([`listed`]).
pub fn reads_unnamed(query: &str) -> bool {
    let lower = query.to_lowercase();
    const WORDS: &[&str] = &[
        "pragma",
        "call",
        "export",
        "attach",
        "database",
        "databases",
        "query",
        "query_table",
    ];
    WORDS.iter().any(|word| names(&lower, word))
}

/// `view` as a query that lists the views and does not name this one is given it: over its
/// first file. The view exists and has that file's columns; the other keys' files, one each,
/// are not opened (200 partitioned views at 1,400 keys were 280,000 files, #1220).
fn listed(view: &View) -> View {
    View {
        files: view.files.iter().take(1).cloned().collect(),
        ..view.clone()
    }
}

/// A node's view name before duplicates are told apart: its declared name, or its function.
fn declared_name(node: &barca_model::ir::DagNode) -> &str {
    node.display_name()
}

/// The catalog of the views `query` names and nothing else, or `None` when the query needs
/// every node: it can list the views ([`lists_views`]) or reads `barca.nodes` or
/// `barca.schedules`, which are the status of all of them. `None` too when the status of the
/// named nodes cannot be had on its own; the whole graph's status then says why.
///
/// A node's cache verdict and its partition membership depend on its upstream cone alone, so
/// the status of the named nodes' cones (`barca status NODE`) decides them as the status of
/// the whole graph does. A project of 840 nodes spent 3 s deciding all of them to answer a
/// query over one (#1220).
async fn named_catalog(
    cfg: &ResolvedConfig,
    query: &str,
    dag: &crate::dag::Dag,
    python: &Path,
) -> Option<Catalog> {
    if lists_views(query) || tables::named(query, tables::NODES) {
        return None;
    }
    if tables::named(query, tables::SCHEDULES) {
        return None;
    }
    let mut by_name: HashMap<&str, Vec<&str>> = HashMap::new();
    for id in dag.topo_order() {
        if let Some(node) = dag.get_node(id) {
            by_name.entry(declared_name(node)).or_default().push(id);
        }
    }
    let named: Vec<String> = by_name
        .iter()
        .flat_map(|(name, ids)| {
            ids.iter()
                .filter(move |id| names(query, if ids.len() > 1 { id } else { name }))
        })
        .map(|id| id.to_string())
        .collect();
    let mut catalog = Catalog::default();
    if !named.is_empty() {
        // A node id that also ends another's (`a.py:x`, `sub/a.py:x`) is an ambiguous target:
        // any failure here leaves the answer to the status of the whole graph.
        let mut hashes = crate::cache::KeyHashes {
            of: Some(named.iter().cloned().collect()),
            ..Default::default()
        };
        let (st, membership) =
            crate::loaded::status_of(cfg, &named, dag, python, false, &mut hashes)
                .await
                .ok()?;
        let wanted: std::collections::HashSet<&str> = named.iter().map(String::as_str).collect();
        let nodes = st
            .nodes
            .iter()
            .filter(|n| wanted.contains(n.id.as_str()))
            .collect();
        let shared = |name: &str| by_name.get(name).is_some_and(|ids| ids.len() > 1);
        resolve_nodes(
            cfg,
            nodes,
            &membership,
            &hashes.hashes,
            shared,
            &mut catalog,
        )
        .await
        .ok()?;
    } else if Path::new(&cfg.db_path).exists() {
        // What a status does before it reads. A file that is no database is refused, which
        // is the whole graph's status to say; a database an earlier release wrote is
        // completed (a complete one is left untouched), so barca's tables read as they did.
        if crate::db::unusable_file(&cfg.db_path).is_some() {
            return None;
        }
        crate::db::init_db(&cfg.db_path).await.ok()?;
    }
    catalog.duplicates = duplicates(&by_name);
    Some(catalog)
}

/// Run `query` on this machine over the views of every node in the project (or in
/// `file_args`) and barca's tables, from this machine's metadata DB.
pub async fn sql(
    cfg: &ResolvedConfig,
    query: &str,
    file_args: &[String],
    python: &std::path::Path,
    limit: Option<usize>,
) -> Result<SqlResult, BarcaError> {
    one(local(cfg, Text::Query(query), file_args, python, limit).await?)
}

/// Run the statements of `script` (`barca sql -f`) on this machine, in order and in one
/// DuckDB, as [`sql`] runs one query. The first statement that fails ends it: `Ok` holds the
/// statements that ran and that error.
pub async fn sql_script(
    cfg: &ResolvedConfig,
    script: &str,
    file_args: &[String],
    python: &std::path::Path,
    limit: Option<usize>,
) -> Result<SqlScript, BarcaError> {
    local(cfg, Text::Script(script), file_args, python, limit).await
}

async fn local(
    cfg: &ResolvedConfig,
    text: Text<'_>,
    file_args: &[String],
    python: &std::path::Path,
    limit: Option<usize>,
) -> Result<SqlScript, BarcaError> {
    let query = text.text();
    // What the query reads of the metadata DB is read in place, without its lock. Stamping
    // the results it read (`answer`, below) is the one write, on the database itself.
    let read = crate::db::read_metadata(cfg, false).await?;
    let read_cfg = read.cfg();
    let t0 = std::time::Instant::now();
    let dag = crate::loaded::graph(file_args, python).await?;
    crate::text::trace_since("sql: load", t0);
    let t0 = std::time::Instant::now();
    // The views the query names, when those are all it can read.
    if let Some(catalog) = named_catalog(read_cfg, query, &dag, python).await {
        let tables = tables::local(read_cfg, query, &[], &dag).await?;
        crate::text::trace_since("sql: the views the query names", t0);
        drop(read);
        // An error names the nodes there are: which of them have a view takes every node's
        // status, which a query that fails does not pay for.
        let order = dag.topo_order();
        let nodes = || order.iter().filter_map(|id| Some((id, dag.get_node(id)?)));
        let mut count: HashMap<&str, usize> = HashMap::new();
        for (_, node) in nodes() {
            *count.entry(declared_name(node)).or_default() += 1;
        }
        // As a view is named: by id when several nodes have the name.
        let named = nodes().map(|(id, node)| match count[declared_name(node)] {
            1 => declared_name(node).to_string(),
            _ => id.to_string(),
        });
        let others = Others::Nodes(named.collect());
        return answer(
            cfg,
            text,
            limit,
            catalog,
            tables,
            Vec::new(),
            python,
            &Origin::Local,
            others,
        )
        .await;
    }

    // Every view: the query can list them, or reads every node's status.
    // A view the query does not name is listed with one file, whichever: only the views it
    // names, or every view when it can read one it does not name, are read at run hashes.
    let named = |id: &&str| {
        let node = dag.get_node(id);
        names(query, id) || node.is_some_and(|node| names(query, declared_name(node)))
    };
    let mut hashes = crate::cache::KeyHashes {
        of: (!reads_unnamed(query)).then(|| {
            let ids = dag.topo_order().into_iter().filter(named);
            ids.map(str::to_string).collect()
        }),
        ..Default::default()
    };
    let (st, membership) =
        crate::loaded::status_of(read_cfg, &[], &dag, python, true, &mut hashes).await?;
    let catalog = resolve(read_cfg, &st, &membership, &hashes.hashes, |_| true).await?;
    let tables = tables::local(read_cfg, query, &st.nodes, &dag).await?;
    drop(read);
    crate::text::trace_since("sql: every view", t0);
    answer(
        cfg,
        text,
        limit,
        catalog,
        tables,
        Vec::new(),
        python,
        &Origin::Local,
        Others::Views,
    )
    .await
}

/// The views of a loaded DAG (`barca serve`'s), for the nodes `keep` accepts (by node id).
pub async fn catalog_from_dag(
    cfg: &ResolvedConfig,
    dag: &crate::dag::Dag,
    python: &std::path::Path,
    keep: impl Fn(&str) -> bool,
) -> Result<Catalog, BarcaError> {
    let mut hashes = crate::cache::KeyHashes::default();
    let (st, membership) =
        status::status_from_dag_with_key_hashes(cfg, &[], dag, python, &mut hashes).await?;
    resolve(cfg, &st, &membership, &hashes.hashes, keep).await
}

/// Several nodes with one name, by name.
fn duplicates(by_name: &HashMap<&str, Vec<&str>>) -> Vec<Duplicate> {
    let mut dup: Vec<(&str, &Vec<&str>)> = by_name
        .iter()
        .filter(|(_, ids)| ids.len() > 1)
        .map(|(name, ids)| (*name, ids))
        .collect();
    dup.sort();
    dup.into_iter()
        .map(|(name, ids)| Duplicate {
            name: name.to_string(),
            ids: ids.iter().map(|id| id.to_string()).collect(),
        })
        .collect()
}

/// Which result each node's view reads.
async fn resolve(
    cfg: &ResolvedConfig,
    st: &status::StatusResult,
    membership: &crate::cache::ExpandedMembership,
    hashes: &HashMap<String, String>,
    keep: impl Fn(&str) -> bool,
) -> Result<Catalog, BarcaError> {
    let nodes: Vec<&status::NodeStatus> = st.nodes.iter().filter(|n| keep(&n.id)).collect();
    let mut by_name: HashMap<&str, Vec<&str>> = HashMap::new();
    for n in &nodes {
        by_name
            .entry(n.name.as_str())
            .or_default()
            .push(n.id.as_str());
    }
    let mut catalog = Catalog::default();
    let shared = |name: &str| by_name[name].len() > 1;
    resolve_nodes(cfg, nodes, membership, hashes, shared, &mut catalog).await?;
    catalog.duplicates = duplicates(&by_name);
    Ok(catalog)
}

/// The view or the missing entry of each of `nodes`, added to `catalog`. `shared` says
/// whether several nodes have a name: their views are named by id.
///
/// A partitioned asset's current key is read at the result for the run hash the prediction
/// gives it (`hashes`, by `<node>[key]`), which is the one `barca get` reuses: after a switch
/// back to code whose results are cached, the view shows those, not the newest (#1388). A key
/// with no such result is read at its latest successful one, and the view counts those.
async fn resolve_nodes(
    cfg: &ResolvedConfig,
    nodes: Vec<&status::NodeStatus>,
    membership: &crate::cache::ExpandedMembership,
    hashes: &HashMap<String, String>,
    shared: impl Fn(&str) -> bool,
    catalog: &mut Catalog,
) -> Result<(), BarcaError> {
    for n in nodes {
        let view_name = if shared(n.name.as_str()) {
            n.id.clone()
        } else {
            n.name.clone()
        };
        let get = if n.kind == "task" { "run" } else { "get" };
        let missing = |keys_unknown: Option<String>| Missing {
            name: view_name.clone(),
            node: n.id.clone(),
            kind: n.kind.clone(),
            partitioned: n.partitioned,
            command: format!("barca {get} {}", n.name),
            keys_unknown,
            run_hash: n.cache.run_hash.clone(),
        };
        let view = |format: String, files: Vec<ViewFile>, stale: bool| View {
            name: view_name.clone(),
            node: n.id.clone(),
            kind: n.kind.clone(),
            partitioned: n.partitioned,
            format,
            files,
            stale,
            cutoff_pending: n.cache.reason == "cutoff_pending",
            run_hash: n.cache.run_hash.clone(),
            fallback_keys: None,
            absent_keys: None,
        };
        if n.partitioned {
            let Some(current) = membership.get(&n.id) else {
                catalog.missing.push(missing(Some(n.cache.detail.clone())));
                continue;
            };
            // A task always runs: its view is its last successful results, as an
            // unpartitioned task's is.
            let by_hash = n.kind == "asset";
            let none = HashMap::new();
            let expected = if by_hash { hashes } else { &none };
            let mut files = if Path::new(&cfg.db_path).exists() {
                crate::db::partition_artifacts_for_config(cfg, &n.id, expected).await?
            } else {
                Vec::new()
            };
            files.retain(|a| current.contains(&a.node_id));
            if files.is_empty() {
                catalog.missing.push(missing(None));
                continue;
            }
            let fallback = files.iter().filter(|a| !a.matched).count() as u64;
            let absent = (current.len() - files.len()) as u64;
            let format = files[0].format.clone();
            let files = files
                .into_iter()
                .map(|a| ViewFile {
                    partition: a
                        .node_id
                        .strip_prefix(&n.id)
                        .and_then(|suffix| suffix.strip_prefix('['))
                        .and_then(|suffix| suffix.strip_suffix(']'))
                        .map(str::to_string),
                    path: a.path,
                    content_hash: a.content_hash,
                })
                .collect();
            let mut view = view(format, files, n.cache.state != CacheState::Cached);
            if by_hash {
                view.fallback_keys = Some(fallback);
                view.absent_keys = Some(absent);
            }
            catalog.views.push(view);
            continue;
        }
        let last = n.last_materialization.as_ref();
        let (path, format, stale) = match (&n.cache.artifact, last) {
            (Some(path), _) if n.cache.state == CacheState::Cached => {
                let format = last
                    .filter(|m| m.artifact.as_deref() == Some(path.as_str()))
                    .and_then(|m| m.format.clone())
                    .unwrap_or_else(|| format_of(path));
                (path.clone(), format, false)
            }
            (_, Some(m))
                if m.status == "success"
                    && m.artifact
                        .as_deref()
                        .is_some_and(|path| cfg.allows_artifact(path)) =>
            {
                let path = m.artifact.clone().unwrap_or_default();
                let format = m.format.clone().unwrap_or_else(|| format_of(&path));
                (path, format, n.cache.state == CacheState::Stale)
            }
            _ => {
                catalog.missing.push(missing(None));
                continue;
            }
        };
        let content_hash = last
            .filter(|m| m.artifact.as_deref() == Some(path.as_str()))
            .and_then(|m| m.content_hash.clone());
        catalog.views.push(view(
            format,
            vec![ViewFile {
                path,
                partition: None,
                content_hash,
            }],
            stale,
        ));
    }

    Ok(())
}

/// What the helper runs: one query, or the statements of a file (`barca sql -f`).
#[derive(Clone, Copy)]
enum Text<'a> {
    Query(&'a str),
    Script(&'a str),
}

impl<'a> Text<'a> {
    /// The SQL as typed: what [`names`] and [`lists_views`] read, every statement of a script.
    fn text(self) -> &'a str {
        match self {
            Text::Query(text) | Text::Script(text) => text,
        }
    }
}

/// The answer of the one query a [`Text::Query`] is.
fn one(mut script: SqlScript) -> Result<SqlResult, BarcaError> {
    if let Some((_, error)) = script.failed {
        return Err(error);
    }
    let mut result = script.done.pop().map(|s| s.result).unwrap_or(SqlResult {
        columns: Vec::new(),
        rows: Vec::new(),
        total: 0,
        truncated: false,
        notes: Vec::new(),
        view_notes: Vec::new(),
        resolution_notes: Vec::new(),
    });
    result.notes = script.notes;
    result.view_notes = script.view_notes;
    result.resolution_notes = script.resolution_notes;
    Ok(result)
}

/// What an error can list beside the views of the catalog it was given.
enum Others {
    /// Nothing: the catalog holds every view.
    Views,
    /// The catalog holds the views the query names, and these are the names of every node
    /// (a node with no result, or a pickled one, has no view).
    Nodes(Vec<String>),
}

/// Run `query` here over `catalog`'s views (every view there is) and barca's `tables`.
/// `notes` are printed before the query's own.
///
/// The helper is given the views the query names, not every view (unless the query can list
/// them, [`lists_views`]): creating a view opens its files, and a project of 200 partitioned
/// assets at 1,400 keys each spent 10 to 100 s opening 280,000 files to answer a query over
/// one (#1220). A query that fails is not run again: its error lists the views of the catalog
/// in a format DuckDB reads, without opening them.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    cfg: &ResolvedConfig,
    query: &str,
    limit: Option<usize>,
    catalog: Catalog,
    tables: Vec<tables::Table>,
    notes: Vec<String>,
    python: &std::path::Path,
    origin: &Origin,
) -> Result<SqlResult, BarcaError> {
    let text = Text::Query(query);
    let done = answer(
        cfg,
        text,
        limit,
        catalog,
        tables,
        notes,
        python,
        origin,
        Others::Views,
    )
    .await?;
    one(done)
}

/// [`run`] for the statements of a file (`barca sql -f`), as [`sql_script`] runs them.
#[allow(clippy::too_many_arguments)]
pub async fn run_script(
    cfg: &ResolvedConfig,
    script: &str,
    limit: Option<usize>,
    catalog: Catalog,
    tables: Vec<tables::Table>,
    notes: Vec<String>,
    python: &std::path::Path,
    origin: &Origin,
) -> Result<SqlScript, BarcaError> {
    let text = Text::Script(script);
    answer(
        cfg,
        text,
        limit,
        catalog,
        tables,
        notes,
        python,
        origin,
        Others::Views,
    )
    .await
}

/// Formats DuckDB reads as a table (`barca._sql`'s `_QUERYABLE`).
const QUERYABLE: &[&str] = &["parquet", "json", "csv"];

#[allow(clippy::too_many_arguments)]
async fn answer(
    cfg: &ResolvedConfig,
    text: Text<'_>,
    limit: Option<usize>,
    catalog: Catalog,
    tables: Vec<tables::Table>,
    mut notes: Vec<String>,
    python: &std::path::Path,
    origin: &Origin,
    others: Others,
) -> Result<SqlScript, BarcaError> {
    let query = text.text();
    let Catalog {
        views,
        missing,
        duplicates,
    } = catalog;
    let pending = |node: &str, partitioned: bool, run_hash: Option<&str>| match origin {
        Origin::Server { pending, .. } => {
            status::pending_for(node, partitioned, run_hash, pending).is_some()
        }
        Origin::Local => false,
    };
    for d in &duplicates {
        let ids: Vec<String> = d.ids.iter().map(|id| format!("\"{id}\"")).collect();
        notes.push(format!(
            "several nodes are named '{}': their views are named by id: {}",
            d.name,
            ids.join(", ")
        ));
    }
    let mut view_notes = Vec::new();
    for v in &views {
        if !names(query, &v.name) {
            continue;
        }
        let name = &v.name;
        // A partitioned asset says which of its keys are not the current code's results;
        // any other view, and one from a server that does not count them, that it is stale.
        let counted = match (v.fallback_keys, v.absent_keys) {
            (Some(fallback), absent) => {
                let absent = absent.unwrap_or(0);
                if fallback > 0 && !v.cutoff_pending {
                    let shown = v.files.len();
                    let has = if fallback == 1 { "has" } else { "have" };
                    notes.push(format!(
                        "'{name}': {fallback} of the {shown} key{} in the view {has} no result \
                         for the current code and inputs (stale): the view shows the latest \
                         successful result of each. Run `barca get {name}` to refresh them.",
                        if shown == 1 { "" } else { "s" }
                    ));
                }
                if absent > 0 {
                    let current = v.files.len() as u64 + absent;
                    let (has, is) = if absent == 1 {
                        ("has", "is")
                    } else {
                        ("have", "are")
                    };
                    notes.push(format!(
                        "'{name}': {absent} of its {current} current key{} {has} no result and \
                         {is} not in the view. Run `barca get {name}` to compute them.",
                        if current == 1 { "" } else { "s" }
                    ));
                }
                if fallback > 0 || absent > 0 {
                    view_notes.push(crate::results::SqlViewNote {
                        view: name.clone(),
                        fallback_keys: fallback,
                        absent_keys: absent,
                        current_keys: v.files.len() as u64 + absent,
                    });
                }
                fallback > 0 || absent > 0
            }
            (None, _) => false,
        };
        if v.cutoff_pending {
            notes.push(format!(
                "'{name}' awaits upstream content: the view shows the latest successful results. Run `barca get {name}` to check them."
            ));
        } else if v.stale && !counted {
            notes.push(format!(
                "'{name}' is stale (its code or inputs changed since it ran): the view shows its \
                 last result. Run `barca get {name}` to refresh it."
            ));
        }
        if v.kind == "asset" && pending(&v.node, v.partitioned, v.run_hash.as_deref()) {
            notes.push(format!(
                "'{name}' has a result computed here that the server has not recorded yet \
                 (unsynced): the view shows the server's. `barca sql --local` queries this \
                 machine's; the next get or run against the server posts it."
            ));
        }
    }

    // The views the helper opens: the ones the query names; every view when the query can
    // list them, whole when it can also read one it does not name.
    let given: Vec<View> = if !lists_views(query) {
        let named = views.iter().filter(|v| names(query, &v.name));
        named.cloned().collect()
    } else if reads_unnamed(query) {
        views.clone()
    } else {
        let given = |v: &View| match names(query, &v.name) {
            true => v.clone(),
            false => listed(v),
        };
        views.iter().map(given).collect()
    };
    let mut request = serde_json::json!({
        "query": query,
        "limit": limit,
        "cache_dir": CACHE_DIR,
        "views": given,
        "open_unnamed": lists_views(query),
        "tables": tables,
    });
    if let Text::Script(script) = text {
        request["script"] = script.into();
    }
    let t0 = std::time::Instant::now();
    let out = run_helper(python, cfg, &request).await?;
    crate::text::trace_since("sql: helper (python, duckdb, views, query)", t0);
    if out.fetched.files > 0 {
        let n = out.fetched.files;
        notes.push(format!(
            "fetched {n} remote artifact{} ({}) into {CACHE_DIR}/",
            if n == 1 { "" } else { "s" },
            crate::text::human(out.fetched.bytes)
        ));
    }
    let mut resolution_notes = Vec::new();
    for t in &tables {
        if let Some(note) = &t.note
            && names(query, t.name)
        {
            notes.push(note.clone());
        }
        notes.extend(t.runs.iter().filter_map(tables::resolution_note));
        resolution_notes.extend(t.runs.iter().cloned());
    }

    // The views an error lists: the catalog's in a format DuckDB reads, which no file is
    // opened to know. A view whose file turns out not to be a table is listed until a query
    // names it (`unavailable` holds the ones this query opened).
    let readable = |v: &&View| {
        QUERYABLE.contains(&v.format.as_str()) && !out.unavailable.contains_key(&v.name)
    };
    let available = || {
        let mut listed: Vec<&str> = match &others {
            Others::Views => views
                .iter()
                .filter(readable)
                .map(|v| v.name.as_str())
                .collect(),
            Others::Nodes(nodes) => nodes.iter().map(String::as_str).collect(),
        };
        listed.sort();
        let tables: Vec<String> = tables
            .iter()
            .map(|t| format!("{}.{}", t.schema, t.name))
            .collect();
        let tables = if tables.is_empty() {
            String::new()
        } else {
            format!("\nbarca's tables: {}", tables.join(", "))
        };
        match (&others, listed.is_empty()) {
            (Others::Nodes(_), true) => format!("The project has no node.{tables}"),
            (Others::Nodes(_), false) => format!(
                "Nodes: {}\nA node is a view once it has a parquet, CSV or json result; \
                 `barca sql \"show tables\"` lists the views.{tables}",
                listed.join(", ")
            ),
            (Others::Views, true) => {
                let none = match origin {
                    Origin::Local => {
                        "No views are available: nothing has a cached result yet. Run `barca get` first."
                            .to_string()
                    }
                    Origin::Server { url, .. } => format!(
                        "No views are available: the server at {url} has no result yet. Run \
                         `barca get` first."
                    ),
                };
                format!("{none}{tables}")
            }
            (Others::Views, false) => format!("Views: {}{tables}", listed.join(", ")),
        }
    };
    let explain = |err: HelperError| match err.kind.as_str() {
        "missing_table" => {
            let table = err.table.unwrap_or_default();
            if let Some(m) = missing.iter().find(|m| m.name.eq_ignore_ascii_case(&table)) {
                let (name, cmd) = (&m.name, &m.command);
                if let Some(why) = &m.keys_unknown {
                    return BarcaError::Usage(format!(
                        "'{name}' has no current partition view: {why}\n\
                         Partition keys require source materialization. Run `{cmd}` first, then re-run this query."
                    ));
                }
                match origin {
                    Origin::Local => BarcaError::Usage(format!(
                        "'{name}' has no result yet, so there is no view for it\n\
                         Run `{cmd}` first, then re-run this query."
                    )),
                    Origin::Server { url, .. }
                        if pending(&m.node, m.partitioned, m.run_hash.as_deref()) =>
                    {
                        BarcaError::Usage(format!(
                            "'{name}' has no result on the server at {url}: this machine \
                             computed one the server has not recorded yet (unsynced)\n\
                             Query this machine's result with `barca sql --local`, or run \
                             `{cmd}` to post it, then re-run this query."
                        ))
                    }
                    Origin::Server { url, .. } => BarcaError::Usage(format!(
                        "'{name}' has no result on the server at {url} yet, so there is no view \
                         for it\n\
                         Run `{cmd}` first, then re-run this query."
                    )),
                }
            } else if let Some((name, why)) = out
                .unreachable
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(&table))
            {
                let msg = format!(
                    "'{name}' is in remote storage and could not be fetched: {}",
                    why.reason
                );
                if why.kind == "driver" {
                    BarcaError::Usage(msg)
                } else {
                    BarcaError::Other(format!(
                        "{msg}\nCheck the credentials and network this machine uses for the \
                         remote store (`barca docs remote`), then re-run this query."
                    ))
                }
            } else if let Some((name, why)) = out
                .unavailable
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(&table))
            {
                BarcaError::Usage(format!(
                    "'{name}' cannot be queried: {why}\n\
                     Return a DataFrame, Arrow table, DuckDB relation or list of dicts to store \
                     it as parquet, CSV or json."
                ))
            } else if let Some(v) = views
                .iter()
                .find(|v| v.name.eq_ignore_ascii_case(&table) && !names(query, &v.name))
            {
                // Only a name built when the query runs gets here, and [`reads_unnamed`]
                // gives such a query every view, so this is a gap in that rule.
                BarcaError::Usage(format!(
                    "'{}' was not opened for this query: its name is not in the query's text\n\
                     Name the view in the query as it is spelled.",
                    v.name
                ))
            } else {
                let candidates: Vec<&str> = match &others {
                    Others::Views => views
                        .iter()
                        .filter(readable)
                        .map(|v| v.name.as_str())
                        .collect(),
                    Others::Nodes(nodes) => nodes.iter().map(String::as_str).collect(),
                };
                let meant = crate::suggest::suggestion(&table, candidates)
                    .map(|m| format!("{m}\n"))
                    .unwrap_or_default();
                BarcaError::Usage(format!("no view named '{table}'\n{meant}{}", available()))
            }
        }
        "no_duckdb" => BarcaError::Usage(format!(
            "{}\nInstall it: `uv add 'barca[sql]'`.",
            err.message
        )),
        _ => {
            // A placeholder with its own words: those are the error, without DuckDB's
            // prefix and the list of views.
            let unloaded = |t: &tables::Table| {
                let why = t.unloaded.as_deref()?;
                err.message.contains(why).then(|| why.to_string())
            };
            match tables.iter().find_map(unloaded) {
                Some(why) => BarcaError::Usage(why),
                None => BarcaError::Usage(format!(
                    "{}\n{}",
                    err.message.lines().next().unwrap_or("SQL error"),
                    available()
                )),
            }
        }
    };

    let mut done = Vec::new();
    let mut failed = None;
    let statements = match text {
        Text::Query(_) => 1,
        Text::Script(_) => out.statements_total,
    };
    match text {
        Text::Query(_) => match out.error {
            Some(err) => failed = Some((Some(query.to_string()), explain(err))),
            None => done.push(SqlStatement {
                statement: query.to_string(),
                result: SqlResult {
                    columns: out.columns,
                    rows: out.rows,
                    total: out.total,
                    truncated: out.truncated,
                    notes: Vec::new(),
                    view_notes: Vec::new(),
                    resolution_notes: Vec::new(),
                },
            }),
        },
        Text::Script(_) => {
            // `no_duckdb`, or text DuckDB cannot split into statements: nothing ran.
            if let Some(err) = out.error {
                failed = Some((None, explain(err)));
            }
            for s in out.statements {
                match s.error {
                    Some(err) => failed = Some((Some(s.statement), explain(err))),
                    None => done.push(SqlStatement {
                        statement: s.statement,
                        result: SqlResult {
                            columns: s.columns,
                            rows: s.rows,
                            total: s.total,
                            truncated: s.truncated,
                            notes: Vec::new(),
                            view_notes: Vec::new(),
                            resolution_notes: Vec::new(),
                        },
                    }),
                }
            }
        }
    }
    if !done.is_empty() {
        // The results the query read: `last_read_at` moves, so the cache size limit evicts them
        // after results nobody reads (RFC-0012). A script that failed part-way read them too.
        let read: Vec<String> = views
            .iter()
            .filter(|v| names(query, &v.name))
            .flat_map(|v| v.files.iter().map(|f| f.path.clone()))
            .collect();
        crate::db::touch_read(&cfg.db_path, &read).await;
    }
    Ok(SqlScript {
        done,
        failed,
        statements,
        notes,
        view_notes,
        resolution_notes,
    })
}

async fn run_helper(
    python: &Path,
    cfg: &ResolvedConfig,
    request: &serde_json::Value,
) -> Result<HelperOutput, BarcaError> {
    use crate::helper_proc::JsonFailed;
    let cmd = crate::helper_proc::python_module(
        python,
        "barca._sql",
        cfg.storage_options_json.as_deref(),
    );
    crate::helper_proc::run_json(cmd, request, None)
        .await
        .map_err(|failed| {
            BarcaError::Other(match failed {
                JsonFailed::Spawn(e) => format!("cannot run {}: {e}", python.display()),
                JsonFailed::Io(e) => format!("sql helper: {e}"),
                JsonFailed::TimedOut(limit) => {
                    format!("sql helper: no answer within {}s", limit.as_secs())
                }
                JsonFailed::Exited(stderr) => format!(
                    "the sql helper failed: {}",
                    crate::helper_proc::last_line(&stderr)
                ),
                JsonFailed::Invalid(e) => format!("the sql helper returned invalid JSON: {e}"),
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_come_from_the_extension() {
        assert_eq!(format_of(".barca/artifacts/a/h.parquet"), "parquet");
        assert_eq!(format_of("x.json"), "json");
        assert_eq!(format_of("x.pkl"), "pickle");
        assert_eq!(format_of("x.csv"), "csv");
        assert_eq!(format_of("x"), "unknown");
    }

    /// `format_of` reads every extension in the table of specs/interfaces/artifact-formats.md
    /// ("Artifact file extensions") as that format, which is the map the Python worker uses
    /// (`barca._artifacts.FORMAT_OF_EXTENSION`, checked by test_artifact_extensions.py).
    #[test]
    fn format_of_agrees_with_the_spec_table() {
        let spec = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../specs/interfaces/artifact-formats.md");
        let text = std::fs::read_to_string(spec).unwrap();
        let section = text
            .split("## Artifact file extensions")
            .nth(1)
            .expect("the spec has an extension table");
        let rows: Vec<(String, String)> = section
            .lines()
            .take_while(|l| !l.starts_with("## "))
            .filter(|l| l.starts_with("| `."))
            .map(|l| {
                let cells: Vec<&str> = l.split('|').map(|c| c.trim()).collect();
                (cells[1].trim_matches('`').to_string(), cells[2].to_string())
            })
            .collect();
        assert!(rows.len() >= 5, "extension table not found: {rows:?}");
        for (ext, format) in rows {
            assert_eq!(format_of(&format!("a/b{ext}")), format, "{ext}");
        }
    }
}

#[cfg(test)]
mod names_tests {
    #[test]
    fn a_view_is_named_as_a_whole_word() {
        assert!(super::names("select * from total", "total"));
        assert!(super::names("SELECT * FROM Total t", "total"));
        assert!(!super::names("select * from totals", "total"));
        assert!(!super::names("select subtotal from x", "total"));
        assert!(super::names("select * from \"p.py:total\"", "p.py:total"));
    }
}

#[cfg(test)]
mod lists_views_tests {
    use super::{View, ViewFile, listed, lists_views, reads_unnamed};

    #[test]
    fn a_listing_reads_no_row_of_a_view_it_does_not_name() {
        for query in [
            "show tables",
            "SHOW ALL TABLES",
            "select * from (show tables)",
            "describe",
            "select 1; DESCRIBE ;",
            "select table_name from information_schema.tables",
            "select * from INFORMATION_SCHEMA.columns where table_name = 'revenue'",
            "select view_name from duckdb_views()",
            "select * from pg_catalog.pg_tables",
            "select * from sqlite_master",
            "/* show */ select * from revenue",
        ] {
            assert!(lists_views(query) && !reads_unnamed(query), "{query}");
        }
    }

    #[test]
    fn a_query_that_can_read_a_view_it_does_not_name_is_given_every_view_whole() {
        for query in [
            "pragma show_tables",
            "call pragma_show_tables()",
            "select * from query('select * from ' || 'rev' || 'enue')",
            "select * from QUERY_TABLE('rev' || 'enue')",
            "export database 'dump'",
            "attach 'x.db' as x; copy from database memory to x",
            "show tables; select * from query_table(getvariable('t'))",
        ] {
            assert!(lists_views(query) && reads_unnamed(query), "{query}");
        }
        for query in [
            "select * from revenue",
            "select queries, calls from revenue",
        ] {
            assert!(!reads_unnamed(query), "{query}");
        }
    }

    #[test]
    fn a_listed_view_keeps_its_first_file() {
        let file = |key: &str| ViewFile {
            path: format!("a/{key}.json"),
            partition: Some(format!("k={key}")),
            content_hash: None,
        };
        let view = View {
            name: "weekly".into(),
            node: "p.py:weekly".into(),
            kind: "asset".into(),
            partitioned: true,
            format: "json".into(),
            files: vec![file("a"), file("b"), file("c")],
            stale: true,
            cutoff_pending: false,
            run_hash: None,
            fallback_keys: Some(2),
            absent_keys: Some(0),
        };
        let one = listed(&view);
        assert_eq!(one.files, [file("a")]);
        assert_eq!(
            (one.name, one.format, one.stale),
            (view.name, view.format, true)
        );
    }

    #[test]
    fn a_query_that_names_its_views_is_given_those() {
        for query in [
            "select * from revenue",
            "SELECT o.region FROM orders o JOIN revenue r USING (region) ORDER BY 1 DESC",
            "describe revenue",
            "summarize revenue",
            "select count(*) from barca.runs",
            "select name, state from barca.nodes",
            "copy (select * from revenue) to 'out.csv'",
            "select showing, calls, queries from revenue",
            "select 1; select * from revenue",
        ] {
            assert!(!lists_views(query), "{query}");
        }
    }

    #[test]
    fn a_query_that_can_list_the_views_is_given_every_one() {
        for query in [
            "show tables",
            "SHOW ALL TABLES",
            "select * from (show tables)",
            "describe",
            "select 1; DESCRIBE ;",
            "desc",
            "select table_name from information_schema.tables",
            "select * from INFORMATION_SCHEMA.columns where table_name = 'revenue'",
            "select view_name from duckdb_views()",
            "select * from duckdb_tables",
            "select * from pg_catalog.pg_tables",
            "select * from sqlite_master",
            "pragma show_tables",
            "call pragma_show_tables()",
            "select * from query('select * from ' || 'rev' || 'enue')",
            "select * from query_table('rev' || 'enue')",
            "export database 'dump'",
            "attach 'x.db' as x; copy from database memory to x",
            "/* show */ select * from revenue",
        ] {
            assert!(lists_views(query), "{query}");
        }
    }
}
