//! Core domain model — every concept from the barca workflow specification.
//!
//! These types are the values a declaration is made of (kinds, freshness, partitions, sinks,
//! batches) and the identities of steps. The node that holds them is [`crate::ir::DagNode`];
//! what the Python parser produces for a decorated function is
//! `barca_python::extracted::ExtractedNode`.
//!
//! Allocation strategy:
//! - `SmallVec<[T; N]>` for small collections (inputs, sinks — usually ≤4 items, stays on stack)
//! - `String` everywhere else (ruff's AST already gives us owned Strings; no point converting)

use croner::parser::{CronParser, Seconds, Year};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

pub use crate::ir::{
    DagNode, EdgeKind, Fingerprint, Invocation, LazyInput, NodeDecl, NodeFindings, SourceLocation,
};

// ─── Node kinds ──────────────────────────────────────────────────────────────

/// The three kinds of node in a barca DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    /// `@asset` — produces and caches a value.
    Asset,
    /// `@sensor` — observes external state, returns `(updated: bool, output)`.
    Sensor,
    /// `@task` — never cached. Only ordering edges may leave a task.
    Task,
}

// ─── Freshness ───────────────────────────────────────────────────────────────

/// Freshness policy — determines when a node is eligible for execution.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
#[serde(tag = "type", content = "value")]
pub enum Freshness {
    /// Brought up to date at each tick of a scheduled node above it (RFC-0008).
    Always,
    /// Refreshed by explicit request only; what is below it reads its current result.
    Manual,
    /// Runs when a cron tick has elapsed since last execution.
    Schedule(CronExpr),
}

impl Freshness {
    /// A sensor may report no change without returning its prior observation.
    /// Like a Manual result, that observation cannot be reconstructed on demand.
    pub fn retain_current_result(&self, kind: NodeKind) -> bool {
        kind == NodeKind::Sensor || *self == Self::Manual
    }

    /// Default freshness for a given node kind.
    pub fn default_for(kind: NodeKind) -> Self {
        match kind {
            NodeKind::Asset | NodeKind::Task | NodeKind::Sensor => Freshness::Always,
        }
    }
}

/// A validated cron expression. Accepts standard 5-field, minute-granular cron
/// (`minute hour dom month dow`) and 6-field cron with a leading seconds field
/// (`0/5 * * * * *` — every 5 seconds). Barca's scheduler evaluates at 1-second
/// resolution: a 6-field expression fires at its seconds cadence, while a 5-field
/// expression pins seconds to `0` and fires once per matching minute.
//
// Keep `*/` out of this doc comment: ts-rs copies it into a JSDoc block in the
// generated UI bindings, where `*/` would terminate the comment.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct CronExpr(pub String);

impl CronExpr {
    /// Parse a cron string under Barca's uniform field policy: seconds are
    /// OPTIONAL (5-field minute-granular, or 6-field with a leading seconds
    /// field) and the year field is disallowed. This is the single source of
    /// truth for the cron grammar — validation, the scheduler, and the
    /// `/schedule` handler all parse through here, so they can never disagree on
    /// what a valid schedule is. (The 5-field-only restriction from issue #109
    /// was widened to allow seconds once the scheduler gained sub-minute ticks;
    /// an omitted seconds field is pinned to `0`, so 5-field crons are unchanged.)
    ///
    /// Returns a human-readable reason on failure.
    pub fn parse(s: &str) -> Result<croner::Cron, String> {
        CronParser::builder()
            .seconds(Seconds::Optional)
            .year(Year::Disallowed)
            .build()
            .parse(s.trim())
            .map_err(|e| e.to_string())
    }

    /// Parse this expression's stored string. Convenience over [`CronExpr::parse`].
    pub fn parsed(&self) -> Result<croner::Cron, String> {
        Self::parse(&self.0)
    }

    /// Validate a cron string without retaining the parsed schedule. Delegates to
    /// [`CronExpr::parse`] so validation and execution share one grammar.
    ///
    /// Returns a human-readable reason on failure.
    pub fn validate(s: &str) -> Result<(), String> {
        Self::parse(s).map(|_| ())
    }
}

// ─── Partition specification ─────────────────────────────────────────────────

/// How partitions are defined for an asset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum PartitionSpec {
    /// Inline static list: `partitions(["AAPL", "MSFT", "GOOG"])`.
    Static { values: Vec<PartitionValue> },
    /// Dynamic expression that needs Python evaluation at plan time.
    /// e.g., `partitions([f"p{i}" for i in range(100)])` or `partitions(get_tickers())`
    Dynamic { source_text: String },
    /// Derived from upstream asset: `partitions_from(tickers)`.
    /// Resolved at execution time — source asset must materialize first.
    DerivedFrom { source_ref: NodeRef },
}

/// A single partition value — scalar types allowed in partition keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PartitionValue {
    Str(String),
    Int(i64),
}

impl PartitionValue {
    /// The key as text: an integer in its decimal form, so `1` and `"1"` are one key.
    pub fn text(&self) -> String {
        match self {
            Self::Str(text) => text.clone(),
            Self::Int(number) => number.to_string(),
        }
    }

    /// `values` with each key once, at its first position: a `partitions([...])` list that
    /// repeats a key declares it once (#1342), as a `partitions_from` list does
    /// ([`crate::keyed::read_source`]).
    pub fn distinct(values: Vec<Self>) -> Vec<Self> {
        let mut seen = std::collections::HashSet::new();
        values
            .into_iter()
            .filter(|value| seen.insert(value.text()))
            .collect()
    }
}

// ─── Partition key (runtime) ─────────────────────────────────────────────────

/// A partition coordinate — maps dimension names to values, deterministically ordered.
/// This is the *runtime* partition identity for a step, not the declaration.
///
/// One shared, immutable slice of `(dimension, value)` pairs sorted by dimension: a copy is a
/// reference count, and a key costs its two strings and one small allocation. A run holds
/// every key of a partitioned step several times over (the plan, the decided phase, the
/// coordinator's items); as a `BTreeMap` each copy was a 544-byte tree node of its own (#655).
/// It reads as a map does (`get`, `iter`, `keys`, `key["dim"]`) and is written as one in JSON.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct PartitionKey(Option<Arc<[(String, String)]>>);

impl PartitionKey {
    pub fn empty() -> Self {
        Self(None)
    }

    /// The key of one dimension.
    pub fn single(dim: impl Into<String>, value: impl Into<String>) -> Self {
        Self(Some(Arc::from([(dim.into(), value.into())])))
    }

    fn pairs(&self) -> &[(String, String)] {
        self.0.as_deref().unwrap_or(&[])
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// How many dimensions the key has.
    pub fn len(&self) -> usize {
        self.pairs().len()
    }

    /// The key's value for `dim`.
    pub fn get(&self, dim: &str) -> Option<&String> {
        let pairs = self.pairs();
        pairs
            .binary_search_by(|(d, _)| d.as_str().cmp(dim))
            .ok()
            .map(|at| &pairs[at].1)
    }

    pub fn contains_key(&self, dim: &str) -> bool {
        self.get(dim).is_some()
    }

    /// The `(dimension, value)` pairs, in dimension order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&String, &String)> + ExactSizeIterator {
        self.pairs().iter().map(|(d, v)| (d, v))
    }

    /// The dimensions, in order.
    pub fn keys(&self) -> impl DoubleEndedIterator<Item = &String> + ExactSizeIterator {
        self.pairs().iter().map(|(d, _)| d)
    }

    /// The values, in dimension order.
    pub fn values(&self) -> impl DoubleEndedIterator<Item = &String> + ExactSizeIterator {
        self.pairs().iter().map(|(_, v)| v)
    }

    /// The key as a map of its own.
    pub fn to_map(&self) -> BTreeMap<String, String> {
        self.pairs().iter().cloned().collect()
    }

    /// The canonical suffix string: `"k1=v1,k2=v2"`. Empty string if no partitions.
    pub fn suffix(&self) -> String {
        let mut out = String::new();
        for (i, (k, v)) in self.pairs().iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(k);
            out.push('=');
            out.push_str(v);
        }
        out
    }

    /// Format as `"base[k1=v1,k2=v2]"` or just `"base"` if empty.
    pub fn display_id(&self, base: &str) -> String {
        if self.is_empty() {
            base.to_string()
        } else {
            format!("{base}[{}]", self.suffix())
        }
    }

    /// Parse a node_id string into (base, PartitionKey).
    /// `"test.py:foo[region=us,tier=1]"` → `("test.py:foo", PartitionKey({region: "us", tier: "1"}))`
    /// `"test.py:foo"` → `("test.py:foo", PartitionKey({}))`
    pub fn parse_from_id(id: &str) -> (&str, PartitionKey) {
        let base = crate::names::base_id(id);
        if base.len() < id.len() {
            let bracket = base.len();
            let inner = id[bracket + 1..].trim_end_matches(']');
            // Parse key=value pairs. Keys (dimension names) never contain `=` or `,`,
            // but values might. We detect pair boundaries by finding `,<ident>=` patterns:
            // a comma followed by text containing `=` before the next comma.
            let mut map = BTreeMap::new();
            let mut remaining = inner;
            while !remaining.is_empty() {
                let Some(eq_pos) = remaining.find('=') else {
                    break;
                };
                let key = &remaining[..eq_pos];
                let after_eq = &remaining[eq_pos + 1..];
                // Find where this value ends: at a `,` that's followed by another `key=`.
                let val_end = after_eq
                    .find(',')
                    .and_then(|comma| {
                        let rest = &after_eq[comma + 1..];
                        let next_eq = rest.find('=')?;
                        let next_comma = rest.find(',').unwrap_or(rest.len());
                        (next_eq < next_comma).then_some(comma)
                    })
                    .unwrap_or(after_eq.len());
                map.insert(key.to_string(), after_eq[..val_end].to_string());
                remaining = if val_end < after_eq.len() {
                    &after_eq[val_end + 1..]
                } else {
                    ""
                };
            }
            (base, PartitionKey::from(map))
        } else {
            (id, PartitionKey::empty())
        }
    }
}

impl From<BTreeMap<String, String>> for PartitionKey {
    fn from(map: BTreeMap<String, String>) -> Self {
        if map.is_empty() {
            return Self(None);
        }
        Self(Some(map.into_iter().collect()))
    }
}

impl From<HashMap<String, String>> for PartitionKey {
    fn from(map: HashMap<String, String>) -> Self {
        map.into_iter().collect()
    }
}

/// As a map collects: sorted by dimension, and the last value of a repeated dimension wins.
impl FromIterator<(String, String)> for PartitionKey {
    fn from_iter<I: IntoIterator<Item = (String, String)>>(pairs: I) -> Self {
        let mut pairs: Vec<(String, String)> = pairs.into_iter().collect();
        match pairs.len() {
            0 => return Self(None),
            1 => {}
            _ => {
                // Stable, so of two equal dimensions the later one is kept below.
                pairs.sort_by(|a, b| a.0.cmp(&b.0));
                pairs.reverse();
                pairs.dedup_by(|later, kept| later.0 == kept.0);
                pairs.reverse();
            }
        }
        Self(Some(pairs.into()))
    }
}

impl<'a> IntoIterator for &'a PartitionKey {
    type Item = (&'a String, &'a String);
    type IntoIter = std::iter::Map<
        std::slice::Iter<'a, (String, String)>,
        fn(&'a (String, String)) -> (&'a String, &'a String),
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.pairs().iter().map(|(d, v)| (d, v))
    }
}

/// `key["dim"]`, as a map: panics when the key has no such dimension.
impl std::ops::Index<&str> for PartitionKey {
    type Output = String;

    fn index(&self, dim: &str) -> &String {
        self.get(dim).expect("no such partition dimension")
    }
}

impl std::ops::Index<&String> for PartitionKey {
    type Output = String;

    fn index(&self, dim: &String) -> &String {
        &self[dim.as_str()]
    }
}

impl fmt::Debug for PartitionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PartitionKey(")?;
        f.debug_map().entries(self.iter()).finish()?;
        f.write_str(")")
    }
}

impl Serialize for PartitionKey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

impl<'de> Deserialize<'de> for PartitionKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        BTreeMap::<String, String>::deserialize(deserializer).map(Self::from)
    }
}

impl fmt::Display for PartitionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.suffix())
    }
}

// ─── Step identity ──────────────────────────────────────────────────────────

/// A step identity — base node ID + optional partition coordinate.
/// Separates node identity from partition coordinates at the type level.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepId {
    /// The base node identity (continuity key), e.g. `"test.py:fetch"`.
    pub base: Arc<str>,
    /// The partition coordinate for this step. Empty for non-partitioned steps.
    pub partition: PartitionKey,
}

impl StepId {
    pub fn new(base: impl Into<Arc<str>>, partition: PartitionKey) -> Self {
        Self {
            base: base.into(),
            partition,
        }
    }

    pub fn unpartitioned(base: impl Into<Arc<str>>) -> Self {
        Self {
            base: base.into(),
            partition: PartitionKey::empty(),
        }
    }

    pub fn base_id(&self) -> &str {
        &self.base
    }

    /// The display string: `"base[k1=v1]"` or just `"base"`.
    pub fn display(&self) -> String {
        self.partition.display_id(&self.base)
    }

    /// Parse from a display string.
    pub fn parse(id: &str) -> Self {
        let (base, partition) = PartitionKey::parse_from_id(id);
        Self {
            base: Arc::from(base),
            partition,
        }
    }
}

impl fmt::Display for StepId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.display())
    }
}

// ─── Value types (from function annotations) ─────────────────────────────────

/// Tabular value type declared on a function parameter or return annotation.
/// When absent on a parameter, workers default to pandas for parquet reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueType {
    Pandas,
    Polars,
    /// `pl.LazyFrame`: the worker hands the step a scan, so only what its query uses is read.
    PolarsLazy,
    PyArrow,
    /// `pyarrow.dataset.Dataset`: a dataset over the artifact's file, read lazily.
    PyArrowDataset,
    DuckDB,
}

impl ValueType {
    pub fn as_str(self) -> &'static str {
        match self {
            ValueType::Pandas => "pandas",
            ValueType::Polars => "polars",
            ValueType::PolarsLazy => "polars_lazy",
            ValueType::PyArrow => "pyarrow",
            ValueType::PyArrowDataset => "pyarrow_dataset",
            ValueType::DuckDB => "duckdb",
        }
    }

    /// True for types whose reader fetches only what the step's query uses.
    pub fn is_lazy(self) -> bool {
        matches!(
            self,
            ValueType::PolarsLazy | ValueType::DuckDB | ValueType::PyArrowDataset
        )
    }
}

// ─── Input references ────────────────────────────────────────────────────────

/// A reference to another node — either a function name (local) or a canonical path.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum NodeRef {
    /// Direct function reference: just the function name (resolved during DAG build).
    FunctionName(String),
    /// Canonical asset reference: `asset_ref("module/file.py:function_name")`.
    Canonical(String),
    /// A name bound by an import in the referencing file: `from <module> import <name>`, or
    /// `<module>.<name>` after `import <module>`. `module` keeps leading dots for relative
    /// imports. Resolved against the importing file's location during DAG build.
    Imported { module: String, name: String },
}

impl NodeRef {
    /// The name used for resolution (function name or the name part of canonical).
    pub fn resolution_name(&self) -> &str {
        match self {
            NodeRef::FunctionName(name) => name,
            NodeRef::Canonical(path) => path.rsplit(':').next().unwrap_or(path),
            NodeRef::Imported { name, .. } => name,
        }
    }
}

// ─── Sink declaration ────────────────────────────────────────────────────────

/// A `@sink` decorator stacked on an `@asset`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SinkDecl {
    /// Publish only when the run is hosted by a long-running server.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub server_only: bool,
    /// Output path (local, s3://, gs://, etc.). A path ending in `/` is a dataset sink.
    pub path: String,
    /// Serializer kind override.
    pub serializer: Option<SerializerKind>,
    /// `partition_by=[...]`: columns of the returned table that add Hive levels below the
    /// asset's own dimensions (dataset sinks only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partition_by: Vec<String>,
    /// `rows_per_file=`: the most rows one file of a dataset sink holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_per_file: Option<u64>,
    /// The asset's partition dimensions in declared order: the Hive levels of a dataset sink.
    /// Filled from the `@asset` decorator, not written in `@sink`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dims: Vec<String>,
    /// Set on a sink a run redirected (`--sinks local:<dir>`, #1389): the path the code
    /// declares, while `path` is where this run writes it. Absent on a sink as declared, so
    /// a declared sink serializes as it always did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared: Option<Box<str>>,
}

impl SinkDecl {
    /// Bind publication to the encoding as well as the asset result. The path is
    /// already a primary key in the publication ledger.
    pub fn publication_hash(&self, run_hash: &str) -> String {
        crate::keyed::value_hash(&serde_json::json!([
            run_hash,
            self.serializer,
            self.partition_by,
            self.rows_per_file,
            self.dims
        ]))
    }

    /// A path ending in `/` is a dataset prefix, written as a Hive-partitioned dataset.
    pub fn is_dataset(&self) -> bool {
        self.path.ends_with('/')
    }
}

/// Supported serializer types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SerializerKind {
    Json,
    Parquet,
    Csv,
    Pickle,
    Text,
    Yaml,
}

/// `batch=` of a partitioned `@asset` or `@task` (RFC-0013): how the keys that need to run
/// are grouped into calls of the function, which then receives the list of its call's keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BatchSpec {
    /// `batch=N`: at most N keys per call, in key order.
    Size { size: u32 },
    /// `batch="all"`: every key that needs to run, in one call.
    All,
    /// `batches([[...], [...]])`: the groups named, each as the keys' inner display form
    /// (`retailer=r1`, or `month=2026-10,retailer=r1`). A key in no group runs alone, or is an
    /// error with `strict`.
    Groups {
        groups: Vec<Vec<String>>,
        #[serde(default)]
        strict: bool,
    },
    /// `batches(<expression>)`: evaluated when the pipeline is loaded, into [`Self::Groups`].
    GroupsExpr {
        source_text: String,
        #[serde(default)]
        strict: bool,
    },
    /// `batches_by(<function>, max_size=N)`: keys whose label is the same share a call,
    /// split into calls of at most `max_size`. The function is evaluated by Python when the
    /// keys that run are known.
    By {
        source_text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_size: Option<u32>,
    },
}

impl BatchSpec {
    /// How the decorator wrote it, for messages and the dry run (`batch=all`, `batch=20`).
    pub fn describe(&self) -> String {
        match self {
            BatchSpec::Size { size } => format!("batch={size}"),
            BatchSpec::All => "batch=all".to_string(),
            BatchSpec::Groups { .. } | BatchSpec::GroupsExpr { .. } => {
                "batch=batches(...)".to_string()
            }
            BatchSpec::By { source_text, .. } => format!("batch=batches_by({source_text})"),
        }
    }
}

/// A node kind as reports name it (`asset`, `task`, `sensor`), `unknown` for no node.
pub fn kind_str(kind: Option<NodeKind>) -> String {
    match kind {
        Some(NodeKind::Asset) => "asset",
        Some(NodeKind::Task) => "task",
        Some(NodeKind::Sensor) => "sensor",
        None => "unknown",
    }
    .to_string()
}

#[cfg(test)]
mod partition_key_tests {
    use super::*;

    fn key(pairs: &[(&str, &str)]) -> PartitionKey {
        pairs
            .iter()
            .map(|(d, v)| (d.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn a_key_is_sorted_by_dimension_however_it_is_made() {
        let from_pairs = key(&[("tier", "1"), ("region", "us")]);
        let from_hash = PartitionKey::from(HashMap::from([
            ("tier".to_string(), "1".to_string()),
            ("region".to_string(), "us".to_string()),
        ]));
        let from_tree = PartitionKey::from(BTreeMap::from([
            ("region".to_string(), "us".to_string()),
            ("tier".to_string(), "1".to_string()),
        ]));
        assert_eq!(from_pairs, from_hash);
        assert_eq!(from_pairs, from_tree);
        assert_eq!(from_pairs.suffix(), "region=us,tier=1");
        assert_eq!(from_pairs.display_id("f.py:a"), "f.py:a[region=us,tier=1]");
        assert_eq!(from_pairs.keys().collect::<Vec<_>>(), ["region", "tier"]);
        assert_eq!(from_pairs.values().collect::<Vec<_>>(), ["us", "1"]);
        assert_eq!(from_pairs.len(), 2);
        assert_eq!(from_pairs.to_map(), from_tree.to_map());
    }

    #[test]
    fn a_repeated_dimension_keeps_its_last_value_as_a_map_does() {
        let k = key(&[("a", "1"), ("b", "2"), ("a", "3")]);
        assert_eq!(k.suffix(), "a=3,b=2");
    }

    #[test]
    fn it_reads_as_a_map() {
        let k = key(&[("region", "us"), ("tier", "1")]);
        assert_eq!(k.get("region").map(String::as_str), Some("us"));
        assert_eq!(k.get("zone"), None);
        assert!(k.contains_key("tier") && !k.contains_key("t"));
        assert_eq!(k["tier"], "1");
        let pairs: Vec<(&String, &String)> = (&k).into_iter().collect();
        assert_eq!(pairs.len(), 2);
        assert_eq!(k.iter().next_back().map(|(d, _)| d.as_str()), Some("tier"));
    }

    #[test]
    fn no_dimension_is_the_empty_key_whatever_it_was_made_from() {
        for empty in [
            PartitionKey::empty(),
            PartitionKey::default(),
            PartitionKey::from(BTreeMap::new()),
            PartitionKey::from(HashMap::new()),
            key(&[]),
            PartitionKey::parse_from_id("f.py:a").1,
        ] {
            assert!(empty.is_empty());
            assert_eq!(empty, PartitionKey::empty());
            assert_eq!(empty.suffix(), "");
            assert_eq!(empty.display_id("f.py:a"), "f.py:a");
            assert_eq!(empty.len(), 0);
        }
    }

    #[test]
    fn it_is_written_and_read_as_a_json_object_in_dimension_order() {
        let k = key(&[("tier", "1"), ("region", "us")]);
        let json = serde_json::to_string(&k).unwrap();
        assert_eq!(json, r#"{"region":"us","tier":"1"}"#);
        assert_eq!(serde_json::from_str::<PartitionKey>(&json).unwrap(), k);
        assert_eq!(
            serde_json::from_str::<PartitionKey>(r#"{"tier":"1","region":"us"}"#).unwrap(),
            k
        );
        assert_eq!(serde_json::to_string(&PartitionKey::empty()).unwrap(), "{}");
        assert!(
            serde_json::from_str::<PartitionKey>("{}")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            format!("{k:?}"),
            r#"PartitionKey({"region": "us", "tier": "1"})"#
        );
    }

    #[test]
    fn a_copy_shares_the_key() {
        let k = PartitionKey::single("region", "us");
        let copy = k.clone();
        assert!(std::ptr::eq(
            k.get("region").unwrap(),
            copy.get("region").unwrap()
        ));
        assert_eq!(std::mem::size_of::<PartitionKey>(), 16);
    }
}
