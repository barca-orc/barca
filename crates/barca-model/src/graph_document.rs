//! Versioned JSON input for the shared DAG. Runtime payloads are carried verbatim.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use petgraph::{algo::toposort, graph::DiGraph};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};

use crate::dag::{Dag, DagError, DagParts, Edge, check_data_edge};
use crate::ir::{DagNode, EdgeKind, Fingerprint, Invocation, NodeDecl, NodeFindings};
use crate::model::{
    BatchSpec, Freshness, NodeKind, NodeRef, PartitionSpec, PartitionValue, SerializerKind,
    SinkDecl,
};

#[derive(Debug, thiserror::Error)]
pub enum GraphDocumentError {
    #[error("invalid graph document: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported graph document schema_version {0}; expected 1")]
    UnsupportedVersion(u64),
    #[error("{field}: {message}")]
    Invalid { field: String, message: String },
    #[error(transparent)]
    Dag(#[from] DagError),
}

fn invalid(field: impl Into<String>, message: impl Into<String>) -> GraphDocumentError {
    GraphDocumentError::Invalid {
        field: field.into(),
        message: message.into(),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<'a> {
    schema_version: u64,
    graph_id: String,
    #[serde(default)]
    groups: Vec<crate::ir::NodeGroup>,
    #[serde(default)]
    sinks: Vec<Publication>,
    #[serde(borrow)]
    nodes: &'a RawValue,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    id: String,
    kind: NodeKind,
    runtime: String,
    content: Value,
    code_digest: Option<String>,
    description: Option<String>,
    #[serde(default)]
    tags: HashMap<String, String>,
    #[serde(default, deserialize_with = "unique_map")]
    inputs: BTreeMap<String, Input>,
    #[serde(default, deserialize_with = "unique_map")]
    partitions: BTreeMap<String, Dimension>,
    output_format: Option<SerializerKind>,
    freshness: Option<Freshness>,
    schedule: Option<Schedule>,
    batch: Option<Batch>,
    #[serde(default)]
    sinks: Vec<Sink>,
    #[serde(default)]
    env: Vec<String>,
    #[serde(default)]
    execution: Execution,
    #[serde(default = "yes")]
    deterministic: bool,
    #[serde(default = "yes")]
    cutoff: bool,
    #[serde(default)]
    drop_extra_keys: bool,
    #[serde(default)]
    sort_by: Vec<String>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Input {
    node: String,
    #[serde(default)]
    mode: InputMode,
    format: Option<SerializerKind>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum InputMode {
    #[default]
    Direct,
    Keyed,
    Collect,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Dimension {
    Static { values: Vec<PartitionValue> },
    Source { node: String },
    Inherited { node: String },
}

impl Dimension {
    fn upstream(&self) -> Option<&str> {
        match self {
            Self::Source { node } | Self::Inherited { node } => Some(node),
            Self::Static { .. } => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Schedule {
    max_failures: Option<u32>,
    timeout_seconds: Option<u64>,
    batch: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Batch {
    Size {
        size: u32,
    },
    All,
    Groups {
        groups: Vec<Vec<String>>,
        #[serde(default)]
        strict: bool,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    asset: String,
    destination: Sink,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Sink {
    #[serde(default)]
    server_only: bool,
    path: String,
    serializer: Option<SerializerKind>,
    #[serde(default)]
    partition_by: Vec<String>,
    rows_per_file: Option<u64>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Execution {
    timeout_seconds: u32,
    retries: u32,
    retry_backoff_seconds: f64,
    weight: u32,
}

impl Default for Execution {
    fn default() -> Self {
        Self {
            timeout_seconds: 0,
            retries: 1,
            retry_backoff_seconds: 0.0,
            weight: 1,
        }
    }
}

fn yes() -> bool {
    true
}

fn identifier(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

/// Decode and validate a version 1 graph document, then compile its resolved nodes to a DAG.
/// Runtime availability and runtime-specific payload validation belong to the caller.
pub fn parse_json(text: &str) -> Result<Dag, GraphDocumentError> {
    Ok(parse_document(text)?.dag)
}

/// The graph identity and the resolved DAG from a single validated envelope.
pub struct ParsedDocument {
    pub graph_id: String,
    pub dag: Dag,
}

pub fn parse_document(text: &str) -> Result<ParsedDocument, GraphDocumentError> {
    let source = DocumentSource::parse(text)?;
    let graph_id = source.graph_id;
    let dag = compile(Host::default(), source.nodes, source.groups, |_| &graph_id)?;
    Ok(ParsedDocument { graph_id, dag })
}

/// Parsed declarations. References resolve only when all contributions are available.
pub struct DocumentSource {
    graph_id: String,
    nodes: BTreeMap<String, Node>,
    groups: Vec<crate::ir::NodeGroup>,
}

impl DocumentSource {
    pub fn graph_id(&self) -> &str {
        &self.graph_id
    }

    pub fn node_ids(&self) -> impl Iterator<Item = &str> {
        self.nodes.keys().map(String::as_str)
    }

    pub fn parse(text: &str) -> Result<Self, GraphDocumentError> {
        let envelope: Envelope<'_> = serde_json::from_str(text)?;
        if envelope.schema_version != 1 {
            return Err(GraphDocumentError::UnsupportedVersion(
                envelope.schema_version,
            ));
        }
        if envelope.graph_id.trim().is_empty() {
            return Err(invalid("graph_id", "expected a nonempty graph ID"));
        }
        let raw_nodes: Vec<&RawValue> = serde_json::from_str(envelope.nodes.get())?;
        let mut nodes = BTreeMap::new();
        for (i, raw) in raw_nodes.into_iter().enumerate() {
            #[derive(Deserialize)]
            struct Label {
                id: Option<String>,
            }
            let node: Node = serde_json::from_str(raw.get()).map_err(|err| {
                let label = serde_json::from_str::<Label>(raw.get())
                    .ok()
                    .and_then(|label| label.id);
                invalid(
                    label.map_or_else(|| format!("nodes[{i}]"), |id| format!("node '{id}'")),
                    err.to_string(),
                )
            })?;
            node.validate()?;
            let id = node.id.clone();
            if nodes.insert(id.clone(), node).is_some() {
                return Err(invalid(
                    format!("nodes[{i}].id"),
                    format!("duplicate node ID '{id}'"),
                ));
            }
        }
        // Lower terminal sink edges into the producer's publication plan.
        // Both forms use the same validation and execution path.
        for (i, sink) in envelope.sinks.into_iter().enumerate() {
            let node = nodes.get_mut(&sink.asset).ok_or_else(|| {
                invalid(
                    format!("sinks[{i}].asset"),
                    format!("unknown asset '{}'", sink.asset),
                )
            })?;
            if node
                .sinks
                .iter()
                .any(|old| old.path == sink.destination.path)
            {
                return Err(invalid(
                    format!("sinks[{i}].destination"),
                    "duplicate sink path",
                ));
            }
            node.sinks.push(sink.destination);
            node.validate()?;
        }
        Ok(Self {
            graph_id: envelope.graph_id,
            nodes,
            groups: envelope.groups,
        })
    }
}

/// An input of a host node that names a node no host source defines: a submission supplies it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalInput {
    pub consumer: String,
    pub param: String,
    pub upstream: String,
    pub collected: bool,
}

/// The nodes a server already has, and the inputs they expect submissions to supply.
#[derive(Default)]
pub struct Host {
    pub parts: DagParts,
    pub external: Vec<ExternalInput>,
}

/// Link the complete candidate set in one namespace. Each node retains the
/// fingerprint domain of its owner, independent of the other submissions.
pub fn link_documents(
    sources: impl IntoIterator<Item = DocumentSource>,
) -> Result<Dag, GraphDocumentError> {
    link_onto(Host::default(), sources)
}

/// [`link_documents`] on top of a host graph. A submitted reference names a submitted node,
/// else a host node by its id or its unambiguous short name.
pub fn link_onto(
    host: Host,
    sources: impl IntoIterator<Item = DocumentSource>,
) -> Result<Dag, GraphDocumentError> {
    let mut owners = BTreeMap::new();
    let mut nodes = BTreeMap::new();
    let mut groups = Vec::new();
    let mut source_ids = HashSet::new();
    for source in sources {
        let owner: Arc<str> = source.graph_id.into();
        if !source_ids.insert(owner.clone()) {
            return Err(invalid(
                "graph_id",
                format!("duplicate contribution '{owner}'"),
            ));
        }
        for (id, node) in source.nodes {
            if let Some(previous) = owners.insert(id.clone(), owner.clone()) {
                return Err(invalid(
                    "nodes.id",
                    format!("node '{id}' belongs to both '{previous}' and '{owner}'"),
                ));
            }
            nodes.insert(id, node);
        }
        groups.extend(source.groups);
    }
    groups.sort_by(|a, b| a.id.cmp(&b.id));
    // One name, one definition: a submitted ID may not shadow what a host source calls it.
    for node in &host.parts.nodes {
        let short = crate::names::short_name(&node.id);
        if let Some(owner) = owners.get(short).or_else(|| owners.get(&node.id)) {
            return Err(invalid(
                "nodes.id",
                format!(
                    "node '{short}' belongs to both '{}' and '{owner}'",
                    node.location_file()
                ),
            ));
        }
    }
    compile(host, nodes, groups, |id| &owners[id])
}

/// What an input check reads of its upstream, wherever the upstream was declared.
struct Upstream<'a> {
    id: &'a str,
    runtime: &'a str,
    output_format: Option<SerializerKind>,
    kind: NodeKind,
    partitioned: bool,
}

/// Assign entry/exit positions in the membership forest. Descendant checks are then
/// constant time, including for deeply nested submissions.
fn validate_groups(
    groups: &[crate::ir::NodeGroup],
    nodes: &BTreeMap<String, Node>,
) -> Result<(), GraphDocumentError> {
    let mut by_id = HashMap::new();
    for group in groups {
        if !identifier(&group.id)
            || nodes.contains_key(&group.id)
            || by_id.insert(group.id.as_str(), group).is_some()
        {
            return Err(invalid(
                "groups.id",
                format!("invalid or duplicate group ID '{}'", group.id),
            ));
        }
    }
    let mut owned = HashSet::new();
    for group in groups {
        for member in &group.members {
            if !(nodes.contains_key(member) || by_id.contains_key(member.as_str()))
                || !owned.insert(member.as_str())
            {
                return Err(invalid(
                    format!("group '{}'.members", group.id),
                    format!("unknown or repeated member '{member}'"),
                ));
            }
        }
    }
    let mut stack: Vec<_> = groups
        .iter()
        .filter(|g| !owned.contains(g.id.as_str()))
        .map(|g| (g.id.as_str(), false))
        .collect();
    let mut spans: HashMap<&str, (usize, usize)> = HashMap::new();
    let mut position = 0usize;
    while let Some((id, exiting)) = stack.pop() {
        if exiting {
            spans.get_mut(id).expect("entered group before exit").1 = position;
        } else {
            spans.insert(id, (position, position));
            if let Some(group) = by_id.get(id) {
                stack.push((id, true));
                stack.extend(group.members.iter().map(|m| (m.as_str(), false)));
            }
        }
        position += 1;
    }
    for group in groups {
        let (start, end) = spans
            .get(group.id.as_str())
            .ok_or_else(|| invalid("groups.members", "membership cycle"))?;
        if !spans
            .get(group.output.as_str())
            .is_some_and(|(pos, _)| start < pos && pos < end)
        {
            return Err(invalid(
                format!("group '{}'.output", group.id),
                "expected a member or descendant",
            ));
        }
    }
    Ok(())
}

fn compile<'a>(
    host: Host,
    nodes: BTreeMap<String, Node>,
    groups: Vec<crate::ir::NodeGroup>,
    owner: impl Fn(&str) -> &'a str,
) -> Result<Dag, GraphDocumentError> {
    validate_groups(&groups, &nodes)?;
    let nodes: Vec<_> = nodes.into_values().collect();
    let Host {
        mut parts,
        external,
    } = host;
    // Host nodes keep their positions, so their edges stay valid; submissions follow them.
    let offset = parts.nodes.len();
    let mut host_ids: HashMap<String, usize> = HashMap::new();
    let mut host_names: HashMap<String, Option<usize>> = HashMap::new();
    for (i, node) in parts.nodes.iter().enumerate() {
        host_ids.insert(node.id.clone(), i);
        host_names
            .entry(crate::names::short_name(&node.id).to_owned())
            .and_modify(|one| *one = None)
            .or_insert(Some(i));
    }
    let index: HashMap<_, _> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| (node.id.as_str(), offset + i))
        .collect();
    let find = |name: &str| {
        index
            .get(name)
            .or_else(|| host_ids.get(name))
            .copied()
            .or_else(|| host_names.get(name).copied().flatten())
    };
    // Check references and cycles before resolving inherited dimensions. Topological order
    // here is for resolution only. The final DAG keeps the canonical node-ID order.
    let mut dependencies = DiGraph::<(), ()>::new();
    for _ in 0..offset + nodes.len() {
        dependencies.add_node(());
    }
    let at = petgraph::graph::NodeIndex::new;
    for edge in &parts.edges {
        dependencies.add_edge(at(edge.from), at(edge.to), ());
    }
    let mut supplied = Vec::new();
    for input in external {
        let to = host_ids[input.consumer.as_str()];
        let from = index.get(input.upstream.as_str()).copied().ok_or_else(|| {
            invalid(
                format!("node '{}'.inputs.{}", input.consumer, input.param),
                format!("unknown upstream node '{}'", input.upstream),
            )
        })?;
        dependencies.add_edge(at(from), at(to), ());
        supplied.push((from, to, input));
    }
    for (i, node) in nodes.iter().enumerate() {
        let sources = node
            .partitions
            .iter()
            .filter_map(|(dim, spec)| Some((dim.as_str(), spec.upstream()?, "partitions")));
        let inputs = node
            .inputs
            .iter()
            .map(|(param, input)| (param.as_str(), input.node.as_str(), "inputs"));
        for (name, upstream, field) in sources.chain(inputs) {
            let from = find(upstream).ok_or_else(|| {
                node.error(
                    &format!("{field}.{name}"),
                    format!("unknown upstream node '{upstream}'"),
                )
            })?;
            dependencies.add_edge(at(from), at(offset + i), ());
        }
    }
    let order = toposort(&dependencies, None).map_err(|cycle| {
        let i = cycle.node_id().index();
        let id = match i.checked_sub(offset) {
            Some(i) => &nodes[i].id,
            None => &parts.nodes[i].id,
        };
        invalid(format!("node '{id}' dependencies"), "cycle detected")
    })?;
    parts.groups.extend(groups);
    let mut partition_specs: Vec<HashMap<String, PartitionSpec>> = parts
        .nodes
        .iter()
        .map(|node| node.decl.partitions.clone())
        .collect();
    partition_specs.resize_with(offset + nodes.len(), HashMap::new);
    let mut inherited_dims = vec![Vec::new(); nodes.len()];
    for i in order
        .into_iter()
        .filter_map(|idx| idx.index().checked_sub(offset))
    {
        let node = &nodes[i];
        for (dim, spec) in &node.partitions {
            let resolved = match spec {
                Dimension::Static { values } => PartitionSpec::Static {
                    values: values.clone(),
                },
                Dimension::Source { node: source } => {
                    let from = find(source).expect("checked above");
                    let (id, kind, format) = match from.checked_sub(offset) {
                        Some(j) => (&nodes[j].id, nodes[j].kind, nodes[j].output_format),
                        None => {
                            let host = &parts.nodes[from];
                            (&host.id, host.decl.kind, host.decl.artifact_serializer)
                        }
                    };
                    if !partition_specs[from].is_empty()
                        || (from >= offset && !nodes[from - offset].partitions.is_empty())
                        || kind == NodeKind::Task
                        || format != Some(SerializerKind::Json)
                    {
                        return Err(node.error(&format!("partitions.{dim}"),
                            "source must be an unpartitioned asset or sensor with output_format json"));
                    }
                    PartitionSpec::DerivedFrom {
                        source_ref: NodeRef::FunctionName(id.clone()),
                    }
                }
                Dimension::Inherited { node: source } => {
                    let upstream = &partition_specs[find(source).expect("checked above")];
                    let Some(resolved) = upstream.get(dim).filter(|_| upstream.len() == 1) else {
                        return Err(node.error(
                            &format!("partitions.{dim}"),
                            "inherited source must have exactly one dimension with the same name",
                        ));
                    };
                    if !node
                        .inputs
                        .values()
                        .any(|input| input.node == *source && input.mode == InputMode::Direct)
                    {
                        return Err(node.error(
                            &format!("partitions.{dim}"),
                            "inherited source requires a direct input to the partitioned upstream",
                        ));
                    }
                    inherited_dims[i].push(dim.clone());
                    resolved.clone()
                }
            };
            partition_specs[offset + i].insert(dim.clone(), resolved);
        }
    }
    for (from, to, input) in supplied {
        let id = nodes[from - offset].id.clone();
        let consumer = &mut parts.nodes[to];
        let (map, kind) = if input.collected {
            (&mut consumer.resolved_collected, EdgeKind::Collect)
        } else {
            (&mut consumer.resolved_inputs, EdgeKind::Direct)
        };
        map.insert(input.param, id);
        parts.edges.push(Edge { from, to, kind });
    }
    let mut lowered = Vec::with_capacity(nodes.len());
    for (i, node) in nodes.iter().enumerate() {
        let to = offset + i;
        let mut direct = HashMap::new();
        let mut collected = HashMap::new();
        for (param, input) in &node.inputs {
            let from = find(&input.node).expect("checked above");
            let upstream = match from.checked_sub(offset) {
                Some(j) => Upstream {
                    id: &nodes[j].id,
                    runtime: &nodes[j].runtime,
                    output_format: nodes[j].output_format,
                    kind: nodes[j].kind,
                    partitioned: !nodes[j].partitions.is_empty(),
                },
                None => {
                    let host = &parts.nodes[from];
                    Upstream {
                        id: &host.id,
                        runtime: &host.invoke.runtime,
                        output_format: host.decl.artifact_serializer,
                        kind: host.decl.kind,
                        partitioned: !host.decl.partitions.is_empty(),
                    }
                }
            };
            node.check_input(param, input, &upstream)?;
            let (map, kind) = if input.mode == InputMode::Collect {
                (&mut collected, EdgeKind::Collect)
            } else {
                (&mut direct, EdgeKind::Direct)
            };
            map.insert(param.clone(), upstream.id.to_string());
            parts.edges.push(Edge { from, to, kind });
        }
        let specs = std::mem::take(&mut partition_specs[to]);
        for dim in node.partitions.keys() {
            if let PartitionSpec::DerivedFrom { source_ref } = &specs[dim] {
                let name = source_ref.resolution_name();
                parts.edges.push(Edge {
                    from: find(name).expect("a resolved source"),
                    to,
                    kind: EdgeKind::PartitionSource,
                });
            }
        }
        lowered.push(node.to_dag_node(
            owner(&node.id),
            specs,
            std::mem::take(&mut inherited_dims[i]),
            direct,
            collected,
        ));
    }
    parts.nodes.extend(lowered);
    Ok(Dag::from_parts(parts)?)
}

impl Node {
    fn error(&self, field: &str, message: impl Into<String>) -> GraphDocumentError {
        invalid(format!("node '{}'.{field}", self.id), message)
    }

    fn validate(&self) -> Result<(), GraphDocumentError> {
        if !identifier(&self.id) {
            return Err(self.error(
                "id",
                "expected ASCII letters, digits, underscores or hyphens",
            ));
        }
        if !identifier(&self.runtime) {
            return Err(self.error("runtime", "expected a runtime name"));
        }
        if self
            .code_digest
            .as_ref()
            .is_some_and(|code| code.trim().is_empty())
        {
            return Err(self.error("code_digest", "expected a nonempty producer digest"));
        }
        if self.kind == NodeKind::Sensor && !self.inputs.is_empty() {
            return Err(self.error("inputs", "sensors cannot have inputs"));
        }
        if self.kind == NodeKind::Sensor
            && self.partitions.values().any(|dim| dim.upstream().is_some())
        {
            return Err(self.error("partitions", "sensors require static dimensions"));
        }
        if self.kind == NodeKind::Asset && !self.cutoff {
            return Err(self.error(
                "cutoff",
                "remove cutoff=false; asset consumers always depend on output bytes",
            ));
        }
        if let Some(Freshness::Schedule(cron)) = &self.freshness {
            cron.parsed()
                .map_err(|err| self.error("freshness.value", err))?;
        } else if self.schedule.is_some() {
            return Err(self.error("schedule", "requires freshness type Schedule"));
        }
        if self.schedule.as_ref().and_then(|s| s.max_failures) == Some(0) {
            return Err(self.error("schedule.max_failures", "expected at least 1"));
        }
        if let Some(batch) = self
            .schedule
            .as_ref()
            .and_then(|schedule| schedule.batch.as_ref())
        {
            crate::batch_override::BatchOverride::parse(std::slice::from_ref(batch))
                .map_err(|err| self.error("schedule.batch", err))?;
        }
        if self.execution.weight == 0 {
            return Err(self.error("execution.weight", "expected at least 1"));
        }
        if self.execution.retries == 0 {
            return Err(self.error("execution.retries", "expected at least 1 total attempt"));
        }
        if self.execution.retry_backoff_seconds < 0.0 {
            return Err(self.error(
                "execution.retry_backoff_seconds",
                "expected a nonnegative duration",
            ));
        }
        let last_backoff = self.execution.retry_backoff_seconds * f64::from(self.execution.retries);
        if std::time::Duration::try_from_secs_f64(last_backoff).is_err() {
            return Err(self.error(
                "execution.retry_backoff_seconds",
                "retry delay is too large",
            ));
        }
        if self.batch.is_some() && (self.partitions.is_empty() || self.kind == NodeKind::Sensor) {
            return Err(self.error("batch", "requires a partitioned asset or task"));
        }
        match &self.batch {
            Some(Batch::Size { size: 0 }) => {
                return Err(self.error("batch.size", "expected at least 1"));
            }
            Some(Batch::Groups { groups, .. }) => {
                let mut seen = HashSet::new();
                for group in groups {
                    if group.is_empty()
                        || group.iter().any(|key| key.is_empty() || !seen.insert(key))
                    {
                        return Err(self.error(
                            "batch.groups",
                            "expected nonempty groups with unique nonempty keys",
                        ));
                    }
                }
            }
            // `sort_by` needs none: it also orders the one table of an unbatched step (#1294).
            None if self.drop_extra_keys => {
                return Err(self.error("batch", "required by drop_extra_keys"));
            }
            _ => {}
        }
        for name in &self.env {
            if name.is_empty() || name.contains(['=', '\0']) {
                return Err(self.error("env", format!("invalid environment name '{name}'")));
            }
        }
        if !self.sinks.is_empty() && self.kind != NodeKind::Asset {
            return Err(self.error("sinks", "sinks require an asset"));
        }
        for (i, sink) in self.sinks.iter().enumerate() {
            if sink.path.is_empty() {
                return Err(self.error(&format!("sinks[{i}].path"), "expected a nonempty path"));
            }
            let dataset = sink.path.ends_with('/');
            if (!sink.partition_by.is_empty() || sink.rows_per_file.is_some()) && !dataset {
                return Err(self.error(
                    &format!("sinks[{i}]"),
                    "partition_by and rows_per_file require a dataset path ending in /",
                ));
            }
            if sink.rows_per_file == Some(0) {
                return Err(self.error(&format!("sinks[{i}].rows_per_file"), "expected at least 1"));
            }
            if dataset
                && sink
                    .serializer
                    .is_some_and(|format| format != SerializerKind::Parquet)
            {
                return Err(self.error(
                    &format!("sinks[{i}].serializer"),
                    "dataset sinks require parquet",
                ));
            }
        }
        self.validate_partitions()
    }

    fn validate_partitions(&self) -> Result<(), GraphDocumentError> {
        let mut sources = HashSet::new();
        for (dim, spec) in &self.partitions {
            let field = format!("partitions.{dim}");
            if !identifier(dim) {
                return Err(self.error(&field, "invalid dimension name"));
            }
            match spec {
                Dimension::Static { values } => {
                    let mut seen = HashSet::new();
                    if values.is_empty()
                        || values.iter().any(|value| {
                            let key = match value {
                                PartitionValue::Str(value) => value.clone(),
                                PartitionValue::Int(value) => value.to_string(),
                            };
                            !seen.insert(key)
                        })
                    {
                        return Err(self
                            .error(&field, "expected nonempty values with distinct string keys"));
                    }
                }
                Dimension::Source { node } => {
                    if !sources.insert(node) {
                        return Err(self.error(
                            &field,
                            "a source can supply only one dimension per consumer",
                        ));
                    }
                    let mut keyed = self
                        .inputs
                        .values()
                        .filter(|input| input.node == *node && input.mode == InputMode::Keyed);
                    if keyed.next().is_none() {
                        if self.inputs.contains_key(node) {
                            return Err(self.error(
                                &field,
                                "implicit keyed parameter collides with a named input",
                            ));
                        }
                    } else if keyed.next().is_some() {
                        return Err(
                            self.error(&field, "expected a single keyed input for this source")
                        );
                    }
                }
                Dimension::Inherited { .. } if self.partitions.len() != 1 => {
                    return Err(
                        self.error(&field, "an inherited dimension must be the only dimension")
                    );
                }
                Dimension::Inherited { .. } => {}
            }
        }
        if !sources.is_empty() && sources.len() != self.partitions.len() {
            return Err(self.error(
                "partitions",
                "mixing static and source dimensions is unsupported",
            ));
        }
        Ok(())
    }

    fn check_input(
        &self,
        param: &str,
        input: &Input,
        upstream: &Upstream<'_>,
    ) -> Result<(), GraphDocumentError> {
        let field = format!("inputs.{param}");
        if !identifier(param) {
            return Err(self.error(&field, "invalid input name"));
        }
        let source = self
            .partitions
            .values()
            .any(|dim| matches!(dim, Dimension::Source { node } if *node == input.node));
        if source != (input.mode == InputMode::Keyed) {
            return Err(self.error(
                &field,
                "keyed mode is required exactly when the input reads its own partition source",
            ));
        }
        if let Some(format) = input.format
            && upstream.output_format != Some(format)
        {
            return Err(self.error(
                &field,
                format!(
                    "expected {format:?} from '{}', which declares {:?}",
                    upstream.id, upstream.output_format
                ),
            ));
        }
        if self.runtime != upstream.runtime
            && !matches!(
                upstream.output_format,
                Some(SerializerKind::Json | SerializerKind::Parquet)
            )
        {
            return Err(self.error(
                &field,
                format!(
                    "cross-runtime input from '{}' requires explicit output_format json or parquet",
                    upstream.id
                ),
            ));
        }
        check_data_edge(
            (upstream.id, upstream.kind, upstream.partitioned),
            (&self.id, self.kind, !self.partitions.is_empty()),
            input.mode == InputMode::Collect,
            || param,
        )
        .map_err(|err| self.error(&field, err.to_string()))
    }

    fn fingerprint(&self, graph_id: &str) -> Fingerprint {
        // Hash declarations before inheritance. Changes to an upstream's result reach a
        // consumer through the run hash, as with ordinary data inputs.
        let fields = [
            ("graph", json!(graph_id)),
            ("kind", json!(self.kind)),
            ("runtime", json!(self.runtime)),
            ("content", self.content.clone()),
            ("code_digest", json!(self.code_digest)),
            ("inputs", json!(self.inputs)),
            ("partitions", json!(self.partitions)),
            ("output_format", json!(self.output_format)),
            ("sort_by", json!(self.sort_by)),
        ];
        let definition_hash = crate::keyed::value_hash(&json!(["barca-graph-document-v1", fields]));
        let components = fields
            .iter()
            .map(|(name, value)| (name.to_string(), crate::keyed::value_hash(value)))
            .collect();
        Fingerprint {
            definition_hash,
            components,
        }
    }

    fn to_dag_node(
        &self,
        graph_id: &str,
        partitions: HashMap<String, PartitionSpec>,
        inherited_partitions: Vec<String>,
        resolved_inputs: HashMap<String, String>,
        resolved_collected: HashMap<String, String>,
    ) -> DagNode {
        DagNode {
            id: self.id.clone(),
            decl: NodeDecl {
                kind: self.kind,
                explicit_name: Some(self.id.clone()),
                description: self.description.clone(),
                tags: self.tags.clone(),
                freshness: self
                    .freshness
                    .clone()
                    .unwrap_or_else(|| Freshness::default_for(self.kind)),
                max_failures: self.schedule.as_ref().and_then(|s| s.max_failures),
                schedule_timeout: self.schedule.as_ref().and_then(|s| s.timeout_seconds),
                schedule_batch: self.schedule.as_ref().and_then(|s| s.batch.clone()),
                partitions,
                inherited_partitions,
                batch: self.batch.as_ref().map(|batch| match batch {
                    Batch::Size { size } => BatchSpec::Size { size: *size },
                    Batch::All => BatchSpec::All,
                    Batch::Groups { groups, strict } => BatchSpec::Groups {
                        groups: groups.clone(),
                        strict: *strict,
                    },
                }),
                sinks: self
                    .sinks
                    .iter()
                    .map(|sink| SinkDecl {
                        server_only: sink.server_only,
                        path: sink.path.clone(),
                        serializer: sink.serializer,
                        partition_by: sink.partition_by.clone(),
                        rows_per_file: sink.rows_per_file,
                        dims: self.partitions.keys().cloned().collect(),
                        declared: None,
                    })
                    .collect(),
                declared_sinks: None,
                artifact_serializer: self.output_format,
                env: self.env.clone(),
                timeout_seconds: self.execution.timeout_seconds,
                retries: self.execution.retries,
                retry_backoff_seconds: self.execution.retry_backoff_seconds,
                weight: self.execution.weight,
                deterministic: self.deterministic,
                cutoff: self.kind == NodeKind::Asset && self.cutoff,
                drop_extra_keys: self.drop_extra_keys,
                sort_by: self.sort_by.clone(),
            },
            resolved_inputs,
            resolved_collected,
            fingerprint: self.fingerprint(graph_id),
            invoke: Invocation::new(self.runtime.clone(), self.content.clone()),
            location: None,
            lazy_inputs: HashMap::new(),
            findings: NodeFindings::default(),
        }
    }
}

fn unique_map<'de, D: serde::Deserializer<'de>, V: Deserialize<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, V>, D::Error> {
    struct Unique<V>(std::marker::PhantomData<V>);

    impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for Unique<V> {
        type Value = BTreeMap<String, V>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an object with unique names")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> Result<Self::Value, M::Error> {
            let mut entries = BTreeMap::new();
            while let Some(name) = map.next_key::<String>()? {
                let value = map
                    .next_value()
                    .map_err(|err| serde::de::Error::custom(format!("{name}: {err}")))?;
                if entries.insert(name.clone(), value).is_some() {
                    return Err(serde::de::Error::custom(format!("duplicate name '{name}'")));
                }
            }
            Ok(entries)
        }
    }

    deserializer.deserialize_map(Unique(std::marker::PhantomData))
}

#[cfg(test)]
mod tests;
