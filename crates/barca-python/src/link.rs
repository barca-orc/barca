//! The Python frontend's last step: from extracted nodes to the graph.
//!
//! Everything here answers a question about the source and not about the graph: which node a
//! reference written in a file means ([`crate::node_refs`]), what `partitions_from(...)` of a
//! partitioned asset copies onto its consumer, what a definition's fingerprint is
//! ([`crate::definition`]), and which definitions to leave out when some are broken. The
//! result is handed to [`Dag::from_parts`] as nodes with resolved inputs and a list of edges;
//! the graph ([`barca_model::dag`]) names nothing in this module or in the frontend.
//!
//! [`Dag::build`], [`Dag::isolate`] and [`Dag::isolate_with`] are defined here, on the graph's
//! type, because their callers (and many tests) have always written `crate::link::build(&nodes)`. They
//! take the Python frontend's nodes, so when the frontend is a crate of its own they become
//! functions of that crate.

use petgraph::graph::DiGraph;
use std::collections::HashMap;

use barca_model::hash;
use barca_model::ir::{
    DagNode, EdgeKind, Fingerprint, LazyInput, NodeDecl, NodeFindings, NodeKind, SourceLocation,
};
use barca_model::model::ValueType;
use barca_model::python_content::PythonFunction;

use crate::extracted::ExtractedNode;
use crate::node_refs::{Resolver, file_dir, norm_path};
use barca_model::dag::{Dag, DagError, DagParts, Edge, check_data_edge};
use barca_model::graph_document::ExternalInput;
use std::collections::HashSet;

/// `asset_ref("name")` of a node no file defines but a submitted graph does.
fn supplied_by(
    refs: &Resolver,
    file: &str,
    reference: &barca_model::model::NodeRef,
    supplied: &HashSet<String>,
) -> Option<String> {
    match reference {
        barca_model::model::NodeRef::Canonical(name)
            if supplied.contains(name) && refs.resolve(file, reference).is_err() =>
        {
            Some(name.clone())
        }
        _ => None,
    }
}

/// Reject mixed static/evaluated and runtime-derived dimensions before Python evaluation.
pub(crate) fn validate_partition_dimensions(nodes: &[ExtractedNode]) -> Result<(), DagError> {
    use barca_model::model::PartitionSpec;
    for node in nodes {
        let derived = node
            .partitions
            .iter()
            .filter_map(|(dim, spec)| match spec {
                PartitionSpec::DerivedFrom { source_ref } => Some((dim, source_ref)),
                _ => None,
            })
            .min_by_key(|(dim, _)| *dim);
        if let Some((_, source_ref)) = derived
            && node
                .partitions
                .values()
                .any(|spec| !matches!(spec, PartitionSpec::DerivedFrom { .. }))
        {
            return Err(DagError::PartitionsFrom {
                node: node.continuity_key(),
                upstream: source_ref.resolution_name().to_string(),
                problem: "must be the asset's only partition dimension when combined with \
                          partitions(): mixing partitions() and partitions_from() dimensions \
                          is not supported"
                    .to_string(),
                fix: format!(
                    "Use only partitions_from() dimensions on '{}', or declare every \
                     dimension explicitly with partitions([...]).",
                    node.function_name
                ),
            });
        }
    }
    Ok(())
}

/// Resolve `partitions_from(upstream)` where `upstream` is itself partitioned (#189).
///
/// The consumer takes the upstream's partition spec (so the same keys, static or resolved at
/// run time), and each key reads that key of the upstream under the upstream's name, unless an
/// `inputs=` entry already names the upstream (then it arrives under that parameter). Both
/// steps are then partitioned by the same dimension, so the coordinator wires each consumer key
/// to the producer key with the same partition key, as for any partition-aligned input.
///
/// `partitions_from(<unpartitioned asset>)` is left alone: its keys are the values of the list
/// that asset returns, read at dispatch time (`dispatch::expand_pending_partitions`).
fn resolve_partitions_from(nodes: &[ExtractedNode]) -> Result<Vec<ExtractedNode>, DagError> {
    use crate::extracted::DeclaredInput;
    use barca_model::model::{NodeRef, PartitionSpec};

    #[derive(Clone, Copy, PartialEq)]
    enum State {
        Todo,
        Active,
        Done,
    }

    fn resolve(
        i: usize,
        nodes: &mut [ExtractedNode],
        refs: &Resolver,
        state: &mut [State],
    ) -> Result<(), DagError> {
        if state[i] != State::Todo {
            return Ok(()); // done, or a cycle (reported by `Dag::build`)
        }
        state[i] = State::Active;
        let derived: Vec<(String, NodeRef)> = nodes[i]
            .partitions
            .iter()
            .filter_map(|(dim, spec)| match spec {
                PartitionSpec::DerivedFrom { source_ref } => {
                    Some((dim.clone(), source_ref.clone()))
                }
                _ => None,
            })
            .collect();
        let mut derived = derived;
        derived.sort_by(|a, b| a.0.cmp(&b.0));
        for (dim, source_ref) in derived {
            let source = source_ref.resolution_name().to_string();
            let j = match refs.resolve_input(&nodes[i], &source, &source_ref) {
                Ok(j) => j,
                // Unknown: left for `Dag::build` (the source may be a plain list). Several
                // candidates or a bad import is an error now, as for any input.
                Err(DagError::UnresolvedInput { .. }) => continue,
                Err(e) => return Err(e),
            };
            resolve(j, nodes, refs, state)?;
            if nodes[j].partitions.is_empty() {
                continue; // keys come from the list the source returns
            }
            let node = nodes[i].continuity_key();
            let err = |problem: String, fix: String| DagError::PartitionsFrom {
                node: node.clone(),
                upstream: source.clone(),
                problem,
                fix,
            };
            if nodes[j].partitions.len() != 1 {
                let mut dims: Vec<&String> = nodes[j].partitions.keys().collect();
                dims.sort();
                return Err(err(
                    format!(
                        "is not supported: '{source}' has {} partition dimensions ({})",
                        dims.len(),
                        dims.iter()
                            .map(|d| d.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    format!(
                        "Declare the partitions of '{}' explicitly with partitions([...]).",
                        nodes[i].function_name
                    ),
                ));
            }
            let (src_dim, src_spec) = nodes[j]
                .partitions
                .iter()
                .next()
                .map(|(d, s)| (d.clone(), s.clone()))
                .expect("one dimension");
            if src_dim != dim {
                return Err(err(
                    format!(
                        "is declared under dimension '{dim}', but '{source}' is partitioned by \
                         '{src_dim}'"
                    ),
                    format!(
                        "Use the upstream's dimension name: \
                         `partitions={{\"{src_dim}\": partitions_from({source})}}`, with a \
                         parameter named '{src_dim}'."
                    ),
                ));
            }
            if nodes[i].partitions.len() != 1 {
                return Err(err(
                    "must be the asset's only partition dimension".to_string(),
                    format!(
                        "Remove the other dimensions from '{}', or declare its keys explicitly \
                         with partitions([...]).",
                        nodes[i].function_name
                    ),
                ));
            }
            let consumer = &mut nodes[i];
            consumer.inherited_partitions.push(dim.clone());
            consumer.partitions.insert(dim, src_spec);
            let file = consumer.source_file.clone();
            let named = consumer.inputs.iter().any(|inp| {
                !inp.collected && matches!(refs.resolve(&file, &inp.upstream), Ok(k) if k == j)
            });
            if !named {
                consumer.inputs.push(DeclaredInput {
                    param_name: source.clone(),
                    upstream: source_ref.clone(),
                    collected: false,
                });
            }
        }
        state[i] = State::Done;
        Ok(())
    }

    let mut out = nodes.to_vec();
    let refs = Resolver::new(&out);
    let mut state = vec![State::Todo; out.len()];
    for i in 0..out.len() {
        resolve(i, &mut out, &refs, &mut state)?;
    }
    Ok(out)
}

/// The graph's node for an extracted one: its declaration, its fingerprint and how to call it,
/// each field moved to the part of the node it belongs to. What only the frontend needed stays
/// behind: the references as written (`inputs`, now `resolved_*`), the text and cone the
/// fingerprint was computed from, `byte_offset`, `is_unsafe` and `parallel_calls`.
fn to_ir(
    node: ExtractedNode,
    id: String,
    resolved_inputs: HashMap<String, String>,
    resolved_collected: HashMap<String, String>,
) -> DagNode {
    // The definition hash: what determines the node's result. `source_text` is the function
    // from `def` on plus the decorator parts that count, in canonical form
    // (`crate::definition::RULES` is the list: inputs, serializer, sinks, ...), and `cone_hash`
    // is the helper code both reach. The kind is the one thing added here.
    let metadata = serde_json::json!({ "kind": node.kind }).to_string();
    let fingerprint = Fingerprint {
        definition_hash: hash::definition_hash(&node.source_text, &node.cone_hash, &metadata),
        components: crate::definition::definition_components(&node),
    };
    DagNode {
        id,
        decl: NodeDecl {
            kind: node.kind,
            explicit_name: node.explicit_name,
            description: node.description,
            tags: node.tags,
            freshness: node.freshness,
            max_failures: node.max_failures,
            schedule_timeout: node.schedule_timeout,
            schedule_batch: node.schedule_batch,
            partitions: node.partitions,
            inherited_partitions: node.inherited_partitions,
            batch: node.batch,
            sinks: node.sinks,
            declared_sinks: None,
            artifact_serializer: node.artifact_serializer,
            env: node.env,
            timeout_seconds: node.timeout_seconds,
            retries: node.retries,
            retry_backoff_seconds: node.retry_backoff_seconds,
            weight: node.weight,
            deterministic: node.deterministic,
            cutoff: node.cutoff,
            drop_extra_keys: node.drop_extra_keys,
            sort_by: node.sort_by.clone(),
        },
        resolved_inputs,
        resolved_collected,
        fingerprint,
        // What barca reads of the annotations, as structure: which inputs are not loaded
        // whole. The frame types themselves are content.
        lazy_inputs: node
            .param_types
            .iter()
            .filter(|(_, t)| t.is_lazy())
            .map(|(param, t)| {
                let lazy = LazyInput {
                    reader: t.as_str().to_string(),
                    // `pyarrow.dataset.Dataset` is lazy on a local file and has no remote
                    // reader, so its artifact is fetched first.
                    ranged: matches!(t, ValueType::DuckDB | ValueType::PolarsLazy),
                };
                (param.clone(), lazy)
            })
            .collect(),
        location: Some(SourceLocation {
            file: node.source_file.clone(),
            line: node.line,
            symbol: node.function_name.clone(),
        }),
        invoke: PythonFunction {
            source_file: node.source_file,
            function_name: node.function_name,
            param_types: node.param_types,
            return_type: node.return_type,
        }
        .into_invocation(),
        findings: NodeFindings {
            unused_inputs: node.unused_inputs,
            env_reads: node.env_reads,
        },
    }
}

/// Isolate graph-invalid definitions while retaining their unrelated neighbours.
/// Dependency edges are resolved before removing anything, so removal cannot redirect
/// an input to a different same-named definition.
pub(crate) fn isolate(
    nodes: &[ExtractedNode],
    failed_files: &[String],
) -> (Dag, Vec<(String, String)>) {
    let (dag, failures, _) = isolate_with(nodes, failed_files, Vec::new(), &HashSet::new());
    (dag, failures)
}

/// [`isolate`], with nodes already known to be broken: `failed` (node id, error)
/// are left out with their error, and so is everything downstream of them.
pub(crate) fn isolate_with(
    nodes: &[ExtractedNode],
    failed_files: &[String],
    failed: Vec<(String, String)>,
    supplied: &HashSet<String>,
) -> (Dag, Vec<(String, String)>, Vec<ExternalInput>) {
    let refs = Resolver::new(nodes);
    let mut edges = Vec::new();
    let mut failures = failed;
    for node in nodes {
        let id = node.continuity_key();
        let inputs = node
            .inputs
            .iter()
            .map(|i| (&i.param_name, &i.upstream, true))
            .chain(node.partitions.iter().filter_map(|(dim, p)| match p {
                barca_model::model::PartitionSpec::DerivedFrom { source_ref } => {
                    Some((dim, source_ref, false))
                }
                _ => None,
            }));
        for (param, upstream, required) in inputs {
            if required && supplied_by(&refs, &node.source_file, upstream, supplied).is_some() {
                continue;
            }
            // Follow the resolver's priority: a failed lower-priority source
            // cannot hide an earlier healthy binding, and an earlier failed
            // source cannot redirect to a later healthy same-named node.
            let candidates = match upstream {
                barca_model::model::NodeRef::Canonical(value)
                    if !refs.by_id.contains_key(value) =>
                {
                    value.rsplit_once(':').map(|(file, name)| {
                        (
                            vec![
                                std::path::PathBuf::from(file),
                                file_dir(&node.source_file).join(file),
                            ],
                            name,
                        )
                    })
                }
                barca_model::model::NodeRef::Imported { module, name } => Some((
                    Resolver::module_files(&node.source_file, module),
                    name.as_str(),
                )),
                _ => None,
            };
            let mut failed = None;
            if let Some((candidates, name)) = candidates {
                for candidate in candidates {
                    failed = failed_files.iter().find(|file| {
                        norm_path(&candidate) == norm_path(std::path::Path::new(file))
                    });
                    if failed.is_some() || refs.in_file(&candidate, name).is_some() {
                        break;
                    }
                }
            }
            if let Some(file) = failed {
                failures.push((
                    id.clone(),
                    format!("input '{param}' references unloaded source '{file}'"),
                ));
                continue;
            }
            match refs.resolve_input(node, param, upstream) {
                Ok(i) => edges.push((refs.ids[i].clone(), id.clone())),
                Err(DagError::UnresolvedInput { .. }) if !required => {}
                Err(e) => failures.push((id.clone(), e.to_string())),
            }
        }
    }
    let mut excluded: HashSet<String> = failures.iter().map(|(id, _)| id.clone()).collect();
    loop {
        // Close over the original bindings, never over newly selected names.
        loop {
            let before = excluded.len();
            for (upstream, dependent) in &edges {
                if excluded.contains(upstream) && excluded.insert(dependent.clone()) {
                    failures.push((
                        dependent.clone(),
                        format!("upstream '{upstream}' is not loaded"),
                    ));
                }
            }
            if before == excluded.len() {
                break;
            }
        }
        let selected: Vec<_> = nodes
            .iter()
            .filter(|n| !excluded.contains(&n.continuity_key()))
            .cloned()
            .collect();
        match build_with(&selected, supplied) {
            Ok((dag, external)) => return (dag, failures, external),
            Err(error) => {
                let offenders: Vec<String> = match &error {
                    DagError::UnresolvedInput { node, .. }
                    | DagError::AmbiguousInput { node, .. }
                    | DagError::UnresolvedImport { node, .. }
                    | DagError::PartitionedInputToUnpartitioned { node, .. }
                    | DagError::PartitionsFrom { node, .. } => vec![node.clone()],
                    // Not from `build`: only plain data can be malformed.
                    DagError::Malformed(_) => Vec::new(),
                    DagError::SensorWithInputs { sensor } => vec![sensor.clone()],
                    DagError::TaskAsInput { downstream, .. } => vec![downstream.clone()],
                    DagError::DuplicateKey { key, .. } => vec![key.clone()],
                    DagError::CycleDetected => {
                        let mut graph = DiGraph::<String, ()>::new();
                        let indices: HashMap<_, _> = selected
                            .iter()
                            .map(|n| {
                                let id = n.continuity_key();
                                let idx = graph.add_node(id.clone());
                                (id, idx)
                            })
                            .collect();
                        for (upstream, dependent) in &edges {
                            if let (Some(&u), Some(&d)) =
                                (indices.get(upstream), indices.get(dependent))
                            {
                                graph.add_edge(u, d, ());
                            }
                        }
                        petgraph::algo::tarjan_scc(&graph)
                            .into_iter()
                            .filter(|component| {
                                component.len() > 1
                                    || graph.contains_edge(component[0], component[0])
                            })
                            .flatten()
                            .map(|i| graph[i].clone())
                            .collect()
                    }
                };
                assert!(
                    !offenders.is_empty(),
                    "DAG validation must identify its invalid definitions"
                );
                for id in offenders {
                    assert!(excluded.insert(id.clone()), "isolation must make progress");
                    failures.push((id, error.to_string()));
                }
            }
        }
    }
}

/// Build a DAG from extracted nodes. Validates all constraints.
pub fn build(nodes: &[ExtractedNode]) -> Result<Dag, DagError> {
    build_with(nodes, &HashSet::new()).map(|(dag, _)| dag)
}

/// [`build`], leaving out the edges from `supplied` nodes and returning them instead.
fn build_with(
    nodes: &[ExtractedNode],
    supplied: &HashSet<String>,
) -> Result<(Dag, Vec<ExternalInput>), DagError> {
    validate_partition_dimensions(nodes)?;
    let resolved = resolve_partitions_from(nodes)?;
    let nodes = resolved.as_slice();
    let refs = Resolver::new(nodes);

    // First pass: check for duplicate keys.
    let mut index: HashMap<&str, usize> = HashMap::with_capacity(nodes.len());
    for (i, node) in nodes.iter().enumerate() {
        let id = refs.ids[i].as_str();
        if let Some(&existing) = index.get(id) {
            return Err(DagError::DuplicateKey {
                key: id.to_string(),
                first: nodes[existing].source_file.clone(),
                second: node.source_file.clone(),
            });
        }
        // Validate: sensors cannot have inputs.
        if node.kind == NodeKind::Sensor && !node.inputs.is_empty() {
            return Err(DagError::SensorWithInputs {
                sensor: id.to_string(),
            });
        }
        index.insert(id, i);
    }

    // Second pass: resolve inputs into edges.
    let mut edges = Vec::new();
    let mut external = Vec::new();
    let mut resolved_maps = Vec::with_capacity(nodes.len());
    for (downstream, node) in nodes.iter().enumerate() {
        let downstream_key = refs.ids[downstream].as_str();
        let mut resolved_inputs = HashMap::new();
        let mut resolved_collected = HashMap::new();
        for input in &node.inputs {
            if let Some(upstream) = supplied_by(&refs, &node.source_file, &input.upstream, supplied)
            {
                external.push(ExternalInput {
                    consumer: downstream_key.to_string(),
                    param: input.param_name.clone(),
                    upstream,
                    collected: input.collected,
                });
                continue;
            }
            let upstream = refs.resolve_input(node, &input.param_name, &input.upstream)?;
            let upstream_key = refs.ids[upstream].as_str();
            check_data_edge(
                (
                    upstream_key,
                    nodes[upstream].kind,
                    !nodes[upstream].partitions.is_empty(),
                ),
                (downstream_key, node.kind, !node.partitions.is_empty()),
                input.collected,
                || input.param_name.as_str(),
            )?;
            edges.push(Edge {
                from: upstream,
                to: downstream,
                kind: if input.collected {
                    EdgeKind::Collect
                } else {
                    EdgeKind::Direct
                },
            });
            // Record the resolved mapping on the node.
            if input.collected {
                resolved_collected.insert(input.param_name.clone(), upstream_key.to_string());
            } else {
                resolved_inputs.insert(input.param_name.clone(), upstream_key.to_string());
            }
        }

        // Add partition_source edges for partitions_from.
        for spec in node.partitions.values() {
            if let barca_model::model::PartitionSpec::DerivedFrom { source_ref } = spec
                && let Ok(source) = refs.resolve(&node.source_file, source_ref)
            {
                edges.push(Edge {
                    from: source,
                    to: downstream,
                    kind: EdgeKind::PartitionSource,
                });
            }
        }
        resolved_maps.push((resolved_inputs, resolved_collected));
    }

    drop(index);
    let ids = refs.ids;
    let nodes = resolved
        .into_iter()
        .zip(ids)
        .zip(resolved_maps)
        .map(|((node, id), (inputs, collected))| to_ir(node, id, inputs, collected))
        .collect();
    let dag = Dag::from_parts(DagParts {
        nodes,
        edges,
        ..DagParts::default()
    })?;
    Ok((dag, external))
}

#[cfg(test)]
mod tests;
