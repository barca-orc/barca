//! Types and utilities for partition expansion and input resolution.
//!
//! Execution (worker spawning, protocol parsing) lives in `io_loop`.

use crate::planner::{Phase, StreamStep, WorkerStream, expand_partition_combos};
use barca_model::model::ValueType;
use std::collections::{HashMap, HashSet};

pub use barca_model::step_result::{ErrorPhase, OutputRef, ProvidedInput};
pub use barca_model::step_result::{StepError, StepFailure};

/// The materialized output a `partitions_from` source name refers to.
fn find_partition_source<'a>(
    all_outputs: &'a HashMap<String, OutputRef>,
    source_name: &str,
) -> Option<&'a OutputRef> {
    all_outputs
        .iter()
        .find(|(k, _)| k.ends_with(&format!(":{source_name}")) || k.as_str() == source_name)
        .map(|(_, v)| v)
}

/// The partition-source outputs [`expand_pending_partitions`] will read from
/// disk for this phase (so callers can make sure they are local first).
pub fn partition_sources<'a>(
    phase: &Phase,
    all_outputs: &'a HashMap<String, OutputRef>,
) -> Vec<&'a OutputRef> {
    phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .flat_map(|st| st.pending_partitions.values())
        .filter_map(|source| find_partition_source(all_outputs, source))
        .collect()
}

/// What [`expand_pending_partitions`] made of a phase.
#[derive(Debug, Default)]
pub struct Expansion {
    /// Complete membership counts before an execution-time key filter.
    pub key_counts: HashMap<String, usize>,
    /// The phase with every step that had pending partitions expanded into its keys; `None`
    /// when no step had any.
    pub phase: Option<Phase>,
    /// Steps whose `partitions_from` source could not be read for keys, as (base id, message).
    /// They are left out of `phase`, and the caller reports them as failed steps.
    pub failures: Vec<(String, String)>,
}

/// The node id of the `partitions_from` source `source_name` of `node` (a `PartitionSource`
/// predecessor with that name), else the first recorded output named so.
fn source_id_of(dag: &barca_model::dag::Dag, node: &str, source_name: &str) -> Option<String> {
    dag.partition_sources(node)
        .into_iter()
        .find(|id| crate::targets::short_name(id) == source_name)
        .map(str::to_string)
}

/// Expand steps with pending_partitions using materialized source outputs.
///
/// A source that returned a list gives its values as keys; one that returned a dict gives its
/// keys, and each key's value is passed to the steps that name the source
/// ([`barca_model::keyed`]). A step whose source cannot be read is left out and listed in
/// [`Expansion::failures`].
///
/// Tests only (here and in `barca-service`), so compiled always.
#[doc(hidden)]
pub fn expand_pending_partitions(
    dag: &barca_model::dag::Dag,
    phase: &Phase,
    all_outputs: &HashMap<String, OutputRef>,
    pool_size: usize,
) -> Expansion {
    expand_pending_partitions_filtered(
        dag,
        phase,
        all_outputs,
        pool_size,
        |_, _, _| None,
        |_, _| {},
    )
}

/// Explicit selection can project before allocating hashes for the entire source.
pub fn selected_source(
    outputs: &HashMap<String, OutputRef>,
    selection: Option<&crate::selection::PartitionSelection>,
    dim: &str,
    source: &str,
) -> Option<(usize, barca_model::keyed::SourceKeys)> {
    let selected = selection?.dimensions.get(dim)?.iter().cloned().collect();
    let output = outputs.get(source)?;
    barca_model::source_observation::Source::project_file(&output.path, &selected).ok()
}

pub fn expand_pending_partitions_filtered(
    dag: &barca_model::dag::Dag,
    phase: &Phase,
    all_outputs: &HashMap<String, OutputRef>,
    pool_size: usize,
    project: impl Fn(&str, &str, &str) -> Option<(usize, barca_model::keyed::SourceKeys)>,
    filter: impl Fn(&str, &mut HashMap<String, Vec<String>>),
) -> Expansion {
    use barca_model::keyed::{KeyedSource, SourceKeys};
    use std::sync::Arc;

    let has_pending = phase
        .streams
        .iter()
        .any(|s| s.steps.iter().any(|st| !st.pending_partitions.is_empty()));

    if !has_pending {
        return Expansion::default();
    }

    let mut key_counts = HashMap::new();
    let mut failures: Vec<(String, String)> = Vec::new();
    let mut all_expanded_steps: Vec<StreamStep> = Vec::new();
    let mut passthrough_steps: Vec<StreamStep> = Vec::new();
    // Read each step/dimension source once, shared by all its worker chunks.
    // Include the dimension: compound selections can select different keys of one source.
    type Read = Result<
        (
            String,
            usize,
            Arc<Vec<String>>,
            Option<Arc<HashMap<String, String>>>,
        ),
        String,
    >;
    let mut read: HashMap<(String, String, String), Read> = HashMap::new();
    // A step's chunks are expanded once: (base id) -> the expanded step.
    let mut seen: HashSet<String> = HashSet::new();

    for stream in &phase.streams {
        for step in &stream.steps {
            if step.pending_partitions.is_empty() {
                passthrough_steps.push(step.clone());
                continue;
            }
            let base = step.step_id.base_id().to_string();
            if !seen.insert(base.clone()) {
                continue;
            }
            let inherited = dag
                .get_node(&base)
                .map(|n| n.decl.inherited_partitions.clone())
                .unwrap_or_default();

            let mut dim_values: HashMap<String, Vec<String>> = HashMap::new();
            let mut original_count = 1usize;
            let mut keyed: Vec<KeyedSource> = Vec::new();
            let mut inputs = step.inputs.clone();
            let mut failure: Option<String> = None;
            let mut dims: Vec<(&String, &String)> = step.pending_partitions.iter().collect();
            dims.sort();
            for (dim, source_name) in dims {
                let source_id = source_id_of(dag, &base, source_name).or_else(|| {
                    all_outputs
                        .keys()
                        .find(|k| k.ends_with(&format!(":{source_name}")) || *k == source_name)
                        .cloned()
                });
                let Some(source_id) = source_id else {
                    failure = Some(format!(
                        "partitions_from source '{source_name}' has no output to read keys from"
                    ));
                    break;
                };
                let entry = read.entry((base.clone(), dim.clone(), source_id.clone())).or_insert_with(|| {
                    let oref = all_outputs.get(&source_id).ok_or_else(|| {
                        format!(
                            "partitions_from source '{source_name}' has no output to read keys \
                             from"
                        )
                    })?;
                    if oref.format != "json" {
                        return Err(format!(
                            "partitions_from source '{source_name}' was written as {}, not JSON; \
                             a source must return a list of keys or a dict of key -> value that \
                             JSON can write",
                            oref.format
                        ));
                    }
                    if let Some((count, source)) = project(&base, dim, &source_id) {
                        return match source {
                            SourceKeys::List(keys) => Ok((oref.path.clone(), count, Arc::new(keys), None)),
                            SourceKeys::Keyed(keys, hashes) => Ok((oref.path.clone(), count, Arc::new(keys), Some(Arc::new(hashes)))),
                        };
                    }
                    // Always local: a store-backed cache hit is fetched before expansion.
                    let text = std::fs::read_to_string(&oref.path).map_err(|e| {
                        format!(
                            "partitions_from source '{source_name}': cannot read {}: {e}",
                            oref.path
                        )
                    })?;
                    match barca_model::keyed::read_source(&text) {
                        Ok(SourceKeys::List(keys)) => Ok((oref.path.clone(), keys.len(), Arc::new(keys), None)),
                        Ok(SourceKeys::Keyed(keys, hashes)) => {
                            Ok((oref.path.clone(), keys.len(), Arc::new(keys), Some(Arc::new(hashes))))
                        }
                        Err(why) => Err(format!("partitions_from source '{source_name}' {why}")),
                    }
                });
                match entry {
                    Err(why) => {
                        failure = Some(why.clone());
                        break;
                    }
                    Ok((path, count, keys, hashes)) => {
                        original_count = original_count.saturating_mul(*count);
                        dim_values.insert(dim.clone(), keys.as_ref().clone());
                        let Some(hashes) = hashes else { continue };
                        let param = if inherited.contains(dim) {
                            None
                        } else {
                            // The `inputs=` key that names the source receives the key's value
                            // in place of the whole dict; else the source's name.
                            let named: Option<String> = inputs
                                .iter()
                                .find(|(_, up)| **up == source_id)
                                .map(|(p, _)| p.clone());
                            match named {
                                Some(p) => {
                                    inputs.remove(&p);
                                    Some(p)
                                }
                                None => Some(source_name.clone()),
                            }
                        };
                        keyed.push(KeyedSource {
                            dim: dim.clone(),
                            source_id: source_id.clone(),
                            path: path.clone(),
                            param,
                            hashes: hashes.clone(),
                        });
                    }
                }
            }
            if let Some(why) = failure {
                failures.push((base, why));
                continue;
            }

            key_counts.insert(base.clone(), original_count);
            filter(&base, &mut dim_values);
            let combos = expand_partition_combos(&dim_values);
            let pks: Vec<barca_model::PartitionKey> = combos
                .into_iter()
                .map(barca_model::PartitionKey::from)
                .collect();
            let no_keys = pks.is_empty();
            let mut step_keyed = barca_model::keyed::StepKeyed {
                sources: (!keyed.is_empty()).then(|| Arc::new(keyed)),
                is_source: step.keyed.is_source,
                no_keys,
                order: None,
            };
            if dag.get_node(&base).is_some_and(|n| n.decl.batch.is_some()) {
                step_keyed.remember_order(&pks);
            }
            all_expanded_steps.push(StreamStep {
                step_id: barca_model::StepId::unpartitioned(step.step_id.base.clone()),
                kind: step.kind,
                function_name: step.function_name.clone(),
                source_file: step.source_file.clone(),
                inputs,
                pending_partitions: HashMap::new(),
                serializer: step.serializer.clone(),
                sinks: step.sinks.clone(),
                run_hashes: step.run_hashes.clone(),
                timeout_seconds: step.timeout_seconds,
                retries: step.retries,
                weight: step.weight,
                retry_backoff_seconds: step.retry_backoff_seconds,
                partition_keys: pks,
                param_types: step.param_types.clone(),
                return_type: step.return_type,
                keyed: step_keyed,
            });
        }
    }

    // Build work units: expanded steps (with partition_keys) + passthrough steps.
    let mut work_units: Vec<Vec<StreamStep>> = Vec::new();
    if !passthrough_steps.is_empty() {
        work_units.push(passthrough_steps);
    }
    // Split each expanded step's partition_keys across streams.
    for mut step in all_expanded_steps {
        let total_pks = step.partition_keys.len();
        if total_pks == 0 {
            work_units.push(vec![step]);
        } else {
            let chunk_size = total_pks.div_ceil(pool_size);
            // The keys move into their chunks: no second copy of 200k keys.
            let mut keys = std::mem::take(&mut step.partition_keys).into_iter();
            loop {
                let chunk: Vec<barca_model::PartitionKey> =
                    keys.by_ref().take(chunk_size).collect();
                if chunk.is_empty() {
                    break;
                }
                work_units.push(vec![StreamStep {
                    step_id: step.step_id.clone(),
                    kind: step.kind,
                    function_name: step.function_name.clone(),
                    source_file: step.source_file.clone(),
                    inputs: step.inputs.clone(),
                    pending_partitions: step.pending_partitions.clone(),
                    serializer: step.serializer.clone(),
                    sinks: step.sinks.clone(),
                    run_hashes: step.run_hashes.clone(),
                    timeout_seconds: step.timeout_seconds,
                    retries: step.retries,
                    weight: step.weight,
                    retry_backoff_seconds: step.retry_backoff_seconds,
                    partition_keys: chunk,
                    param_types: step.param_types.clone(),
                    return_type: step.return_type,
                    keyed: step.keyed.clone(),
                }]);
            }
        }
    }

    // Distribute work units across streams via bin-packing.
    let num_streams = work_units.len().min(pool_size).max(1);
    let mut streams: Vec<Vec<StreamStep>> = vec![Vec::new(); num_streams];
    let mut sizes: Vec<usize> = vec![0; num_streams];

    for unit in work_units {
        let weight: usize = unit
            .iter()
            .map(|st| {
                if st.partition_keys.is_empty() {
                    1
                } else {
                    st.partition_keys.len()
                }
            })
            .sum();
        let target = sizes
            .iter()
            .enumerate()
            .min_by_key(|(_, s)| *s)
            .map(|(i, _)| i)
            .unwrap_or(0);
        sizes[target] += weight;
        streams[target].extend(unit);
    }

    let worker_streams: Vec<WorkerStream> = streams
        .into_iter()
        .enumerate()
        .filter(|(_, s)| !s.is_empty())
        .map(|(i, steps)| WorkerStream {
            stream_id: format!("expanded-w{i}"),
            steps,
        })
        .collect();

    Expansion {
        key_counts,
        phase: Some(Phase {
            reason: phase.reason.clone(),
            streams: worker_streams,
        }),
        failures,
    }
}

/// Determine what values need to be provided to workers in this phase.
///
/// Only data edges (`Direct`/`Collect`, surfaced via `step.inputs`) produce
/// provided inputs. `After` edges carry no data — they never appear in
/// `step.inputs`, so an after-ordered step receives no artifact from them.
pub fn build_provided_inputs(
    phase: &Phase,
    all_outputs: &HashMap<String, OutputRef>,
) -> HashMap<String, ProvidedInput> {
    build_provided_inputs_beside(phase, all_outputs, &HashSet::new())
}

/// [`build_provided_inputs`] for steps loaded while the nodes of `running` (base ids) are still
/// running (#1192): like a node of the phase itself, a running node is read at dispatch time,
/// from the coordinator, never as a fan-in of what is recorded of it so far.
pub fn build_provided_inputs_beside(
    phase: &Phase,
    all_outputs: &HashMap<String, OutputRef>,
    running: &HashSet<String>,
) -> HashMap<String, ProvidedInput> {
    let mut provided: HashMap<String, ProvidedInput> = HashMap::new();
    // Nodes this phase produces: a reader in the same phase gets their keys at dispatch time,
    // never a fan-in of what is cached (a `collect()` runs in a later phase than what it reads).
    let in_phase: HashSet<&str> = phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .map(|st| st.step_id.base_id())
        .collect();

    for stream in &phase.streams {
        for step in &stream.steps {
            let suffix = if step.step_id.partition.is_empty() {
                String::new()
            } else {
                format!("[{}]", step.step_id.partition.suffix())
            };

            for upstream_id in step.inputs.values() {
                // Direct base match.
                if let Some(output) = all_outputs.get(upstream_id) {
                    provided
                        .entry(upstream_id.clone())
                        .or_insert_with(|| ProvidedInput::Single(output.clone()));
                    continue;
                }
                // Partition-aligned match (old-style: step_id has partition suffix).
                if !suffix.is_empty() {
                    let aligned_id = format!("{upstream_id}{suffix}");
                    if let Some(output) = all_outputs.get(&aligned_id) {
                        provided
                            .entry(aligned_id)
                            .or_insert_with(|| ProvidedInput::Single(output.clone()));
                        continue;
                    }
                }
                // Late expansion: step has partition_keys — provide all aligned upstream
                // outputs so the worker can resolve per-partition inputs.
                if !step.partition_keys.is_empty() {
                    let mut found_any = false;
                    for pk in &step.partition_keys {
                        let pk_suffix = format!("[{}]", pk.suffix());
                        let aligned_id = format!("{upstream_id}{pk_suffix}");
                        if let Some(output) = all_outputs.get(&aligned_id) {
                            provided
                                .entry(aligned_id)
                                .or_insert_with(|| ProvidedInput::Single(output.clone()));
                            found_any = true;
                        }
                    }
                    if found_any {
                        continue;
                    }
                }
                // Fan-in collect(): upstream is partitioned but consumer is unpartitioned.
                // Gather all partition-suffixed outputs for this base id.
                if in_phase.contains(upstream_id.as_str()) || running.contains(upstream_id) {
                    continue;
                }
                let prefix = format!("{upstream_id}[");
                // In the order of the keys' directory names, which is the order the paths had
                // when each key had a directory of its own (`{node}_{key}/{run_hash}`). A path
                // is now `{asset}/{hh}/{run_hash}`: sorting by it would hand a `collect()`
                // reader its keys in the order of their run hashes, which changes with the code.
                let mut keyed: Vec<(String, &String, &OutputRef)> = all_outputs
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(k, v)| (barca_model::safe_node_id(k), k, v))
                    .collect();
                keyed.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
                let collected: Vec<OutputRef> =
                    keyed.into_iter().map(|(_, _, v)| v.clone()).collect();
                // An unpartitioned reader of a node with no key at all (its `partitions_from`
                // source returned none) gets an empty list.
                if !collected.is_empty() || step.partition_keys.is_empty() && suffix.is_empty() {
                    provided
                        .entry(upstream_id.clone())
                        .or_insert(ProvidedInput::Collected(collected));
                }
            }
        }
    }

    provided
}

/// Upstream ids that every consumer in this phase reads through a lazy type
/// (`duckdb.DuckDBPyRelation`, `pl.LazyFrame`). One eager consumer needs the
/// whole artifact, so its upstream is left out. Dataset is lazy on local files,
/// but has no remote reader: it must also be fetched first.
///
/// The ids are node ids, as in [`StreamStep::inputs`]: a reader names a partitioned upstream
/// by its base id (`f:up`), never by one partition (`f:up[k=a]`), whether it reads one
/// partition per key or all of them through `collect()`. So readers of the same upstream
/// always name it the same way, and comparing ids is enough.
pub fn lazily_read_inputs(phase: &Phase) -> HashSet<String> {
    let mut lazy = HashSet::new();
    let mut eager = HashSet::new();
    for step in phase.streams.iter().flat_map(|s| &s.steps) {
        for (param, upstream_id) in &step.inputs {
            if step
                .param_types
                .get(param)
                .is_some_and(|t| matches!(t, ValueType::DuckDB | ValueType::PolarsLazy))
            {
                lazy.insert(upstream_id.clone());
            } else {
                eager.insert(upstream_id.clone());
            }
        }
    }
    lazy.retain(|id| !eager.contains(id));
    lazy
}

#[cfg(test)]
mod tests;
