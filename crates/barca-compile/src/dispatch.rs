//! Types and utilities for partition expansion and input resolution.
//!
//! Execution (worker spawning, protocol parsing) lives in `io_loop`.

use crate::planner::{Phase, StreamStep, WorkerStream, expand_partition_combos};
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

/// The node id of the source `source_name` that `base` takes a dimension's keys from: its
/// `partitions_from` source of that name in the graph, else the first recorded output named so.
pub fn partition_source_id(
    dag: &barca_model::dag::Dag,
    all_outputs: &HashMap<String, OutputRef>,
    base: &str,
    source_name: &str,
) -> Option<String> {
    source_id_of(dag, base, source_name).or_else(|| {
        all_outputs
            .keys()
            .find(|k| k.ends_with(&format!(":{source_name}")) || *k == source_name)
            .cloned()
    })
}

/// What an expansion says of a source with nothing recorded to read keys from.
pub fn no_source_output(source_name: &str) -> String {
    format!("partitions_from source '{source_name}' has no output to read keys from")
}

/// The recorded output of source `source_id` that keys are read from, or why they cannot be:
/// it has none, or it was not written as JSON.
pub fn source_output<'a>(
    all_outputs: &'a HashMap<String, OutputRef>,
    source_id: &str,
    source_name: &str,
) -> Result<&'a OutputRef, String> {
    let oref = all_outputs
        .get(source_id)
        .ok_or_else(|| no_source_output(source_name))?;
    if oref.format != "json" {
        return Err(format!(
            "partitions_from source '{source_name}' was written as {}, not JSON; \
             a source must return a list of keys or a dict of key -> value that \
             JSON can write",
            oref.format
        ));
    }
    Ok(oref)
}

/// The text of a source's artifact. Always local: a store-backed cache hit is fetched before
/// expansion.
pub fn source_text(oref: &OutputRef, source_name: &str) -> Result<String, String> {
    barca_model::packs::read_to_string(&oref.path).map_err(|e| {
        format!(
            "partitions_from source '{source_name}': cannot read {}: {e}",
            oref.path
        )
    })
}

/// What an expansion says of a source whose artifact is not a list or a dict of keys (`why`
/// from [`barca_model::keyed::read_source`]).
pub fn source_unreadable(source_name: &str, why: &str) -> String {
    format!("partitions_from source '{source_name}' {why}")
}

/// How many keys each chunk of a step of `total` keys holds when it is cut for `pool_size`
/// workers, in key order: none for a step with no key.
pub fn chunk_sizes(total: usize, pool_size: usize) -> Vec<usize> {
    if total == 0 {
        return Vec::new();
    }
    let chunk_size = total.div_ceil(pool_size.max(1));
    let mut sizes = vec![chunk_size; total / chunk_size];
    if !total.is_multiple_of(chunk_size) {
        sizes.push(total % chunk_size);
    }
    sizes
}

/// The stream each work unit of an expanded phase goes to, given the units' weights in the
/// order they were built, and how many streams that makes: each unit to the stream that
/// holds the least so far, the first of them on a tie.
pub fn pack_units(weights: &[usize], pool_size: usize) -> (Vec<usize>, usize) {
    let num_streams = weights.len().min(pool_size).max(1);
    let mut sizes: Vec<usize> = vec![0; num_streams];
    let streams = weights
        .iter()
        .map(|weight| {
            let target = sizes
                .iter()
                .enumerate()
                .min_by_key(|(_, s)| *s)
                .map(|(i, _)| i)
                .unwrap_or(0);
            sizes[target] += weight;
            target
        })
        .collect();
    (streams, num_streams)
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
        &mut SourceReads::default(),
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

/// What the expansions of one run read of its `partitions_from` sources, so that the nodes
/// that take their keys from one source share what was read of it (#655). Each node used to
/// read the source's artifact itself and hold its own map of every key to its value's hash,
/// and its own map of every key to its position, although they are the same for all of them:
/// two strings and two table slots a key, for each node of a chain.
///
/// A source's entry is for one artifact as it was when it was read: a source computed again
/// has another path, and a file written again at the same path has another size or
/// modification time, and is read again. The keys are kept for the run; the hashes and the
/// positions for as long as a step holds them.
#[derive(Default)]
pub struct SourceReads {
    by_source: HashMap<String, SourceRead>,
}

struct SourceRead {
    path: String,
    /// The artifact file's size and modification time when it was read ([`file_stamp`]).
    stamp: Option<(u64, std::time::SystemTime)>,
    keys: std::sync::Arc<Vec<String>>,
    /// `None` for a list. A dict whose map no step holds any more is read again.
    hashes: Option<std::sync::Weak<HashMap<String, String>>>,
    /// The position of each key ([`barca_model::keyed::StepKeyed::order`]) of the nodes that
    /// have every key of this source and no other dimension, by dimension.
    orders: HashMap<String, std::sync::Weak<HashMap<String, usize>>>,
}

type SharedSource = (
    std::sync::Arc<Vec<String>>,
    Option<std::sync::Arc<HashMap<String, String>>>,
);

/// The size and modification time of the file at `path`; `None` when it has none to give (a
/// result inside a pack file is not a file of its own).
fn file_stamp(path: &str) -> Option<(u64, std::time::SystemTime)> {
    let meta = std::fs::metadata(path).ok()?;
    Some((meta.len(), meta.modified().ok()?))
}

impl SourceReads {
    /// The entry of `source_id`, when it is for the artifact at `path` as it is now.
    fn entry(&self, source_id: &str, path: &str) -> Option<&SourceRead> {
        self.by_source
            .get(source_id)
            .filter(|r| r.path == path && r.stamp == file_stamp(path))
    }

    /// How many sources are held: one entry a source, whatever the number of its readers.
    pub fn len(&self) -> usize {
        self.by_source.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_source.is_empty()
    }

    fn get(&self, source_id: &str, path: &str) -> Option<SharedSource> {
        let read = self.entry(source_id, path)?;
        let hashes = match &read.hashes {
            Some(weak) => Some(weak.upgrade()?),
            None => None,
        };
        Some((read.keys.clone(), hashes))
    }

    fn put(&mut self, source_id: &str, path: &str, shared: &SharedSource) {
        self.by_source.insert(
            source_id.to_string(),
            SourceRead {
                path: path.to_string(),
                stamp: file_stamp(path),
                keys: shared.0.clone(),
                hashes: shared.1.as_ref().map(std::sync::Arc::downgrade),
                orders: HashMap::new(),
            },
        );
    }

    /// The positions another node remembered for exactly `keys` of dimension `dim`: every
    /// key of the source at `path`, in its order.
    fn order(
        &self,
        source_id: &str,
        path: &str,
        dim: &str,
        keys: &[String],
    ) -> Option<std::sync::Arc<HashMap<String, usize>>> {
        let read = self.entry(source_id, path)?;
        if read.keys.as_slice() != keys {
            return None;
        }
        read.orders.get(dim)?.upgrade()
    }

    fn remember_order(
        &mut self,
        source_id: &str,
        path: &str,
        dim: &str,
        keys: &[String],
        order: &std::sync::Arc<HashMap<String, usize>>,
    ) {
        if let Some(read) = self
            .by_source
            .get_mut(source_id)
            .filter(|r| r.path == path && r.keys.as_slice() == keys)
        {
            read.orders
                .insert(dim.to_string(), std::sync::Arc::downgrade(order));
        }
    }
}

pub fn expand_pending_partitions_filtered(
    dag: &barca_model::dag::Dag,
    phase: &Phase,
    all_outputs: &HashMap<String, OutputRef>,
    pool_size: usize,
    reads: &mut SourceReads,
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
            // The one dimension of the step and the artifact its keys were read from.
            let mut only: Option<(String, String, String)> = None;
            let one_dim = dims.len() == 1;
            for (dim, source_name) in dims {
                let source_id = partition_source_id(dag, all_outputs, &base, source_name);
                let Some(source_id) = source_id else {
                    failure = Some(no_source_output(source_name));
                    break;
                };
                let entry = read
                    .entry((base.clone(), dim.clone(), source_id.clone()))
                    .or_insert_with(|| {
                        let oref = source_output(all_outputs, &source_id, source_name)?;
                        if let Some((count, source)) = project(&base, dim, &source_id) {
                            return match source {
                                SourceKeys::List(keys) => {
                                    Ok((oref.path.clone(), count, Arc::new(keys), None))
                                }
                                SourceKeys::Keyed(keys, hashes) => Ok((
                                    oref.path.clone(),
                                    count,
                                    Arc::new(keys),
                                    Some(Arc::new(hashes)),
                                )),
                            };
                        }
                        // Every key of the source: what another node read of this artifact.
                        if let Some((keys, hashes)) = reads.get(&source_id, &oref.path) {
                            return Ok((oref.path.clone(), keys.len(), keys, hashes));
                        }
                        let text = source_text(oref, source_name)?;
                        let shared = match barca_model::keyed::read_source(&text) {
                            Ok(SourceKeys::List(keys)) => (Arc::new(keys), None),
                            Ok(SourceKeys::Keyed(keys, hashes)) => {
                                (Arc::new(keys), Some(Arc::new(hashes)))
                            }
                            Err(why) => return Err(source_unreadable(source_name, &why)),
                        };
                        reads.put(&source_id, &oref.path, &shared);
                        Ok((oref.path.clone(), shared.0.len(), shared.0, shared.1))
                    });
                match entry {
                    Err(why) => {
                        failure = Some(why.clone());
                        break;
                    }
                    Ok((path, count, keys, hashes)) => {
                        if one_dim {
                            only = Some((dim.clone(), source_id.clone(), path.clone()));
                        }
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
            let batched = dag.get_node(&base).is_some_and(|n| n.decl.batch.is_some());
            // The positions of the keys, when another node has remembered them for the same
            // keys in the same order.
            let known_order = only
                .as_ref()
                .filter(|_| batched)
                .and_then(|(dim, id, path)| reads.order(id, path, dim, dim_values.get(dim)?));
            let remember = only.filter(|_| batched && known_order.is_none());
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
            if let Some(order) = known_order {
                step_keyed.order = Some(order);
            } else if batched {
                step_keyed.remember_order(&pks);
                // One dimension: the keys are in the order of its values.
                if let (Some((dim, id, path)), Some(order)) = (remember, &step_keyed.order)
                    && let Some(keys) = dim_values.get(&dim)
                {
                    reads.remember_order(&id, &path, &dim, keys, order);
                }
            }
            all_expanded_steps.push(StreamStep {
                step_id: barca_model::StepId::unpartitioned(step.step_id.base.clone()),
                kind: step.kind,
                invoke: step.invoke.clone(),
                inputs,
                pending_partitions: HashMap::new(),
                serializer: step.serializer.clone(),
                sinks: step.sinks.clone(),
                run_hashes: step.run_hashes.clone(),
                timeout_seconds: step.timeout_seconds,
                retries: step.retries,
                weight: step.weight,
                retry_backoff_seconds: step.retry_backoff_seconds,
                partition_range: None,
                partition_keys: pks,
                ranged_inputs: step.ranged_inputs.clone(),
                collected_inputs: step.collected_inputs.clone(),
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
            // The keys move into their chunks: no second copy of 200k keys.
            let mut keys = std::mem::take(&mut step.partition_keys).into_iter();
            for chunk_size in chunk_sizes(total_pks, pool_size) {
                let chunk: Vec<barca_model::PartitionKey> =
                    keys.by_ref().take(chunk_size).collect();
                work_units.push(vec![StreamStep {
                    step_id: step.step_id.clone(),
                    kind: step.kind,
                    invoke: step.invoke.clone(),
                    inputs: step.inputs.clone(),
                    pending_partitions: step.pending_partitions.clone(),
                    serializer: step.serializer.clone(),
                    sinks: step.sinks.clone(),
                    run_hashes: step.run_hashes.clone(),
                    timeout_seconds: step.timeout_seconds,
                    retries: step.retries,
                    weight: step.weight,
                    retry_backoff_seconds: step.retry_backoff_seconds,
                    partition_range: None,
                    partition_keys: chunk,
                    ranged_inputs: step.ranged_inputs.clone(),
                    collected_inputs: step.collected_inputs.clone(),
                    keyed: step.keyed.clone(),
                }]);
            }
        }
    }

    // Distribute work units across streams via bin-packing.
    let weights: Vec<usize> = work_units
        .iter()
        .map(|unit| {
            unit.iter()
                .map(|st| {
                    if st.partition_keys.is_empty() {
                        1
                    } else {
                        st.partition_keys.len()
                    }
                })
                .sum()
        })
        .collect();
    let (targets, num_streams) = pack_units(&weights, pool_size);
    let mut streams: Vec<Vec<StreamStep>> = vec![Vec::new(); num_streams];
    for (unit, target) in work_units.into_iter().zip(targets) {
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
    match provided_from(phase, all_outputs, running, &|_| false) {
        Ok(inputs) => inputs,
        Err(never) => match never {},
    }
}

/// [`build_provided_inputs`] where `all_outputs` does not hold every step there is: `known`
/// says whether a step (`f:up[k=a]`) exists with no output here. A prediction holds the
/// cached outputs only, so a key that reads its own key of a step predicted to run finds no
/// output of it; that is not a key the upstream lacks, and it reads no other key (#1386).
pub fn build_provided_inputs_known(
    phase: &Phase,
    all_outputs: &HashMap<String, OutputRef>,
    known: &dyn Fn(&str) -> bool,
) -> HashMap<String, ProvidedInput> {
    match provided_from(phase, all_outputs, &HashSet::new(), known) {
        Ok(inputs) => inputs,
        Err(never) => match never {},
    }
}

pub use crate::output_reader::OutputReader;

fn provide_single<R: OutputReader>(
    provided: &mut HashMap<String, ProvidedInput>,
    outputs: &R,
    id: &str,
) -> Result<bool, R::Error> {
    if matches!(provided.get(id), Some(ProvidedInput::Single(_))) {
        return Ok(true);
    }
    let Some(output) = outputs.single(id)? else {
        return Ok(false);
    };
    provided
        .entry(id.to_owned())
        .or_insert(ProvidedInput::Single(output));
    Ok(true)
}

/// Resolve a phase against its completed outputs. A running producer can supply exact
/// keys, but its current prefix cannot satisfy a whole-input read. `known` says whether a
/// step with no output in `outputs` exists all the same ([`build_provided_inputs_known`]).
pub fn provided_from<R: OutputReader>(
    phase: &Phase,
    outputs: &R,
    running: &HashSet<String>,
    known: &dyn Fn(&str) -> bool,
) -> Result<HashMap<String, ProvidedInput>, R::Error> {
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

            for (upstream_id, collected) in step.reads() {
                // Direct base match.
                if provide_single(&mut provided, outputs, upstream_id)? {
                    continue;
                }
                // A `collect()` reads every key of its upstream, also when the step has the
                // same keys: no key of its own is looked for, which handed each key its own
                // key's value in place of the list (#1411).
                // Partition-aligned match (old-style: step_id has partition suffix).
                if !collected
                    && !suffix.is_empty()
                    && provide_single(&mut provided, outputs, &format!("{upstream_id}{suffix}"))?
                {
                    continue;
                }
                // Late expansion: step has partition_keys — provide all aligned upstream
                // outputs so the worker can resolve per-partition inputs. Each key is decided
                // on its own: a key with no aligned upstream output reads the upstream's
                // whole result below, also when another key of its chunk is aligned. The keys
                // are cut into chunks by pool size, so deciding by chunk left such a key
                // with no input at all whenever its chunk held an aligned key (#1386).
                if !collected && !step.partition_keys.is_empty() {
                    let mut every_key_aligned = true;
                    for pk in &step.partition_keys {
                        let aligned = format!("{upstream_id}[{}]", pk.suffix());
                        every_key_aligned &=
                            provide_single(&mut provided, outputs, &aligned)? || known(&aligned);
                    }
                    if every_key_aligned {
                        continue;
                    }
                }
                // The upstream's whole result: a `collect()` fan-in, whatever the consumer's
                // keys, or a key the upstream does not have. Gather all partition-suffixed
                // outputs for this base id.
                if in_phase.contains(upstream_id.as_str()) || running.contains(upstream_id) {
                    continue;
                }
                if provided.contains_key(upstream_id) {
                    continue;
                }
                // A node with no key at all (its `partitions_from` source returned none) is an
                // empty list: to an unpartitioned reader, and to each key of a partitioned
                // one, none of which it has (#1386). The upstream is over by now (it is
                // neither in this phase nor running), so no output means no key.
                let collected = outputs.collected(upstream_id)?;
                provided
                    .entry(upstream_id.clone())
                    .or_insert(ProvidedInput::Collected(collected.into()));
            }
        }
    }

    Ok(provided)
}

/// Upstream ids that every consumer in this phase reads by range
/// ([`StreamStep::ranged_inputs`]; for Python, `duckdb.DuckDBPyRelation` and `pl.LazyFrame`).
/// One eager consumer needs the whole artifact, so its upstream is left out, and so does a
/// lazy reader with no remote reader (a `pyarrow` dataset): it must also be fetched first.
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
            if step.ranged_inputs.contains(param) {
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
