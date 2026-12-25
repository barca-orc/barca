//! Recomputing a cached step whose artifact is gone (#252).
//!
//! A cache hit is a row in the metadata DB; the artifact it names can be deleted behind barca's
//! back (a disk cleanup, a container restarted without a volume, `rm -r .barca/artifacts`). The
//! rule, shared by a real run and `--dry-run` / `barca status`:
//!
//! - A missing artifact matters only when something is about to **read** it: a step that is
//!   going to run takes it as an input, a `partitions_from` step is expanded from it, or it is
//!   the output the command returns (see [`requested`]). Anything else, a pruned intermediate
//!   or an asset at the end of the pipeline that is not returned, stays cached and costs
//!   nothing.
//! - "Missing" means not on this machine's disk and not in the artifact store. For a row
//!   recorded in the store, the readable copy is its local mirror; the store is asked only when
//!   the mirror is absent. With a store, nothing is recomputed unless the store itself is known
//!   to be there (see [`lost`]): a store that is gone, misnamed or unreachable is a failed run,
//!   never a reason to compute everything again and write it somewhere new.
//! - The step that produced a needed, missing artifact is run again, with reason
//!   `artifact_missing`. Its run hash is unchanged, so the artifact lands at the same path and
//!   nothing downstream is invalidated. Its own inputs are subject to the same rule.
//!
//! `execution::execute` applies it where a phase's inputs are made available;
//! `predict::explain_dag` predicts it with [`predict_recomputes`].

use crate::cache::RunReason;
use barca_compile::dispatch::build_provided_inputs_known;
use barca_compile::planner::{
    ExecutionPlan, Phase, PhaseReason, StreamStep, WorkerStream, returned_step,
};
use barca_model::model::NodeKind;
use barca_model::step_result::{OutputRef, ProvidedInput};
use barca_model::step_status::StepStatus;
use barca_store::results::{ExplainSummary, PartitionSummary, StepReport};
use barca_store::store_sync::StoreSync;
use barca_store::transfer::ArtifactLayout;
use std::collections::{HashMap, HashSet};

/// What a run does next (see the loop in `execution::execute`).
pub enum Work<'p> {
    /// A phase of the plan, or the steps of one whose inputs are done (#1192): expand its
    /// partitions, decide each step, run what is not cached.
    Planned(std::borrow::Cow<'p, Phase>),
    /// Steps already decided to run, waiting for an input to be computed again.
    Ready(Phase),
    /// Expand a reader domain before deciding its keys as their inputs settle.
    ExpandDomains(std::borrow::Cow<'p, Phase>),
    /// Cached outputs (by id) whose artifact is missing and needed: run their steps again.
    Recompute(Vec<String>),
    /// Cached outputs (by id) of steps with `@sink`s: republish each sink that holds another
    /// run hash's output (`barca_db::sink_publications`).
    Republish(Vec<String>),
    /// Every phase is done: check the output the command returns.
    Returned,
}

// Whether an artifact can be read from this machine as it is: the store's own question, asked
// here for every cache hit of a phase.
pub(crate) use barca_store::store_sync::on_disk;

/// `test` of every item, in order. A handful is done in place; many are spread over a few
/// threads, because each test is a file lookup and a partitioned asset has one per key.
pub(crate) fn flags<T: Sync>(items: &[T], test: impl Fn(&T) -> bool + Sync) -> Vec<bool> {
    const SERIAL_BELOW: usize = 512;
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(8));
    if items.len() < SERIAL_BELOW || threads < 2 {
        return items.iter().map(test).collect();
    }
    let chunk = items.len().div_ceil(threads);
    let test = &test;
    std::thread::scope(|scope| {
        let workers: Vec<_> = items
            .chunks(chunk)
            .map(|part| scope.spawn(move || part.iter().map(test).collect::<Vec<bool>>()))
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().expect("a file lookup does not panic"))
            .collect()
    })
}

/// The base node id of a step or output id (`p.py:a[k=1]` -> `p.py:a`).
pub fn base_of(id: &str) -> &str {
    id.split('[').next().unwrap_or(id)
}

/// The base ids of the outputs a command returns to its caller: its targets, or with no target
/// the one asset whose value is the run's `final_output`. Their artifacts are needed even
/// though no step reads them. Every other asset at the end of a pipeline is treated like a
/// pruned intermediate.
pub fn requested(plan: &ExecutionPlan, target_ids: &[&str]) -> HashSet<String> {
    if !target_ids.is_empty() {
        return target_ids.iter().map(|id| id.to_string()).collect();
    }
    returned_step(plan)
        .filter(|st| st.kind == NodeKind::Asset)
        .map(|st| st.step_id.base_id().to_string())
        .into_iter()
        .collect()
}

/// The paths a phase's provided inputs are read from.
pub fn input_paths(provided: &HashMap<String, ProvidedInput>) -> Vec<String> {
    provided
        .values()
        .flat_map(|p| match p {
            ProvidedInput::Single(o) => std::slice::from_ref(o),
            ProvidedInput::Collected(v) => v.as_slice(),
        })
        .map(|o| o.path.clone())
        .collect()
}

/// The ids of the outputs a step produces: its own, or one per partition key.
pub fn output_ids(step: &StreamStep) -> Vec<String> {
    if step.partition_keys.is_empty() {
        vec![step.step_id.display()]
    } else {
        step.partition_keys
            .iter()
            .map(|pk| pk.display_id(&step.step_id.base))
            .collect()
    }
}

/// Remove from `phase` every step for which `blocked` names a failed step upstream of it
/// (given the step's base id), calling `dropped` with the step and that upstream. Streams left
/// empty are removed. Used when several targets keep going around a failure.
pub fn drop_blocked<'a>(
    phase: &mut Phase,
    blocked: impl Fn(&str) -> Option<&'a str>,
    mut dropped: impl FnMut(&StreamStep, &'a str),
) {
    for stream in &mut phase.streams {
        stream
            .steps
            .retain(|st| match blocked(st.step_id.base_id()) {
                Some(upstream) => {
                    dropped(st, upstream);
                    false
                }
                None => true,
            });
    }
    phase.streams.retain(|s| !s.steps.is_empty());
}

/// The ids (sorted) of the outputs among `outputs` that are at one of `paths` and that
/// `is_cached` says were served from cache: the steps to run again when those paths are gone.
pub(crate) fn outputs_at(
    paths: &HashSet<&str>,
    outputs: &HashMap<String, OutputRef>,
    mut is_cached: impl FnMut(&str) -> bool,
) -> Vec<String> {
    if paths.is_empty() {
        return Vec::new();
    }
    let mut ids: Vec<String> = outputs
        .iter()
        .filter(|(id, o)| paths.contains(o.path.as_str()) && is_cached(id))
        .map(|(id, _)| id.clone())
        .collect();
    ids.sort();
    ids
}

/// The steps a run served from cache, kept so that one can be run again if its artifact turns
/// out to be missing when something needs it.
///
/// Remembering a step costs nothing beyond keeping it: the lookup table by output id is built
/// only when something is first looked up, so a run that recovers nothing never pays for it,
/// and one that does pays once per step, not once per lookup.
#[derive(Default)]
pub struct CachedSteps {
    /// The planned steps served from cache (a partitioned node is planned as several steps,
    /// each holding some of its keys).
    steps: Vec<StreamStep>,
    /// Output id -> (index into `steps`, index of the partition key when expanded by key),
    /// for the first `indexed` steps.
    index: HashMap<String, (usize, Option<usize>)>,
    indexed: usize,
}

impl CachedSteps {
    /// Remember a step that was served from cache, wholly or for some of its partition keys.
    pub fn remember(&mut self, step: StreamStep) {
        self.steps.push(step);
    }

    /// Bring the lookup table up to date with the steps remembered since it was last used.
    fn reindex(&mut self) {
        for (slot, step) in self.steps.iter().enumerate().skip(self.indexed) {
            if step.partition_keys.is_empty() {
                self.index.insert(step.step_id.display(), (slot, None));
            } else {
                for (key, pk) in step.partition_keys.iter().enumerate() {
                    self.index
                        .insert(pk.display_id(&step.step_id.base), (slot, Some(key)));
                }
            }
        }
        self.indexed = self.steps.len();
    }

    /// Whether the step that produced output `id` is remembered.
    pub(crate) fn knows(&mut self, id: &str) -> bool {
        self.reindex();
        self.index.contains_key(id)
    }

    /// Of the cached outputs `ids`, those whose step reads none of the others. Run these
    /// first: a step never shares a phase with the producer of one of its inputs, so each
    /// reads complete inputs (a `collect()` consumer would otherwise be handed only the keys
    /// that were still cached).
    pub fn first_layer(&mut self, ids: &[String]) -> Vec<String> {
        self.reindex();
        let bases: HashSet<&str> = ids.iter().map(|id| base_of(id)).collect();
        let first: Vec<String> = ids
            .iter()
            .filter(|id| {
                let own = base_of(id);
                self.index.get(id.as_str()).is_none_or(|(slot, _)| {
                    !self.steps[*slot]
                        .inputs
                        .values()
                        .map(|up| base_of(up))
                        .any(|up| up != own && bases.contains(up))
                })
            })
            .cloned()
            .collect();
        // A DAG always has such a step; never return nothing for something.
        if first.is_empty() {
            ids.to_vec()
        } else {
            first
        }
    }

    /// A phase that runs again exactly the steps that produced `ids`: one stream per node, a
    /// partitioned node with only the keys named. Ids that are not remembered are left out;
    /// `None` when that leaves nothing.
    pub fn phase_for(&mut self, ids: &[String]) -> Option<Phase> {
        self.reindex();
        let mut order: Vec<&str> = Vec::new();
        let mut steps: HashMap<&str, StreamStep> = HashMap::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for id in ids {
            let Some(&(slot, key)) = self.index.get(id.as_str()) else {
                continue;
            };
            if !seen.insert(id.as_str()) {
                continue;
            }
            let found = &self.steps[slot];
            let Some(key) = key else {
                // Not expanded by key: the step is its own unit of work.
                order.push(id.as_str());
                steps.insert(id.as_str(), found.clone());
                continue;
            };
            let step = steps.entry(base_of(id)).or_insert_with(|| {
                order.push(base_of(id));
                // Everything but the keys, which are copied one at a time below.
                StreamStep {
                    step_id: found.step_id.clone(),
                    kind: found.kind,
                    invoke: found.invoke.clone(),
                    inputs: found.inputs.clone(),
                    pending_partitions: found.pending_partitions.clone(),
                    serializer: found.serializer.clone(),
                    sinks: found.sinks.clone(),
                    run_hashes: HashMap::new(),
                    timeout_seconds: found.timeout_seconds,
                    retries: found.retries,
                    weight: found.weight,
                    retry_backoff_seconds: found.retry_backoff_seconds,
                    partition_range: None,
                    partition_keys: Vec::new(),
                    ranged_inputs: found.ranged_inputs.clone(),
                    collected_inputs: found.collected_inputs.clone(),
                    keyed: found.keyed.clone(),
                }
            });
            step.partition_keys.push(found.partition_keys[key].clone());
            if let Some(h) = found.run_hashes.get(id) {
                step.run_hashes.insert(id.clone(), h.clone());
            }
        }
        if order.is_empty() {
            return None;
        }
        Some(Phase {
            reason: PhaseReason::Initial,
            streams: order
                .into_iter()
                .enumerate()
                .map(|(i, key)| WorkerStream {
                    stream_id: format!("recompute-{i}"),
                    steps: vec![steps.remove(key).expect("inserted with its order entry")],
                })
                .collect(),
        })
    }
}

/// Real run: the cached outputs among `check` (artifact paths) that have to be computed again
/// because their artifact cannot be read here: it is not on this disk and, for a result
/// recorded in the artifact store, not in the store either. The store is asked only about
/// `fetch`, which are downloaded as a side effect; any other store-backed artifact is taken to
/// be there, so nothing is downloaded that no one reads.
///
/// With a store, an artifact counts as missing only when the store itself answers: before
/// anything is recomputed the store is confirmed to be there and listable (once per run). A
/// store that is gone, misnamed or unreachable is an error, as is any fetch that fails for
/// another reason; the run then fails without computing or uploading anything on its account.
pub async fn lost<S: AsRef<str>>(
    store: &mut Option<StoreSync>,
    check: &[S],
    fetch: &[S],
    pb: Option<&indicatif::ProgressBar>,
    all_outputs: &HashMap<String, OutputRef>,
    cached_ids: &HashSet<String>,
    cached_steps: &mut CachedSteps,
) -> Result<Vec<String>, String> {
    // A store can still need to fetch inputs when there are no cached steps to requeue.
    if cached_ids.is_empty() {
        if let Some(s) = store.as_mut() {
            s.ensure_local(fetch.iter().map(AsRef::as_ref), pb).await?;
            s.take_missing();
        }
        return Ok(Vec::new());
    }
    let separate_store = store.is_some();
    let in_store = |path: &str| store.as_ref().is_some_and(|s| s.holds(path));
    let local: Vec<&str> = check
        .iter()
        .map(AsRef::as_ref)
        .filter(|path| !in_store(path))
        .collect();
    let here = flags(&local, |path| on_disk(path, separate_store));
    let mut gone: HashSet<&str> = local
        .into_iter()
        .zip(here)
        .filter(|(_, here)| !here)
        .map(|(path, _)| path)
        .collect();
    let missing_from_store = match store.as_mut() {
        Some(s) => {
            s.ensure_local(fetch.iter().map(AsRef::as_ref), pb).await?;
            s.take_missing()
        }
        None => Vec::new(),
    };
    gone.extend(missing_from_store.iter().map(String::as_str));
    if gone.is_empty() {
        return Ok(Vec::new());
    }
    let mut lost: Vec<_> = cached_ids
        .iter()
        .filter(|id| {
            all_outputs
                .get(*id)
                .is_some_and(|o| gone.contains(o.path.as_str()))
        })
        .filter(|id| cached_steps.knows(id))
        .cloned()
        .collect();
    lost.sort_unstable();
    if !lost.is_empty()
        && let Some(s) = store.as_mut()
    {
        s.confirm_present(&lost).await?;
    }
    Ok(lost)
}

/// The stderr lines that say which cached results are computed again because their artifact
/// is missing: one per node, naming one path. A result the cache size limit evicted (its path
/// is in `evicted`) says so instead (RFC-0012).
pub fn recompute_warnings(lost: &[(String, String)], evicted: &HashSet<String>) -> Vec<String> {
    let mut nodes: Vec<(&str, &str, usize, bool)> = Vec::new();
    let mut slot: HashMap<(&str, bool), usize> = HashMap::new();
    for (id, path) in lost {
        let base = base_of(id);
        let was_evicted = evicted.contains(path);
        match slot.get(&(base, was_evicted)) {
            Some(&i) => nodes[i].2 += 1,
            None => {
                slot.insert((base, was_evicted), nodes.len());
                nodes.push((base, path, 1, was_evicted));
            }
        }
    }
    nodes
        .into_iter()
        .map(|(base, path, count, was_evicted)| {
            let others = match count - 1 {
                0 => String::new(),
                n => format!(" (and {n} more of its partitions)"),
            };
            if was_evicted {
                format!(
                    "[barca] {base}: its cached result{others} was evicted to stay under the \
                     cache limit; computing it again"
                )
            } else {
                format!(
                    "[barca] warning: {base}: the artifact of its cached result is missing: \
                     {path}{others}. Computing it again."
                )
            }
        })
        .collect()
}

/// Dry run: whether the artifact of cached output `oref` would be found missing by a run.
///
/// A dry run does not contact a remote artifact store: a result recorded in one counts as
/// available whether or not its local copy is here, so a real run that finds the object gone
/// computes a step the dry run reported as cached. A store that is a directory is looked at,
/// and as in a real run its artifact is missing only if the store directory itself is there.
pub(crate) fn predicted_gone(oref: &OutputRef, layout: Option<&ArtifactLayout>) -> bool {
    match layout.and_then(|l| l.local_for(&oref.path).map(|mirror| (l, mirror))) {
        // Recorded in the store: read from its local mirror, or fetched from the store.
        Some((layout, mirror)) => {
            !mirror.is_file()
                && barca_store::transfer::local_path(&oref.path)
                    .is_some_and(|stored| !stored.exists())
                && barca_store::transfer::local_path(layout.store_root())
                    .is_some_and(|root| root.is_dir())
        }
        None => !on_disk(&oref.path, layout.is_some()),
    }
}

/// Dry run: the cached steps a run would compute again because it reads one of the artifacts at
/// `needed` and finds it missing (and, for each such step, what it reads in turn). Their report
/// lines become `run` with reason `artifact_missing`, and they leave `all_outputs`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn predict_recomputes(
    needed: Vec<String>,
    cached_steps: &mut CachedSteps,
    all_outputs: &mut HashMap<String, OutputRef>,
    layout: Option<&ArtifactLayout>,
    cache: Option<&crate::cache::CacheReader>,
    steps: &mut [StepReport],
    summary: &mut ExplainSummary,
    pins: &HashMap<String, crate::freshness::Pin>,
    decided: &HashMap<String, String>,
) -> Result<(), barca_model::BarcaError> {
    let gone = |oref: &&OutputRef| predicted_gone(oref, layout);
    // Each lost output's path is taken as it leaves `all_outputs`: copying every path first
    // cost a string per output per phase, 200k for a 200k-key node.
    let lost = lose(cached_steps, all_outputs, needed, gone, &|id| {
        decided.contains_key(id)
    });
    if let Some((id, _)) = lost
        .iter()
        .find(|(id, _)| pins.get(id).is_some_and(|pin| pin.user.is_some()))
    {
        return Err(barca_model::BarcaError::Usage(crate::freshness::pin_lost(
            id,
        )));
    }
    // Which of them the cache size limit deleted: asked about these paths only. Reading every
    // evicted path up front cost half a second per dry run with 283k of them.
    let evicted = match cache {
        Some(cache) if !lost.is_empty() => {
            let paths: Vec<&str> = lost.iter().map(|(_, path)| path.as_str()).collect();
            barca_db::db::evicted_among_on(cache.conn(), &paths).await
        }
        _ => HashSet::new(),
    };
    for (id, path) in lost {
        let was_evicted = evicted.contains(&path);
        if mark_recomputed(steps, &id, true, was_evicted) {
            summary.cached = summary.cached.saturating_sub(1);
            summary.will_run += 1;
        }
    }
    Ok(())
}

/// Dry run: the cached outputs that a run reading `needed` (artifact paths) would find missing
/// and compute again, followed through the inputs of each step it would then run. They are
/// removed from `outputs`, which holds the cached outputs only. `gone` says whether the
/// artifact of an output is unavailable.
#[cfg(test)]
pub(crate) fn predict_lost(
    cached: &mut CachedSteps,
    outputs: &mut HashMap<String, OutputRef>,
    needed: &[String],
    gone: impl Fn(&&OutputRef) -> bool + Sync,
) -> Vec<String> {
    lose(cached, outputs, needed.to_vec(), gone, &|_| false)
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

/// [`predict_lost`], with the artifact path each lost output had.
fn lose(
    cached: &mut CachedSteps,
    outputs: &mut HashMap<String, OutputRef>,
    needed: Vec<String>,
    gone: impl Fn(&&OutputRef) -> bool + Sync,
    // Whether a step exists with no output in `outputs`: one predicted to run.
    known: &dyn Fn(&str) -> bool,
) -> Vec<(String, String)> {
    let mut lost: Vec<(String, String)> = Vec::new();
    let mut needed: HashSet<String> = needed.into_iter().collect();
    loop {
        if needed.is_empty() {
            return lost;
        }
        let mut read = outputs
            .values()
            .filter(|output| needed.contains(&output.path));
        let mut gone_paths = HashSet::new();
        loop {
            let batch: Vec<_> = read.by_ref().take(1024).collect();
            if batch.is_empty() {
                break;
            }
            let missing = flags(&batch, &gone);
            for (output, missing) in batch.into_iter().zip(missing) {
                if missing {
                    gone_paths.insert(output.path.as_str());
                }
            }
        }
        let layer = outputs_at(&gone_paths, outputs, |_| true);
        if layer.is_empty() {
            return lost;
        }
        let recover = cached.phase_for(&layer);
        for id in layer {
            let output = outputs
                .remove(&id)
                .expect("selected from completed outputs");
            lost.push((id, output.path));
        }
        // What the steps now due to run read is needed in turn.
        needed = recover
            .map(|phase| {
                input_paths(&build_provided_inputs_known(&phase, outputs, known))
                    .into_iter()
                    .collect()
            })
            .unwrap_or_default();
    }
}

/// Change the report line of the step that produced cached output `id` to say that it is run
/// again because its artifact is missing (`evicted`: because the cache size limit deleted it).
/// `dry` selects the vocabulary, as in a report: a dry run says `run`, a real run says `ran`.
/// Returns false when no cached line matches.
pub fn mark_recomputed(reports: &mut [StepReport], id: &str, dry: bool, evicted: bool) -> bool {
    let base = base_of(id);
    let key = id
        .split_once('[')
        .map(|(_, rest)| rest.strip_suffix(']').unwrap_or(rest));
    let run = if dry { "run" } else { StepStatus::Ran.as_str() };
    let verdict = |r: &mut StepReport, word: &str| {
        if dry {
            r.action = Some(word.to_string());
        } else {
            r.status = Some(word.to_string());
        }
    };
    let reason = if evicted {
        RunReason::Evicted
    } else {
        RunReason::ArtifactMissing
    };

    // A node expanded by partition key is one line with counts.
    let by_key =
        |r: &&mut StepReport| r.id == base && r.partitions.as_ref().is_some_and(|p| p.cached > 0);
    if let Some(key) = key
        && let Some(r) = reports.iter_mut().find(by_key)
    {
        let p: &mut PartitionSummary = r.partitions.as_mut().expect("matched on its partitions");
        p.cached -= 1;
        p.will_run += 1;
        p.will_run_keys = barca_store::results::key_preview(
            std::mem::take(&mut p.will_run_keys)
                .into_iter()
                .chain([key.to_string()]),
        );
        let word = if p.cached == 0 {
            run
        } else {
            StepStatus::Partial.as_str()
        };
        if r.reason.is_none() {
            r.reason = Some(reason.code().to_string());
            r.detail = Some(reason.detail());
        }
        verdict(r, word);
        return true;
    }

    let cached_line = |r: &&mut StepReport| {
        let said = if dry { &r.action } else { &r.status };
        r.id == base && r.partitions.is_none() && StepStatus::Cached.is(said.as_deref())
    };
    let Some(r) = reports.iter_mut().find(cached_line) else {
        return false;
    };
    r.reason = Some(reason.code().to_string());
    r.detail = Some(reason.detail());
    r.artifact = None;
    // It is computed in this run after all, so it does reflect a refresh upstream of it.
    r.warning = None;
    verdict(r, run);
    true
}

/// [`mark_recomputed`] for `count` more keys of `base` at once, after the first of them was
/// marked on its own: the lines of the node (one per chunk of its keys) give up `count`
/// cached keys in their order, as that many calls would take them, and `keys` (the least of
/// those keys, at most as many as a line lists) join the keys the first such line lists. The
/// node's line once its chunks are merged ([`crate::cache::merge_partition_reports`]) is the
/// one those calls leave. Returns how many keys a line gave up.
pub(crate) fn mark_recomputed_keys(
    reports: &mut [StepReport],
    base: &str,
    count: usize,
    keys: &[String],
    evicted: bool,
) -> usize {
    let reason = if evicted {
        RunReason::Evicted
    } else {
        RunReason::ArtifactMissing
    };
    let mut left = count;
    let mut keys = Some(keys);
    for r in reports.iter_mut().filter(|r| r.id == base) {
        if left == 0 {
            break;
        }
        let Some(p) = r.partitions.as_mut().filter(|p| p.cached > 0) else {
            continue;
        };
        let taken = left.min(p.cached);
        p.cached -= taken;
        p.will_run += taken;
        left -= taken;
        if let Some(keys) = keys.take() {
            p.will_run_keys = barca_store::results::key_preview(
                std::mem::take(&mut p.will_run_keys)
                    .into_iter()
                    .chain(keys.iter().cloned()),
            );
        }
        let word = if p.cached == 0 {
            "run"
        } else {
            StepStatus::Partial.as_str()
        };
        if r.reason.is_none() {
            r.reason = Some(reason.code().to_string());
            r.detail = Some(reason.detail());
        }
        r.action = Some(word.to_string());
    }
    count - left
}

#[cfg(test)]
mod tests;
