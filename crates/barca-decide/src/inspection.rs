//! Compact status predictions for fully validated aligned chains. Uncertain evidence takes
//! the ordinary predictor, including remote storage, held nodes and explicit key listings.
//!
//! A valid proof says every key of a node is cached; whether its artifact is still on this
//! disk is asked here, by the rule of [`crate::recover`]: a missing artifact matters only when
//! something reads it. So the artifacts checked are those of the nodes whose results the
//! command returns ([`requested`]), one page of keys at a time, and of the same keys of what
//! a step computed again would read in turn ([`follow`]). The keys found missing are marked
//! on the report as the predictor marks them ([`crate::recover::mark_recomputed`]); nothing
//! is held for the keys that are there (#656).
use crate::{
    cache::CacheReader,
    evidence::{self, Proof},
    recover::{base_of, mark_recomputed, on_disk},
};
use barca_db::db;
use barca_model::{
    BarcaError,
    config::ResolvedConfig,
    dag::Dag,
    model::{Freshness, NodeKind},
};
use barca_store::results::{ExplainResult, ExplainSummary, PartitionSummary, StepReport};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    io::Read,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

// Fixed expiry, never extended on a hit. Only a digest per validated node is retained.
// This avoids re-statting every selected file after an unchanged observation. The server's
// status lifetime adds at most 25 seconds to this five-second local check lifetime.
static AVAILABLE: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();
const AVAILABILITY_AGE: Duration = Duration::from_secs(5);

fn error(e: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("inspection evidence: {e}"))
}

/// Threads that check one page of artifact paths. A cold status read of a large partitioned
/// node is one `stat` per key; on one thread that was most of the read (#656), and the
/// filesystem answers several at once.
const FILE_CHECKERS: usize = 16;

/// Which of a page's artifacts are not on this disk ([`on_disk`], the test a run makes
/// before it reads one), in the page's order, checked on up to [`FILE_CHECKERS`] threads.
fn gone(page: &[(String, String)]) -> Vec<(String, String)> {
    let missing = |part: &[(String, String)]| -> Vec<(String, String)> {
        part.iter()
            .filter(|(_, path)| !on_disk(path, false))
            .cloned()
            .collect()
    };
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(FILE_CHECKERS);
    if threads < 2 || page.len() < 64 {
        return missing(page);
    }
    let chunk = page.len().div_ceil(threads);
    std::thread::scope(|scope| {
        let workers: Vec<_> = page
            .chunks(chunk)
            .map(|part| scope.spawn(move || missing(part)))
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().expect("a file lookup does not panic"))
            .collect()
    })
}

/// The base ids of the nodes whose results the command returns, as the predictor names them
/// ([`crate::recover::requested`]): the targets, or with none the last planned asset. Their
/// artifacts are read even though no step reads them.
fn requested(dag: &Dag, cfg: &ResolvedConfig, resolved: &[(String, String)]) -> HashSet<String> {
    let target_ids: Vec<&str> = resolved.iter().map(|(_, id)| id.as_str()).collect();
    if !target_ids.is_empty() {
        return target_ids.into_iter().map(str::to_owned).collect();
    }
    let config = barca_compile::planner::ResourceConfig {
        pool_size: crate::sizing::sizing_for(cfg, None).pool_size,
        concurrency_groups: HashMap::new(),
    };
    let plan = barca_compile::targets::plan_for_targets(dag, &[], &config, "status", None);
    crate::recover::requested(&plan, &[])
}

/// What a missing artifact of the `requested` nodes makes a run compute again, in the order
/// the predictor finds them ([`crate::recover`]'s layers: the outputs read and gone, then
/// what the steps now due to run read and find gone, each layer in id order), with each
/// one's path. `first` is the first layer: the keys of the requested nodes whose artifact is
/// gone. A step computed again reads the same key of each partitioned input, so one page of
/// lookups per layer is all this asks; `None` when the node reads an input another way (a
/// `collect()`, another dimension) or the record has no result for a key it reads, and the
/// full predictor answers.
async fn follow(
    dag: &Dag,
    cache: &CacheReader,
    generation: i64,
    proofs: &HashMap<String, Proof>,
    mut first: Vec<(String, String)>,
) -> Result<Option<Vec<(String, String)>>, BarcaError> {
    first.sort();
    let mut lost: Vec<(String, String)> = Vec::new();
    let mut seen: HashSet<String> = first.iter().map(|(id, _)| id.clone()).collect();
    let mut layer = first;
    while !layer.is_empty() {
        let mut read: std::collections::BTreeSet<String> = Default::default();
        for (id, _) in &layer {
            let base = base_of(id);
            let Some(node) = dag.get_node(base) else {
                return Ok(None);
            };
            if !node.resolved_collected.is_empty() {
                return Ok(None);
            }
            let key = &id[base.len()..];
            for up in node.resolved_inputs.values() {
                let up = base_of(up);
                let Some(above) = dag.get_node(up) else {
                    return Ok(None);
                };
                // A sensor is polled, never served from the cache: nothing of it is lost.
                if above.kind() == NodeKind::Sensor {
                    continue;
                }
                if !above.decl.partitions.keys().eq(node.decl.partitions.keys()) {
                    return Ok(None);
                }
                let above_id = format!("{up}{key}");
                if !seen.contains(&above_id) {
                    read.insert(above_id);
                }
            }
        }
        lost.append(&mut layer);
        for id in read {
            let Some(proof) = proofs.get(base_of(&id)) else {
                return Ok(None);
            };
            let Some(path) =
                db::freshness_proofs::inspect_path(cache.conn(), &id, generation, &proof.selected)
                    .await
                    .map_err(error)?
            else {
                return Ok(None);
            };
            if !cache.allows_artifact(&path) {
                return Ok(None);
            }
            if !on_disk(&path, false) {
                seen.insert(id.clone());
                layer.push((id, path));
            }
        }
    }
    Ok(Some(lost))
}

fn source_matches(proof: &Proof) -> bool {
    let (Some(source), Some(output), Some(hash)) =
        (&proof.source, &proof.output, &proof.output_hash)
    else {
        return false;
    };
    if !source.valid() || !source.matches(&output.path, Some(hash)) {
        return false;
    }
    let Ok(mut file) = std::fs::File::open(&output.path) else {
        return false;
    };
    let mut digest = Sha256::new();
    let mut buffer = [0; 65536];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => digest.update(&buffer[..n]),
            Err(_) => return false,
        }
    }
    barca_model::hash::hex(&digest.finalize()) == *hash
}

pub async fn explain(
    dag: &Dag,
    cfg: &ResolvedConfig,
    targets: &[String],
) -> Result<Option<ExplainResult>, BarcaError> {
    if cfg.remote_artifacts()
        || cfg.ledger.is_some()
        || !std::path::Path::new(&cfg.db_path).exists()
    {
        return Ok(None);
    }
    let resolved = barca_compile::targets::resolve_targets(dag, targets, "status")?;
    let ids: HashSet<String> = if targets.is_empty() {
        dag.topo_order().into_iter().map(str::to_owned).collect()
    } else {
        resolved
            .iter()
            .flat_map(|(_, id)| dag.subgraph(id))
            .map(str::to_owned)
            .collect()
    };
    let signatures = evidence::signatures(dag, &ids);
    let cache = CacheReader::for_config(cfg).await?;
    // A database an earlier release wrote has no revision table (a read never migrates
    // it): no evidence, and the full predictor answers.
    let Ok(revision) = db::freshness_proofs::revision(cache.conn()).await else {
        return Ok(None);
    };
    let namespace = evidence::key(cfg, revision);
    let requested = requested(dag, cfg, &resolved);
    // The keys of the requested nodes whose artifact is not on this disk.
    let mut missing: Vec<(String, String)> = Vec::new();
    let mut proofs: HashMap<String, Proof> = HashMap::new();
    let mut generation = None;
    let mut steps = Vec::new();
    for id in dag.order_for(ids.iter().map(String::as_str)) {
        let node = dag.get_node(id).unwrap();
        let partitioned = !node.decl.partitions.is_empty();
        if !matches!(node.kind(), NodeKind::Asset | NodeKind::Sensor)
            || (node.kind() == NodeKind::Asset && matches!(node.decl.freshness, Freshness::Manual))
            || crate::cache::is_cutoff(dag, id)
            || (node.kind() == NodeKind::Asset && (!partitioned || node.decl.partitions.len() != 1))
            || (node.kind() == NodeKind::Sensor && (partitioned || !dag.upstream(id).is_empty()))
        {
            return Ok(None);
        }
        let Some((current, text)) =
            db::freshness_proofs::read(cache.conn(), &format!("{namespace}:{id}"))
                .await
                .map_err(error)?
        else {
            return Ok(None);
        };
        if generation.is_some_and(|old| old != current) {
            return Ok(None);
        }
        generation = Some(current);
        let Ok(proof) = serde_json::from_str::<Proof>(&text) else {
            return Ok(None);
        };
        if proof.signature != signatures[id] {
            return Ok(None);
        }
        if node.kind() == NodeKind::Sensor {
            if !source_matches(&proof) {
                return Ok(None);
            }
            steps.push(StepReport {
                id: id.into(),
                kind: "sensor".into(),
                action: Some("run".into()),
                reason: Some("sensor".into()),
                run_hash: proof.run_hash.clone(),
                ..Default::default()
            });
        } else {
            // Proof publication validates the chain, but an unsupported upstream must not
            // silently supply membership. All upstream proofs were checked in topo order.
            if proof.count == 0 || dag.upstream(id).iter().any(|up| !proofs.contains_key(*up)) {
                return Ok(None);
            }
            let mut sources: Vec<_> = proofs
                .iter()
                .filter_map(|(id, proof)| proof.source.as_ref().map(|source| (id, source)))
                .collect();
            sources.sort_by_key(|(id, _)| *id);
            // Only a requested node's artifacts are looked at, so what was found for a node
            // while it was not requested says nothing about it once it is.
            let read = requested.contains(id);
            let digest = barca_model::hash::hex(&Sha256::digest(
                serde_json::to_vec(&(
                    std::fs::canonicalize(&cfg.db_path).map_err(error)?,
                    &cfg.local_artifact_dir,
                    cfg.remote_off,
                    id,
                    &text,
                    &sources,
                    read,
                ))
                .map_err(error)?,
            ));
            let available = AVAILABLE.get_or_init(Default::default);
            let hit = available
                .lock()
                .unwrap()
                .get(&digest)
                .is_some_and(|at| at.elapsed() < AVAILABILITY_AGE);
            if !hit {
                let started = Instant::now();
                let before = missing.len();
                if !db::freshness_proofs::inspect_paths(
                    cache.conn(),
                    id,
                    current,
                    proof.count,
                    &proof.selected,
                    |page| {
                        if !page.iter().all(|(_, path)| cache.allows_artifact(path)) {
                            return false;
                        }
                        // The record is read for every node (its keys are the proof's); the
                        // files only where something reads them.
                        if read {
                            missing.extend(gone(page));
                        }
                        true
                    },
                )
                .await
                .map_err(error)?
                {
                    return Ok(None);
                }
                barca_store::text::trace_since("inspection: selected artifacts", started);
                // Kept only when every artifact was there: a missing one is looked for again
                // on the next read, which is how it is found once it is back.
                if missing.len() == before {
                    let mut kept = available.lock().unwrap();
                    kept.retain(|_, at| at.elapsed() < AVAILABILITY_AGE);
                    if kept.len() >= 128 {
                        kept.clear();
                    }
                    kept.insert(digest, started);
                }
            }
            let mut sensors: Vec<_> = node
                .resolved_inputs
                .values()
                .map(String::as_str)
                .chain(
                    dag.partition_sources(id)
                        .into_iter()
                        .filter(|_| node.decl.inherited_partitions.is_empty()),
                )
                .filter(|up| {
                    dag.get_node(up)
                        .is_some_and(|n| n.kind() == NodeKind::Sensor)
                })
                .collect();
            sensors.sort();
            sensors.dedup();
            let note = sensors
                .iter()
                .map(|id| {
                    format!(
                        "assumes sensor '{}' returns the same value as its last run",
                        barca_compile::targets::short_name(id)
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            steps.push(StepReport {
                id: id.into(),
                kind: "asset".into(),
                detail: (!note.is_empty()).then_some(note),
                action: Some(barca_model::step_status::StepStatus::Cached.to_string()),
                // No reason, as the predictor reports a node whose keys are all cached: a
                // key computed again gives the line its reason ([`mark_recomputed`]).
                partitions: Some(PartitionSummary {
                    total: proof.count,
                    cached: proof.count,
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        proofs.insert(id.into(), proof);
    }
    // The keys a run would compute again because their artifact is gone, as the predictor
    // reports them: each leaves `cached` for `will_run`, and the first of a node says why.
    if !missing.is_empty() {
        let Some(generation) = generation else {
            return Ok(None);
        };
        let Some(lost) = follow(dag, &cache, generation, &proofs, missing).await? else {
            return Ok(None);
        };
        let paths: Vec<&str> = lost.iter().map(|(_, path)| path.as_str()).collect();
        let evicted = db::evicted_among_on(cache.conn(), &paths).await;
        for (id, path) in &lost {
            mark_recomputed(&mut steps, id, true, evicted.contains(path));
        }
    }
    // Recheck every proof, including cache-only selection changes at the same generation.
    for (id, proof) in &proofs {
        let Some((current, text)) =
            db::freshness_proofs::read(cache.conn(), &format!("{namespace}:{id}"))
                .await
                .map_err(error)?
        else {
            return Ok(None);
        };
        if Some(current) != generation
            || serde_json::from_str::<Proof>(&text).ok().as_ref() != Some(proof)
        {
            return Ok(None);
        }
    }
    // Refresh can invalidate eligibility without appending a materialization.
    if db::freshness_proofs::revision(cache.conn()).await.ok() != Some(revision) {
        return Ok(None);
    }
    let mut summary = ExplainSummary::default();
    for step in &steps {
        summary.add(step);
    }
    Ok(Some(ExplainResult {
        dry_run: true,
        command: "status".into(),
        target: match resolved.as_slice() {
            [(_, id)] => Some(barca_compile::targets::short_name(id).into()),
            _ => None,
        },
        targets: if resolved.len() > 1 {
            resolved
                .iter()
                .map(|(name, id)| {
                    let cone: HashSet<_> = dag.subgraph(id).into_iter().collect();
                    let mut summary = ExplainSummary::default();
                    for step in steps.iter().filter(|s| cone.contains(s.id.as_str())) {
                        summary.add(step);
                    }
                    let up_to_date = barca_store::results::up_to_date(
                        steps.iter().filter(|s| cone.contains(s.id.as_str())),
                    );
                    (
                        name.clone(),
                        barca_store::results::TargetPrediction {
                            summary,
                            up_to_date: Some(up_to_date),
                        },
                    )
                })
                .collect()
        } else {
            Vec::new()
        },
        steps,
        summary,
        warnings: Vec::new(),
        uploads: None,
        uploads_before_steps: false,
        capacity: crate::sizing::sizing_for(cfg, None).capacity,
        memory_budget: cfg.memory_budget.map(|(bytes, _)| bytes),
        memory_default: cfg.memory_default.map(|(bytes, _)| bytes),
        partition_selection: None,
        sensors: None,
        sinks_mode: None,
    }))
}

#[cfg(test)]
mod tests {
    use super::gone;

    /// The artifacts that are not files are the ones named, in the page's order, on one
    /// thread or several, wherever in the page they are and whatever stands in their place
    /// (#656).
    #[test]
    fn gone_names_every_path_that_is_not_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let page: Vec<(String, String)> = (0..300)
            .map(|i| {
                let path = dir.path().join(format!("{i}.json"));
                std::fs::write(&path, b"1").unwrap();
                (format!("p.py:a[k={i:03}]"), path.display().to_string())
            })
            .collect();
        for len in [0, 1, 63, 64, 300] {
            assert!(gone(&page[..len]).is_empty(), "{len}");
        }
        for at in [vec![0], vec![37], vec![150, 151], vec![0, 63, 64, 299]] {
            let mut missing = page.clone();
            for (n, &i) in at.iter().enumerate() {
                // A directory is not a result file, and neither is nothing.
                missing[i].1 = if n % 2 == 0 {
                    dir.path().join("gone.json").display().to_string()
                } else {
                    dir.path().display().to_string()
                };
            }
            let expected: Vec<(String, String)> = at.iter().map(|&i| missing[i].clone()).collect();
            assert_eq!(gone(&missing), expected, "missing at {at:?}");
            let last = *at.last().unwrap();
            assert_eq!(gone(&missing[..=last]), expected, "missing up to {last}");
        }
    }
}
