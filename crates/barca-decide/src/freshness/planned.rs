//! What a request plans before anything is decided: the `Manual` and pinned nodes it reads as
//! they are (RFC-0008), the paused nodes a tick skips, and the cone that leaves. A run
//! (`barca_model::execution`) and a prediction of one (`crate::predict`) plan through the same
//! function.

use super::*;
use barca_model::BarcaError;
use barca_model::step_status::StepStatus;
use barca_store::results::TargetOutcome;

/// The metadata DB for a read, or `None` when there is none yet, or it is an empty file
/// (nothing was computed).
async fn existing_cache(
    cfg: &barca_model::config::ResolvedConfig,
) -> Result<Option<crate::cache::CacheReader>, BarcaError> {
    // An empty file is a database the run is about to initialize: nothing was computed.
    if std::fs::metadata(&cfg.db_path).is_ok_and(|m| m.len() > 0) {
        Ok(Some(crate::cache::CacheReader::for_config(cfg).await?))
    } else {
        Ok(None)
    }
}

/// The `Manual` nodes a request for `targets` reads as they are (RFC-0008), and what is planned:
/// the cone, not walking past them. A `Manual` node that has never been computed is a usage
/// error; under a tick it blocks the targets that read it instead, which are moved to the
/// returned list. Stale ones get a note on stderr (not under a tick).
pub struct Planned<'a> {
    pub user_pins: std::sync::Arc<barca_store::pins::Snapshot>,
    pub cone: Option<Vec<&'a str>>,
    pub pinned: HashMap<String, crate::freshness::Pin>,
    pub blocked: Vec<(String, TargetOutcome)>,
    pub paused: HashSet<String>,
}

/// The outcome of a tick's target that is not run because `node` is paused.
fn paused_outcome(node: &str, error: String) -> TargetOutcome {
    TargetOutcome {
        status: StepStatus::Blocked.to_string(),
        final_output: None,
        error: Some(error),
        failed_node: Some(node.to_string()),
        failed_phase: None,
        partitions: None,
        key_summary: None,
    }
}

pub async fn pin_manual<'a>(
    dag: &'a Dag,
    targets: &mut Vec<(String, String)>,
    cfg: &barca_model::config::ResolvedConfig,
    policy: &CachePolicy,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
    given: &[barca_store::pins::Seed],
) -> Result<Planned<'a>, BarcaError> {
    let mut pins = capture_pins(cfg).await?;
    if !given.is_empty() {
        // Held for this request only (`barca evaluate`): nothing else has the snapshot yet.
        let snapshot = std::sync::Arc::get_mut(&mut pins).expect("captured just above");
        for seed in given {
            snapshot.give(seed)?;
        }
    }
    pin_manual_with_snapshot(dag, targets, cfg, policy, rules, file_args, pins).await
}

pub(crate) async fn capture_pins(
    cfg: &barca_model::config::ResolvedConfig,
) -> Result<std::sync::Arc<barca_store::pins::Snapshot>, BarcaError> {
    // The reader and its metadata lock close before pause handling or another attempt.
    let cache = existing_cache(cfg).await?;
    Ok(std::sync::Arc::new(match &cache {
        Some(cache) => barca_store::pins::Snapshot::read(cache.conn()).await?,
        None => barca_store::pins::Snapshot::default(),
    }))
}

pub(crate) async fn pin_manual_with_snapshot<'a>(
    dag: &'a Dag,
    targets: &mut Vec<(String, String)>,
    cfg: &barca_model::config::ResolvedConfig,
    policy: &CachePolicy,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
    user_pins: std::sync::Arc<barca_store::pins::Snapshot>,
) -> Result<Planned<'a>, BarcaError> {
    let mut planned = Planned {
        user_pins,
        cone: None,
        pinned: HashMap::new(),
        blocked: Vec::new(),
        paused: HashSet::new(),
    };
    // The status prediction plans every node and holds none: what reads a held node is given
    // the result a run reads as each one is decided (`crate::cache::read_as_held`).
    if targets.is_empty() || rules.status {
        return Ok(planned);
    }
    // A tick does not compute a paused node (`barca_store::pauses`): a paused target is skipped.
    if rules.tick.is_some() || rules.hold_paused {
        planned.paused = db::get_asset_pauses(&cfg.db_path)
            .await?
            .into_iter()
            .map(|p| p.id)
            .collect();
        let whole_graph = planned.paused.contains("*");
        if whole_graph {
            planned
                .paused
                .extend(dag.topo_order().into_iter().map(str::to_owned));
        }
        let paused = &planned.paused;
        targets.retain(|(name, id)| {
            if whole_graph
                && rules.tick.is_none()
                && dag
                    .get_node(id)
                    .is_some_and(|node| node.kind() == barca_model::NodeKind::Asset)
            {
                return true;
            }
            if whole_graph || (paused.contains(id) && !rules.allow_paused_targets) {
                planned.blocked.push((
                    name.clone(),
                    paused_outcome(id, barca_store::pauses::detail(id)),
                ));
                false
            } else {
                true
            }
        });
        if targets.is_empty() {
            return Ok(planned);
        }
    }
    let cache = existing_cache(cfg).await?;
    // Graph traversal only asks about base node pins. Partition pins remain on disk and
    // are resolved after expansion; they must not stop traversal of the whole base node.
    let mut user = std::collections::BTreeMap::new();
    for id in dag.topo_order() {
        if let Some(pin) = planned.user_pins.get(id)? {
            user.insert(id.to_owned(), pin);
        }
    }
    let user_ids: HashSet<String> = user.keys().cloned().collect();
    if !rules.pin_manual && user.is_empty() && planned.paused.is_empty() {
        return Ok(planned);
    }
    let ids: Vec<&str> = targets.iter().map(|(_, id)| id.as_str()).collect();
    let walk = crate::freshness::walk_with(
        dag,
        &ids,
        policy,
        &user_ids,
        rules.pin_manual,
        &planned.paused,
    );
    if walk.stops.is_empty() {
        return Ok(planned);
    }
    let mut pins =
        crate::freshness::load_pins(cache.as_ref(), dag, &walk.stops, &user, &planned.user_pins)
            .await?;
    for (id, pin) in &mut pins.pinned {
        pin.paused = planned.paused.contains(id);
    }
    drop(cache);
    if let Some(first) = pins.lost.first()
        && rules.tick.is_none()
    {
        return Err(BarcaError::Usage(crate::freshness::pin_lost(first)));
    }
    if let Some(first) = pins.never.first()
        && rules.tick.is_none()
    {
        if planned.paused.contains(first) {
            return Err(BarcaError::Usage(format!(
                "'{}' is paused and has no readable result; resume it before running its dependents",
                short_name(first)
            )));
        }
        return Err(crate::freshness::never_computed(dag, first, file_args));
    }
    if !pins.never.is_empty() || !pins.lost.is_empty() {
        targets.retain(|(name, id)| {
            let stops = crate::freshness::walk_with(
                dag,
                &[id],
                policy,
                &user_ids,
                rules.pin_manual,
                &planned.paused,
            )
            .stops;
            let (node, error) = if let Some(lost) = stops.iter().find(|s| pins.lost.contains(s)) {
                (
                    lost.clone(),
                    format!(
                        "blocked on '{}', pinned to a materialization that can no longer be read",
                        short_name(lost)
                    ),
                )
            } else if let Some(held) = stops
                .iter()
                .find(|s| pins.never.contains(s) && planned.paused.contains(*s))
            {
                (
                    held.clone(),
                    format!(
                        "blocked on '{}', a paused node that has never been computed",
                        short_name(held)
                    ),
                )
            } else if let Some(manual) = stops.iter().find(|s| pins.never.contains(s)) {
                (
                    manual.clone(),
                    format!(
                        "blocked on '{}', a Manual node that has never been computed",
                        short_name(manual)
                    ),
                )
            } else {
                return true;
            };
            planned.blocked.push((
                name.clone(),
                TargetOutcome {
                    status: StepStatus::Blocked.to_string(),
                    final_output: None,
                    error: Some(error),
                    failed_node: Some(node),
                    failed_phase: None,
                    partitions: None,
                    key_summary: None,
                },
            ));
            false
        });
    }
    let ids: Vec<&str> = targets.iter().map(|(_, id)| id.as_str()).collect();
    let mut cone = crate::freshness::walk_with(
        dag,
        &ids,
        policy,
        &user_ids,
        rules.pin_manual,
        &planned.paused,
    )
    .cone;
    // Outside a tick, the sensors a pinned node reads directly are polled too, so the stale note
    // compares against what they return now, not what they returned last time.
    if rules.tick.is_none() {
        let mut planned_ids: std::collections::HashSet<&str> = cone.iter().copied().collect();
        for id in pins
            .pinned
            .iter()
            .filter(|(id, pin)| pin.user.is_none() && !planned.paused.contains(*id))
            .map(|(id, _)| id)
        {
            for up in dag.upstream(id) {
                if dag
                    .get_node(up)
                    .is_some_and(|n| n.kind() == barca_model::NodeKind::Sensor)
                {
                    planned_ids.insert(up);
                }
            }
        }
        cone = dag
            .topo_order()
            .into_iter()
            .filter(|id| planned_ids.contains(id))
            .collect();
    }
    planned.cone = Some(cone);
    planned.pinned = pins.pinned;
    Ok(planned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_prediction_retry_keeps_its_captured_pin_policy() {
        let directory = tempfile::tempdir().unwrap();
        let mut cfg = barca_model::config::resolve_in(None, directory.path()).unwrap();
        cfg.db_path = directory.path().join("metadata.db").display().to_string();
        cfg.remote_off = false;
        db::init_db(&cfg.db_path).await.unwrap();
        let dag = barca_python::link::build(&barca_python::parse::extract_nodes(
            "from barca import asset\n@asset()\ndef raw(): return 1\n@asset(inputs={'raw': raw})\ndef result(raw): return raw\n", "p.py",
        ).unwrap()).unwrap();
        for (hash, name) in [("a".repeat(64), "first"), ("b".repeat(64), "second")] {
            let path = directory.path().join(format!("{name}.json"));
            std::fs::write(&path, "1").unwrap();
            db::persist_outputs(
                &cfg.db_path,
                &HashMap::from([(
                    "p.py:raw".into(),
                    barca_model::step_result::OutputRef {
                        path: path.display().to_string(),
                        format: "json".into(),
                        size_bytes: 1,
                        elapsed_seconds: None,
                        content_hash: None,
                    },
                )]),
                &HashMap::from([("p.py:raw".into(), hash)]),
            )
            .await
            .unwrap();
        }
        let mut pin = db::AssetPin {
            node_id: "p.py:raw".into(),
            run_hash: "a".repeat(64),
            pinned_at: "when".into(),
            pinned_by: None,
            reason: None,
            run_id: None,
            upload: None,
        };
        db::set_pin(&cfg.db_path, &pin).await.unwrap();
        let captured = capture_pins(&cfg).await.unwrap();
        pin.run_hash = "b".repeat(64);
        db::set_pin(&cfg.db_path, &pin).await.unwrap();
        let targets = vec![("result".to_owned(), "p.py:result".to_owned())];
        let retry = pin_manual_with_snapshot(
            &dag,
            &mut targets.clone(),
            &cfg,
            &CachePolicy::CacheAware,
            &RunRules::request(),
            &[],
            captured,
        )
        .await
        .unwrap();
        assert_eq!(retry.pinned["p.py:raw"].run_hash, "a".repeat(64));
        let next = pin_manual(
            &dag,
            &mut targets.clone(),
            &cfg,
            &CachePolicy::CacheAware,
            &RunRules::request(),
            &[],
            &[],
        )
        .await
        .unwrap();
        assert_eq!(next.pinned["p.py:raw"].run_hash, "b".repeat(64));
    }

    #[tokio::test]
    async fn capturing_pins_releases_the_metadata_lock_before_pause_reads() {
        let directory = tempfile::tempdir().unwrap();
        let mut cfg = barca_model::config::resolve_in(None, directory.path()).unwrap();
        cfg.db_path = directory.path().join("metadata.db").display().to_string();
        db::init_db(&cfg.db_path).await.unwrap();
        let dag = barca_python::link::build(
            &barca_python::parse::extract_nodes(
                "from barca import asset\n@asset()\ndef one():\n    return 1\n",
                "p.py",
            )
            .unwrap(),
        )
        .unwrap();
        let mut rules = RunRules::request();
        rules.hold_paused = true;
        let mut targets = vec![("one".to_owned(), "p.py:one".to_owned())];
        let planned = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            pin_manual(
                &dag,
                &mut targets,
                &cfg,
                &CachePolicy::CacheAware,
                &rules,
                &[],
                &[],
            ),
        )
        .await
        .expect("pin capture must not keep a lock that pause reads need")
        .unwrap();
        assert!(planned.user_pins.is_empty());
        assert!(planned.paused.is_empty());
        assert_eq!(targets.len(), 1);
    }
}
