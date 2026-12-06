//! Grouping the keys of a batched node into calls (RFC-0013).

use super::*;

pub(super) struct PlannedCalls {
    pub(super) calls: Vec<(String, Vec<String>)>,
    /// The calls the coordinator cuts as the run goes (`Coordinator::defer_calls`): those of a
    /// node grouped by count that is loaded beside an input still running (#1192).
    pub(super) deferred: Vec<barca_engine::coordinator::DeferredCalls>,
    pub(super) errors: Vec<(String, String)>,
}

struct BatchKeys {
    base: String,
    ordered: Vec<(usize, String)>,
}

/// Prepared membership and the inputs still held while its calls are formed.
pub(super) struct CallPreparation<'a> {
    pub phase: &'a Phase,
    pub running: &'a std::collections::HashSet<String>,
    pub streamed: Option<&'a str>,
    pub closed_groups: &'a [Vec<String>],
}

/// Group the keys of each batched node in `phase` into calls (RFC-0013): `(call id, the
/// display ids of its keys in key order)`. Only the keys that run are in the phase, so only
/// those are grouped. A node whose grouping cannot be made (a `batches_by` function that
/// raises, `strict=True` with a key in no group) is returned with why, to be failed.
///
/// `running` are the nodes loaded and not read yet. A node cut into calls by count (`batch=N`
/// above 1, `max_size=`) that reads one of them has keys whose inputs are not over: which of
/// them run is not known, and with it where each call ends. Its calls are left to the
/// coordinator, which cuts them in key order as the inputs end (`PlannedCalls::deferred`);
/// the ids they will take are set aside here, one for each call the keys make if all run.
/// `streamed` names a fragment whose full domain was registered before cache pruning; its
/// calls are already owned by the coordinator and must not be regrouped from this fragment.
pub(super) async fn plan_calls(
    dag: &Dag,
    over: &barca_engine::batch::BatchOverride,
    preparation: CallPreparation<'_>,
    python: &std::path::Path,
    next_call: &mut u64,
    cancel: &CancellationToken,
    labels: barca_engine::batch::Labels,
) -> PlannedCalls {
    let CallPreparation {
        phase,
        running,
        streamed,
        closed_groups,
    } = preparation;
    let beside: std::collections::HashSet<&str> = phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .filter(|step| step.inputs.values().any(|input| running.contains(input)))
        .map(|step| step.step_id.base_id())
        .collect();
    let mut deferred = Vec::new();
    let mut keys_of: Vec<BatchKeys> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for step in phase.streams.iter().flat_map(|s| &s.steps) {
        if step.partition_keys.is_empty() {
            continue;
        }
        let base = step.step_id.base_id();
        if streamed == Some(base) {
            continue;
        }
        let Some(node) = dag.get_node(base) else {
            continue;
        };
        if node.decl.batch.is_none() {
            continue;
        }
        let i = *index.entry(base.to_string()).or_insert_with(|| {
            keys_of.push(BatchKeys {
                base: base.to_string(),
                ordered: Vec::new(),
            });
            keys_of.len() - 1
        });
        keys_of[i]
            .ordered
            .extend(step.partition_keys.iter().map(|pk| {
                let key = pk.suffix();
                let position = step
                    .keyed
                    .order
                    .as_ref()
                    .and_then(|order| order.get(&key))
                    .copied()
                    .unwrap_or(usize::MAX);
                (position, key)
            }));
    }
    let runnable: std::collections::HashSet<String> = if closed_groups.is_empty() {
        Default::default()
    } else {
        phase
            .streams
            .iter()
            .flat_map(|s| &s.steps)
            .flat_map(|step| {
                step.partition_keys
                    .iter()
                    .map(|key| key.display_id(step.step_id.base_id()))
            })
            .collect()
    };
    let mut calls = Vec::new();
    for group in closed_groups {
        let members = group
            .iter()
            .filter(|key| runnable.contains(*key))
            .cloned()
            .collect::<Vec<_>>();
        if !members.is_empty() {
            *next_call += 1;
            calls.push((format!("b{next_call}"), members));
        }
    }
    let mut errors = Vec::new();
    for BatchKeys { base, mut ordered } in keys_of {
        ordered.sort_by_key(|(position, _)| *position);
        let keys: Vec<String> = ordered.into_iter().map(|(_, key)| key).collect();
        let node = dag.get_node(&base).expect("found above");
        let Some(grouping) = barca_engine::batch::effective(node, over) else {
            continue;
        };
        let labels = match &grouping {
            barca_engine::batch::Grouping::By { source_text, .. } => {
                let evaluated = barca_engine::batch::evaluate_labels_until(
                    labels,
                    python,
                    &node.invoke,
                    source_text,
                    &keys,
                    barca_model::process::Until::cancelled(cancel),
                )
                .await;
                match evaluated {
                    Ok(labels) => Some(labels),
                    Err(e) => {
                        errors.push((base.clone(), format!("could not group the keys: {e}")));
                        continue;
                    }
                }
            }
            _ => None,
        };
        // By count, beside a running input: one group of keys in key order for `batch=N`,
        // one for each label under a `max_size`, each cut by the coordinator.
        let by_count = match &grouping {
            barca_engine::batch::Grouping::Size(size) if *size > 1 => Some(*size),
            barca_engine::batch::Grouping::By { max_size, .. } => *max_size,
            _ => None,
        };
        if let Some(size) = by_count.filter(|_| beside.contains(base.as_str())) {
            let uncut = match &grouping {
                barca_engine::batch::Grouping::Size(_) => barca_engine::batch::Grouping::All,
                barca_engine::batch::Grouping::By { source_text, .. } => {
                    barca_engine::batch::Grouping::By {
                        source_text: source_text.clone(),
                        max_size: None,
                    }
                }
                other => other.clone(),
            };
            match barca_engine::batch::group_keys(&keys, &uncut, labels.as_deref()) {
                Ok(groups) => {
                    for group in groups {
                        let first_id = *next_call + 1;
                        *next_call += group.len().div_ceil(size.max(1)) as u64;
                        deferred.push(barca_engine::coordinator::DeferredCalls {
                            size,
                            first_id,
                            members: group
                                .into_iter()
                                .map(|i| format!("{base}[{}]", keys[i]))
                                .collect(),
                        });
                    }
                }
                Err(e) => errors.push((base.clone(), format!("could not group the keys: {e}"))),
            }
            continue;
        }
        let groups = match barca_engine::batch::group_keys(&keys, &grouping, labels.as_deref()) {
            Ok(groups) => groups,
            Err(e) => {
                errors.push((base.clone(), format!("could not group the keys: {e}")));
                continue;
            }
        };
        for group in groups {
            *next_call += 1;
            calls.push((
                format!("b{next_call}"),
                group
                    .into_iter()
                    .map(|i| format!("{base}[{}]", keys[i]))
                    .collect(),
            ));
        }
    }
    PlannedCalls {
        calls,
        deferred,
        errors,
    }
}
