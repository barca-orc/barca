//! Grouping the keys of a batched node into calls (RFC-0013).

use super::*;

pub(super) struct PlannedCalls {
    pub(super) calls: Vec<(String, Vec<String>)>,
    pub(super) errors: Vec<(String, String)>,
}

struct BatchKeys {
    base: String,
    ordered: Vec<(usize, String)>,
}

/// Group the keys of each batched node in `phase` into calls (RFC-0013): `(call id, the
/// display ids of its keys in key order)`. Only the keys that run are in the phase, so only
/// those are grouped. A node whose grouping cannot be made (a `batches_by` function that
/// raises, `strict=True` with a key in no group) is returned with why, to be failed.
pub(super) async fn plan_calls(
    dag: &Dag,
    over: &barca_engine::batch::BatchOverride,
    phase: &Phase,
    python: &std::path::Path,
    next_call: &mut u64,
    cancel: &CancellationToken,
    labels: barca_engine::batch::Labels,
) -> PlannedCalls {
    let mut keys_of: Vec<BatchKeys> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for step in phase.streams.iter().flat_map(|s| &s.steps) {
        if step.partition_keys.is_empty() {
            continue;
        }
        let base = step.step_id.base_id();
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
    let mut calls = Vec::new();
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
                let evaluated = match barca_engine::batch::labels_module(node) {
                    Ok(module) => {
                        barca_engine::batch::evaluate_labels_until(
                            labels,
                            python,
                            module,
                            source_text,
                            &keys,
                            barca_model::process::Until::cancelled(cancel),
                        )
                        .await
                    }
                    Err(e) => Err(e),
                };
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
    PlannedCalls { calls, errors }
}
