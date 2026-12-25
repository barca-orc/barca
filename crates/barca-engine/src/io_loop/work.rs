//! What a runtime is handed for one item ([`Work`]): the item's structure, with its inputs
//! resolved to the artifacts recorded for them. Nothing of the step's content is read.

use crate::coordinator::{Coordinator, Item};
use crate::runtime::{Input, Work};

/// The unit of work `item` is, with `trace` as the context its execution is reported under.
pub(crate) fn work_of<'a>(
    item: &'a Item,
    coord: &'a Coordinator,
    trace: Option<serde_json::Value>,
) -> Work<'a> {
    let spec = &item.spec;
    // Start with dag_inputs from spec (cross-phase provided inputs), one artifact path each.
    let mut inputs: Vec<(&str, Input<'_>)> = spec
        .dag_inputs
        .iter()
        .map(|(k, v)| (k.as_str(), Input::Artifact(v.as_str())))
        .collect();

    // Fill in-phase upstream artifacts: for params that don't have a value yet
    // (and aren't a fan-in collected param, filled below), look up the
    // coordinator's outputs using the upstream_inputs mapping.
    for (param, upstream_node_id) in &spec.upstream_inputs {
        if spec.collected_inputs.contains_key(param) {
            continue;
        }
        if spec.dag_inputs.get(param).is_some_and(|v| !v.is_empty()) {
            continue;
        }
        if let Some(artifact) = coord.output_for_display(upstream_node_id)
            && !artifact.path.is_empty()
        {
            inputs.push((param.as_str(), Input::Artifact(artifact.path.as_str())));
        } else if param.starts_with('_') {
            // An ordering-only input is never loaded, and its parameter is `None`: it is
            // named with no artifact, so that the function is still called with it. A key of
            // a partitioned step was called without it (`TypeError: ... missing 1 required
            // positional argument: '_v'`) when its upstream had no artifact under that id.
            inputs.push((param.as_str(), Input::Artifact("")));
        }
    }

    // Fan-in (`collect()`) params: every partition artifact of the upstream.
    for (param, orefs) in &spec.collected_inputs {
        inputs.push((param.as_str(), Input::Collected(orefs.as_slice())));
    }

    // A dict `partitions_from` source's value for this key.
    for (param, (path, key)) in &spec.keyed_inputs {
        inputs.push((
            param.as_str(),
            Input::Keyed {
                path: path.as_str(),
                key: key.as_str(),
            },
        ));
    }
    if spec.by_partition {
        for (param, path, dim) in &spec.keyed_sources {
            if let Some(key) = item.step_id.partition.get(dim) {
                inputs.push((
                    param.as_str(),
                    Input::Keyed {
                        path: path.as_str(),
                        key: key.as_str(),
                    },
                ));
            }
        }
    }

    // A key of a batched call (RFC-0013): which inputs come from the same key of a partitioned
    // upstream, so the call passes them as a dict of key to value (or a lazy table). Also the
    // inputs the node reads key for key, when this key is one the upstream does not have: the
    // shape of the argument is the node's, not the key's.
    let aligned = coord.takes_keys(item.id).then(|| {
        let mut a: Vec<&str> = spec
            .upstream_inputs
            .iter()
            .filter(|(p, id)| !p.starts_with('_') && id.contains('['))
            .map(|(p, _)| p.as_str())
            .chain(coord.reads_by_key(item.id).iter().map(String::as_str))
            .collect();
        a.sort();
        a.dedup();
        a
    });

    Work {
        step: &item.step_id,
        invoke: &spec.invoke,
        kind: &spec.kind,
        inputs,
        args: &spec.direct_args,
        kwargs: &spec.direct_kwargs,
        by_partition: spec.by_partition,
        timeout_seconds: spec.timeout_seconds,
        serializer: spec.serializer.as_deref(),
        sinks: &spec.sinks,
        run_hash: spec.run_hash.as_deref(),
        child: item.group.is_some(),
        // In its group's own directory and under its own number.
        output: item
            .group
            .and_then(|g| coord.group(g).result_dir.as_ref())
            .map(|dir| dir.join(item.id.0.to_string())),
        partition_source: spec.partition_source,
        previous: spec.previous_sensor.as_deref(),
        aligned,
        // A child's result goes back to its caller as returned: only a step's own is sorted.
        sort_by: item
            .group
            .is_none()
            .then(|| coord.sorted_by(item.id))
            .flatten(),
        trace,
    }
}

/// A declared input of `item` that nothing supplies, as (parameter, upstream id): no artifact
/// provided when it was loaded, no list of the upstream's keys, no value of a keyed source and
/// no output of the upstream in this coordinator. Every data input of a step is one of these
/// by the time the step is ready, so one that is none of them is barca's mistake, and the
/// step's function would be called without the argument (#170, #189, #331, #1386). An
/// underscore-prefixed parameter only orders the step: nothing is loaded for it, and
/// [`work_of`] names it with no artifact so that the worker passes `None`.
pub(crate) fn unresolved_input<'a>(
    item: &'a Item,
    coord: &Coordinator,
) -> Option<(&'a str, &'a str)> {
    let spec = &item.spec;
    spec.upstream_inputs
        .iter()
        .filter(|(param, upstream)| {
            !param.starts_with('_')
                && !spec.dag_inputs.contains_key(*param)
                && !spec.collected_inputs.contains_key(*param)
                && !spec.keyed_inputs.contains_key(*param)
                && !spec.keyed_sources.iter().any(|(p, _, _)| p == *param)
                && coord.output_for_display(upstream).is_none()
        })
        .map(|(param, upstream)| (param.as_str(), upstream.as_str()))
        .min()
}
