//! The `step` frame a Python worker is handed for one unit of work: its inputs, partition
//! keys, batch and parallel-group context, written from the loop's [`Work`], with the step's
//! Python content spread beside them.

use crate::runtime::{Input, Work};

pub(crate) fn build_step_json(work: &Work<'_>) -> serde_json::Value {
    // In the order the loop resolved them: a later entry for a parameter replaces an earlier.
    let mut inputs = serde_json::Map::new();
    for (param, input) in &work.inputs {
        let value = match input {
            // A plain artifact-path string.
            Input::Artifact(path) => serde_json::Value::String((*path).to_string()),
            // Fan-in (`collect()`): every partition artifact of the upstream, as a
            // `{"_collected": true, "artifacts": [...]}` marker — the same shape batch mode's
            // `_resolve_input` already understands — so the worker deserializes the full list
            // instead of a single artifact.
            Input::Collected(orefs) => {
                let artifacts: Vec<serde_json::Value> = orefs
                    .iter()
                    .map(|oref| serde_json::json!({"path": oref.path, "format": oref.format}))
                    .collect();
                serde_json::json!({"_collected": true, "artifacts": artifacts})
            }
            // A dict `partitions_from` source's value for this key: the worker reads `key` of
            // the source's artifact, and passes it when the function takes the parameter.
            Input::Keyed { path, key } => {
                serde_json::json!({"_keyed": true, "path": path, "key": key})
            }
        };
        inputs.insert((*param).to_string(), value);
    }
    // A partition key's values are its keyword arguments.
    let mut direct_kwargs: serde_json::Map<String, serde_json::Value> = work
        .kwargs
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if work.by_partition {
        for (k, v) in &work.step.partition {
            direct_kwargs.insert(k.clone(), serde_json::Value::String(v.clone()));
        }
    }

    let mut step = serde_json::json!({
        "node_id": work.step.display(),
        "kind": work.kind,
        "inputs": inputs,
        "timeout_seconds": work.timeout_seconds,
        "direct_args": work.args,
        "direct_kwargs": direct_kwargs,
        "serializer": work.serializer,
        "sinks": work.sinks,
        "run_hash": work.run_hash,
        // A `parallel()` branch: its result goes back to the step that called it.
        "branch": work.child,
        // Read by a `partitions_from(...)` for keys: the worker checks what it returns.
        "partition_source": work.partition_source,
        "previous_sensor": work.previous.map(|output| serde_json::json!({
            "path": output.path, "format": output.format, "size_bytes": output.size_bytes,
            "content_hash": output.content_hash,
        })),
        // Where the branch writes that result, without the extension: the worker adds the one
        // for the format it picks.
        "branch_path": work.output,
    });
    // The step's content, beside what the loop said above: a Python worker's frame names the
    // function and its frame types at the top level.
    if let Some(frame) = step.as_object_mut() {
        for (key, value) in barca_model::python_content::frame_fields(work.invoke) {
            frame.entry(key.as_str()).or_insert_with(|| value.clone());
        }
    }
    // A key of a batched call (RFC-0013): which inputs come from the same key of a partitioned
    // upstream, so the call passes them as a dict of key to value (or a lazy table).
    if let Some(aligned) = &work.aligned {
        step["aligned_inputs"] = serde_json::json!(aligned);
        // Sent with the call that has it. The worker reads this when the step arrives
        // without one: its function takes a list of keys, so it makes a call of this key.
        step["batched"] = serde_json::json!(true);
    }
    // The columns the worker sorts a returned table by before it writes it (`sort_by=`).
    if let Some(columns) = work.sort_by {
        step["sort_by"] = serde_json::json!(columns);
    }
    // The step's trace context, without requiring a Python SDK.
    if let Some(trace) = &work.trace {
        step["datadog"] = trace.clone();
    }
    step
}
