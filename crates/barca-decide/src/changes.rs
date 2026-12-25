//! What changed since a node's last successful materialization (#558).
//!
//! A run hash is one SHA-256 over several components: the function, the decorator parts that
//! count, the helper code the function reaches, the node's kind, its inputs' run hashes (and a
//! sensor's output), and its declared env values ([`barca_model::hash`]). One hash cannot say which
//! of them moved, so each successful materialization also records a short digest of every
//! component (`materializations.components`, a JSON object). `barca status` and `--dry-run`
//! compare the current components with the ones recorded by the node's last success and name
//! the ones that differ:
//!
//! - `code`: the function from `def` on;
//! - `decorator argument NAME`: a counted argument of `@asset` / `@sensor` / `@task`;
//! - `decorator NAME`: another counted decorator (`@sink`, `@functools.lru_cache`, ...);
//! - `helper LABEL`: a definition the function reaches (`pipelines/common.py:bucket_ltv`, or
//!   `pipeline.py:RATE` in the node's own file), or a module reached whole
//!   (`pipelines/common.py`);
//! - `input ID` / `sensor ID`: an upstream's run hash, or a sensor's run hash and output;
//! - `value ID`: the value a dict `partitions_from` source `ID` returned for this key, with the
//!   source's run hash ([`barca_model::keyed`]);
//! - `env NAME`: a declared environment variable's value;
//! - `kind`.
//!
//! The digests are never part of a cache key: they explain a miss, they do not decide one. A
//! row recorded before they existed has none, and the reason stays a plain `changed`.

use crate::cache::DecideState;
use barca_model::dag::Dag;
use std::collections::BTreeMap;

/// The persisted explanation name for an upstream's contribution.
pub(crate) fn upstream_label(dag: &Dag, up: &str) -> String {
    let word = match dag.get_node(up).map(|node| node.kind()) {
        Some(barca_model::NodeKind::Sensor) => "sensor",
        _ => "input",
    };
    format!("{word} {up}")
}

/// Every component of the run hash of `display_id` (`pipeline.py:p` or `pipeline.py:p[k=a]`)
/// as this run computed it, as a JSON object. `None` for a node not in the DAG. The upstream
/// run hashes and sensor outputs are read from `state`, which holds them once the step is
/// hashed.
pub(crate) fn step_components(
    dag: &Dag,
    state: &DecideState,
    display_id: &str,
) -> Option<BTreeMap<String, String>> {
    let node = dag.get_node(barca_model::StepId::parse(display_id).base_id())?;
    let mut out: BTreeMap<String, String> = node.fingerprint.components.iter().cloned().collect();
    out.append(&mut own_components(dag, state, display_id)?);
    Some(out)
}

/// The components of `display_id`'s run hash that are its own, not its definition's: its
/// inputs' and sensors' tokens, a dict source's value for its key, its env values. The same for
/// no two keys of a node in general; the definition's ([`barca_model::dag::Dag`] node `components`)
/// are the same for all of them.
pub(crate) fn own_components(
    dag: &Dag,
    state: &DecideState,
    display_id: &str,
) -> Option<BTreeMap<String, String>> {
    let step = barca_model::StepId::parse(display_id);
    let node = dag.get_node(step.base_id())?;
    let mut out: BTreeMap<String, String> = BTreeMap::new();
    let partition = (!step.partition.is_empty()).then(|| step.partition.suffix());
    let mut upstreams: Vec<&String> = node
        .resolved_inputs
        .values()
        .chain(node.resolved_collected.values())
        .collect();
    upstreams.sort();
    upstreams.dedup();
    for up in upstreams {
        // A `collect()` reads every key, also of an input that has this key (#1411).
        let partition = partition
            .as_deref()
            .filter(|_| !node.resolved_collected.values().any(|c| c == up));
        if let Some(index) = state.whole_input(up, partition) {
            if let Some(component) = index.component() {
                out.insert(upstream_label(dag, up), component.to_string());
            }
            continue;
        }
        let tokens = crate::cache::upstream_tokens(
            up,
            partition,
            state.run_hashes(),
            &state.sensor_outputs,
            crate::cache::is_cutoff(dag, up),
        );
        if tokens.is_empty() {
            continue;
        }
        out.insert(
            upstream_label(dag, up),
            barca_model::hash::short_digest(tokens.join("\n").as_bytes()),
        );
    }
    // A dict `partitions_from` source's value for this key (`barca_model::keyed`).
    for (source, token) in state.keyed_tokens(step.base_id(), &step.partition) {
        out.insert(
            format!("value {source}"),
            barca_model::hash::short_digest(token.as_bytes()),
        );
    }
    for (name, value) in barca_model::envdeps::resolve(&node.decl.env) {
        let value = serde_json::to_string(&value).unwrap_or_default();
        out.insert(
            format!("env {name}"),
            barca_model::hash::short_digest(value.as_bytes()),
        );
    }
    Some(out)
}

/// The key of a recorded row's components that names its definition's (`definition_components`).
pub use barca_db::db::DEFINITION_KEY;

/// [`step_components`] as the JSON text recorded with a materialization: a definition's digests
/// are the same for each of its keys and can be tens of KB, so the row names them
/// ([`definition_rows`]) and holds only what is its own.
pub fn step_components_json(dag: &Dag, state: &DecideState, display_id: &str) -> Option<String> {
    let node = dag.get_node(barca_model::StepId::parse(display_id).base_id())?;
    let mut own = own_components(dag, state, display_id)?;
    own.insert(
        DEFINITION_KEY.to_string(),
        node.fingerprint.definition_hash.clone(),
    );
    serde_json::to_string(&own).ok()
}

/// What `definition_components` holds for `ids`: (definition hash, its components as JSON).
pub fn definition_rows<'a>(dag: &Dag, ids: impl Iterator<Item = &'a str>) -> Vec<(String, String)> {
    let mut rows = BTreeMap::new();
    for id in ids {
        if let Some(node) = dag.get_node(id)
            && !rows.contains_key(&node.fingerprint.definition_hash)
        {
            let parts: BTreeMap<&String, &String> = node
                .fingerprint
                .components
                .iter()
                .map(|(k, v)| (k, v))
                .collect();
            if let Ok(json) = serde_json::to_string(&parts) {
                rows.insert(node.fingerprint.definition_hash.clone(), json);
            }
        }
    }
    rows.into_iter().collect()
}

/// The components that differ between `recorded` (the JSON a materialization recorded) and
/// `current`, in the order the module documentation lists them. `None` when `recorded` cannot be
/// read or nothing differs.
pub(crate) fn diff(recorded: &str, current: &BTreeMap<String, String>) -> Option<Vec<String>> {
    let recorded: BTreeMap<String, String> = serde_json::from_str(recorded).ok()?;
    let mut changed: Vec<&String> = recorded
        .keys()
        .chain(current.keys())
        .filter(|key| recorded.get(*key) != current.get(*key))
        .collect();
    changed.sort_by_key(|key| (rank(key), *key));
    changed.dedup();
    (!changed.is_empty()).then(|| changed.into_iter().cloned().collect())
}

pub(crate) fn rank(key: &str) -> usize {
    const ORDER: &[&str] = &[
        "code",
        "decorator argument ",
        "decorator ",
        "helper ",
        "input ",
        "sensor ",
        "value ",
        "env ",
        "kind",
    ];
    ORDER
        .iter()
        .position(|prefix| key.starts_with(prefix))
        .unwrap_or(ORDER.len())
}

/// What changed in `display_id`'s run hash since its last successful materialization, when that
/// row recorded its components. `None` when it did not (recorded before 0.29), when there is no
/// such row, or against a server's ledger (its rows are other machines').
pub(crate) async fn since_last_success(
    cache: Option<&crate::cache::CacheReader>,
    dag: &Dag,
    state: &DecideState,
    display_id: &str,
) -> Option<Vec<String>> {
    since_last_success_components(cache, display_id, || {
        step_components(dag, state, display_id)
    })
    .await
}

/// Compare a bounded predictor's indexed components with the same recorded row.
pub(crate) async fn since_last_success_components(
    cache: Option<&crate::cache::CacheReader>,
    display_id: &str,
    current: impl FnOnce() -> Option<BTreeMap<String, String>>,
) -> Option<Vec<String>> {
    let cache = cache?;
    if cache.ledger().is_some() {
        return None;
    }
    let recorded = barca_db::db::last_success_components(cache, display_id).await?;
    diff(&recorded, &current()?)
}

/// The words for a list of changed components: the first, and how many more.
pub fn summary(changed: &[String]) -> String {
    match changed {
        [] => String::new(),
        [one] => one.clone(),
        [first, rest @ ..] => format!("{first} (+{} more)", rest.len()),
    }
}

/// The named components of `changed` by cause, in a fixed order: `code_changed` (the function,
/// its decorators, helpers, kind), `inputs_changed` (an upstream, a sensor, a source value),
/// `env_changed` (a declared variable). A component this function does not know counts as code.
pub fn causes(changed: &[String]) -> Vec<String> {
    let has = |cause: &str| {
        changed.iter().any(|c| {
            let is = match c.split(' ').next().unwrap_or(c) {
                "input" | "sensor" | "value" => "inputs_changed",
                "env" => "env_changed",
                _ => "code_changed",
            };
            is == cause
        })
    };
    ["code_changed", "inputs_changed", "env_changed"]
        .into_iter()
        .filter(|cause| has(cause))
        .map(String::from)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use barca_python::definition::definition_components;
    use barca_python::extracted::ExtractedNode;

    #[test]
    fn causes_split_code_inputs_and_env() {
        let of = |v: &[&str]| causes(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(
            of(&["code", "decorator argument cron", "helper a.py:b", "kind"]),
            ["code_changed"]
        );
        assert_eq!(
            of(&["input a.py:x", "sensor a.py:s", "value a.py:v"]),
            ["inputs_changed"]
        );
        assert_eq!(of(&["env TOKEN", "code"]), ["code_changed", "env_changed"]);
        assert!(of(&[]).is_empty());
    }

    fn node(source_text: &str, cone_parts: &[(&str, &str)]) -> ExtractedNode {
        ExtractedNode {
            kind: barca_model::NodeKind::Asset,
            function_name: "clean".to_string(),
            explicit_name: None,
            freshness: barca_model::Freshness::Always,
            max_failures: None,
            schedule_timeout: None,
            inputs: Default::default(),
            partitions: Default::default(),
            sinks: Default::default(),
            timeout_seconds: 300,
            retries: 1,
            cutoff: false,
            drop_extra_keys: false,
            sort_by: Vec::new(),
            weight: 1,
            deterministic: true,
            retry_backoff_seconds: 0.0,
            description: None,
            tags: Default::default(),
            is_unsafe: false,
            source_file: "pipeline.py".to_string(),
            byte_offset: 0,
            line: 0,
            source_text: source_text.to_string(),
            cone_hash: String::new(),
            cone_parts: cone_parts
                .iter()
                .map(|(l, d)| (l.to_string(), d.to_string()))
                .collect(),
            artifact_serializer: None,
            param_types: Default::default(),
            return_type: None,
            parallel_calls: Vec::new(),
            env: Vec::new(),
            unused_inputs: Vec::new(),
            env_reads: Vec::new(),
            inherited_partitions: Vec::new(),
            batch: None,
            schedule_batch: None,
        }
    }

    fn keys(components: &[(String, String)]) -> Vec<&str> {
        components.iter().map(|(k, _)| k.as_str()).collect()
    }

    #[test]
    fn the_definition_splits_into_decorators_arguments_code_helpers_and_kind() {
        let n = node(
            "decorator functools.lru_cache(maxsize=None)\ndecorator sink(\"a.json\")\n\
             decorator sink(\"b.json\")\nargument serializer=\"json\"\ndef clean():\n    return 1",
            &[("RATE", "aa"), ("pipelines/common.py:bucket", "bb")],
        );
        let c = definition_components(&n);
        assert_eq!(
            keys(&c),
            [
                "code",
                "decorator argument serializer",
                "decorator functools.lru_cache",
                "decorator sink",
                "helper pipeline.py:RATE",
                "helper pipelines/common.py:bucket",
                "kind",
            ]
        );
        let code = &c.iter().find(|(k, _)| k == "code").unwrap().1;
        assert_eq!(
            code,
            &barca_model::hash::short_digest(b"def clean():\n    return 1")
        );
        // Two sinks share one entry.
        assert!(
            c.iter()
                .any(|(k, v)| k == "decorator sink" && v.contains(','))
        );
    }

    #[test]
    fn a_change_in_one_component_names_only_it() {
        let before = node(
            "argument serializer=\"json\"\ndef clean():\n    return 1",
            &[("pipelines/common.py:bucket", "bb")],
        );
        let after = node(
            "argument serializer=\"json\"\ndef clean():\n    return 1",
            &[("pipelines/common.py:bucket", "cc")],
        );
        let recorded: BTreeMap<_, _> = definition_components(&before).into_iter().collect();
        let current: BTreeMap<_, _> = definition_components(&after).into_iter().collect();
        assert_eq!(
            diff(&serde_json::to_string(&recorded).unwrap(), &current),
            Some(vec!["helper pipelines/common.py:bucket".to_string()])
        );
        assert_eq!(
            diff(&serde_json::to_string(&current).unwrap(), &current),
            None
        );
    }

    #[test]
    fn added_and_removed_components_count_and_code_comes_first() {
        let recorded = r#"{"code":"1","helper a.py:x":"2","input p.py:up":"3"}"#;
        let current: BTreeMap<String, String> = [
            ("code", "9"),
            ("helper a.py:y", "2"),
            ("input p.py:up", "4"),
            ("kind", "asset"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(
            diff(recorded, &current).unwrap(),
            [
                "code",
                "helper a.py:x",
                "helper a.py:y",
                "input p.py:up",
                "kind"
            ]
        );
        assert_eq!(diff("not json", &current), None);
    }

    #[test]
    fn the_summary_names_the_first_and_counts_the_rest() {
        let list = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(summary(&list(&["code"])), "code");
        assert_eq!(summary(&list(&["code", "kind", "env X"])), "code (+2 more)");
    }
}
