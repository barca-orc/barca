//! Shared rebuildable freshness evidence: execution publishes it and inspection validates it.
use barca_model::{
    dag::Dag,
    model::{Freshness, NodeKind},
    source_observation::Source,
    step_result::OutputRef,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Proof {
    pub signature: String,
    pub count: usize,
    pub output_hash: Option<String>,
    #[serde(default)]
    pub observation_hash: Option<String>,
    pub output: Option<OutputRef>,
    pub run_hash: Option<String>,
    pub source: Option<Arc<Source>>,
    /// Cached historical selections that differ from the last materialization.
    #[serde(default)]
    pub selected: HashMap<String, String>,
}

/// The version in the key changes when a release decides freshness differently: proofs an
/// earlier release published are then never read, and each node is decided once more
/// through the cache. v6 switches default asset dependencies to content hashes. A proof
/// created for a run-hash dependency must not establish freshness across that upgrade.
pub fn key(cfg: &barca_model::config::ResolvedConfig, revision: i64) -> String {
    format!(
        "freshness-v6:{revision}:{}",
        barca_model::hash::hex(&Sha256::digest(
            serde_json::to_vec(&(&cfg.artifact_root, &cfg.local_artifact_dir)).unwrap()
        ))
    )
}
pub fn signatures(dag: &Dag, ids: &HashSet<String>) -> HashMap<String, String> {
    let mut signatures = HashMap::new();
    for id in dag.order_for(ids.iter().map(String::as_str)) {
        // A planned node is in the DAG; a proof recorded for a node the source no longer
        // has is never asked about (`ids` are the plan's), and would read as changed.
        let Some(n) = dag.get_node(id).filter(|_| ids.contains(id)) else {
            continue;
        };
        let mut upstream: Vec<_> = dag
            .upstream(id)
            .into_iter()
            .map(|up| {
                (
                    up,
                    if crate::cache::is_cutoff(dag, up)
                        || dag.get_node(up).is_some_and(|n| {
                            matches!(n.decl.freshness, Freshness::Manual)
                                && n.kind() == NodeKind::Asset
                        })
                    {
                        None
                    } else {
                        signatures.get(up)
                    },
                )
            })
            .collect();
        upstream.sort_by_key(|(id, _)| *id);
        let env = barca_model::envdeps::hash_input(&barca_model::envdeps::resolve(&n.decl.env));
        let mut signed = serde_json::to_value(&(
            n.fingerprint.definition_hash.as_str(),
            &n.resolved_inputs,
            &n.resolved_collected,
            &n.decl.freshness,
            n.decl.hashed_sinks(),
            &n.decl.partitions,
            env,
            upstream,
        ))
        .unwrap();
        // A partitioned node that `collect()`s a node with its own dimensions: up to 0.63.9
        // each key read its own key of it, and its run hash covered that key alone (#1411).
        // A proof published then says a result computed from one key is fresh. It is signed
        // differently from here on, so such a node is decided again, by its run hash, which
        // now covers every key; any other node signs exactly as before.
        if crate::cache::collects_alike(dag, n)
            && let Some(parts) = signed.as_array_mut()
        {
            parts.push("collect reads every key".into());
        }
        let bytes = serde_json::to_vec(&signed).unwrap();
        signatures.insert(
            id.to_owned(),
            barca_model::hash::hex(&Sha256::digest(bytes)),
        );
    }
    signatures
}

#[cfg(test)]
mod tests {
    use super::*;

    const PIPELINE: &str = r#"
from barca import asset, collect, partitions
@asset(cutoff=True, partitions={"k": partitions(["a", "b"])})
def part(k: str) -> str:
    return k
@asset(inputs={"every": collect(part)}, partitions={"k": partitions(["a", "b"])})
def same_keys(k: str, every: list) -> int:
    return len(every)
@asset(inputs={"every": collect(part)}, partitions={"k": partitions(["a", "q"])})
def other_keys(k: str, every: list) -> int:
    return len(every)
@asset(inputs={"every": collect(part)}, partitions={"d": partitions(["a", "b"])})
def other_dimension(d: str, every: list) -> int:
    return len(every)
@asset(inputs={"own": part}, partitions={"k": partitions(["a", "b"])})
def each(k: str, own: str) -> str:
    return own
@asset(inputs={"every": collect(part)})
def report(every: list) -> int:
    return len(every)
"#;

    /// #1411: a proof published by 0.63.9 for a partitioned step that collects a step with
    /// its own dimensions says a result computed from one key is fresh, and a proof is not
    /// checked against run hashes. Only those steps sign differently, so only they (and what
    /// reads them) are decided again after the upgrade; every other proof stays valid.
    #[test]
    fn only_a_partitioned_step_that_collects_its_own_dimensions_signs_differently() {
        let mut nodes = barca_python::parse::extract_nodes(PIPELINE, "t.py").unwrap();
        // Exercise legacy run-hash IR directly, without exposing it in the frontend.
        for node in &mut nodes {
            if ["part"].contains(&node.function_name.as_str()) {
                node.cutoff = false;
            }
        }
        let dag = barca_python::link::build(&nodes).unwrap();
        let alike = |name: &str| {
            crate::cache::collects_alike(&dag, dag.get_node(&format!("t.py:{name}")).unwrap())
        };
        assert!(alike("same_keys"));
        assert!(
            alike("other_keys"),
            "it may share a key with what it collects"
        );
        for name in ["other_dimension", "each", "report", "part"] {
            assert!(!alike(name), "{name} never read its own key of a collect()");
        }

        // The signature of a step of any other shape is the one 0.63.9 computed.
        let ids: HashSet<String> = dag.topo_order().into_iter().map(str::to_owned).collect();
        let signed = signatures(&dag, &ids);
        let as_before = |name: &str| {
            let id = format!("t.py:{name}");
            let n = dag.get_node(&id).unwrap();
            let upstream: Vec<_> = dag
                .upstream(&id)
                .into_iter()
                .map(|up| (up, signed.get(up)))
                .collect();
            let env = barca_model::envdeps::hash_input(&barca_model::envdeps::resolve(&n.decl.env));
            barca_model::hash::hex(&Sha256::digest(
                serde_json::to_vec(
                    &serde_json::to_value(&(
                        n.fingerprint.definition_hash.as_str(),
                        &n.resolved_inputs,
                        &n.resolved_collected,
                        &n.decl.freshness,
                        n.decl.hashed_sinks(),
                        &n.decl.partitions,
                        env,
                        upstream,
                    ))
                    .unwrap(),
                )
                .unwrap(),
            ))
        };
        for name in ["other_dimension", "each", "report", "part"] {
            assert_eq!(signed[&format!("t.py:{name}")], as_before(name), "{name}");
        }
        for name in ["same_keys", "other_keys"] {
            assert_ne!(signed[&format!("t.py:{name}")], as_before(name), "{name}");
        }
    }
}
