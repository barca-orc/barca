//! What a run records of the results its steps resolved to (#1387): the body of a row of
//! `resolution_sets`, written by `barca_run::resolutions` and read by
//! `barca_analysis::resolutions`. It holds nothing per cache hit that resolved to the newest
//! result of its step when the run opened (`runs.resolved_from`), so a warm run's set is a
//! line per node, and runs that resolved alike share one.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// The nodes of a run, by node id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Set {
    /// The format of this body: 1.
    pub v: u8,
    pub nodes: BTreeMap<String, Node>,
}

/// One node of a run. An unpartitioned node has neither `keys` nor `listed`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    /// A partitioned node the run took whole: how many keys it had. Which they are is read
    /// from the results recorded up to the run, and checked against this count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<u64>,
    /// A partitioned node the run decided key by key without a proof of the whole (a
    /// `--partition` selection, a refresh): the keys it had, sorted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listed: Option<Vec<String>>,
    /// The keys (the text between the brackets of a step id; the empty string for an
    /// unpartitioned node) the run took from the cache at a run hash that was not their
    /// step's newest successful result when the run opened, with that run hash.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub selected: BTreeMap<String, String>,
}

impl Set {
    pub fn new() -> Self {
        Self {
            v: 1,
            nodes: BTreeMap::new(),
        }
    }

    /// The body as stored, and its digest.
    pub fn encode(&self) -> (String, String) {
        let body = serde_json::to_string(self).expect("a resolution set is JSON");
        let digest = crate::hash::hex(&Sha256::digest(body.as_bytes()));
        (digest, body)
    }

    pub fn decode(body: &str) -> Result<Self, String> {
        let set: Self = serde_json::from_str(body).map_err(|e| e.to_string())?;
        if set.v != 1 {
            return Err(format!("format {} is newer than this barca reads", set.v));
        }
        Ok(set)
    }
}

/// The key of a step id within its node `base`: the text between its brackets, or the empty
/// string for the node's own id.
pub fn key_of<'a>(base: &str, id: &'a str) -> &'a str {
    id.get(base.len() + 1..id.len().saturating_sub(1))
        .unwrap_or("")
}

/// The step id of `key` ([`key_of`]) of `base`.
pub fn step_id(base: &str, key: &str, partitioned: bool) -> String {
    if partitioned {
        format!("{base}[{key}]")
    } else {
        base.to_owned()
    }
}
