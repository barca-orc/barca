//! What a run records of the results its steps resolved to (#1387): the body of a row of
//! `resolution_sets`, written by `barca_run::resolutions` and read by
//! `barca_analysis::resolutions`. It holds nothing per cache hit that resolved to the newest
//! result of its step when the run opened (`runs.resolved_from`), so a warm run's set is a
//! line per node, and runs that resolved alike share one. Which keys a node had is not in it
//! either: a node names a row of `key_sets` ([`Keys`]), shared the same way.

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

/// One node of a run. An unpartitioned node has none of `keys`, `members` and `listed`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    /// A partitioned node the run took whole: how many keys it had.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<u64>,
    /// With `keys`: the name of the row of `key_sets` that lists those keys ([`Keys`]),
    /// stored once for every run and node that had the same ones. Without it (the run could
    /// not tell which keys the node had) a reader takes the keys from the results recorded up
    /// to the run and checks them against the count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub members: Option<String>,
    /// A partitioned node the run decided key by key without a proof of the whole (a
    /// `--partition` selection, a refresh): the keys it had, sorted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listed: Option<Vec<String>>,
    /// The keys (the text between the brackets of a step id; the empty string for an
    /// unpartitioned node) the run took from the cache at a result that was not their step's
    /// newest successful one when the run opened, with that result ([`Selected`]).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub selected: BTreeMap<String, String>,
}

/// A result a key resolved to, as [`Node::selected`] writes it: `<run hash>`, the newest
/// result of the step at that run hash when the run opened, or `<run hash>@<row>`, the row of
/// `materializations` with that id, for a result another run wrote while this one ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Selected<'a> {
    pub run_hash: &'a str,
    pub row: Option<i64>,
}

impl<'a> Selected<'a> {
    pub fn parse(text: &'a str) -> Self {
        match text.rsplit_once('@') {
            Some((run_hash, row)) if row.parse::<i64>().is_ok() => Self {
                run_hash,
                row: row.parse().ok(),
            },
            _ => Self {
                run_hash: text,
                row: None,
            },
        }
    }

    pub fn encode(&self) -> String {
        match self.row {
            Some(row) => format!("{}@{row}", self.run_hash),
            None => self.run_hash.to_owned(),
        }
    }
}

/// The keys of a partitioned node (the text between the brackets of its step ids), sorted:
/// the body of a row of `key_sets`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Keys {
    /// The format of this body: 1.
    pub v: u8,
    pub keys: Vec<String>,
}

impl Keys {
    /// `keys` in any order, each once.
    pub fn new(mut keys: Vec<String>) -> Self {
        keys.sort_unstable();
        keys.dedup();
        Self { v: 1, keys }
    }

    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("a key set is JSON")
    }

    pub fn decode(body: &str) -> Result<Self, String> {
        let keys: Self = serde_json::from_str(body).map_err(|e| e.to_string())?;
        if keys.v != 1 {
            return Err(format!("format {} is newer than this barca reads", keys.v));
        }
        Ok(keys)
    }
}

/// The name of the key set whose keys are `keys`, in the order given: the same keys in the
/// same order always have this name, which is all a name has to promise (the same keys in
/// another order are stored a second time). Nothing is copied or sorted to make it: a warm
/// run names the keys of each of its nodes.
pub fn keys_name<K: AsRef<str>>(keys: impl IntoIterator<Item = K>) -> String {
    let mut digest = Sha256::new();
    for key in keys {
        let key = key.as_ref();
        digest.update((key.len() as u64).to_be_bytes());
        digest.update(key.as_bytes());
    }
    format!("keys:{}", crate::hash::hex(&digest.finalize()))
}

/// The name of the key set of a node whose keys are those of a source output with this
/// membership hash (`crate::source_observation::Source`).
pub fn source_keys_name(membership_hash: &str) -> String {
    format!("source:{membership_hash}")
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_selected_result_is_a_run_hash_or_a_run_hash_and_a_row() {
        assert_eq!(
            Selected::parse("abc"),
            Selected {
                run_hash: "abc",
                row: None
            }
        );
        let exact = Selected::parse("abc@41");
        assert_eq!((exact.run_hash, exact.row), ("abc", Some(41)));
        assert_eq!(exact.encode(), "abc@41");
        // Not a row id: the whole text is the run hash.
        assert_eq!(Selected::parse("a@b").run_hash, "a@b");
    }

    #[test]
    fn a_key_set_is_sorted_and_named_by_its_keys() {
        let keys = Keys::new(vec!["b".into(), "a".into(), "b".into()]);
        assert_eq!(keys.keys, ["a", "b"]);
        assert_eq!(Keys::decode(&keys.encode()).unwrap(), keys);
        assert_eq!(keys_name(["a", "b"]), keys_name(["a", "b"]));
        assert_ne!(keys_name(["a", "b"]), keys_name(["ab"]));
        assert_ne!(keys_name(["a", "b"]), keys_name(["b", "a"]));
        assert!(Keys::decode(r#"{"v":2,"keys":[]}"#).is_err());
    }
}
